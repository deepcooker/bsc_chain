# blockchain_monitor/main_monitor.py

import asyncio
import logging
import time 
import json 
from hexbytes import HexBytes 
import websockets 


from typing import Optional, List, Dict, Any, TYPE_CHECKING
from collections import defaultdict # +++ 新增导入 +++

from web3 import AsyncWeb3 
from web3.exceptions import LogTopicError, MismatchedABI, ProviderConnectionError


if TYPE_CHECKING:
    _AsyncPersistentMessageStream = Any
    FormattedEthSubscriptionResponse = Dict[str, Any]

# --- 项目内部模块导入 ---

from . import config
from . import web3_utils 
from . import event_definitions
from . import block_processor 
from . import data_models 
from . import event_handler 
from .utils.helpers import get_token_info, format_wallet_hit # get_token_info 会被修改
from .persistence import redis_manager
from . import rpc_dispatcher # <--- 新增导入
#from .block_processor import decode_and_handle_block_data # <-- 新增导入



logging.basicConfig(
    level=getattr(logging, config.LOG_LEVEL.upper(), logging.INFO),
    format='%(asctime)s - %(name)s [%(levelname)s] - %(filename)s:%(lineno)d - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger("MainMonitor") 

# --- 全局变量 ---
WALLETS_CHECKSUM: List[str] = []
last_known_bnb_balances: Dict[str, float] = {}
KNOWN_TOKENS_INFO_CACHE: Dict[str, Dict[str, Any]] = {} 
TOKEN_INFO_CACHE_LOCK = asyncio.Semaphore(1)



# --- 新区块头处理核心循环 ---
# --- 新区块头处理核心循环 ---
async def new_heads_subscription_loop():
    logger.info("启动 newHeads 订阅循环...")
    active_new_heads_subscription_id: Optional[str] = None
    last_keepalive_sent_time = time.monotonic()  # 用于 keepalive 逻辑
    keepalive_interval = 45
    
    # 新增：记录上一个区块的信息（高度和本地接收时间）
    last_block_number: Optional[int] = None
    last_received_time_unix: Optional[float] = None
    
    while True:  # 外层重连/重订阅循环
        w3a: Optional[AsyncWeb3] = None
        try:
            w3a = await web3_utils.get_global_async_web3()  # 获取 w3a 实例
            
            if not hasattr(w3a, 'socket') or not hasattr(w3a.socket, 'process_subscriptions'):
                logger.error("AsyncWeb3 实例缺少 'socket' 或 'socket.process_subscriptions'。")
                await asyncio.sleep(config.BNB_BALANCE_POLL_INTERVAL_SECONDS)  # 使用配置的轮询间隔等待
                continue

            logger.info("尝试订阅 'newHeads'...")
            active_new_heads_subscription_id = await w3a.eth.subscribe("newHeads") 
            
            if not isinstance(active_new_heads_subscription_id, str):
                logger.error(f"订阅 'newHeads' 未返回有效订阅ID: {type(active_new_heads_subscription_id)} - {active_new_heads_subscription_id}")
                active_new_heads_subscription_id = None
                await asyncio.sleep(15)  # 等待后重试外层循环
                continue
            
            logger.info(f"成功订阅 'newHeads'！订阅ID: {active_new_heads_subscription_id}。")
            logger.info("通过 w3a.socket.process_subscriptions() 监听消息流...")

            message_stream = w3a.socket.process_subscriptions()

            while True:  # 内层消息监听循环
                next_message_task = None
                keepalive_task = None
                try:
                    next_message_task = asyncio.create_task(message_stream.__anext__())
                    
                    time_since_last_keepalive = time.monotonic() - last_keepalive_sent_time
                    remaining_keepalive_time = keepalive_interval - time_since_last_keepalive
                    if remaining_keepalive_time < 0: remaining_keepalive_time = 0

                    keepalive_task = asyncio.create_task(asyncio.sleep(remaining_keepalive_time))
                    
                    done, pending = await asyncio.wait(
                        [next_message_task, keepalive_task],
                        return_when=asyncio.FIRST_COMPLETED
                    )

                    for task in pending:
                        task.cancel()
                        try: await task
                        except asyncio.CancelledError: pass

                    if next_message_task in done and not next_message_task.cancelled():
                        try:
                            subscription_event_payload = await next_message_task
                        except StopAsyncIteration:  # 如果在 await next_message_task 时流已关闭
                            logger.info("newHeads 消息流在等待下一条消息时已耗尽 (StopAsyncIteration)。")
                            active_new_heads_subscription_id = None 
                            break  # 跳出内层消息监听循环
                        except Exception as e_anext:  # 其他从 __anext__ 抛出的异常
                            logger.error(f"从 message_stream.__anext__() 获取消息时出错: {type(e_anext)} - {e_anext}", exc_info=True)
                            active_new_heads_subscription_id = None
                            break  # 跳出内层消息监听循环
                        
                        if isinstance(subscription_event_payload, dict): 
                            msg_subscription_id = subscription_event_payload.get("subscription")
                            if msg_subscription_id == active_new_heads_subscription_id: 
                                event_data = subscription_event_payload.get("result")
                                block_hash_obj, block_number_val = None, None
                                if hasattr(event_data, 'get'):  # 确保 event_data 是字典或类似对象
                                    block_hash_obj, block_number_val = event_data.get("hash"), event_data.get("number")
                                
                                if block_hash_obj is not None and block_number_val is not None:
                                    received_time_unix_for_log = time.time()
                                    received_time_readable = time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(received_time_unix_for_log))
                                    #received_time_ms = int(time.time() * 1000)

                                    block_hash_hex = block_hash_obj.hex() if isinstance(block_hash_obj, HexBytes) else str(block_hash_obj)
                                    block_number_str = str(block_number_val)
                                    block_num = int(block_number_str, 16) if block_number_str.startswith('0x') else int(block_number_str)
                                    
                                    # 计算出块时间（与上一个区块的时间间隔）
                                    block_time = None
                                    block_delta = None
                                    if last_block_number is not None and last_received_time_unix is not None:
                                        block_time = received_time_unix_for_log - last_received_time_unix
                                        block_delta = block_num - last_block_number
                                    
                                    # 更新上一个区块信息
                                    last_block_number = block_num
                                    last_received_time_unix = received_time_unix_for_log
                                    
                                    # 构建日志消息（包含出块时间信息）
                                    log_message = f"收到新区块头 (ID: {active_new_heads_subscription_id}): " \
                                                 f"本地接收时间: {received_time_readable} (Unix: {received_time_unix_for_log:.3f}), " \
                                                 f"区块={block_num}, 哈希={block_hash_hex}"
                                    
                                    if block_time is not None and block_delta == 1:
                                        log_message += f", 出块时间={block_time:.3f}秒"
                                    elif block_time is not None:
                                        log_message += f", 与上一区块间隔={block_time:.3f}秒 (高度差={block_delta})"
                                    
                                    logger.info(log_message)
                                    
                                    
                                    asyncio.create_task(
                                        block_processor.process_new_block(
                                            HexBytes(block_hash_hex), 
                                            block_num, 
                                            w3a, 
                                            WALLETS_CHECKSUM, 
                                            event_definitions.EVENT_DEFINITIONS_REGISTRY,
                                            KNOWN_TOKENS_INFO_CACHE, 
                                            TOKEN_INFO_CACHE_LOCK,
                                            event_definitions.ERC20_MINIMAL_ABI_FOR_INFO
                                        )
                                    )
                                    
                                else: 
                                    logger.debug(f"newHeads 订阅 {active_new_heads_subscription_id} 的 result 缺少 hash/number: {event_data}")
                    
                    if keepalive_task in done and (time.monotonic() - last_keepalive_sent_time >= keepalive_interval):
                        # ... (keepalive 逻辑保持不变) ...
                        try:
                            logger.debug("发送应用层 keepalive (eth_chainId)...")
                            await asyncio.wait_for(w3a.eth.chain_id, timeout=10) 
                            logger.debug("应用层 keepalive 成功。")
                            last_keepalive_sent_time = time.monotonic()
                        except asyncio.TimeoutError:
                            logger.warning("应用层 keepalive (eth_chainId) 超时。连接可能已不稳定。")
                            active_new_heads_subscription_id = None; break 
                        except Exception as e_keepalive:
                            logger.warning(f"应用层 keepalive 失败: {type(e_keepalive)} - {e_keepalive}", exc_info=True)
                            active_new_heads_subscription_id = None; break 
                    
                    if active_new_heads_subscription_id is None:
                        break  # 跳出内层消息监听循环

                except StopAsyncIteration: 
                    logger.info("newHeads 消息流已耗尽 (StopAsyncIteration)。可能连接已关闭。")
                    active_new_heads_subscription_id = None 
                    break 
                except asyncio.CancelledError: 
                    logger.info("newHeads 内部消息/keepalive循环被取消。")
                    raise  # 重新抛出，让外层循环的 finally 处理取消订阅
                except Exception as e_iterate: 
                    logger.error(f"处理 newHeads 消息流时出错: {type(e_iterate)} - {e_iterate}", exc_info=True)
                    is_conn_closed_iterate = True 
                    if w3a and w3a.provider and hasattr(w3a.provider, '_ws') and \
                       w3a.provider._ws and not w3a.provider._ws.closed:  # 检查底层 WebSocket 对象状态
                        is_conn_closed_iterate = False
                    if is_conn_closed_iterate:
                         logger.warning("检测到连接在迭代消息时关闭。准备重新订阅...")
                         active_new_heads_subscription_id = None 
                         break 
                    await asyncio.sleep(1)  # 未知迭代错误，稍等重试内层循环

            logger.info(f"内部消息监听/keepalive循环结束 (订阅ID: {active_new_heads_subscription_id if active_new_heads_subscription_id else 'None - 已失效或未成功'}).")

        except ProviderConnectionError as e_pconn:  # 更具体地捕获 ProviderConnectionError
            logger.error(f"newHeads 订阅循环中发生 ProviderConnectionError: {e_pconn}. 10秒后重试外层循环...")
            await asyncio.sleep(10)
        except ConnectionError as e_conn:  # 捕获 Python 内置的 ConnectionError
            logger.error(f"newHeads 订阅循环中发生底层 ConnectionError: {e_conn}. 10秒后重试外层循环...")
            await asyncio.sleep(10)
        except AttributeError as ae:  # 例如 w3a.socket 不存在
             logger.error(f"newHeads 订阅循环中发生 AttributeError: {ae}. API可能不符合预期或实例未正确初始化。30秒后重试...", exc_info=True)
             await asyncio.sleep(30)
        except asyncio.CancelledError:
            logger.info("newHeads 订阅任务被主程序取消。")
            break  # 明确退出主 while True 循环
        except Exception as e_outer_sub:  # 捕获其他所有未预料的异常
            logger.error(f"newHeads 订阅外部循环发生未知错误: {type(e_outer_sub)} - {e_outer_sub}", exc_info=True)
            await asyncio.sleep(15)  # 稍等后重试外层循环
        finally: 
            # 确保在每次外层循环结束时（无论是正常结束内层还是异常跳出），都尝试取消订阅
            if active_new_heads_subscription_id and w3a and hasattr(w3a, 'eth') and hasattr(w3a.eth, 'unsubscribe'):
                try: 
                    logger.info(f"外层循环 finally: 尝试取消订阅 {active_new_heads_subscription_id}...")
                    # unsubscribe 也可能因为连接问题失败
                    await asyncio.wait_for(w3a.eth.unsubscribe(active_new_heads_subscription_id), timeout=5.0)
                    logger.info(f"外层循环 finally: 订阅 {active_new_heads_subscription_id} 已成功取消。")
                except asyncio.TimeoutError:
                    logger.error(f"外层循环 finally: 取消订阅 {active_new_heads_subscription_id} 超时。")
                except Exception as e_unsub_finally: 
                    logger.error(f"外层循环 finally: 取消订阅 {active_new_heads_subscription_id} 失败: {type(e_unsub_finally)} - {e_unsub_finally}")
            active_new_heads_subscription_id = None  # 重置，以便下次外层循环重新订阅

# --- (BNB余额轮询和ERC20过滤器轮询任务定义，以及 _create_erc20_wallet_filters_async) ---
# --- (请确保这些函数使用的是修正后的导入和全局变量) ---
async def monitor_bnb_balances_polling_task():
    global last_known_bnb_balances
    logger.info(f"[BNB余额轮询任务] 启动，监控 {len(WALLETS_CHECKSUM)} 个钱包。")
    while True:
        w3a = None
        try:
            w3a = await web3_utils.get_global_async_web3()
        except Exception as e_get_w3:
            logger.error(f"错误 [BNB余额轮询]: 获取AsyncWeb3实例失败: {type(e_get_w3)} - {e_get_w3}. {config.BNB_BALANCE_POLL_INTERVAL_SECONDS}秒后重试...")
            await asyncio.sleep(config.BNB_BALANCE_POLL_INTERVAL_SECONDS)
            continue
        for wallet_cs in WALLETS_CHECKSUM:
            try:
                current_bnb_balance_wei = await w3a.eth.get_balance(wallet_cs)
                current_bnb_balance_ether = float(w3a.from_wei(current_bnb_balance_wei, 'ether'))
                previous_balance = last_known_bnb_balances.get(wallet_cs, -1.0)
                if previous_balance == -1.0 :
                    logger.info(f"[{wallet_cs}] BNB余额: {current_bnb_balance_ether:.8f} BNB (轮询首次检查/同步)")
                    last_known_bnb_balances[wallet_cs] = current_bnb_balance_ether
                elif abs(current_bnb_balance_ether - previous_balance) > 1e-9: 
                    change = current_bnb_balance_ether - previous_balance
                    format_wallet_hit(wallet_cs, "BNB余额轮询检测到变动", 
                                      f"新余额: {current_bnb_balance_ether:.8f} BNB, 旧余额(轮询): {previous_balance:.8f} BNB, 变化: {change:+.8f} BNB")
                    logger.info(f"[{wallet_cs}] BNB余额: {current_bnb_balance_ether:.8f} BNB (轮询检测到变化: {change:+.8f} BNB)")
                    last_known_bnb_balances[wallet_cs] = current_bnb_balance_ether
            except Exception as e:
                logger.error(f"错误 [BNB余额轮询] 钱包 {wallet_cs}: {type(e)} - {e}")
                if "connect" in str(e).lower() or "connection" in str(e).lower() or \
                   isinstance(e, websockets.exceptions.ConnectionClosedError) or isinstance(e, ProviderConnectionError):
                    logger.warning("  BNB余额轮询检测到连接问题。")
                    await asyncio.sleep(15); break 
            await asyncio.sleep(1) # 在钱包之间加入非常短的延时
        await asyncio.sleep(config.BNB_BALANCE_POLL_INTERVAL_SECONDS)

async def _create_erc20_wallet_filters_async(w3a: AsyncWeb3, wallet_cs: str) -> Dict[str, Optional[Any]]:
    filter_objects = {} 
    wallet_bytes32_padded = ("0x" + "0" * 24 + wallet_cs[2:]).lower()
    key_in = f"{wallet_cs}_in"
    params_in = {"fromBlock": 'latest', "topics": [event_definitions.ERC20_TRANSFER_SIGNATURE, None, wallet_bytes32_padded]}
    try:
        filter_objects[key_in] = await w3a.eth.filter(params_in)
    except Exception as e:
        logger.error(f"错误 [ERC20过滤器创建]: 为 {wallet_cs} 创建接收过滤器失败: {type(e)} - {e}")
        filter_objects[key_in] = None
    key_out = f"{wallet_cs}_out"
    params_out = {"fromBlock": 'latest', "topics": [event_definitions.ERC20_TRANSFER_SIGNATURE, wallet_bytes32_padded, None]}
    try:
        filter_objects[key_out] = await w3a.eth.filter(params_out)
    except Exception as e:
        logger.error(f"错误 [ERC20过滤器创建]: 为 {wallet_cs} 创建发送过滤器失败: {type(e)} - {e}")
        filter_objects[key_out] = None
    if filter_objects.get(key_in) or filter_objects.get(key_out):
        logger.info(f"[ERC20过滤器创建] 为 {wallet_cs} 完成 (接收: {'正常' if filter_objects.get(key_in) else '失败'}, 发送: {'正常' if filter_objects.get(key_out) else '失败'})")
    return filter_objects

async def monitor_erc20_filters_polling_task():
    # global known_tokens_info # KNOWN_TOKENS_INFO_CACHE 在 main_async_entrypoint 初始化
    logger.info(f"[ERC20过滤器轮询任务] 启动，监控 {len(WALLETS_CHECKSUM)} 个钱包。")
    active_filter_objects: Dict[str, Any] = {} 
    w3a: Optional[AsyncWeb3] = None
    initial_filters_created = False
    while not initial_filters_created:
        try:
            w3a = await web3_utils.get_global_async_web3()
            temp_filters = {}
            for wallet_cs in WALLETS_CHECKSUM:
                wallet_specific_filters = await _create_erc20_wallet_filters_async(w3a, wallet_cs)
                temp_filters.update(wallet_specific_filters)
            active_filter_objects = temp_filters 
            if not any(active_filter_objects.values()):
                logger.warning("[ERC20轮询] 所有初始过滤器创建失败，等待1分钟后重试...")
                await asyncio.sleep(60)
            else: initial_filters_created = True
        except ConnectionError as e:
            logger.error(f"错误 [ERC20轮询]: 初始化过滤器时获取AsyncWeb3实例失败: {e}. 30秒后重试...")
            await asyncio.sleep(30)
        except Exception as e_init_filt:
            logger.error(f"错误 [ERC20轮询]: 初始化过滤器时发生未知错误: {type(e_init_filt)} - {e_init_filt}. 30秒后重试...")
            await asyncio.sleep(30)
    while True:
        try:
            w3a = await web3_utils.get_global_async_web3()
        except Exception as e_get_w3_loop:
            logger.error(f"错误 [ERC20轮询]: 循环中获取AsyncWeb3实例失败: {type(e_get_w3_loop)} - {e_get_w3_loop}. {config.ERC20_EVENT_POLL_INTERVAL_SECONDS}秒后重试...")
            await asyncio.sleep(config.ERC20_EVENT_POLL_INTERVAL_SECONDS)
            continue
        filters_to_recreate_for_wallet: Dict[str, List[str]] = {}
        for filter_key, async_filter_obj in list(active_filter_objects.items()):
            wallet_cs_from_key = filter_key.split("_")[0]
            direction = filter_key.split("_")[1]
            if async_filter_obj is None:
                filters_to_recreate_for_wallet.setdefault(wallet_cs_from_key, []).append(direction)
                continue
            try:
                new_events = await async_filter_obj.get_new_entries()
                for event in new_events:
                    try:
                        token_address_cs = w3a.to_checksum_address(event['address'])
                        if len(event['topics']) < 3: continue
                        from_address_raw, to_address_raw = event['topics'][1].hex(), event['topics'][2].hex()
                        from_address_cs = w3a.to_checksum_address("0x" + from_address_raw[-40:])
                        to_address_cs = w3a.to_checksum_address("0x" + to_address_raw[-40:])
                        hit_wallet_cs_actual, event_type_str, related_party_cs = None, None, None
                        if direction == "in" and to_address_cs.lower() == wallet_cs_from_key.lower():
                            hit_wallet_cs_actual, event_type_str, related_party_cs = wallet_cs_from_key, "ERC20转入(轮询)", from_address_cs
                        elif direction == "out" and from_address_cs.lower() == wallet_cs_from_key.lower():
                            hit_wallet_cs_actual, event_type_str, related_party_cs = wallet_cs_from_key, "ERC20转出(轮询)", to_address_cs
                        if hit_wallet_cs_actual and event_type_str and related_party_cs:
                            # 调用 utils.helpers 中的 get_token_info
                            token_info = await get_token_info(
                                token_address_cs, 
                                w3a, 
                                KNOWN_TOKENS_INFO_CACHE, 
                                TOKEN_INFO_CACHE_LOCK, 
                                event_definitions.ERC20_MINIMAL_ABI_FOR_INFO
                            )
                            value_raw = int(event['data'].hex(), 16)
                            decimals = token_info.get('decimals', 18)
                            if not isinstance(decimals, int) or decimals < 0: decimals = 18
                            value_adjusted = value_raw / (10**decimals) if decimals >= 0 else value_raw
                            tx_hash_hex = event['transactionHash'].hex()
                            symbol = token_info.get('symbol', 'TKN')
                            details = ""
                            if "转入" in event_type_str: details = f"从 {related_party_cs} 收到 {value_adjusted:.6f} {symbol} ({token_address_cs}), 哈希: {tx_hash_hex}"
                            elif "转出" in event_type_str: details = f"向 {related_party_cs} 发送 {value_adjusted:.6f} {symbol} ({token_address_cs}), 哈希: {tx_hash_hex}"
                            format_wallet_hit(hit_wallet_cs_actual, event_type_str, details)
                    except ValueError: pass
                    except Exception as inner_e: logger.error(f"错误 [ERC20轮询]: 处理单个事件({filter_key})时发生内部错误: {type(inner_e)} - {inner_e}, 事件: {event}", exc_info=True)
            except LogTopicError as lte: 
                logger.warning(f"警告 [ERC20轮询]({filter_key}): LogTopicError - {lte}.")
                active_filter_objects[filter_key] = None; filters_to_recreate_for_wallet.setdefault(wallet_cs_from_key, []).append(direction)
            except Exception as e: 
                is_filter_not_found_error = ("filter not found" in str(e).lower()) or \
                                         (hasattr(e, 'args') and e.args and isinstance(e.args[0], dict) and \
                                          e.args[0].get('code') == -32000 and "filter not found" in e.args[0].get('message', '').lower())
                is_connection_error = "connect" in str(e).lower() or "connection" in str(e).lower() or isinstance(e, websockets.exceptions.ConnectionClosedError) or isinstance(e, ProviderConnectionError)
                if is_filter_not_found_error: logger.error(f"错误 [ERC20轮询]({filter_key}): 过滤器失效。")
                elif is_connection_error: logger.error(f"错误 [ERC20轮询]({filter_key}): 连接问题 {type(e)} - {e}。")
                else: logger.error(f"错误 [ERC20轮询]({filter_key}): 未知错误 {type(e)} - {e}", exc_info=True)
                active_filter_objects[filter_key] = None
                filters_to_recreate_for_wallet.setdefault(wallet_cs_from_key, []).append(direction)
                if is_connection_error:
                    await asyncio.sleep(5); break 
            await asyncio.sleep(0.1)
        if filters_to_recreate_for_wallet:
            logger.info(f"[ERC20轮询] 检测到需要为以下钱包重建过滤器: {list(filters_to_recreate_for_wallet.keys())}")
            if w3a: 
                for wallet_to_rebuild, _ in filters_to_recreate_for_wallet.items():
                    logger.info(f"[ERC20轮询] 正在为钱包 {wallet_to_rebuild} 重建过滤器...")
                    rebuilt_filters = await _create_erc20_wallet_filters_async(w3a, wallet_to_rebuild)
                    active_filter_objects.update(rebuilt_filters)
            else: logger.warning("[ERC20轮询] w3a实例无效，无法重建过滤器。")
            if all(f_obj is None for f_obj in active_filter_objects.values()):
                logger.warning("[ERC20轮询] 所有ERC20过滤器均创建/重建失败，暂停1分钟。")
                await asyncio.sleep(60)
            else: await asyncio.sleep(5)
        await asyncio.sleep(config.ERC20_EVENT_POLL_INTERVAL_SECONDS)


        
# main_monitor.py
async def periodic_rpc_and_queue_stats_logger(interval_seconds: int = 60):
    logger_stats = logging.getLogger("SystemStats")
    await asyncio.sleep(interval_seconds) 
    while True:
        try:
            q_size_str = "N/A" 
            max_q_size_str = "N/A"
            stats: Dict[str, int] = {} 

            if rpc_dispatcher.RPC_REQUEST_QUEUE is not None and hasattr(rpc_dispatcher, 'actual_queue_max_size'):
                q_size = rpc_dispatcher.RPC_REQUEST_QUEUE.qsize()
                q_size_str = str(q_size)
                max_q_size_str = str(rpc_dispatcher.actual_queue_max_size) if rpc_dispatcher.actual_queue_max_size else 'Inf'
                
                if rpc_dispatcher.RPC_WORKERS_LIST: 
                    stats = await rpc_dispatcher.get_rpc_stats_and_reset()
                else:
                    logger_stats.debug("RPC workers not yet initialized, skipping stats collection for this cycle.")
            
            logger_stats.info(f"--- 系统性能 (最近 {interval_seconds}秒) ---")
            logger_stats.info(f"  RPC 请求队列: {q_size_str} / {max_q_size_str}")

            if stats: 
                newly_attempted_tasks = sum(count for key, count in stats.items() if key.endswith("_attempt_1") or key.endswith("_exec_attempt_1")) # 兼容两种命名
                successful_tasks = sum(count for key, count in stats.items() if "_success" in key)
                
                error_tasks_by_type = defaultdict(int) # defaultdict 现在应该被定义了
                total_error_attempts = 0
                for key, count in stats.items():
                    if "_error_" in key:
                        total_error_attempts += count
                        try:
                            # 尝试提取更具体的错误类型，例如 rpc_specific, connection, timeout
                            error_type_key = key.split("_error_", 1)[1].split("_attempt",1)[0].split("_exec_attempt",1)[0].split("_success",1)[0] # 移除可能的后缀
                            error_tasks_by_type[error_type_key] += count
                        except IndexError:
                            error_tasks_by_type["unknown_format_error"] += count

                if interval_seconds > 0:
                    current_rps = newly_attempted_tasks / interval_seconds
                    logger_stats.info(f"  RPC 工作线程新尝试的任务数: {newly_attempted_tasks}, 近似分发速率: {current_rps:.2f}/s")
                    logger_stats.info(f"  RPC 任务成功数(最终): {successful_tasks}")
                    if total_error_attempts > 0:
                        logger_stats.info(f"  RPC 任务错误尝试数: {total_error_attempts}")
                        for err_type, count in sorted(error_tasks_by_type.items()):
                             logger_stats.info(f"    - 错误类型 '{err_type}': {count} 次尝试")
                else: 
                    logger_stats.info(f"  RPC 新尝试的任务数: {newly_attempted_tasks}")
                    logger_stats.info(f"  RPC 任务成功数(最终): {successful_tasks}")
                    if total_error_attempts > 0: logger_stats.info(f"  RPC 任务错误尝试数: {total_error_attempts}")

                logger_stats.info(f"  最频繁尝试的任务类型(前5):")
                # 筛选出包含 '_attempt_' 或 '_exec_attempt_' 的键
                attempt_stats = {k:v for k,v in stats.items() if "_attempt_" in k}
                if attempt_stats:
                    sorted_attempts = sorted(attempt_stats.items(), key=lambda item: item[1], reverse=True)
                    for i, (task_desc_full, count) in enumerate(sorted_attempts):
                        if i < 5: 
                            task_desc_short = task_desc_full.rsplit("_attempt_", 1)[0].rsplit("_exec_attempt_", 1)[0] # 移除后缀
                            logger_stats.info(f"    - '{task_desc_short}': {count} 次尝试")
                        else:
                            logger_stats.info(f"    ...以及其他 {len(sorted_attempts) - 5} 种类型的任务尝试。")
                            break
                else:
                     logger_stats.info("    没有记录到带有 '_attempt_' 后缀的特定任务尝试。")
            
            elif rpc_dispatcher.RPC_REQUEST_QUEUE is not None and rpc_dispatcher.RPC_WORKERS_LIST:
                logger_stats.info("  在此间隔内未收集到RPC任务统计信息(统计字典为空)。")
            else:
                logger_stats.debug("RPC Dispatcher未完全初始化，统计信息不可用。")
            logger_stats.info(f"------------------------------------")

        except asyncio.CancelledError:
            logger_stats.info("系统统计记录器任务被取消。")
            break 
        except Exception as e_stats:
            logger_stats.error(f"统计记录器出错: {type(e_stats).__name__} - {e_stats}", exc_info=True)
        
        try: 
            await asyncio.sleep(interval_seconds)
        except asyncio.CancelledError:
            logger_stats.info("系统统计记录器休眠被取消，退出。")
            break
            
        
async def main_async_entrypoint():
    global WALLETS_CHECKSUM, last_known_bnb_balances, KNOWN_TOKENS_INFO_CACHE, TOKEN_INFO_CACHE_LOCK
    
    # ... (日志配置) ...
    logger.info("程序启动，正在加载配置...")
    all_tasks: List[asyncio.Task] = []
    
    try:
        # 1. 初始化 Web3 连接
        await web3_utils.connect_node_async(config.QUIKNODE_WSS_URL) 
        
        # 2. 初始化 Redis
        if hasattr(redis_manager, 'connect_redis'):
            await redis_manager.connect_redis()
    
        # 3. 初始化 RPC Dispatcher
        await rpc_dispatcher.initialize_rpc_dispatcher(
            num_workers=getattr(config, 'NUM_RPC_WORKERS_CONFIG', rpc_dispatcher.DEFAULT_NUM_RPC_WORKERS), # 使用 getattr 提供默认值
            queue_size=getattr(config, 'RPC_QUEUE_SIZE_CONFIG', rpc_dispatcher.DEFAULT_RPC_REQUEST_QUEUE_MAX_SIZE),
            target_rps=getattr(config, 'TARGET_RPS_CONFIG', rpc_dispatcher.DEFAULT_TARGET_TOTAL_RPS)
        )
        
        # 4. 加载和准备其他配置
        w3a_for_initial_setup = await web3_utils.get_global_async_web3() # 获取实例
        
        WALLETS_CHECKSUM.clear() # 确保每次启动时列表是空的
        for addr in config.WALLETS_TO_MONITOR_RAW:
            try: 
                # +++ 修改这里：使用 w3a_for_initial_setup +++
                WALLETS_CHECKSUM.append(w3a_for_initial_setup.to_checksum_address(addr))
            except ValueError: 
                logger.warning(f"提供的钱包地址 '{addr}' 无效，将从监控列表中移除。")
        
        if not WALLETS_CHECKSUM:
            logger.error("监控钱包列表为空或所有提供的地址均无效。程序退出。")
            if rpc_dispatcher.RPC_WORKERS_LIST: await rpc_dispatcher.shutdown_rpc_dispatcher() # 确保 dispatcher 关闭
            if hasattr(redis_manager, 'close_redis_connection'): await redis_manager.close_redis_connection()
            await web3_utils.disconnect_node_async()
            return
        
        last_known_bnb_balances = {wallet_cs: -1.0 for wallet_cs in WALLETS_CHECKSUM}
        KNOWN_TOKENS_INFO_CACHE = {} 
        TOKEN_INFO_CACHE_LOCK = asyncio.Semaphore(1) 

        logger.info(f"将监控以下钱包地址: {WALLETS_CHECKSUM}")        
        
    except ProviderConnectionError as e_provider_conn: # 捕获 ProviderConnectionError
        logger.critical(f"初始化节点或RPC dispatcher连接失败: {e_provider_conn}", exc_info=True)
        if rpc_dispatcher.RPC_WORKERS_LIST: await rpc_dispatcher.shutdown_rpc_dispatcher()
        if hasattr(redis_manager, 'close_redis_connection'): await redis_manager.close_redis_connection()
        if web3_utils.web3_async_instance: await web3_utils.disconnect_node_async() # 只有当实例存在时才尝试断开
        return 
    except Exception as e_init:
        logger.critical(f"初始化过程中发生严重错误: {type(e_init).__name__} - {e_init}", exc_info=True)
        if rpc_dispatcher.RPC_WORKERS_LIST: await rpc_dispatcher.shutdown_rpc_dispatcher()
        if hasattr(redis_manager, 'close_redis_connection'): await redis_manager.close_redis_connection()
        if web3_utils.web3_async_instance: await web3_utils.disconnect_node_async()
        return      
        
   

    logger.info(f"开始全面监控 {len(WALLETS_CHECKSUM)} 个钱包。")
    logger.info(f"BNB余额轮询间隔: {config.BNB_BALANCE_POLL_INTERVAL_SECONDS}秒")
    logger.info(f"ERC20事件轮询间隔(主循环): {config.ERC20_EVENT_POLL_INTERVAL_SECONDS}秒 (如果启用)")

    all_tasks = [
            asyncio.create_task(new_heads_subscription_loop(), name="NewHeadsLoop"),
            #asyncio.create_task(monitor_bnb_balances_polling_task(), name="BNBBalancePoll"), 
            #asyncio.create_task(monitor_erc20_filters_polling_task(), name="ERC20FilterPoll"),
            asyncio.create_task(periodic_rpc_and_queue_stats_logger(60), name="SystemStatsLogger"), # 每60秒打印一次统计
    ]

    logger.info(f"\n所有监控任务已启动。共 {len(all_tasks)} 个主任务。按 Ctrl+C 退出。")
    
    try:
        results = await asyncio.gather(*all_tasks, return_exceptions=True)
        for i, result in enumerate(results):
            task_name = all_tasks[i].get_name() if hasattr(all_tasks[i], 'get_name') else f"Task-{i}"
            if isinstance(result, Exception) and not isinstance(result, asyncio.CancelledError):
                logger.error(f"任务 '{task_name}' 因异常而结束: {type(result)} - {result}", exc_info=result)
            elif not isinstance(result, asyncio.CancelledError): 
                logger.info(f"任务 '{task_name}' 正常完成 (结果: {result})。")

    except (KeyboardInterrupt, asyncio.CancelledError):
        logger.info("主程序被中断或取消。")
    except ProviderConnectionError as e_provider_conn:
        logger.critical(f"初始化连接失败: {e_provider_conn}", exc_info=True)
    except Exception as e_init:
        logger.critical(f"初始化过程发生严重错误: {type(e_init).__name__} - {e_init}", exc_info=True)
    finally:
        logger.info("程序准备退出，正在执行清理操作...")
        
        # 1. 取消业务逻辑任务
        active_tasks_to_cancel = [t for t in all_tasks if not t.done()]
        if active_tasks_to_cancel:
            logger.info(f"正在取消 {len(active_tasks_to_cancel)} 个活动的业务逻辑任务...")
            for task in active_tasks_to_cancel:
                task.cancel()
            # 等待这些任务完成取消
            await asyncio.gather(*active_tasks_to_cancel, return_exceptions=True) 
            logger.info("活动的业务逻辑任务已处理取消。")
        else:
            logger.info("没有活动的业务逻辑任务需要取消。")
            
        await rpc_dispatcher.shutdown_rpc_dispatcher()
        await web3_utils.disconnect_node_async() 
        
        if hasattr(redis_manager, 'close_redis_connection'):
            await redis_manager.close_redis_connection() 
        logger.info("程序异步清理完成。")

         
   
if __name__ == "__main__":
    try:
        asyncio.run(main_async_entrypoint())
    except KeyboardInterrupt:
        logger.info("\n程序被用户中断 (KeyboardInterrupt)。") 
    except ConnectionError as e_conn_main:
        logger.critical(f"主程序启动失败，连接错误: {e_conn_main}")
    except Exception as e:
        logger.critical(f"主程序顶层发生未捕获的严重错误: {type(e)} - {e}", exc_info=True)
    finally:
        print("程序已最终终止 (来自 if __name__ finally)。")
        
        
'''

if __name__ == "__main__":
    # --- cProfile setup ---
    profiler = None
    ENABLE_PROFILING = True # 可以通过环境变量或命令行参数控制是否开启 profiling
    
    if ENABLE_PROFILING:
        import cProfile
        import pstats
        import io
        profiler = cProfile.Profile()
        logger.info("Profiler 已启用。程序退出时将打印统计信息。")
        profiler.enable()

    try:
        asyncio.run(main_async_entrypoint()) # 直接运行你的主入口函数
    except KeyboardInterrupt:
        logger.info("\n程序被用户中断 (KeyboardInterrupt 在 main)。") 
    except Exception as e_top_level: # 捕获所有未在 main_async_entrypoint 中处理的异常
         logger.critical(f"主程序顶层发生未捕获的严重错误: {type(e_top_level).__name__} - {e_top_level}", exc_info=True)
    finally:
        if profiler:
            profiler.disable()
            s = io.StringIO()
            # sortby = 'cumulative' 
            sortby = 'tottime' 
            ps = pstats.Stats(profiler, stream=s).sort_stats(sortby)
            ps.print_stats(50) # 打印前50个
            
            # 将 profiler 输出也通过 logger 打印，级别设高一些以确保可见
            logger_profiler_stats = logging.getLogger("ProfilerOutput")
            logger_profiler_stats.error("\n--- Profiler Stats ---\n" + s.getvalue()) # 使用 ERROR 级别确保突出显示

        print("程序已最终终止 (来自 if __name__ finally)。") # 这个 print 仍然有用，确认 finally 执行完毕
'''