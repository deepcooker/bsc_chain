# blockchain_monitor/main_monitor_last.py

import asyncio
import logging
import time
# --- 修改：删除了不再直接使用的 'json' 导入 ---
from hexbytes import HexBytes
import websockets

# --- 修改：增加了 Tuple 用于类型提示 ---
from typing import Optional, List, Dict, Any, TYPE_CHECKING, Tuple
from collections import defaultdict

from web3 import AsyncWeb3
# --- 修改：增加了 BlockData 和 TxReceipt 用于类型提示 ---
from web3.types import BlockData, TxReceipt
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
from .utils.helpers import get_token_info, format_wallet_hit
from .persistence import redis_manager
from . import rpc_dispatcher
# --- 修改：从 block_processor 导入新的函数 ---
from .block_processor import decode_and_handle_block_data, fetch_raw_block_data_old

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


# +++ 新增：用于解码流水线的队列和 Workers +++
DECODING_QUEUE: Optional[asyncio.Queue[Tuple[int, BlockData, List[TxReceipt]]]] = None
DECODER_WORKERS: List[asyncio.Task] = []
NUM_DECODER_WORKERS = 10  # 解码器 worker 的数量，可以根据CPU核心数和负载进行调整


# +++ 新增：学习队列和学习者 Workers +++
LEARNING_QUEUE: Optional[asyncio.Queue[str]] = None
LEARNER_WORKERS: List[asyncio.Task] = []
NUM_LEARNER_WORKERS = 5 # 学习者不需要太多，因为它们是低优先级任务

# +++ 新增：学习者工作循环 (Learner) +++
async def learner_worker_loop(name: str):
    """
    从学习队列中获取未知的代币地址，并从链上获取信息存入缓存。
    这是一个低优先级的后台任务。
    """
    logger_learner = logging.getLogger(f"LearnerWorker.{name}")
    logger_learner.info("学习者 Worker 启动。")
    w3a = await web3_utils.get_global_async_web3()

    while True:
        try:
            if LEARNING_QUEUE is None:
                await asyncio.sleep(5); continue

            token_address_to_learn = await LEARNING_QUEUE.get()
            
            if token_address_to_learn is None:
                logger_learner.info("收到哨兵值，学习者 Worker 退出。")
                LEARNING_QUEUE.task_done()
                break

            logger_learner.info(f"开始学习新代币: {token_address_to_learn}")
            
            # 调用 get_token_info，并强制进行RPC调用
            await get_token_info(
                token_address_to_learn,
                w3a,
                KNOWN_TOKENS_INFO_CACHE,
                TOKEN_INFO_CACHE_LOCK,
                event_definitions.ERC20_MINIMAL_ABI_FOR_INFO,
                 # +++ learning_queue 参数保持默认的 None +++
                force_rpc=True # 强制RPC调用
            )

            LEARNING_QUEUE.task_done()
            await asyncio.sleep(1) # 在学习任务之间加入延时，避免给RPC节点造成太大压力

        except asyncio.CancelledError:
            logger_learner.info("学习者 Worker 被取消。")
            break
        except Exception as e:
            logger_learner.error(f"学习者 Worker 发生未知错误: {e}", exc_info=True)
            if 'LEARNING_QUEUE' in locals() and LEARNING_QUEUE is not None and LEARNING_QUEUE.getting():
                 LEARNING_QUEUE.task_done()
            await asyncio.sleep(5)





# +++ 新增：解码器工作循环 +++
async def decoder_worker_loop(name: str):
    """
    从解码队列中获取原始区块数据并进行处理的 worker。
    """
    logger_decoder = logging.getLogger(f"DecoderWorker.{name}")
    logger_decoder.info("解码器 Worker 启动。")

    while True:
        try:
            if DECODING_QUEUE is None:
                logger_decoder.error("解码队列未初始化！")
                await asyncio.sleep(5)
                continue

            # 从队列中获取原始数据包
            raw_block_package = await DECODING_QUEUE.get()

            # 哨兵值，用于优雅关闭
            if raw_block_package is None:
                logger_decoder.info("收到哨兵值，解码器 Worker 退出。")
                DECODING_QUEUE.task_done() # 必须在退出前调用
                break

            block_number, block_data, receipts_list = raw_block_package
            logger_decoder.info(f"开始处理区块 {block_number} 的解码任务... (队列中剩余: {DECODING_QUEUE.qsize()})")
            
            
            #block_number, block_data, receipts_list
             
            # 调用新的解码处理函数
            # 注意：这里传递了全局变量，确保它们在 worker 中可用
            await decode_and_handle_block_data_old(
                block_number,
                block_data,
                receipts_list,
                WALLETS_CHECKSUM,
                event_definitions.EVENT_DEFINITIONS_REGISTRY,
                KNOWN_TOKENS_INFO_CACHE,
                TOKEN_INFO_CACHE_LOCK,
                event_definitions.ERC20_MINIMAL_ABI_FOR_INFO,
                 # +++ 新增：传递 LEARNING_QUEUE +++
                LEARNING_QUEUE
            )

            DECODING_QUEUE.task_done()
            logger_decoder.info(f"区块 {block_number} 的解码任务处理完毕。")

        except asyncio.CancelledError:
            logger_decoder.info("解码器 Worker 被取消。")
            break
        except Exception as e:
            logger_decoder.error(f"解码器 Worker 发生未知错误: {type(e).__name__} - {e}", exc_info=True)
            # 即使出错也要标记任务完成，防止队列阻塞
            if 'DECODING_QUEUE' in locals() and DECODING_QUEUE is not None and DECODING_QUEUE.getting():
                 DECODING_QUEUE.task_done()
            await asyncio.sleep(1)


# --- 新区块头处理核心循环 ---
async def new_heads_subscription_loop():
    logger.info("启动 newHeads 订阅循环...")
    active_new_heads_subscription_id: Optional[str] = None
    last_keepalive_sent_time = time.monotonic()
    keepalive_interval = 45
    last_block_number: Optional[int] = None
    last_received_time_unix: Optional[float] = None

    while True:
        w3a: Optional[AsyncWeb3] = None
        try:
            w3a = await web3_utils.get_global_async_web3()

            if not hasattr(w3a, 'socket') or not hasattr(w3a.socket, 'process_subscriptions'):
                logger.error("AsyncWeb3 实例缺少 'socket' 或 'socket.process_subscriptions'。")
                await asyncio.sleep(15)
                continue

            logger.info("尝试订阅 'newHeads'...")
            active_new_heads_subscription_id = await w3a.eth.subscribe("newHeads")

            if not isinstance(active_new_heads_subscription_id, str):
                logger.error(f"订阅 'newHeads' 未返回有效订阅ID: {active_new_heads_subscription_id}")
                active_new_heads_subscription_id = None
                await asyncio.sleep(15)
                continue
            
            logger.info(f"成功订阅 'newHeads'！订阅ID: {active_new_heads_subscription_id}。")
            logger.info("通过 w3a.socket.process_subscriptions() 监听消息流...")
            message_stream = w3a.socket.process_subscriptions()

            while True:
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
                        except StopAsyncIteration:
                            logger.info("newHeads 消息流在等待下一条消息时已耗尽 (StopAsyncIteration)。")
                            active_new_heads_subscription_id = None
                            break
                        except Exception as e_anext:
                            logger.error(f"从 message_stream.__anext__() 获取消息时出错: {type(e_anext)} - {e_anext}", exc_info=True)
                            active_new_heads_subscription_id = None
                            break
                        
                        if isinstance(subscription_event_payload, dict):
                            msg_subscription_id = subscription_event_payload.get("subscription")
                            if msg_subscription_id == active_new_heads_subscription_id:
                                event_data = subscription_event_payload.get("result")
                                block_hash_obj, block_number_val = None, None
                                if hasattr(event_data, 'get'):
                                    block_hash_obj, block_number_val = event_data.get("hash"), event_data.get("number")
                                
                                if block_hash_obj is not None and block_number_val is not None:
                                    received_time_unix_for_log = time.time()
                                    received_time_readable = time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(received_time_unix_for_log))
                                    block_hash_hex = block_hash_obj.hex() if isinstance(block_hash_obj, HexBytes) else str(block_hash_obj)
                                    block_number_str = str(block_number_val)
                                    block_num = int(block_number_str, 16) if block_number_str.startswith('0x') else int(block_number_str)
                                    
                                    block_time, block_delta = None, None
                                    if last_block_number is not None and last_received_time_unix is not None:
                                        block_time = received_time_unix_for_log - last_received_time_unix
                                        block_delta = block_num - last_block_number
                                    
                                    last_block_number, last_received_time_unix = block_num, received_time_unix_for_log
                                    
                                    log_message = (f"收到新区块头 (ID: {active_new_heads_subscription_id[:10]}...): "
                                                 f"区块={block_num}, 哈希={block_hash_hex}")
                                    
                                    if block_time is not None:
                                        log_message += f", 间隔={block_time:.3f}s (高度差={block_delta})"
                                    
                                    logger.info(log_message)
                                    
                                    # --- 修改：调用轻量级的获取器 (Fetcher)，而不是重量级的处理器 ---
                                    asyncio.create_task(
                                        fetch_raw_block_data_old(
                                            HexBytes(block_hash_hex),
                                            block_num,
                                            w3a,
                                            DECODING_QUEUE  # <-- 传递解码队列
                                        ),
                                        name=f"Fetcher-Block-{block_num}"
                                    )
                                    
                                else:
                                    logger.debug(f"newHeads 订阅 {active_new_heads_subscription_id} 的 result 缺少 hash/number: {event_data}")
                    
                    if keepalive_task in done and (time.monotonic() - last_keepalive_sent_time >= keepalive_interval):
                        try:
                            logger.debug("发送应用层 keepalive (eth_chainId)...")
                            await asyncio.wait_for(w3a.eth.chain_id, timeout=10)
                            logger.debug("应用层 keepalive 成功。")
                            last_keepalive_sent_time = time.monotonic()
                        except asyncio.TimeoutError:
                            logger.warning("应用层 keepalive (eth_chainId) 超时。")
                            active_new_heads_subscription_id = None; break
                        except Exception as e_keepalive:
                            logger.warning(f"应用层 keepalive 失败: {type(e_keepalive)} - {e_keepalive}", exc_info=True)
                            active_new_heads_subscription_id = None; break
                    
                    if active_new_heads_subscription_id is None:
                        break

                except StopAsyncIteration:
                    logger.info("newHeads 消息流已耗尽 (StopAsyncIteration)。可能连接已关闭。")
                    active_new_heads_subscription_id = None
                    break
                except asyncio.CancelledError:
                    logger.info("newHeads 内部消息/keepalive循环被取消。")
                    raise
                except Exception as e_iterate:
                    logger.error(f"处理 newHeads 消息流时出错: {type(e_iterate)} - {e_iterate}", exc_info=True)
                    active_new_heads_subscription_id = None
                    break

            logger.info(f"内部消息监听/keepalive循环结束 (订阅ID: {'失效' if not active_new_heads_subscription_id else active_new_heads_subscription_id[:10]}).")

        except (ProviderConnectionError, ConnectionError) as e_conn:
            logger.error(f"newHeads 订阅循环中发生连接错误: {e_conn}. 10秒后重试...")
            await asyncio.sleep(10)
        except AttributeError as ae:
             logger.error(f"newHeads 订阅循环中发生 AttributeError: {ae}. 30秒后重试...", exc_info=True)
             await asyncio.sleep(30)
        except asyncio.CancelledError:
            logger.info("newHeads 订阅任务被主程序取消。")
            break
        except Exception as e_outer_sub:
            logger.error(f"newHeads 订阅外部循环发生未知错误: {type(e_outer_sub)} - {e_outer_sub}", exc_info=True)
            await asyncio.sleep(15)
        finally:
            if active_new_heads_subscription_id and w3a and hasattr(w3a.eth, 'unsubscribe'):
                try:
                    logger.info(f"外层循环 finally: 尝试取消订阅 {active_new_heads_subscription_id}...")
                    await asyncio.wait_for(w3a.eth.unsubscribe(active_new_heads_subscription_id), timeout=5.0)
                    logger.info(f"外层循环 finally: 订阅 {active_new_heads_subscription_id} 已成功取消。")
                except (asyncio.TimeoutError, Exception) as e_unsub_finally:
                    logger.error(f"外层循环 finally: 取消订阅 {active_new_heads_subscription_id} 失败: {e_unsub_finally}")
            active_new_heads_subscription_id = None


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

# --- 性能统计日志函数 ---
# in blockchain_monitor/main_monitor.py

async def periodic_rpc_and_queue_stats_logger(interval_seconds: int = 60):
    logger_stats = logging.getLogger("SystemStats")
    await asyncio.sleep(interval_seconds) 
    while True:
        try:
            # --- 获取 RPC Dispatcher 队列状态 ---
            rpc_q_size_str = "N/A" 
            max_rpc_q_size_str = "N/A"
            if rpc_dispatcher.RPC_REQUEST_QUEUE is not None and hasattr(rpc_dispatcher, 'actual_queue_max_size'):
                q_size = rpc_dispatcher.RPC_REQUEST_QUEUE.qsize()
                rpc_q_size_str = str(q_size)
                max_rpc_q_size_str = str(rpc_dispatcher.actual_queue_max_size) if rpc_dispatcher.actual_queue_max_size else 'Inf'
            
            # --- 获取解码队列状态 ---
            dec_q_size_str = "N/A"
            max_dec_q_size_str = "N/A"
            if DECODING_QUEUE is not None:
                dec_q_size_str = str(DECODING_QUEUE.qsize())
                max_dec_q_size_str = str(DECODING_QUEUE.maxsize)

            # +++ 新增：获取学习队列的状态 +++
            learn_q_size_str = "N/A"
            max_learn_q_size_str = "N/A"
            if LEARNING_QUEUE is not None:
                learn_q_size_str = str(LEARNING_QUEUE.qsize())
                max_learn_q_size_str = str(LEARNING_QUEUE.maxsize)
            # +++ 修改结束 +++

            # --- 打印队列统计信息 ---
            logger_stats.info(f"--- 系统性能 (最近 {interval_seconds}s) ---")
            logger_stats.info(f"  RPC 请求队列:     {rpc_q_size_str.rjust(7)} / {max_rpc_q_size_str}")
            logger_stats.info(f"  待解码区块队列:   {dec_q_size_str.rjust(7)} / {max_dec_q_size_str}")
            # +++ 新增：打印学习队列信息 +++
            logger_stats.info(f"  待学习代币队列:   {learn_q_size_str.rjust(7)} / {max_learn_q_size_str}")

            # --- 获取并处理 RPC 任务统计 ---
            stats: Dict[str, int] = {} 
            if rpc_dispatcher.RPC_WORKERS_LIST: 
                stats = await rpc_dispatcher.get_rpc_stats_and_reset()
            
            if stats: 
                newly_attempted_tasks = sum(count for key, count in stats.items() if key.endswith("_attempt_1") or key.endswith("_exec_attempt_1"))
                successful_tasks = sum(count for key, count in stats.items() if "_success" in key)
                
                error_tasks_by_type = defaultdict(int)
                total_error_attempts = 0
                for key, count in stats.items():
                    if "_error_" in key:
                        total_error_attempts += count
                        try:
                            error_type_key = key.split("_error_", 1)[1].split("_attempt",1)[0].rsplit("_exec_attempt", 1)[0].rsplit("_success", 1)[0]
                            error_tasks_by_type[error_type_key] += count
                        except IndexError:
                            error_tasks_by_type["unknown_format_error"] += count

                if interval_seconds > 0:
                    current_rps = newly_attempted_tasks / interval_seconds
                    logger_stats.info(f"  RPC 新任务速率:    ~{current_rps:.2f}/s ({newly_attempted_tasks} 个)")
                    logger_stats.info(f"  RPC 任务成功数:    {successful_tasks}")
                    if total_error_attempts > 0:
                        logger_stats.info(f"  RPC 任务错误数:    {total_error_attempts}")
                        for err_type, count in sorted(error_tasks_by_type.items()):
                             logger_stats.info(f"    - '{err_type}': {count} 次")
                else: 
                    logger_stats.info(f"  RPC 新任务数:      {newly_attempted_tasks}")
                    logger_stats.info(f"  RPC 任务成功数:    {successful_tasks}")

                attempt_stats = {k:v for k,v in stats.items() if "_attempt_" in k}
                if attempt_stats:
                    logger_stats.info(f"  最频繁RPC任务(Top 5):")
                    sorted_attempts = sorted(attempt_stats.items(), key=lambda item: item[1], reverse=True)
                    for i, (task_desc_full, count) in enumerate(sorted_attempts[:5]):
                        task_desc_short = task_desc_full.rsplit("_attempt_", 1)[0].rsplit("_exec_attempt_", 1)[0]
                        logger_stats.info(f"    - '{task_desc_short}': {count} 次")
            else:
                logger_stats.info("  在此间隔内未收集到RPC任务统计信息。")
            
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

# --- 主程序入口 ---
async def main_async_entrypoint():
    # --- +++ 修改点：声明所有全局变量 +++ ---
    global WALLETS_CHECKSUM, KNOWN_TOKENS_INFO_CACHE, TOKEN_INFO_CACHE_LOCK
    global DECODING_QUEUE, DECODER_WORKERS, LEARNING_QUEUE, LEARNER_WORKERS
    
    logger.info("程序启动，正在加载配置...")
    
    try:
        # 1. 初始化核心服务
        await web3_utils.connect_node_async(config.QUIKNODE_WSS_URL)
        await redis_manager.connect_redis()
        await rpc_dispatcher.initialize_rpc_dispatcher(
            num_workers=getattr(config, 'NUM_RPC_WORKERS_CONFIG', rpc_dispatcher.DEFAULT_NUM_RPC_WORKERS),
            queue_size=getattr(config, 'RPC_QUEUE_SIZE_CONFIG', rpc_dispatcher.DEFAULT_RPC_REQUEST_QUEUE_MAX_SIZE),
            target_rps=getattr(config, 'TARGET_RPS_CONFIG', rpc_dispatcher.DEFAULT_TARGET_TOTAL_RPS)
        )

        # --- +++ 修改点：初始化所有队列和 Workers +++ ---
        DECODING_QUEUE = asyncio.Queue(maxsize=100)
        LEARNING_QUEUE = asyncio.Queue(maxsize=10000) # 学习队列可以大一些，因为它不是实时关键路径
        
        DECODER_WORKERS.clear()
        for i in range(NUM_DECODER_WORKERS):
            task = asyncio.create_task(decoder_worker_loop(f"Decoder-{i+1}"), name=f"Decoder-{i+1}")
            DECODER_WORKERS.append(task)
        logger.info(f"已启动 {NUM_DECODER_WORKERS} 个解码器 Worker。")
        
        LEARNER_WORKERS.clear()
        for i in range(NUM_LEARNER_WORKERS):
            task = asyncio.create_task(learner_worker_loop(f"Learner-{i+1}"), name=f"Learner-{i+1}")
            LEARNER_WORKERS.append(task)
        logger.info(f"已启动 {NUM_LEARNER_WORKERS} 个学习者 Worker。")
        # --- +++ 修改结束 +++ ---

        # 2. 加载和准备业务配置
        w3a_for_initial_setup = await web3_utils.get_global_async_web3()
        WALLETS_CHECKSUM.clear()
        for addr in config.WALLETS_TO_MONITOR_RAW:
            try:
                WALLETS_CHECKSUM.append(w3a_for_initial_setup.to_checksum_address(addr))
            except ValueError:
                logger.warning(f"提供的钱包地址 '{addr}' 无效，将从监控列表中移除。")
        
        if not WALLETS_CHECKSUM:
            logger.error("监控钱包列表为空或所有提供的地址均无效。程序退出。")
            # 退出前也需要清理已启动的任务
            if rpc_dispatcher.RPC_WORKERS_LIST: await rpc_dispatcher.shutdown_rpc_dispatcher()
            if hasattr(redis_manager, 'close_redis_connection'): await redis_manager.close_redis_connection()
            if web3_utils.web3_async_instance: await web3_utils.disconnect_node_async()
            return
        
        KNOWN_TOKENS_INFO_CACHE = {}
        TOKEN_INFO_CACHE_LOCK = asyncio.Semaphore(1)
        logger.info(f"将监控以下钱包地址: {WALLETS_CHECKSUM}")

    except Exception as e_init:
        logger.critical(f"初始化过程中发生严重错误: {type(e_init).__name__} - {e_init}", exc_info=True)
        # 尝试清理已部分初始化的服务
        if rpc_dispatcher.RPC_WORKERS_LIST: await rpc_dispatcher.shutdown_rpc_dispatcher()
        if hasattr(redis_manager, 'close_redis_connection'): await redis_manager.close_redis_connection()
        if web3_utils.web3_async_instance: await web3_utils.disconnect_node_async()
        return

    logger.info(f"开始全面监控 {len(WALLETS_CHECKSUM)} 个钱包。")

    # --- +++ 修改点：将所有后台任务加入监控列表 +++ ---
    all_tasks = [
        asyncio.create_task(new_heads_subscription_loop(), name="NewHeadsLoop"),
        asyncio.create_task(periodic_rpc_and_queue_stats_logger(60), name="SystemStatsLogger"),
        *DECODER_WORKERS,
        *LEARNER_WORKERS
    ]
    # --- +++ 修改结束 +++ ---

    logger.info(f"\n所有监控任务已启动。共 {len(all_tasks)} 个主任务。按 Ctrl+C 退出。")
    
    try:
        await asyncio.gather(*all_tasks, return_exceptions=True)
    except (KeyboardInterrupt, asyncio.CancelledError):
        logger.info("主程序被中断或取消。")
    finally:
        logger.info("程序准备退出，正在执行清理操作...")

        # --- +++ 修改点：优雅地关闭所有后台 Workers +++ ---
        all_background_workers = DECODER_WORKERS + LEARNER_WORKERS
        
        # 1. 向所有 worker 发送哨兵值
        if LEARNING_QUEUE is not None and LEARNER_WORKERS:
            logger.info(f"正在向 {len(LEARNER_WORKERS)} 个学习者 Worker 发送哨兵值...")
            for _ in LEARNER_WORKERS:
                await LEARNING_QUEUE.put(None)

        if DECODING_QUEUE is not None and DECODER_WORKERS:
            logger.info(f"正在向 {len(DECODER_WORKERS)} 个解码器 Worker 发送哨兵值...")
            for _ in DECODER_WORKERS:
                await DECODING_QUEUE.put(None)
        
        # 2. 等待所有后台 worker 完成它们的当前任务并退出
        if all_background_workers:
            logger.info("等待所有 Decoder 和 Learner workers 正常退出...")
            # 使用 gather 等待所有 worker 任务结束
            worker_results = await asyncio.gather(*all_background_workers, return_exceptions=True)
            for task, result in zip(all_background_workers, worker_results):
                if isinstance(result, Exception) and not isinstance(result, asyncio.CancelledError):
                    logger.warning(f"Worker '{task.get_name()}' 退出时带有异常: {result}")
            logger.info("所有 Decoder 和 Learner workers 已停止。")

        # 3. 取消剩余的主循环任务（通常是 new_heads_loop 和 stats_logger）
        other_tasks = [t for t in all_tasks if t not in all_background_workers]
        active_tasks_to_cancel = [t for t in other_tasks if not t.done()]
        if active_tasks_to_cancel:
            logger.info(f"正在取消 {len(active_tasks_to_cancel)} 个剩余的活动任务...")
            for task in active_tasks_to_cancel:
                task.cancel()
            await asyncio.gather(*active_tasks_to_cancel, return_exceptions=True)
            logger.info("剩余的活动任务已处理取消。")
        
        # 4. 关闭底层服务连接
        await rpc_dispatcher.shutdown_rpc_dispatcher()
        await web3_utils.disconnect_node_async()
        await redis_manager.close_redis_connection()
        logger.info("程序异步清理完成。")
        # --- +++ 修改结束 +++ ---
'''
async def main_async_entrypoint():
    global WALLETS_CHECKSUM, KNOWN_TOKENS_INFO_CACHE, TOKEN_INFO_CACHE_LOCK
    # +++ 修改：声明全局变量 +++
    global DECODING_QUEUE, DECODER_WORKERS
    
    logger.info("程序启动，正在加载配置...")
    
    try:
        await web3_utils.connect_node_async(config.QUIKNODE_WSS_URL)
        if hasattr(redis_manager, 'connect_redis'):
            await redis_manager.connect_redis()
        
        await rpc_dispatcher.initialize_rpc_dispatcher(
            num_workers=getattr(config, 'NUM_RPC_WORKERS_CONFIG', rpc_dispatcher.DEFAULT_NUM_RPC_WORKERS),
            queue_size=getattr(config, 'RPC_QUEUE_SIZE_CONFIG', rpc_dispatcher.DEFAULT_RPC_REQUEST_QUEUE_MAX_SIZE),
            target_rps=getattr(config, 'TARGET_RPS_CONFIG', rpc_dispatcher.DEFAULT_TARGET_TOTAL_RPS)
        )

        # +++ 新增：初始化解码队列和启动解码器 Workers +++
        DECODING_QUEUE = asyncio.Queue(maxsize=100) # 最多缓存100个待解码区块
        DECODER_WORKERS.clear()
        for i in range(NUM_DECODER_WORKERS):
            worker_name = f"Decoder-{i+1}"
            task = asyncio.create_task(decoder_worker_loop(worker_name), name=worker_name)
            DECODER_WORKERS.append(task)
        logger.info(f"已启动 {NUM_DECODER_WORKERS} 个解码器 Worker。")

        w3a_for_initial_setup = await web3_utils.get_global_async_web3()
        WALLETS_CHECKSUM.clear()
        for addr in config.WALLETS_TO_MONITOR_RAW:
            try:
                WALLETS_CHECKSUM.append(w3a_for_initial_setup.to_checksum_address(addr))
            except ValueError:
                logger.warning(f"提供的钱包地址 '{addr}' 无效，将从监控列表中移除。")
        
        if not WALLETS_CHECKSUM:
            logger.error("监控钱包列表为空或所有提供的地址均无效。程序退出。")
            if rpc_dispatcher.RPC_WORKERS_LIST: await rpc_dispatcher.shutdown_rpc_dispatcher()
            if hasattr(redis_manager, 'close_redis_connection'): await redis_manager.close_redis_connection()
            if web3_utils.web3_async_instance: await web3_utils.disconnect_node_async()
            return
        
        KNOWN_TOKENS_INFO_CACHE = {}
        TOKEN_INFO_CACHE_LOCK = asyncio.Semaphore(1)
        logger.info(f"将监控以下钱包地址: {WALLETS_CHECKSUM}")

    except Exception as e_init:
        logger.critical(f"初始化过程中发生严重错误: {type(e_init).__name__} - {e_init}", exc_info=True)
        # 尝试清理
        if rpc_dispatcher.RPC_WORKERS_LIST: await rpc_dispatcher.shutdown_rpc_dispatcher()
        if hasattr(redis_manager, 'close_redis_connection'): await redis_manager.close_redis_connection()
        if web3_utils.web3_async_instance: await web3_utils.disconnect_node_async()
        return

    logger.info(f"开始全面监控 {len(WALLETS_CHECKSUM)} 个钱包。")

    # --- 修改：将解码器 workers 添加到主任务列表 ---
    all_tasks = [
        asyncio.create_task(new_heads_subscription_loop(), name="NewHeadsLoop"),
        asyncio.create_task(periodic_rpc_and_queue_stats_logger(60), name="SystemStatsLogger"),
        *DECODER_WORKERS  # <-- 将解码器任务解包加入
    ]

    logger.info(f"\n所有监控任务已启动。共 {len(all_tasks)} 个主任务。按 Ctrl+C 退出。")
    
    try:
        results = await asyncio.gather(*all_tasks, return_exceptions=True)
        for i, result in enumerate(results):
            task_name = all_tasks[i].get_name() if hasattr(all_tasks[i], 'get_name') else f"Task-{i}"
            if isinstance(result, Exception) and not isinstance(result, asyncio.CancelledError):
                logger.error(f"任务 '{task_name}' 因异常而结束: {type(result)} - {result}", exc_info=result)
    except (KeyboardInterrupt, asyncio.CancelledError):
        logger.info("主程序被中断或取消。")
    finally:
        logger.info("程序准备退出，正在执行清理操作...")

        # +++ 新增：优雅关闭解码器 Workers +++
        if DECODING_QUEUE is not None and DECODER_WORKERS:
            logger.info(f"正在向 {len(DECODER_WORKERS)} 个解码器 Worker 发送哨兵值...")
            for _ in DECODER_WORKERS:
                await DECODING_QUEUE.put(None)
            try:
                logger.info("等待解码队列清空...")
                # 等待所有解码器取走哨兵值并调用 task_done
                await asyncio.wait_for(DECODING_QUEUE.join(), timeout=15.0)
                logger.info("解码队列已清空。")
            except asyncio.TimeoutError:
                logger.warning("等待解码队列清空超时。")

        # 取消所有剩余的活动任务（包括主循环、统计器、可能卡住的解码器等）
        active_tasks_to_cancel = [t for t in all_tasks if not t.done()]
        if active_tasks_to_cancel:
            logger.info(f"正在取消 {len(active_tasks_to_cancel)} 个剩余的活动任务...")
            for task in active_tasks_to_cancel:
                task.cancel()
            await asyncio.gather(*active_tasks_to_cancel, return_exceptions=True)
            logger.info("剩余的活动任务已处理取消。")
        
        await rpc_dispatcher.shutdown_rpc_dispatcher()
        await web3_utils.disconnect_node_async()
        if hasattr(redis_manager, 'close_redis_connection'):
            await redis_manager.close_redis_connection()
        logger.info("程序异步清理完成。")
'''
         
   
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