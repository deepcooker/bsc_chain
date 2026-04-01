import asyncio
import logging
import time
from hexbytes import HexBytes
from typing import Optional, Set, List, Dict, Any
from web3 import AsyncWeb3
from web3.exceptions import ProviderConnectionError

from .. import config, web3_utils, event_definitions
from ..persistence import redis_manager
import collections.abc
from bloom_filter2 import BloomFilter
import json
import orjson

# 确保在文件顶部添加这些导入
from web3.datastructures import AttributeDict





async def _fetch_and_dispatch_last(block_num: int, block_hash: HexBytes, w3a: AsyncWeb3):
    """
    获取数据，进行深度序列化，并推送到Redis Stream
    """
    logger = logging.getLogger("Fetcher")
    try:
        block_data = await w3a.eth.get_block(block_hash, full_transactions=True)
        if not block_data:
            logger.warning(f"获取区块 {block_num} 失败 (getBlock返回None)。")
            return

        # 获取日志
        event_signatures = list(event_definitions.EVENT_DEFINITIONS_REGISTRY.keys())
        filtered_logs = await w3a.eth.get_logs({"blockHash": block_hash, "topics": [event_signatures]})

        # --- +++ 核心修改：使用健壮的递归函数进行深度转换 +++ ---
        def deep_serializable(obj: Any) -> Any:
            """
            递归地将包含web3.py特殊类型的对象转换为纯Python类型。
            """
            if isinstance(obj, HexBytes):
                #print(111111111111111111111111111111111111)
                return obj.hex()
            elif isinstance(obj, collections.abc.Mapping): # 处理所有类字典类型，包括AttributeDict
                #print(222222222222222222222222222)
                return {k: deep_serializable(v) for k, v in obj.items()}
            elif isinstance(obj, list) or isinstance(obj, tuple):
                #print(3333333333333333333333333333333)
                return [deep_serializable(item) for item in obj]
            # 对于其他基本类型（int, str, bool, None）等，直接返回
            return obj
        
        try:
            logger.debug(f"Block {block_num}: 开始深度序列化...")
            package = {
                "block_number": block_num,
                # 使用 deep_serializable 转换整个 block_data 和 logs
                "block_data": deep_serializable(block_data),
                "filtered_logs": deep_serializable(filtered_logs),
            }
            #logger.debug(f"Block {block_num}: 序列化完成，准备写入Redis。")

            await redis_manager.stream_add(config.REDIS_STREAM_RAW_BLOCKS, package)
            
            logger.info(f"区块 {block_num} ({len(package['block_data']['transactions'])} txns) 的数据已成功推送到Stream。")

        except Exception as e_serialize:
            logger.critical(f"序列化或推送区块 {block_num} 时发生致命错误: {e_serialize}", exc_info=True)

    except Exception as e:
        logger.error(f"处理区块 {block_num} 时发生未知错误: {e}", exc_info=True)

async def _fetch_and_dispatch(block_num: int, block_hash: HexBytes, w3a: AsyncWeb3):
    """获取区块数据并发送到Redis Stream（修正版）"""
    logger = logging.getLogger("Fetcher")
    fetcher_start_time = time.monotonic()
    
    try:
        # 获取区块和日志数据
        block_task = w3a.eth.get_block(block_hash, full_transactions=True)
        logs_task = w3a.eth.get_logs({"blockHash": block_hash})
        results = await asyncio.gather(block_task, logs_task, return_exceptions=True)
        block_data, filtered_logs = results[0], results[1]

        # 错误处理
        if isinstance(block_data, Exception) or not block_data:
            logger.error(f"获取区块 {block_num} 数据失败: {block_data}")
            return
            
        if isinstance(filtered_logs, Exception):
            logger.error(f"获取区块 {block_num} 日志失败: {filtered_logs}，将仅处理原生交易。")
            filtered_logs = []
        
            # 自定义序列化函数，处理特殊类型和大整数
        def serialize_eth_data(obj):
            if isinstance(obj, HexBytes):
                return {"__type__": "HexBytes", "value": obj.hex()}
            if isinstance(obj, AttributeDict):
                return {"__type__": "AttributeDict", "value": dict(obj)}
            # 新增：显式处理整数
            if isinstance(obj, int):
                return str(obj)
            raise TypeError(f"无法序列化类型: {type(obj)}")

        # 序列化区块数据和日志
        block_data_serialized = json.loads(json.dumps(block_data, default=serialize_eth_data))
        logs_serialized = json.loads(json.dumps(filtered_logs, default=serialize_eth_data))

        # 确保数据结构正确
        package_content = {
            "data": {
                "blockNumber": str(block_num),
                "block_data": block_data_serialized,
                "filtered_logs": logs_serialized,
            }
        }
    
        # 调试：确认数据结构
        logger.debug(f"推送数据结构: {package_content.keys()}")
        
        # 发送到Redis
        await redis_manager.stream_add_json(config.REDIS_STREAM_RAW_BLOCKS, package_content)
        
        # 记录处理时间
        num_txns = len(block_data.get('transactions', []))
        fetcher_total_time = time.monotonic() - fetcher_start_time
        logger.info(f"区块 {block_num} ({num_txns} txns) 的数据已成功推送到Stream。耗时: {fetcher_total_time:.4f}s。")

    except Exception as e:
        logger.error(f"处理区块 {block_num} 时发生未知错误: {e}", exc_info=True)

async def run_fetcher_async3():
    """Fetcher 进程的异步主循环 - 修复w3a传递问题"""
    logger = logging.getLogger("Fetcher")
    await web3_utils.connect_node_async(config.QUIKNODE_WSS_URL)
    await redis_manager.connect_redis()
    logger.info("Fetcher 初始化完成，开始监听新区块头...")

    # 性能优化参数
    max_concurrent_blocks = getattr(config, 'MAX_CONCURRENT_BLOCKS', 100)
    buffer_timeout = getattr(config, 'BLOCK_BUFFER_TIMEOUT', 0.05)
    max_backoff = getattr(config, 'MAX_BACKOFF_TIME', 60)
    keepalive_interval = getattr(config, 'KEEPALIVE_INTERVAL', 45)
    block_buffer_threshold = getattr(config, 'BLOCK_BUFFER_THRESHOLD', 20)
    
    # 数据结构
    active_sub_id: Optional[str] = None
    last_block_number: Optional[int] = None
    last_received_time: Optional[float] = None
    last_keepalive_sent_time = time.monotonic()
    keepalive_backoff = 1
    block_buffer = []
    processed_hashes = BloomFilter(max_elements=1000000, error_rate=0.001)
    active_tasks: Set[asyncio.Task] = set()
    
    # 创建信号量
    block_semaphore = asyncio.Semaphore(max_concurrent_blocks)
    
    # 获取Web3实例
    w3a = await web3_utils.get_global_async_web3()
    
    # 启动缓冲区刷新任务（传递w3a）
    buffer_task = asyncio.create_task(
        flush_block_buffer(block_buffer, block_semaphore, buffer_timeout, w3a)
    )
    
    while True:  # 外层重连循环
        try:
            logger.info("尝试订阅 'newHeads'...")
            active_sub_id = await w3a.eth.subscribe("newHeads")
            if not isinstance(active_sub_id, str):
                logger.error(f"订阅 'newHeads' 未返回有效订阅ID: {active_sub_id}，15秒后重试...")
                await asyncio.sleep(15)
                continue
            
            logger.info(f"成功订阅 'newHeads'！订阅ID: {active_sub_id[:10]}...")
            message_stream = w3a.socket.process_subscriptions()

            while True:  # 内层消息循环
                try:
                    # 计算下一次心跳时间
                    next_keepalive = last_keepalive_sent_time + keepalive_interval
                    timeout = max(0, next_keepalive - time.monotonic())
                    
                    # 等待消息流
                    next_message = await asyncio.wait_for(message_stream.__anext__(), timeout=timeout)
                    
                    if next_message.get("subscription") == active_sub_id:
                        result = next_message.get("result", {})
                        block_hash_obj, block_num_val = result.get("hash"), result.get("number")
                        
                        if block_hash_obj and block_num_val:
                            current_received_time = time.time()
                            block_num_str = str(block_num_val)
                            block_num = int(block_num_str, 16) if block_num_str.startswith('0x') else int(block_num_str)
                            block_hash_hex = block_hash_obj.hex() if isinstance(block_hash_obj, HexBytes) else str(block_hash_obj)
                            
                            # 哈希缓存检查
                            if block_hash_hex in processed_hashes:
                                logger.debug(f"跳过已处理区块哈希: {block_hash_hex[:10]}...")
                                continue
                            processed_hashes.add(block_hash_hex)
                            
                            # 计算区块间隔
                            block_time, block_delta = None, None
                            if last_block_number and last_received_time:
                                block_time = current_received_time - last_received_time
                                block_delta = block_num - last_block_number
                                if block_delta <= 0:
                                    logger.debug(f"非递增区块: 新高度={block_num}, 旧高度={last_block_number}")
                                    block_time = None
                            
                            # 日志信息
                            log_parts = [
                                f"收到新区块头 (订阅ID: {active_sub_id[:10]}...)",
                                f"区块={block_num}",
                                f"哈希={block_hash_hex[:10]}...",
                                f"时间={time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(current_received_time))}"
                            ]
                            if block_time:
                                log_parts.append(f"间隔={block_time:.3f}s (高度差={block_delta})")
                            logger.info(" | ".join(log_parts))
                            
                            last_block_number, last_received_time = block_num, current_received_time
                            
                            # 添加到缓冲区
                            block_buffer.append((block_num, block_hash_obj, block_hash_hex))
                            
                            # 缓冲区阈值触发
                            if len(block_buffer) >= block_buffer_threshold:
                                await asyncio.sleep(0)  # 让出控制权
                
                except asyncio.TimeoutError:
                    # 心跳检查
                    try:
                        if not w3a.is_connected():
                            raise ConnectionError("Web3连接已断开")
                        chain_id = await asyncio.wait_for(w3a.eth.chain_id, timeout=5)
                        logger.debug(f"心跳成功，链ID: {chain_id}")
                        last_keepalive_sent_time = time.monotonic()
                        keepalive_backoff = 1
                    except (asyncio.TimeoutError, ConnectionError) as e:
                        logger.warning(f"心跳失败: {e}，准备重连...")
                        keepalive_backoff = min(keepalive_backoff * 2, max_backoff)
                        break
                    except Exception as e_keepalive:
                        logger.warning(f"心跳异常: {type(e_keepalive)} - {e_keepalive}")
                        keepalive_backoff = min(keepalive_backoff * 2, max_backoff)
                        break
                
                except StopAsyncIteration:
                    logger.info("消息流已耗尽，准备重连...")
                    break
                
                except asyncio.CancelledError:
                    logger.info("Fetcher 任务被取消")
                    raise
                
                except Exception as e:
                    logger.error(f"处理消息时出错: {type(e)} - {e}", exc_info=True)
                    break

            logger.info(f"消息监听循环结束，订阅ID: {active_sub_id[:10]}...")

        except (ProviderConnectionError, ConnectionError) as e_conn:
            logger.error(f"连接错误: {e_conn}. {keepalive_backoff}秒后重试...")
            await asyncio.sleep(keepalive_backoff)
        
        except AttributeError as ae:
            logger.error(f"属性错误: {ae}. 30秒后重试...", exc_info=True)
            await asyncio.sleep(30)
        
        except asyncio.CancelledError:
            logger.info("Fetcher 任务被主程序取消")
            break
        
        except Exception as e_outer:
            logger.error(f"未知错误: {type(e_outer)} - {e_outer}", exc_info=True)
            await asyncio.sleep(min(keepalive_backoff, 15))
        
        finally:
            # 取消缓冲区任务
            buffer_task.cancel()
            try: await buffer_task
            except asyncio.CancelledError: pass
            
            # 取消活跃任务
            for task in active_tasks:
                if not task.done():
                    task.cancel()
                    try: await task
                    except asyncio.CancelledError: pass
            active_tasks.clear()
            
            # 取消订阅
            if active_sub_id and w3a and hasattr(w3a.eth, 'unsubscribe'):
                try:
                    logger.info(f"取消订阅: {active_sub_id[:10]}...")
                    await asyncio.wait_for(w3a.eth.unsubscribe(active_sub_id), timeout=5)
                    logger.info("订阅已取消")
                except (asyncio.TimeoutError, Exception) as e_unsub:
                    logger.error(f"取消订阅失败: {e_unsub}")
            active_sub_id = None
            
            
async def run_fetcher_async():
    """Fetcher 进程的异步主循环 - 恢复原始的、经过验证的逻辑"""
    logger = logging.getLogger("Fetcher")
    await web3_utils.connect_node_async(config.QUIKNODE_WSS_URL)
    await redis_manager.connect_redis()
    logger.info("Fetcher 初始化完成，开始监听。")

    active_sub_id: Optional[str] = None
    last_block_number: Optional[int] = None
    last_received_time: Optional[float] = None
    
    while True: # 外层重连循环
        w3a: Optional[AsyncWeb3] = None
        try:
            w3a = await web3_utils.get_global_async_web3()
            
            logger.info("尝试订阅 'newHeads'...")
            active_sub_id = await w3a.eth.subscribe("newHeads")
            if not isinstance(active_sub_id, str):
                logger.error("订阅失败，15秒后重试..."); await asyncio.sleep(15); continue
            
            logger.info(f"成功订阅 'newHeads'！ID: {active_sub_id}")
            message_stream = w3a.socket.process_subscriptions()

            while True: # 内层消息循环
                try:
                    # 使用超时来模拟 keepalive
                    next_message = await asyncio.wait_for(message_stream.__anext__(), timeout=60.0)
                    
                    if next_message.get("subscription") == active_sub_id:
                        result = next_message.get("result", {})
                        block_hash_obj, block_num_val = result.get("hash"), result.get("number")
                        
                        if block_hash_obj and block_num_val:
                            current_received_time = time.time()
                            block_num = int(str(block_num_val), 16)
                            log_message = f"收到新区块头: {block_num}"

                            if last_block_number is not None and last_received_time is not None:
                                block_delta = block_num - last_block_number
                                time_delta = current_received_time - last_received_time
                                if block_delta > 0:
                                    log_message += f" (与上次间隔 {time_delta:.2f}s, 高度差 {block_delta})"
                            logger.info(log_message)
                            last_block_number, last_received_time = block_num, current_received_time

                            # --- 关键：立即使用收到的 block_hash 和 block_num ---
                            asyncio.create_task(_fetch_and_dispatch(block_num, block_hash_obj, w3a))
                
                except asyncio.TimeoutError:
                    logger.debug("等待新区块头超时，将通过重连来刷新连接。")
                    break # 跳出内层循环，触发外层重连
                except Exception as e:
                    logger.error(f"处理消息流时出错，准备重连: {e}", exc_info=True); break
        
        except Exception as e_outer:
            logger.critical(f"Fetcher 主循环发生严重错误，10秒后重试: {e_outer}", exc_info=True)
            await asyncio.sleep(10)
        finally:
            if active_sub_id and w3a and w3a.is_connected():
                try: await w3a.eth.unsubscribe(active_sub_id)
                except Exception: pass
            active_sub_id = None            

async def flush_block_buffer(block_buffer, semaphore, buffer_timeout, w3a):
    """批量处理区块缓冲区（正确接收w3a）"""
    while True:
        await asyncio.sleep(buffer_timeout)
        if block_buffer:
            current_buffer = block_buffer.copy()
            block_buffer.clear()
            
            async with semaphore:
                tasks = []
                for block_num, block_hash_obj, block_hash_hex in current_buffer:
                    task = asyncio.create_task(
                        _fetch_and_dispatch(block_num, block_hash_obj, w3a),  # 正确传递w3a
                        name=f"Fetcher-Block-{block_num}"
                    )
                    tasks.append(task)
                
                await asyncio.gather(*tasks, return_exceptions=True)

def fetcher_process_entrypoint():
    print("Fetcher process starting...")
    logging.getLogger().setLevel(getattr(config, 'LOG_LEVEL', 'INFO').upper())
    try:
        asyncio.run(run_fetcher_async())
    except KeyboardInterrupt:
        print("Fetcher process interrupted.")