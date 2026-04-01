# blockchain_monitor/processes/fetcher_process.py

import asyncio
import logging
import time
from hexbytes import HexBytes
from typing import Optional, List, Dict, Any

from web3 import AsyncWeb3
from web3.exceptions import ProviderConnectionError

from .. import config, web3_utils, event_definitions
from ..persistence import redis_manager
# in processes/fetcher_process.py

# --- 在文件顶部确保导入 ---
import collections.abc
import json
import orjson
from bitarray import bitarray
from bloom_filter2 import BloomFilter  # 需安装：pip install pybloom-live





# --- 重构后的 `fetch_raw_block_data` 函数 ---
async def _fetch_raw_block_data_old(
    block_hash: HexBytes,
    block_number: int,
    w3a_param: AsyncWeb3,
    decoding_queue: asyncio.Queue
):
    logger_fetcher = logging.getLogger("Fetcher")
    fetcher_start_time = time.monotonic()
    
    try:
        logger_fetcher.info(f"开始获取区块 {block_number} 的数据 (eth_getLogs)...")
        event_signatures = list(event_definitions.EVENT_DEFINITIONS_REGISTRY.keys())
        
        block_task = w3a_param.eth.get_block(block_number, full_transactions=True)
        logs_task = w3a_param.eth.get_logs({"fromBlock": block_number, "toBlock": block_number, "topics": [event_signatures]})
        
        results = await asyncio.gather(block_task, logs_task, return_exceptions=True)
        block_data, filtered_logs = results[0], results[1]

        if isinstance(block_data, Exception):
            logger_fetcher.error(f"获取区块 {block_number} 数据失败: {block_data}")
            return
        if not block_data:
            logger_fetcher.warning(f"未能获取区块 {block_number} 数据，跳过。")
            return
            
        if isinstance(filtered_logs, Exception):
            logger_fetcher.error(f"获取区块 {block_number} 日志失败 (eth_getLogs): {filtered_logs}，将仅处理原生交易。")
            filtered_logs = []
        
        num_txns = len(block_data.get('transactions', []))
        logger_fetcher.info(f"区块 {block_number} ({num_txns} txns) 收到 {len(filtered_logs)} 条匹配的日志。")

        package: Tuple[int, BlockData, List[LogReceipt]] = (block_number, block_data, filtered_logs)
        await decoding_queue.put(package)
        
        fetcher_total_time = time.monotonic() - fetcher_start_time
        logger_fetcher.info(f"区块 {block_number} 的数据已成功放入解码队列。获取耗时: {fetcher_total_time:.4f}s。")

    except asyncio.CancelledError:
        logger_fetcher.info(f"获取区块 {block_number} 的任务被取消。")
    except Exception as e:
        logger_fetcher.error(f"获取区块 {block_number} 原始数据时发生未知错误: {e}", exc_info=True)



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
            logger.debug(f"Block {block_num}: 序列化完成，准备写入Redis。")

            await redis_manager.stream_add(config.REDIS_STREAM_RAW_BLOCKS, package)
            
            logger.info(f"区块 {block_num} ({len(package['block_data']['transactions'])} txns) 的数据已成功推送到Stream。")

        except Exception as e_serialize:
            logger.critical(f"序列化或推送区块 {block_num} 时发生致命错误: {e_serialize}", exc_info=True)

    except Exception as e:
        logger.error(f"处理区块 {block_num} 时发生未知错误: {e}", exc_info=True)
        
async def _fetch_and_dispatch(block_num: int, block_hash: HexBytes, w3a: AsyncWeb3):
    """
    忠实复现您原始的、经过验证的 fetch_raw_block_data 逻辑
    """
    logger = logging.getLogger("Fetcher")
    fetcher_start_time = time.monotonic()
    
    try:
        
        # --- +++ 这是您原始代码的逻辑 +++ ---
        logger.info(f"开始获取区块 {block_num} 的数据...")
        
        # 使用 block_hash 进行查询，这是最可靠的方式
        block_task = w3a.eth.get_block(block_hash, full_transactions=True)
        # 同样使用 block_hash 查询日志
        logs_task = w3a.eth.get_logs({"blockHash": block_hash})
        
        results = await asyncio.gather(block_task, logs_task, return_exceptions=True)
        block_data, filtered_logs = results[0], results[1]

        if isinstance(block_data, Exception) or not block_data:
            logger.error(f"获取区块 {block_num} 数据失败: {block_data}")
            return
            
        if isinstance(filtered_logs, Exception):
            logger.error(f"获取区块 {block_num} 日志失败: {filtered_logs}，将仅处理原生交易。")
            filtered_logs = []
        

        # --- +++ 核心修改：将所有数据打包进一个 'data' 字段 +++ ---
        package_content = {
            "block_number": block_num,
            "block_data": json.loads(w3a.to_json(block_data)),
            "filtered_logs": json.loads(w3a.to_json(filtered_logs)),
        }
        
        # 将整个包序列化后，作为 'data' 字段的值
        final_package_to_send = {
            "data": orjson.dumps(package_content)
        }
        
        await redis_manager.stream_add_raw(config.REDIS_STREAM_RAW_BLOCKS, final_package_to_send)
        
        #await redis_manager.stream_add_json(config.REDIS_STREAM_RAW_BLOCKS, package)
        
        num_txns = len(block_data.get('transactions', []))
        fetcher_total_time = time.monotonic() - fetcher_start_time
        logger.info(f"区块 {block_num} ({num_txns} txns) 的数据已成功推送到Stream。耗时: {fetcher_total_time:.4f}s。")

    except Exception as e:
        logger.error(f"处理区块 {block_num} 时发生未知错误: {e}", exc_info=True)
        



async def run_fetcher_async():
    """Fetcher 进程的异步主循环 - 稳定性与性能优化版本"""
    logger = logging.getLogger("Fetcher")
    await web3_utils.connect_node_async(config.QUIKNODE_WSS_URL)
    await redis_manager.connect_redis()
    logger.info("Fetcher 初始化完成，开始监听新区块头...")

    # 性能优化参数（添加默认值）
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
    keepalive_backoff = 1  # 初始退避因子
    block_buffer = []  # 区块缓冲区
    processed_hashes = BloomFilter(max_elements=1000000, error_rate=0.001)
    active_tasks: Set[asyncio.Task] = set()
    
    # 创建信号量
    block_semaphore = asyncio.Semaphore(max_concurrent_blocks)
    
    # 启动缓冲区刷新任务
    buffer_task = asyncio.create_task(flush_block_buffer(block_buffer, block_semaphore, buffer_timeout))
    
    while True:  # 外层重连循环
        w3a: Optional[AsyncWeb3] = None
        try:
            w3a = await web3_utils.get_global_async_web3()
            
            # 检查Web3实例完整性
            if not hasattr(w3a, 'socket') or not hasattr(w3a.socket, 'process_subscriptions'):
                logger.error("AsyncWeb3 实例缺少 'socket' 或 'socket.process_subscriptions'，15秒后重试...")
                await asyncio.sleep(15)
                continue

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
                    
                    # 直接等待消息流，带超时
                    next_message = await asyncio.wait_for(message_stream.__anext__(), timeout=timeout)
                    
                    # 处理消息
                    if next_message.get("subscription") == active_sub_id:
                        result = next_message.get("result", {})
                        block_hash_obj, block_num_val = result.get("hash"), result.get("number")
                        
                        if block_hash_obj and block_num_val:
                            current_received_time = time.time()
                            
                            # 区块高度处理
                            block_num_str = str(block_num_val)
                            block_num = int(block_num_str, 16) if block_num_str.startswith('0x') else int(block_num_str)
                            
                            # 区块哈希处理
                            block_hash_hex = await asyncio.get_running_loop().run_in_executor(
                                None,
                                lambda: block_hash_obj.hex() if isinstance(block_hash_obj, HexBytes) else str(block_hash_obj)
                            )
                            
                            # 哈希缓存检查
                            if block_hash_hex in processed_hashes:
                                logger.debug(f"跳过已处理区块哈希: {block_hash_hex[:10]}...")
                                continue
                            processed_hashes.add(block_hash_hex)
                            
                            # 计算区块间隔和高度差
                            block_time, block_delta = None, None
                            if last_block_number is not None and last_received_time is not None:
                                block_time = current_received_time - last_received_time
                                block_delta = block_num - last_block_number
                                
                                if block_delta <= 0:
                                    logger.debug(f"检测到非递增区块高度: 新高度={block_num}, 旧高度={last_block_number}")
                                    block_time = None
                            
                            # 日志信息
                            log_parts = [
                                f"收到新区块头 (订阅ID: {active_sub_id[:10]}...)",
                                f"区块={block_num}",
                                f"哈希={block_hash_hex[:10]}...",
                                f"时间={time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(current_received_time))}"
                            ]
                            
                            if block_time is not None:
                                log_parts.append(f"间隔={block_time:.3f}s (高度差={block_delta})")
                            
                            logger.info(" | ".join(log_parts))
                            
                            last_block_number, last_received_time = block_num, current_received_time

                            # 添加到缓冲区
                            block_buffer.append((block_num, block_hash_obj, block_hash_hex))
                            
                            # 缓冲区阈值触发立即处理
                            if len(block_buffer) >= block_buffer_threshold:
                                await flush_block_buffer(block_buffer, block_semaphore, buffer_timeout)
                
                except asyncio.TimeoutError:
                    # 超时触发心跳检查
                    try:
                        if not w3a.is_connected():
                            raise ConnectionError("Web3连接已断开")
                            
                        chain_id = await asyncio.wait_for(w3a.eth.chain_id, timeout=5)
                        logger.debug(f"心跳检查成功，链ID: {chain_id}")
                        last_keepalive_sent_time = time.monotonic()
                        keepalive_backoff = 1  # 重置退避因子
                    except (asyncio.TimeoutError, ConnectionError) as e:
                        logger.warning(f"心跳检查失败: {e}，准备重连...")
                        keepalive_backoff = min(keepalive_backoff * 2, max_backoff)
                        break
                    except Exception as e_keepalive:
                        logger.warning(f"心跳检查异常: {type(e_keepalive)} - {e_keepalive}")
                        keepalive_backoff = min(keepalive_backoff * 2, max_backoff)
                        break
                
                except StopAsyncIteration:
                    logger.info("newHeads 消息流已耗尽，准备重连...")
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
            
            # 优雅取消订阅
            if active_sub_id and w3a and hasattr(w3a.eth, 'unsubscribe'):
                try:
                    logger.info(f"取消订阅: {active_sub_id[:10]}...")
                    await asyncio.wait_for(w3a.eth.unsubscribe(active_sub_id), timeout=5)
                    logger.info("订阅已取消")
                except (asyncio.TimeoutError, Exception) as e_unsub:
                    logger.error(f"取消订阅失败: {e_unsub}")
            active_sub_id = None

async def flush_block_buffer(block_buffer, semaphore, buffer_timeout):
    """批量处理区块缓冲区"""
    while True:
        await asyncio.sleep(buffer_timeout)
        if block_buffer:
            # 复制缓冲区并清空原缓冲区
            current_buffer = block_buffer.copy()
            block_buffer.clear()
            
            # 批量处理区块
            async with semaphore:
                tasks = []
                for block_num, block_hash_obj, block_hash_hex in current_buffer:
                    task = asyncio.create_task(
                        _fetch_and_dispatch(block_num, block_hash_obj, block_hash_hex),
                        name=f"Fetcher-Block-{block_num}"
                    )
                    tasks.append(task)
                
                # 并发执行批量任务
                await asyncio.gather(*tasks, return_exceptions=True)

def fetcher_process_entrypoint():
    print("Fetcher process starting...")
    logging.getLogger().setLevel(getattr(config, 'LOG_LEVEL', 'INFO').upper())
    try:
        asyncio.run(run_fetcher_async())
    except KeyboardInterrupt:
        print("Fetcher process interrupted.")