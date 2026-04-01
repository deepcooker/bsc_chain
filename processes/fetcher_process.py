# blockchain_monitor/processes/fetcher_process.py

import asyncio
import logging
import time
import signal
import orjson
from hexbytes import HexBytes

from .. import config
from .. import web3_utils
from ..persistence import redis_manager

# 为子进程设置独立的日志记录器
logger = logging.getLogger("FetcherProcess")

# 用于优雅关闭的全局信号
shutdown_signal = asyncio.Event()

def _handle_signal(signum, frame):
    """处理操作系统信号，以实现优雅关闭"""
    logger.info(f"收到信号 {signum}，准备关闭 Fetcher 进程...")
    shutdown_signal.set()

async def new_heads_subscription_loop():
    """
    核心循环，监听新区块头并将其推送到Redis Stream。
    集成了经过验证的应用层Keepalive逻辑。
    """
    logger.info("启动 newHeads 订阅循环...")
    
    while not shutdown_signal.is_set():
        w3a = None
        subscription_id = None
        last_keepalive_sent_time = time.monotonic()
        keepalive_interval = 45

        try:
            w3a = await web3_utils.get_global_async_web3()
            subscription_id = await w3a.eth.subscribe("newHeads")
            logger.info(f"成功订阅 'newHeads'，订阅ID: {subscription_id}")
            
            message_stream = w3a.socket.process_subscriptions()

            while not shutdown_signal.is_set():
                try:
                    next_message_task = asyncio.create_task(message_stream.__anext__())
                    
                    time_since_last_keepalive = time.monotonic() - last_keepalive_sent_time
                    remaining_keepalive_time = keepalive_interval - time_since_last_keepalive
                    
                    keepalive_task = asyncio.create_task(asyncio.sleep(max(0, remaining_keepalive_time)))

                    done, pending = await asyncio.wait(
                        [next_message_task, keepalive_task, shutdown_signal.wait()],
                        return_when=asyncio.FIRST_COMPLETED
                    )

                    for task in pending:
                        task.cancel()

                    if shutdown_signal.is_set():
                        break

                    if next_message_task in done:
                        event = await next_message_task
                        if event.get("subscription") == subscription_id:
                            result = event.get("result", {})
                            block_number_raw = result.get("number") # 使用新变量名以示区分
                            block_hash_obj = result.get("hash")

                            # 【关键修复】处理 block_number 可能为 int 或 str 的情况
                            if block_number_raw is not None and block_hash_obj is not None:
                                block_number = 0
                                if isinstance(block_number_raw, str):
                                    block_number = int(block_number_raw, 16)
                                elif isinstance(block_number_raw, int):
                                    block_number = block_number_raw
                                else:
                                    logger.warning(f"收到未知类型的区块号: {block_number_raw} (类型: {type(block_number_raw)})，跳过此区块。")
                                    continue # 跳到下一次循环

                                block_hash_hex = block_hash_obj.hex()
                                
                                logger.info(f"收到新区块头: Block={block_number}, Hash={block_hash_hex[:10]}...")

                                message_payload = {
                                    "block_number": block_number,
                                    "block_hash": block_hash_hex,
                                    "received_at": time.time()
                                }
                                stream_field_value_pair = {b'data': orjson.dumps(message_payload)}
                                await redis_manager.stream_add_raw(config.REDIS_STREAM_RAW_BLOCKS, stream_field_value_pair)
                                logger.debug(f"区块 {block_number} 已推送到Stream")

                    if keepalive_task in done:
                        logger.debug("发送应用层 keepalive (eth_chainId)...")
                        await asyncio.wait_for(w3a.eth.chain_id, timeout=10)
                        last_keepalive_sent_time = time.monotonic()
                        logger.debug("应用层 keepalive 成功。")

                except (StopAsyncIteration, asyncio.CancelledError):
                    logger.info("消息流结束或任务被取消，将重新订阅。")
                    break
                except asyncio.TimeoutError:
                    logger.warning("应用层 keepalive (eth_chainId) 超时，连接可能已死，将重新订阅。")
                    break
                except Exception as e_inner:
                    logger.error(f"处理消息/Keepalive时发生错误: {type(e_inner).__name__} - {e_inner}", exc_info=True)
                    break

        except asyncio.CancelledError:
            logger.info("newHeads 订阅循环被取消。")
            break
        except Exception as e_outer:
            logger.error(f"newHeads 订阅外层循环发生错误，15秒后重试: {type(e_outer).__name__} - {e_outer}", exc_info=True)
            if subscription_id and w3a:
                try:
                    await w3a.eth.unsubscribe(subscription_id)
                except Exception as e_unsub:
                    logger.error(f"尝试取消订阅 {subscription_id} 失败: {e_unsub}")
            await asyncio.sleep(15)
            
    logger.info("newHeads 订阅循环已停止。")


async def main_fetcher():
    """Fetcher进程的异步主函数"""
    try:
        await web3_utils.connect_node_async(config.QUIKNODE_WSS_URL)
        await redis_manager.connect_redis()
        await redis_manager.stream_create_group(
            config.REDIS_STREAM_RAW_BLOCKS,
            config.DECODER_CONSUMER_GROUP
        )

        main_task = asyncio.create_task(new_heads_subscription_loop())
        await shutdown_signal.wait()
        
        logger.info("开始优雅关闭 Fetcher 进程...")
        main_task.cancel()
        await asyncio.gather(main_task, return_exceptions=True)

    except Exception as e:
        logger.critical(f"Fetcher 进程主函数发生未捕获的异常: {e}", exc_info=True)
    finally:
        await web3_utils.disconnect_node_async()
        await redis_manager.close_redis_connection()
        logger.info("Fetcher 进程资源清理完毕，即将退出。")


def fetcher_process_entrypoint():
    """多进程入口函数"""
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)
    try:
        asyncio.run(main_fetcher())
    except KeyboardInterrupt:
        logger.info("Fetcher 进程通过 KeyboardInterrupt 退出。")