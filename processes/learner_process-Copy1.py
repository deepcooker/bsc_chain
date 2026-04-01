# blockchain_monitor/processes/learner_process.py

import asyncio
import logging
import signal
import orjson
import time

from .. import config
from .. import web3_utils
from ..persistence import redis_manager
from .. import rpc_dispatcher
from ..utils import helpers
from .. import event_definitions
from redis import exceptions as redis_exceptions

logger = logging.getLogger("LearnerProcess")

shutdown_signal = asyncio.Event()

def _handle_signal(signum, frame):
    logger.info(f"收到信号 {signum}，准备关闭 Learner 进程...")
    shutdown_signal.set()

async def process_learning_task(token_address: str):
    """
    处理单个代币学习任务。
    """
    logger.info(f"开始学习新代币: {token_address}")
    try:
        # Learner 进程内的缓存和锁，用于 get_token_info 函数签名兼容
        # 尽管 Learner 主要写缓存，但保持函数调用一致性
        temp_cache = {}
        temp_lock = asyncio.Semaphore(1)
        w3a = await web3_utils.get_global_async_web3()

        # 调用 helpers.get_token_info，并强制进行RPC调用
        # 假设 get_token_info 已被修改，不再需要 queue 参数
        token_info = await helpers.get_token_info(
            token_address_cs=token_address,
            w3a_for_construction=w3a,
            known_tokens_cache=temp_cache,
            cache_lock=temp_lock,
            erc20_abi_fragment=event_definitions.ERC20_MINIMAL_ABI_FOR_INFO,
            force_rpc=True  # 强制从链上获取
        )

        if token_info and "ERROR" not in token_info.get("symbol", "ERROR"):
            logger.info(f"学习成功: {token_address} -> {token_info.get('symbol')}")
        else:
            logger.warning(f"学习失败或未获取到有效信息: {token_address}")

    except Exception as e:
        logger.error(f"学习代币 {token_address} 时发生严重错误: {e}", exc_info=True)
        raise

async def learner_worker_loop(consumer_name: str):
    """
    Learner进程的主工作循环，从学习队列Stream中获取任务。
    """
    logger.info(f"学习者 '{consumer_name}' 启动，监听 stream '{config.REDIS_STREAM_LEARNING_QUEUE}'...")

    while not shutdown_signal.is_set():
        try:
            messages = await redis_manager.stream_read_group(
                stream_key=config.REDIS_STREAM_LEARNING_QUEUE,
                group_name=config.LEARNER_CONSUMER_GROUP,
                consumer_name=consumer_name,
                count=1,
                block_ms=5000
            )

            if not messages:
                continue

            for msg_id_bytes, msg_data_dict in messages:
                message_id = msg_id_bytes.decode()
                try:
                    # 假设消息体中 'token_address' 字段存的是地址
                    token_to_learn = msg_data_dict[b'token_address'].decode()
                    
                    await process_learning_task(token_to_learn)
                    
                    await redis_manager.stream_ack(
                        config.REDIS_STREAM_LEARNING_QUEUE,
                        config.LEARNER_CONSUMER_GROUP,
                        message_id
                    )
                    logger.debug(f"学习任务 for {token_to_learn} (ID: {message_id}) 已ACK。")
                    
                    # 在学习任务之间加入延时，避免给RPC节点造成太大压力
                    await asyncio.sleep(1)

                except KeyError:
                    logger.error(f"学习队列消息 {message_id} 格式错误，缺少 'token_address' 字段。")
                    # 错误的消息格式，直接ACK掉，防止阻塞队列
                    await redis_manager.stream_ack(
                        config.REDIS_STREAM_LEARNING_QUEUE,
                        config.LEARNER_CONSUMER_GROUP,
                        message_id
                    )
                except Exception as e_proc:
                    logger.error(f"处理学习任务 (ID: {message_id}) 失败，将保留在PEL中。错误: {e_proc}")
                    await asyncio.sleep(5)

        except redis_exceptions.ConnectionError:
            logger.error("Redis 连接丢失，将在10秒后尝试重连...")
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            logger.info(f"学习者 '{consumer_name}' 的工作循环被取消。")
            break
        except Exception as e:
            logger.critical(f"学习者 '{consumer_name}' 工作循环发生未知严重错误: {e}", exc_info=True)
            await asyncio.sleep(10)

async def main_learner(process_id: int):
    """Learner进程的异步主函数"""
    consumer_name = f"learner-{process_id}"
    try:
        await web3_utils.connect_node_async(config.QUIKNODE_WSS_URL)
        await redis_manager.connect_redis()
        
        # Learner也需要自己的RPC Dispatcher来执行 get_token_info 里的RPC调用
        logger.info(f"正在为 Learner-{process_id} 初始化 RPC Dispatcher...")
        await rpc_dispatcher.initialize_rpc_dispatcher(
            num_workers=5,  # Learner不需要太多并发
            queue_size=1000,
            target_rps=5    # 限制Learner的RPC速率，因为它不是关键路径
        )

        # 确保学习队列的消费者组存在
        await redis_manager.stream_create_group(
            config.REDIS_STREAM_LEARNING_QUEUE,
            config.LEARNER_CONSUMER_GROUP
        )

        main_task = asyncio.create_task(learner_worker_loop(consumer_name))
        await shutdown_signal.wait()
        
        logger.info(f"开始优雅关闭 Learner 进程 {process_id}...")
        main_task.cancel()
        await asyncio.gather(main_task, return_exceptions=True)

    except Exception as e:
        logger.critical(f"Learner 进程 {process_id} 主函数发生未捕获的异常: {e}", exc_info=True)
    finally:
        logger.info(f"Learner-{process_id} 正在清理资源...")
        await rpc_dispatcher.shutdown_rpc_dispatcher()
        await web3_utils.disconnect_node_async()
        await redis_manager.close_redis_connection()
        logger.info(f"Learner 进程 {process_id} 资源清理完毕，即将退出。")
        
        
async def main_learner_odd(process_id: int):
    """Learner进程的异步主函数"""
    consumer_name = f"learner-{process_id}"
    try:
        # 【修改点】: 使用 HTTPS URL 连接
        logger.info(f"Learner-{process_id} 正在连接到 HTTPS 节点...")
        await web3_utils.get_global_async_web3(node_url=config.QUIKNODE_HTTPS_URL, force_reconnect=True)
        
        await redis_manager.connect_redis()
        
        logger.info(f"正在为 Learner-{process_id} 初始化 RPC Dispatcher...")
        await rpc_dispatcher.initialize_rpc_dispatcher(
            num_workers=5,
            queue_size=1000,
            target_rps=5
        )

        await redis_manager.stream_create_group(
            config.REDIS_STREAM_LEARNING_QUEUE,
            config.LEARNER_CONSUMER_GROUP
        )

        main_task = asyncio.create_task(learner_worker_loop(consumer_name))
        await shutdown_signal.wait()
        
        logger.info(f"开始优雅关闭 Learner 进程 {process_id}...")
        main_task.cancel()
        await asyncio.gather(main_task, return_exceptions=True)

    except Exception as e:
        logger.critical(f"Learner 进程 {process_id} 主函数发生未捕获的异常: {e}", exc_info=True)
    finally:
        logger.info(f"Learner-{process_id} 正在清理资源...")
        await rpc_dispatcher.shutdown_rpc_dispatcher()
        await web3_utils.disconnect_node_async()
        await redis_manager.close_redis_connection()
        logger.info(f"Learner 进程 {process_id} 资源清理完毕，即将退出。")        
        

def learner_process_entrypoint(process_id: int):
    """多进程入口函数"""
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)
    try:
        # 注意：Learner不再需要从main传递queue对象
        asyncio.run(main_learner(process_id))
    except KeyboardInterrupt:
        logger.info(f"Learner 进程 {process_id} 通过 KeyboardInterrupt 退出。")