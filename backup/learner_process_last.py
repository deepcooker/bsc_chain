# blockchain_monitor/processes/learner_process.py

import asyncio
import logging
import multiprocessing

from .. import config, web3_utils, rpc_dispatcher, event_definitions
from ..utils.helpers import get_token_info

async def run_learner_async(consumer_id: int, learning_queue: multiprocessing.Queue):
    consumer_name = f"learner-{consumer_id}"
    logger = logging.getLogger(consumer_name)
    try:
        w3a = await web3_utils.connect_node_async(config.QUIKNODE_WSS_URL)
        await rpc_dispatcher.initialize_rpc_dispatcher(num_workers=5, queue_size=1000, target_rps=5.0)
    except Exception as e:
        logger.critical(f"{consumer_name} 初始化失败: {e}", exc_info=True)
        return
    logger.info(f"{consumer_name} 初始化完成，开始监听。")

    dummy_cache, dummy_lock = {}, asyncio.Semaphore(1)
    while True:
        try:
            token_address = learning_queue.get()
            if token_address is None: break
            logger.info(f"开始学习新代币: {token_address}")
            await get_token_info(
                token_address, w3a, dummy_cache, dummy_lock,
                event_definitions.ERC20_MINIMAL_ABI_FOR_INFO, force_rpc=True
            )
        except (EOFError, BrokenPipeError):
            logger.warning(f"{consumer_name} 的队列连接已关闭，进程退出。")
            break
        except Exception as e:
            logger.error(f"{consumer_name} 主循环发生错误: {e}", exc_info=True)

def learner_process_entrypoint(worker_id: int, learning_queue: multiprocessing.Queue):
    print(f"Learner process {worker_id} starting...")
    logging.getLogger().setLevel(getattr(config, 'LOG_LEVEL', 'INFO').upper())
    try:
        asyncio.run(run_learner_async(worker_id, learning_queue))
    except KeyboardInterrupt:
        print(f"Learner process {worker_id} interrupted.")