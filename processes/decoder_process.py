# blockchain_monitor/processes/decoder_process.py

import asyncio
import logging
import signal
import orjson
import time
from hexbytes import HexBytes
import multiprocessing

# 【修改点 1】: 确保 cProfile 相关导入存在
import cProfile
import pstats
import io

from .. import config
from .. import web3_utils
from ..persistence import redis_manager
from .. import block_processor
from .. import event_definitions
from ..utils import helpers
from .. import event_handler
from .. import rpc_dispatcher
from redis import exceptions as redis_exceptions

logger = logging.getLogger("DecoderProcess")

shutdown_signal = asyncio.Event()

# --- 全局变量，在进程启动时初始化 ---
WALLETS_CHECKSUM: list[str] = []
KNOWN_TOKENS_INFO_CACHE: dict[str, dict[str, any]] = {}
TOKEN_INFO_CACHE_LOCK: asyncio.Semaphore = None # type: ignore

def _handle_signal(signum, frame):
    logger.info(f"收到信号 {signum}，准备关闭 Decoder 进程...")
    shutdown_signal.set()

async def initialize_decoder_state():
    """在进程启动时，初始化所需的状态和配置。"""
    global WALLETS_CHECKSUM, KNOWN_TOKENS_INFO_CACHE, TOKEN_INFO_CACHE_LOCK
    
    w3a = await web3_utils.get_global_async_web3()
    
    for addr in config.WALLETS_TO_MONITOR_RAW:
        try:
            WALLETS_CHECKSUM.append(w3a.to_checksum_address(addr))
        except ValueError:
            logger.warning(f"提供的钱包地址 '{addr}' 无效，将从监控列表中移除。")
    if not WALLETS_CHECKSUM:
        logger.error("监控钱包列表为空，Decoder 将空转。")

    KNOWN_TOKENS_INFO_CACHE = {}
    TOKEN_INFO_CACHE_LOCK = asyncio.Semaphore(1)
    logger.info(f"Decoder 状态初始化完毕，将监控 {len(WALLETS_CHECKSUM)} 个钱包。")

async def process_block_task(message_id: str, message_data: dict):
    """处理单个区块任务的核心逻辑。"""
    block_number = message_data.get("block_number")
    block_hash_hex = message_data.get("block_hash")
    
    if not block_number or not block_hash_hex:
        logger.error(f"收到的消息 {message_id} 格式不正确，缺少 block_number 或 block_hash。")
        return

    logger.info(f"开始处理区块 {block_number}...")
    start_time = time.monotonic()

    try:
        w3a = await web3_utils.get_global_async_web3()

        block_data, filtered_logs = await block_processor.fetch_raw_block_data(
            HexBytes(block_hash_hex),
            block_number,
            w3a
        )

        if not block_data:
            logger.warning(f"未能获取区块 {block_number} 的数据，跳过处理。")
            return

        await block_processor.decode_and_handle_block_data(
            block_number,
            block_data,
            filtered_logs,
            WALLETS_CHECKSUM,
            event_definitions.EVENT_DEFINITIONS_REGISTRY,
            KNOWN_TOKENS_INFO_CACHE,
            TOKEN_INFO_CACHE_LOCK,
            event_definitions.ERC20_MINIMAL_ABI_FOR_INFO,
        )
        
        end_time = time.monotonic()
        logger.info(f"区块 {block_number} 处理完毕，耗时: {end_time - start_time:.4f}s。")

    except Exception as e:
        logger.error(f"处理区块 {block_number} (消息ID: {message_id}) 时发生严重错误: {e}", exc_info=True)
        raise

# 【修改点 2】: 在 worker 循环中增加计数器和自动退出逻辑
async def decoder_worker_loop(consumer_name: str):
    """Decoder进程的主工作循环。"""
    logger.info(f"消费者 '{consumer_name}' 启动，开始监听 stream '{config.REDIS_STREAM_RAW_BLOCKS}'...")
    
    # 新增一个计数器用于调试
    processed_blocks_count = 0
    # 可以将这个值也放入 config.py 中
    MAX_BLOCKS_TO_PROCESS_FOR_PROFILING = getattr(config, 'PROFILING_MAX_BLOCKS', 10)

    while not shutdown_signal.is_set():
        try:
            messages = await redis_manager.stream_read_group(
                stream_key=config.REDIS_STREAM_RAW_BLOCKS,
                group_name=config.DECODER_CONSUMER_GROUP,
                consumer_name=consumer_name,
                count=1,
                block_ms=5000
            )

            if not messages:
                continue

            for msg_id_bytes, msg_data_dict in messages:
                message_id = msg_id_bytes.decode()
                try:
                    message_content = orjson.loads(msg_data_dict[b'data'])
                    await process_block_task(message_id, message_content)
                    await redis_manager.stream_ack(
                        config.REDIS_STREAM_RAW_BLOCKS,
                        config.DECODER_CONSUMER_GROUP,
                        message_id
                    )
                    logger.debug(f"消息 {message_id} 已成功处理并ACK。")
                    '''
                    # 增加计数和退出逻辑
                    processed_blocks_count += 1
                    logger.info(f"[{consumer_name}] 已处理 {processed_blocks_count}/{MAX_BLOCKS_TO_PROCESS_FOR_PROFILING} 个区块。")
                    if processed_blocks_count >= MAX_BLOCKS_TO_PROCESS_FOR_PROFILING:
                        logger.warning(f"[{consumer_name}] 已达到性能分析处理上限，将主动退出以生成报告。")
                        shutdown_signal.set() # 主动触发关闭信号
                        break # 跳出 for 循环
                     '''
                except Exception as e_proc:
                    logger.error(f"处理消息 {message_id} 失败，该消息将保留在待处理列表(PEL)中。错误: {e_proc}")
                    await asyncio.sleep(5)
            
            # 如果是因为达到上限而退出，也跳出 while 循环
            if shutdown_signal.is_set():
                break

        except redis_exceptions.ConnectionError:
            logger.error("Redis 连接丢失，将在10秒后尝试重连...")
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            logger.info(f"消费者 '{consumer_name}' 的工作循环被取消。")
            break
        except Exception as e:
            logger.critical(f"消费者 '{consumer_name}' 工作循环发生未知严重错误: {e}", exc_info=True)
            await asyncio.sleep(10)
    
    logger.info(f"[{consumer_name}] 工作循环结束。")


async def main_decoder(process_id: int):
    """Decoder进程的异步主函数"""
    consumer_name = f"decoder-{process_id}"
    try:
        await web3_utils.connect_node_async(config.QUIKNODE_WSS_URL)
        await redis_manager.connect_redis()
        
        logger.info(f"正在为 Decoder-{process_id} 初始化 RPC Dispatcher...")
        await rpc_dispatcher.initialize_rpc_dispatcher(
            num_workers=getattr(config, 'NUM_RPC_WORKERS_CONFIG', 15),
            queue_size=getattr(config, 'RPC_QUEUE_SIZE_CONFIG', 5000),
            target_rps=getattr(config, 'TARGET_RPS_CONFIG', 20)
        )
        
        await initialize_decoder_state()

        main_task = asyncio.create_task(decoder_worker_loop(consumer_name))
        
        await shutdown_signal.wait()
        
        logger.info(f"开始优雅关闭 Decoder 进程 {process_id}...")
        main_task.cancel()
        await asyncio.gather(main_task, return_exceptions=True)

    except Exception as e:
        logger.critical(f"Decoder 进程 {process_id} 主函数发生未捕获的异常: {e}", exc_info=True)
    finally:
        logger.info(f"Decoder-{process_id} 正在清理资源...")
        await rpc_dispatcher.shutdown_rpc_dispatcher()
        await web3_utils.disconnect_node_async()
        await redis_manager.close_redis_connection()
        logger.info(f"Decoder 进程 {process_id} 资源清理完毕，即将退出。")
        
        
async def main_decoder_old(process_id: int):
    """Decoder进程的异步主函数"""
    consumer_name = f"decoder-{process_id}"
    try:
        # 【修改点】: 使用 HTTPS URL 连接，以启用批量请求
        logger.info(f"Decoder-{process_id} 正在连接到 HTTPS 节点...")
        await web3_utils.get_global_async_web3(node_url=config.QUIKNODE_HTTPS_URL, force_reconnect=True)
        
        await redis_manager.connect_redis()
        
        logger.info(f"正在为 Decoder-{process_id} 初始化 RPC Dispatcher...")
        await rpc_dispatcher.initialize_rpc_dispatcher(
            num_workers=getattr(config, 'NUM_RPC_WORKERS_CONFIG', 15),
            queue_size=getattr(config, 'RPC_QUEUE_SIZE_CONFIG', 5000),
            target_rps=getattr(config, 'TARGET_RPS_CONFIG', 20)
        )
        
        await initialize_decoder_state()

        main_task = asyncio.create_task(decoder_worker_loop(consumer_name))
        
        await shutdown_signal.wait()
        
        logger.info(f"开始优雅关闭 Decoder 进程 {process_id}...")
        main_task.cancel()
        await asyncio.gather(main_task, return_exceptions=True)

    except Exception as e:
        logger.critical(f"Decoder 进程 {process_id} 主函数发生未捕获的异常: {e}", exc_info=True)
    finally:
        logger.info(f"Decoder-{process_id} 正在清理资源...")
        await rpc_dispatcher.shutdown_rpc_dispatcher()
        await web3_utils.disconnect_node_async()
        await redis_manager.close_redis_connection()
        logger.info(f"Decoder 进程 {process_id} 资源清理完毕，即将退出。")        
        
        
# 【修改点 3】: 确保入口函数是最终的、带 Profiler 的版本
def decoder_process_entrypoint(process_id: int):
    """
    多进程入口函数。
    集成了 cProfile，用于性能分析。
    """
    ENABLE_PROFILING = getattr(config, 'ENABLE_DECODER_PROFILING', True)
    profiler = None
    if ENABLE_PROFILING:
        profiler = cProfile.Profile()
        profiler.enable()
        logger.info(f"Decoder-{process_id}: cProfile 已启用。")

    try:
        # Main Logic
        signal.signal(signal.SIGINT, _handle_signal)
        signal.signal(signal.SIGTERM, _handle_signal)
        asyncio.run(main_decoder(process_id))
    except KeyboardInterrupt:
        logger.info(f"Decoder 进程 {process_id} 通过 KeyboardInterrupt 退出。")
    finally:
        # Profiler Teardown & Report
        if profiler:
            profiler.disable()
            s = io.StringIO()
            # 按“累计时间”排序，这能更好地看出调用链的总耗时
            ps = pstats.Stats(profiler, stream=s).sort_stats('cumulative')
            ps.print_stats(50)  # 打印耗时最长的前50个函数
            
            profiler_logger = logging.getLogger(f"Profiler.Decoder-{process_id}")
            # 使用 ERROR 级别，确保在任何情况下都能看到
            profiler_logger.error(f"\n--- CPROFILE STATS FOR DECODER-{process_id} ---\n{s.getvalue()}")