# blockchain_monitor/processes/decoder_process.py

import asyncio
import logging
import multiprocessing
from hexbytes import HexBytes
from typing import List, Dict, Any, Tuple
from web3 import AsyncWeb3

from .. import config, data_models, event_definitions, event_handler, web3_utils
from ..persistence import redis_manager
from .. import rpc_dispatcher
#from ..block_processor import decode_and_handle_block_data
from web3.datastructures import AttributeDict
from web3.types import LogReceipt, TxData # TxData 用于类型提示

# --- +++ 修改点：添加这行导入以解决 NameError +++ ---
from .. import block_processor
# --- +++ 修改结束 +++ ---

# --- +++ 修改点1：更新返回类型提示，现在返回4个值 +++ ---
async def initialize_decoder_context() -> Tuple[AsyncWeb3, List[str], Dict[str, Any], asyncio.Semaphore]:
    """在Decoder进程中初始化所需的环境"""
    
    # --- +++ 修改点2：保留创建的 w3a 实例 +++ ---
    w3a = await web3_utils.connect_node_async(config.QUIKNODE_WSS_URL)
    await redis_manager.connect_redis()
    await rpc_dispatcher.initialize_rpc_dispatcher(
        num_workers=getattr(config, 'NUM_RPC_WORKERS_CONFIG', 25),
        queue_size=getattr(config, 'RPC_QUEUE_SIZE_CONFIG', 5000),
        target_rps=getattr(config, 'TARGET_RPS_CONFIG', 20.0)
    )
    
    wallets_checksum = [w3a.to_checksum_address(addr) for addr in config.WALLETS_TO_MONITOR_RAW if addr]
    known_tokens_cache = {}
    token_info_cache_lock = asyncio.Semaphore(1)
    
    # --- +++ 修改点3：将 w3a 作为第一个值返回 +++ ---
    return w3a, wallets_checksum, known_tokens_cache, token_info_cache_lock


async def run_decoder_async2(consumer_id: int, learning_queue: multiprocessing.Queue):
    """Decoder 进程的异步主循环"""
    consumer_name = f"decoder-{consumer_id}"
    logger = logging.getLogger(consumer_name)
    
    try:
        w3a, wallets, cache, lock = await initialize_decoder_context()
        await redis_manager.stream_create_group(config.REDIS_STREAM_RAW_BLOCKS, config.DECODER_CONSUMER_GROUP)
    except Exception as e:
        logger.critical(f"{consumer_name} 初始化失败: {e}", exc_info=True)
        return

    logger.info(f"{consumer_name} 初始化完成，开始监听。")

    while True:
        try:
            msgs = await redis_manager.stream_read_group(
                config.REDIS_STREAM_RAW_BLOCKS, config.DECODER_CONSUMER_GROUP, 
                consumer_name, count=1, block_ms=0
            )
            if not msgs: continue

            msg_id, msg_data = msgs[0]
            
            # 自定义反序列化函数，恢复特殊类型
            def deserialize_eth_data(obj):
                if isinstance(obj, dict) and "__type__" in obj:
                    type_ = obj["__type__"]
                    value = obj["value"]
                    if type_ == "HexBytes":
                        return HexBytes(value)
                    if type_ == "AttributeDict":
                        return AttributeDict(value)
                return obj
            
            # 反序列化整个消息，恢复原始类型
            msg_data = json.loads(json.dumps(msg_data), object_hook=deserialize_eth_data)
            
            # 提取数据
            block_number = msg_data.get('block_number')
            block_data = msg_data.get('block_data', {})
            filtered_logs = msg_data.get('filtered_logs', [])
            
            # 打印调试信息，确认类型恢复正确
            logger.debug(f"处理区块 {block_number}，区块哈希类型: {type(block_data.get('hash'))}")
            
            # 调用核心处理函数
            await block_processor.decode_and_handle_block_data(
                block_number=block_number,
                block_data=block_data,
                filtered_logs=filtered_logs,
                wallets_to_monitor_checksum=wallets,
                event_registry=event_definitions.EVENT_DEFINITIONS_REGISTRY,
                known_tokens_info_cache=cache,
                token_info_cache_lock=lock,
                erc20_minimal_abi_for_info=event_definitions.ERC20_MINIMAL_ABI_FOR_INFO,
                learning_queue=learning_queue
            )
            
            await redis_manager.stream_ack(config.REDIS_STREAM_RAW_BLOCKS, config.DECODER_CONSUMER_GROUP, msg_id)

        except asyncio.CancelledError:
            logger.info(f"{consumer_name} 主循环被取消。")
            break
        except Exception as e:
            logger.error(f"{consumer_name} 主循环发生错误: {e}", exc_info=True)
            await asyncio.sleep(5)

async def run_decoder_async(consumer_id: int, learning_queue: multiprocessing.Queue):
    """Decoder 进程的异步主循环（修正版）"""
    consumer_name = f"decoder-{consumer_id}"
    logger = logging.getLogger(consumer_name)
    
    # 计数器，减少日志频率
    warning_counter = 0
    processed_blocks = 0
    
    try:
        w3a, wallets, cache, lock = await initialize_decoder_context()
        await redis_manager.stream_create_group(config.REDIS_STREAM_RAW_BLOCKS, config.DECODER_CONSUMER_GROUP)
    except Exception as e:
        logger.critical(f"{consumer_name} 初始化失败: {e}", exc_info=True)
        return

    logger.info(f"{consumer_name} 初始化完成，开始监听。")
    
    while True:
        try:
            # 批量处理消息，提高效率
            msgs = await redis_manager.stream_read_group(
                config.REDIS_STREAM_RAW_BLOCKS, 
                config.DECODER_CONSUMER_GROUP, 
                consumer_name, 
                count=10,       # 每次读取10条消息
                block_ms=100    # 阻塞100ms，减少CPU占用
            )
            
            if not msgs: 
                continue
            
            for msg_entry in msgs:
                msg_id, msg_data = msg_entry
                
                # 从 data 字段中获取数据
                data = msg_data.get('data', {})
                if not data:
                    warning_counter += 1
                    if warning_counter % 100 == 0:  # 每100条警告打印一次
                        logger.warning(f"消息 {msg_id} 缺少 'data' 字段，键列表: {list(msg_data.keys())}")
                    await redis_manager.stream_ack(config.REDIS_STREAM_RAW_BLOCKS, config.DECODER_CONSUMER_GROUP, msg_id)
                    continue
                
                # 关键修改：使用 blockNumber 字段（与日志中一致）
                block_number_str = data.get('blockNumber')
                if not block_number_str:
                    # 尝试兼容旧字段名
                    block_number_str = data.get('block_number')
                
                if not block_number_str:
                    logger.warning(f"消息 {msg_id} 缺少 'blockNumber' 字段")
                    await redis_manager.stream_ack(config.REDIS_STREAM_RAW_BLOCKS, config.DECODER_CONSUMER_GROUP, msg_id)
                    continue
                
                # 将字符串转换为整数
                try:
                    block_number = int(block_number_str)
                except ValueError:
                    logger.warning(f"区块号转换失败: {block_number_str}")
                    await redis_manager.stream_ack(config.REDIS_STREAM_RAW_BLOCKS, config.DECODER_CONSUMER_GROUP, msg_id)
                    continue
                
                block_data = data.get('block_data', {})
                filtered_logs = data.get('filtered_logs', [])
                
                # 检查必要字段
                if not all([block_data, filtered_logs]):
                    logger.warning(f"消息 {msg_id} 缺少必要字段: {list(data.keys())}")
                    await redis_manager.stream_ack(config.REDIS_STREAM_RAW_BLOCKS, config.DECODER_CONSUMER_GROUP, msg_id)
                    continue
                
                # 增强的反序列化函数，处理字符串数字
                def deserialize_eth_data(obj):
                    if isinstance(obj, dict) and "__type__" in obj:
                        type_ = obj["__type__"]
                        value = obj["value"]
                        if type_ == "HexBytes":
                            return HexBytes(value)
                        if type_ == "AttributeDict":
                            return AttributeDict(value)

                    # 关键：将字符串转换为整数（如果可能）
                    if isinstance(obj, str):
                        if obj.isdigit():
                            return int(obj)
                        try:
                            return float(obj)
                        except ValueError:
                            pass

                    return obj

                # 反序列化数据
                try:
                    block_data = json.loads(json.dumps(block_data), object_hook=deserialize_eth_data)
                    filtered_logs = [
                        json.loads(json.dumps(log), object_hook=deserialize_eth_data)
                        for log in filtered_logs
                    ]
                except Exception as e:
                    logger.warning(f"反序列化消息 {msg_id} 失败: {e}")
                    await redis_manager.stream_ack(config.REDIS_STREAM_RAW_BLOCKS, config.DECODER_CONSUMER_GROUP, msg_id)
                    continue
                
                # 调试：确认类型恢复正确
                if processed_blocks % 100 == 0:  # 每100个区块打印一次
                    block_hash = block_data.get('hash')
                    logger.debug(f"处理区块 {block_number}，区块哈希类型: {type(block_hash)}, 值: {block_hash}")
                
                # 调用核心处理函数
                try:
                    await block_processor.decode_and_handle_block_data(
                        block_number=block_number,
                        block_data=block_data,
                        filtered_logs=filtered_logs,
                        wallets_to_monitor_checksum=wallets,
                        event_registry=event_definitions.EVENT_DEFINITIONS_REGISTRY,
                        known_tokens_info_cache=cache,
                        token_info_cache_lock=lock,
                        erc20_minimal_abi_for_info=event_definitions.ERC20_MINIMAL_ABI_FOR_INFO,
                        learning_queue=learning_queue
                    )
                    processed_blocks += 1
                    
                    # 每处理100个区块打印一次统计信息
                    if processed_blocks % 100 == 0:
                        logger.info(f"{consumer_name} 已处理 {processed_blocks} 个区块")
                        
                except Exception as e:
                    logger.error(f"处理区块 {block_number} 时发生错误: {e}", exc_info=True)
                
                await redis_manager.stream_ack(config.REDIS_STREAM_RAW_BLOCKS, config.DECODER_CONSUMER_GROUP, msg_id)

        except asyncio.CancelledError:
            logger.info(f"{consumer_name} 主循环被取消。")
            break
        except Exception as e:
            logger.error(f"{consumer_name} 主循环发生错误: {e}", exc_info=True)
            await asyncio.sleep(1)  # 缩短重试间隔
            

            
            
def decoder_process_entrypoint(worker_id: int, learning_queue: multiprocessing.Queue):
    print(f"Decoder process {worker_id} starting...")
    logging.getLogger().setLevel(getattr(config, 'LOG_LEVEL', 'INFO').upper())
    try:
        asyncio.run(run_decoder_async(worker_id, learning_queue))
    except KeyboardInterrupt:
        print(f"Decoder process {worker_id} interrupted.")            