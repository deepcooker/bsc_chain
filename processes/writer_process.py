# blockchain_monitor/processes/writer_process.py

import asyncio
import logging
import signal
import orjson
from typing import List, Dict, Any

from .. import config
from ..persistence import mysql_manager, redis_manager
from .. import data_models
from redis import exceptions as redis_exceptions # 【新增】导入 redis 异常

logger = logging.getLogger("WriterProcess")
shutdown_signal = asyncio.Event()

def _handle_signal(signum, frame):
    logger.info(f"收到信号 {signum}，准备关闭 Writer 进程...")
    shutdown_signal.set()

def transform_event_for_db(event_model: data_models.BaseEventData) -> Dict[str, Any]:
    """
    将 Pydantic 事件模型转换为适合插入 cd_events 主表的字典。
    """
    event_data = {
        "chain_id": 56,
        "block_number": event_model.block_number,
        "timestamp": event_model.timestamp,
        "transaction_hash": event_model.transaction_hash.hex(),
        "log_index": getattr(event_model, 'log_index', -1),
        "contract_address": getattr(event_model, 'contract_address', None),
        "event_category": "GENERAL",
        "event_type": event_model.event_type,
        "address_from": None,
        "address_to": None,
        "value_primary_raw": None,
        "value_primary_adjusted": None,
        "token_address": None,
        "token_symbol": None,
    }

    if isinstance(event_model, data_models.Erc20TransferData):
        event_data.update({
            "event_category": "TOKEN_TRANSFER",
            "address_from": event_model.from_address,
            "address_to": event_model.to_address,
            "value_primary_raw": str(event_model.value_raw),
            "value_primary_adjusted": event_model.value_adjusted,
            "token_address": event_model.contract_address,
            "token_symbol": event_model.token_symbol,
        })
    elif isinstance(event_model, data_models.DexV2SwapData):
        event_data.update({
            "event_category": "DEX_OPERATION",
            "address_from": event_model.sender,
            "address_to": event_model.to,
            "value_primary_raw": str(event_model.amount0_in or event_model.amount1_in),
            "token_address": event_model.token0_address if event_model.amount0_in > 0 else event_model.token1_address,
            "token_symbol": event_model.token0_symbol if event_model.amount0_in > 0 else event_model.token1_symbol,
        })
    # ... 在此添加其他事件类型的转换逻辑 ...
    
    return event_data

def transform_swap_details_for_db(event_model: data_models.DexV2SwapData, event_id: int) -> Dict[str, Any]:
    """将 DexV2SwapData 模型转换为适合插入详情表的字典。"""
    return {
        "event_id": event_id,
        "sender_address": event_model.sender,
        "recipient_address": event_model.to,
        "token0_address": event_model.token0_address,
        "token1_address": event_model.token1_address,
        "token0_symbol": event_model.token0_symbol,
        "token1_symbol": event_model.token1_symbol,
        "amount0_in_raw": str(event_model.amount0_in),
        "amount1_in_raw": str(event_model.amount1_in),
        "amount0_out_raw": str(event_model.amount0_out),
        "amount1_out_raw": str(event_model.amount1_out),
    }


# 【修改点】: 在反序列化部分增加更详细的错误捕获
async def process_decoded_events_batch(events_json_list: List[str]):
    """处理一批解码后的事件数据，将其写入数据库。"""
    if not events_json_list:
        return

    # 1. 反序列化 JSON 字符串为 Pydantic 模型
    all_events: List[data_models.BaseEventData] = []
    for event_json in events_json_list:
        try:
            event_dict = orjson.loads(event_json)
            event_type = event_dict.get("event_type")
            if not event_type or not isinstance(event_type, str):
                logger.warning(f"事件JSON缺少或类型错误的event_type字段: {event_json[:200]}")
                continue
            
            model_class_name = event_type + "Data"
            model_class = getattr(data_models, model_class_name, None)
            
            if model_class:
                # 将 model_validate 包裹在自己的 try...except 中以捕获详细错误
                try:
                    all_events.append(model_class.model_validate(event_dict))
                except ValidationError as e_pydantic:
                    # 如果是 Pydantic 的验证错误，打印详细信息
                    logger.error(f"Pydantic验证失败 for {model_class_name}: {e_pydantic}")
                    logger.error(f"  --> 失败的JSON数据: {event_json}")
            else:
                logger.warning(f"未找到对应的数据模型: {model_class_name}")
        except Exception as e:
            logger.error(f"反序列化事件失败 (非Pydantic错误): {e}, JSON: {event_json[:200]}")
            continue
    
    if not all_events:
        return

    # 【调试点 1】: 打印本批次中包含多少个 Swap 事件
    swap_event_count = sum(1 for event in all_events if isinstance(event, data_models.DexV2SwapData))
    logger.info(f"本批次共 {len(all_events)} 个事件，其中包含 {swap_event_count} 个 DexV2Swap 事件。")

    # 2. 准备主表数据
    general_events_to_insert = [transform_event_for_db(event) for event in all_events]

    # 3. 批量插入主表并获取ID
    try:
        inserted_event_ids = await mysql_manager.bulk_insert_events(general_events_to_insert)
        if len(inserted_event_ids) != len(all_events):
            logger.error("主表批量插入后返回的ID数量与事件数量不匹配，无法安全插入详情表。")
            return
        logger.info(f"成功向 cd_events 表批量插入 {len(inserted_event_ids)} 条记录。")
    except Exception as e:
        logger.error(f"批量插入主表时发生错误，中止本批次处理: {e}", exc_info=True)
        return

    # 4. 准备并批量插入所有详情表数据
    swap_details_to_insert = []
    for i, event in enumerate(all_events):
        event_id = inserted_event_ids[i]
        if isinstance(event, data_models.DexV2SwapData):
            # 【调试点 2】: 打印正在转换的 Swap 事件和它分配到的 event_id
            logger.info(f"正在为 event_id={event_id} 准备 Swap 详情，TxHash: {event.transaction_hash.hex()}")
            swap_details_to_insert.append(
                transform_swap_details_for_db(event, event_id)
            )

    # 【调试点 3】: 在插入前，打印将要插入的详情数量
    logger.info(f"准备向 cd_event_details_dex_swap 表插入 {len(swap_details_to_insert)} 条详情记录。")

    # 5. 批量插入所有详情表
    if swap_details_to_insert:
        try:
            await mysql_manager.bulk_insert_swap_details(swap_details_to_insert)
            logger.info(f"成功向 cd_event_details_dex_swap 表批量插入 {len(swap_details_to_insert)} 条记录。")
        except Exception as e:
            logger.error(f"在处理主事件ID范围 {inserted_event_ids[0]}-{inserted_event_ids[-1]} 时，插入Swap详情失败。", exc_info=True)

async def writer_worker_loop(consumer_name: str):
    logger.info(f"写入者 '{consumer_name}' 启动，监听 stream '{config.REDIS_STREAM_DECODED_EVENTS}'...")
    while not shutdown_signal.is_set():
        try:
            messages = await redis_manager.stream_read_group(
                config.REDIS_STREAM_DECODED_EVENTS, config.WRITER_CONSUMER_GROUP,
                consumer_name, count=1000, block_ms=5000
            )
            if not messages: continue

            message_ids_to_ack = []
            events_batch = []
            for msg_id_bytes, msg_data_dict in messages:
                message_ids_to_ack.append(msg_id_bytes.decode())
                events_json_list = orjson.loads(msg_data_dict[b'data'])
                events_batch.extend(events_json_list)
            
            if events_batch:
                await process_decoded_events_batch(events_batch)

            if message_ids_to_ack:
                await redis_manager.stream_ack(
                    config.REDIS_STREAM_DECODED_EVENTS, config.WRITER_CONSUMER_GROUP, *message_ids_to_ack
                )
        except redis_exceptions.ConnectionError:
            logger.error("Redis 连接丢失，10秒后重试...")
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            logger.info(f"写入者 '{consumer_name}' 的工作循环被取消。")
            break
        except Exception as e:
            logger.critical(f"写入者 '{consumer_name}' 工作循环发生未知严重错误: {e}", exc_info=True)
            await asyncio.sleep(10)

async def main_writer(process_id: int):
    try:
        await mysql_manager.connect_db()
        await redis_manager.connect_redis()
        await redis_manager.stream_create_group(
            config.REDIS_STREAM_DECODED_EVENTS, config.WRITER_CONSUMER_GROUP
        )
        main_task = asyncio.create_task(writer_worker_loop(f"writer-{process_id}"))
        await shutdown_signal.wait()
        logger.info(f"开始优雅关闭 Writer 进程 {process_id}...")
        main_task.cancel()
        await asyncio.gather(main_task, return_exceptions=True)
    except Exception as e:
        logger.critical(f"Writer 进程 {process_id} 主函数发生未捕获的异常: {e}", exc_info=True)
    finally:
        logger.info(f"Writer-{process_id} 正在清理资源...")
        await mysql_manager.close_db()
        await redis_manager.close_redis_connection()
        logger.info(f"Writer 进程 {process_id} 资源清理完毕。")

def writer_process_entrypoint(process_id: int):
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)
    try:
        asyncio.run(main_writer(process_id))
    except KeyboardInterrupt:
        logger.info(f"Writer 进程 {process_id} 通过 KeyboardInterrupt 退出。")