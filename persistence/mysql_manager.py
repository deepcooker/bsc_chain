# blockchain_monitor/persistence/mysql_manager.py

import asyncio
import logging
from typing import List, Dict, Any, Optional
import aiomysql

from .. import config

logger = logging.getLogger(__name__)

# 全局的数据库连接池
_pool: Optional[aiomysql.Pool] = None
_db_lock = asyncio.Lock()

async def connect_db():
    """创建并初始化数据库连接池。"""
    global _pool
    async with _db_lock:
        if _pool:
            return
        
        logger.info(f"正在创建 MySQL 连接池 -> {config.MYSQL_HOST}:{config.MYSQL_PORT}")
        try:
            _pool = await aiomysql.create_pool(
                host=config.MYSQL_HOST,
                port=config.MYSQL_PORT,
                user=config.MYSQL_USER,
                password=config.MYSQL_PASSWORD,
                db=config.MYSQL_DATABASE,
                autocommit=False,  # 我们需要手动管理事务
                charset='utf8mb4',
                cursorclass=aiomysql.cursors.DictCursor, # 返回结果为字典
                minsize=2,
                maxsize=10,
            )
            logger.info("MySQL 连接池创建成功。")
        except Exception as e:
            logger.critical(f"创建 MySQL 连接池失败: {e}", exc_info=True)
            _pool = None
            raise

async def close_db():
    """关闭数据库连接池。"""
    global _pool
    async with _db_lock:
        if _pool:
            pool_to_close = _pool
            _pool = None
            pool_to_close.close()
            await pool_to_close.wait_closed()
            logger.info("MySQL 连接池已关闭。")

async def bulk_insert_events(events_data: List[Dict[str, Any]]) -> List[int]:
    """
    批量插入通用事件到 cd_events 表。
    这是所有持久化操作的核心。
    它会返回一个 event_id 列表，供详情表使用。
    """
    if not _pool:
        raise ConnectionError("数据库连接池未初始化。")
    if not events_data:
        return []

    # 注意：字段名已根据您的要求修改
    sql = """
        INSERT INTO cd_events (
            chain_id, block_number, timestamp, transaction_hash, 
            log_index, contract_address, event_category, event_type,
            address_from, address_to, value_primary_raw, 
            value_primary_adjusted, token_address, token_symbol
        ) VALUES (
            %(chain_id)s, %(block_number)s, %(timestamp)s, %(transaction_hash)s,
            %(log_index)s, %(contract_address)s, %(event_category)s, %(event_type)s,
            %(address_from)s, %(address_to)s, %(value_primary_raw)s,
            %(value_primary_adjusted)s, %(token_address)s, %(token_symbol)s
        )
    """
    
    conn: aiomysql.Connection = await _pool.acquire()
    try:
        async with conn.cursor() as cursor:
            # executemany 用于批量插入
            await cursor.executemany(sql, events_data)
            
            # 获取刚刚插入的第一行的ID
            first_id = cursor.lastrowid
            if first_id is None or first_id == 0:
                 # 如果没有返回ID（例如表为空或特定引擎配置），我们需要回滚
                 raise Exception("无法获取批量插入后的 lastrowid。")

            await conn.commit()
            
            # 生成所有新插入行的ID列表
            return list(range(first_id, first_id + len(events_data)))
            
    except Exception as e:
        await conn.rollback()
        logger.error(f"批量插入 cd_events 失败: {e}", exc_info=True)
        raise
    finally:
        if _pool:
            _pool.release(conn)

async def bulk_insert_swap_details(swap_details_data: List[Dict[str, Any]]):
    """批量插入DEX Swap事件详情到 cd_event_details_dex_swap 表。"""
    if not _pool:
        raise ConnectionError("数据库连接池未初始化。")
    if not swap_details_data:
        return

    sql = """
        INSERT INTO cd_event_details_dex_swap (
            event_id, sender_address, recipient_address,
            token0_address, token1_address, token0_symbol, token1_symbol,
            amount0_in_raw, amount1_in_raw, amount0_out_raw, amount1_out_raw
        ) VALUES (
            %(event_id)s, %(sender_address)s, %(recipient_address)s,
            %(token0_address)s, %(token1_address)s, %(token0_symbol)s, %(token1_symbol)s,
            %(amount0_in_raw)s, %(amount1_in_raw)s, %(amount0_out_raw)s, %(amount1_out_raw)s
        )
    """
    
    conn: aiomysql.Connection = await _pool.acquire()
    try:
        async with conn.cursor() as cursor:
            await cursor.executemany(sql, swap_details_data)
            await conn.commit()
    except Exception as e:
        await conn.rollback()
        logger.error(f"批量插入 cd_event_details_dex_swap 失败: {e}", exc_info=True)
        raise
    finally:
        if _pool:
            _pool.release(conn)