# blockchain_monitor/utils/helpers.py

import asyncio
import logging
import time
from typing import Dict, Any, Optional, List, TYPE_CHECKING

# 【修改】导入 config 以便访问 Redis Stream 名称
from .. import config
from .. import rpc_dispatcher
from ..persistence import redis_manager

if TYPE_CHECKING:
    from web3 import AsyncWeb3

logger = logging.getLogger(__name__)

_pending_token_info_requests: Dict[str, asyncio.Future] = {}
_pending_requests_lock = asyncio.Lock()

# 【修改】get_token_info 函数重构
async def get_token_info(
    token_address_cs: str,
    w3a_for_construction: "AsyncWeb3",
    known_tokens_cache: dict[str, dict[str, Any]],
    cache_lock: asyncio.Semaphore,
    erc20_abi_fragment: List[Dict[str, Any]],
    force_rpc: bool = False
) -> Dict[str, Any]:
    """
    获取代币信息，采用分层策略。
    - 快速路径 (force_rpc=False, Decoder 调用):
      1. 查进程内内存缓存。
      2. 查 Redis 缓存。
      3. 如果都未命中，返回一个标准的“待学习”对象，不进行RPC调用。
         将任务推送到学习队列的责任由调用者承担。
    - 强制RPC路径 (force_rpc=True, Learner 调用):
      1. 检查在途请求，防止重复RPC。
      2. 直接从链上获取信息。
      3. 将获取到的信息写入 Redis 和进程内缓存。
    """
    
    # --- 强制RPC路径 (由 Learner 调用) ---
    if force_rpc:
        # 检查是否有其他 Learner 正在处理同一个地址
        async with _pending_requests_lock:
            if token_address_cs in _pending_token_info_requests:
                logger.debug(f"Learner: 发现 {token_address_cs} 的在途学习请求，等待结果...")
                return await _pending_token_info_requests[token_address_cs]
            
            # 本任务成为领导者
            future = asyncio.get_running_loop().create_future()
            _pending_token_info_requests[token_address_cs] = future
        
        result_data = None
        try:
            logger.debug(f"Learner: 开始从链上获取 {token_address_cs} 的信息...")
            token_data_to_cache: Dict[str, Any] = {
                "address": token_address_cs, "symbol": "ERROR_FETCH", "decimals": None, "name": "ERROR_FETCH_NAME"
            }
            
            async def _fetch_symbol(w3a: "AsyncWeb3") -> str:
                return await w3a.eth.contract(address=token_address_cs, abi=erc20_abi_fragment).functions.symbol().call()
            
            async def _fetch_decimals(w3a: "AsyncWeb3") -> int:
                return await w3a.eth.contract(address=token_address_cs, abi=erc20_abi_fragment).functions.decimals().call()

            tasks = [
                rpc_dispatcher.schedule_rpc(_fetch_symbol, f"symbol@{token_address_cs[:10]}"),
                rpc_dispatcher.schedule_rpc(_fetch_decimals, f"decimals@{token_address_cs[:10]}")
            ]
            results = await asyncio.gather(*tasks, return_exceptions=True)
            
            symbol_result, decimals_result = results[0], results[1]

            if not isinstance(symbol_result, Exception) and isinstance(symbol_result, str):
                token_data_to_cache["symbol"] = symbol_result
            if not isinstance(decimals_result, Exception) and isinstance(decimals_result, int):
                token_data_to_cache["decimals"] = decimals_result
            
            if token_data_to_cache["symbol"] != "ERROR_FETCH":
                token_data_to_cache["name"] = token_data_to_cache["symbol"]
                logger.info(f"链上学习成功: {token_address_cs} -> Sym: {token_data_to_cache['symbol']}, Dec: {token_data_to_cache['decimals']}")
                # 写入 Redis 缓存，供所有进程共享
                await redis_manager.cache_token_info(token_address_cs, token_data_to_cache)
                # 同时写入当前进程的内存缓存
                async with cache_lock:
                    known_tokens_cache[token_address_cs] = token_data_to_cache
            
            result_data = token_data_to_cache
            future.set_result(result_data)
            return result_data

        except Exception as e_leader:
            error_result: Dict[str, Any] = {"address": token_address_cs, "symbol": "LEARN_ERROR", "decimals": None, "name": "LEARN_ERROR"}
            if not future.done():
                future.set_result(error_result)
            logger.error(f"学习者任务 {token_address_cs} 失败: {e_leader}", exc_info=True)
            return error_result
        finally:
            async with _pending_requests_lock:
                if token_address_cs in _pending_token_info_requests:
                    del _pending_token_info_requests[token_address_cs]

    # --- 快速路径 (由 Decoder 调用) ---
    else:
        # 1. 查内存缓存
        async with cache_lock:
            if token_address_cs in known_tokens_cache:
                return known_tokens_cache[token_address_cs]
        
        # 2. 查 Redis 缓存
        cached_from_redis = await redis_manager.get_cached_token_info(token_address_cs)
        if cached_from_redis:
            async with cache_lock:
                known_tokens_cache[token_address_cs] = cached_from_redis
            return cached_from_redis
            
        # 3. 缓存未命中，返回“待学习”对象
        else:
            # 这个特殊的 "symbol" 值将作为信号，告诉调用者这个代币需要被学习
            default_info: Dict[str, Any] = {
                "address": token_address_cs, "symbol": "UNKNOWN_TOKEN", "decimals": 18, "name": "Learning..."
            }
            # 写入内存缓存，防止在同一区块内重复判断和推送学习任务
            async with cache_lock:
                if token_address_cs not in known_tokens_cache:
                    known_tokens_cache[token_address_cs] = default_info
            return default_info

# --- format_wallet_hit 函数 (保持不变) ---
def format_wallet_hit(wallet_address: str, event_type: str, details: str):
    """格式化并打印钱包命中信息。"""
    logger.info(f"--- 命中钱包 [{wallet_address}] ---")
    logger.info(f"  类型: {event_type}")
    logger.info(f"  时间: {time.strftime('%Y-%m-%d %H:%M:%S')}")
    logger.info(f"  详情: {details}")
    logger.info(f"--------------------------------------")
    
# --- add_to_set 函数 (保持不变) ---
async def add_to_set(set_key: str, value: str):
    """向一个 Redis Set 中添加一个或多个成员。"""
    try:
        # 【修改】应从 redis_manager 调用，而不是直接操作
        r = await redis_manager.get_redis_connection()
        await r.sadd(set_key, value)
        logger.debug(f"已将 '{value}' 添加到 Redis Set '{set_key}'")
    except Exception as e:
        logger.error(f"向 Redis Set '{set_key}' 添加值时出错: {e}")