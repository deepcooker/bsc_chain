# blockchain_monitor/utils/helpers.py
#import sys
import asyncio
import logging
import time
from typing import Dict, Any, Optional, List, TYPE_CHECKING
import web3  # For exceptions
from .. import rpc_dispatcher
from ..persistence import redis_manager

if TYPE_CHECKING:
    from web3 import AsyncWeb3

logger = logging.getLogger(__name__)

# --- 用于在途请求缓存的全局变量和锁 ---
_pending_token_info_requests: Dict[str, asyncio.Future] = {}
_pending_requests_lock = asyncio.Lock()



'''
async def get_token_info_last(
    token_address_cs: str,
    w3a_for_construction: 'AsyncWeb3',
    known_tokens_cache: dict[str, dict[str, Any]],
    cache_lock: asyncio.Semaphore,
    erc20_abi_fragment: List[Dict[str, Any]]
) -> Dict[str, Any]:
    """
    获取代币信息，采用四级缓存策略：
    1. 进程内内存缓存 (最快)
    2. Redis 缓存
    3. 在途请求缓存 (防止对同一地址的并发RPC)
    4. RPC 链上获取 (最慢，作为最终手段)
    获取成功后，会同时更新Redis和内存缓存。
    保证返回的字典中始终包含 'address' 字段。
    """
    
    # --- 1. 检查内存缓存 ---
    async with cache_lock:
        if token_address_cs in known_tokens_cache:
            return known_tokens_cache[token_address_cs]

    # --- 2. 检查 Redis 缓存 ---
    cached_from_redis = await redis_manager.get_cached_token_info(token_address_cs)
    if cached_from_redis:
        # 如果从Redis查到，放入内存缓存并返回
        async with cache_lock:
            known_tokens_cache[token_address_cs] = cached_from_redis
        return cached_from_redis

    # --- 3. 检查并设置在途请求 (避免对同一地址的重复RPC) ---
    async with _pending_requests_lock:
        if token_address_cs in _pending_token_info_requests:
            future = _pending_token_info_requests[token_address_cs]
            logger.debug(f"发现 {token_address_cs} 的在途请求，等待结果...")
            return await future

        future = asyncio.get_running_loop().create_future()
        _pending_token_info_requests[token_address_cs] = future
        logger.debug(f"{token_address_cs} 无在途请求，本任务成为领导者，开始从链上获取。")

    result_data = None
    try:
        # --- 4. “领导者”任务：通过RPC从链上获取 ---
        token_data_to_cache = {
            "address": token_address_cs, # 确保 address 字段存在
            "symbol": "ERROR_FETCH", 
            "decimals": None,
            "name": "ERROR_FETCH_NAME"
        }
        
        async def _fetch_symbol_lambda(w3a_inst: 'AsyncWeb3'):
            contract = w3a_inst.eth.contract(address=token_address_cs, abi=erc20_abi_fragment)
            return await contract.functions.symbol().call()
            
        async def _fetch_decimals_lambda(w3a_inst: 'AsyncWeb3'):
            contract = w3a_inst.eth.contract(address=token_address_cs, abi=erc20_abi_fragment)
            return await contract.functions.decimals().call()
        
        tasks = [
            rpc_dispatcher.schedule_rpc(_fetch_symbol_lambda, task_description=f"symbol@{token_address_cs[:10]}"),
            rpc_dispatcher.schedule_rpc(_fetch_decimals_lambda, task_description=f"decimals@{token_address_cs[:10]}"),
        ]
        
        results = await asyncio.gather(*tasks, return_exceptions=True)
        symbol_result, decimals_result = results[0], results[1]

        if not isinstance(symbol_result, Exception) and isinstance(symbol_result, str):
            token_data_to_cache["symbol"] = symbol_result
        else:
            logger.warning(f"获取代币 {token_address_cs} symbol失败: {type(symbol_result).__name__}")

        if not isinstance(decimals_result, Exception) and isinstance(decimals_result, int):
            token_data_to_cache["decimals"] = decimals_result
        else: 
            logger.warning(f"获取代币 {token_address_cs} decimals失败: {type(decimals_result).__name__}")
            # 确保 decimals 失败时为 None
            token_data_to_cache["decimals"] = None 
        
        # 使用 symbol 作为 name 的备用值
        if token_data_to_cache["symbol"] != "ERROR_FETCH":
            token_data_to_cache["name"] = token_data_to_cache["symbol"]

        result_data = token_data_to_cache
        
        if result_data["symbol"] != "ERROR_FETCH":
            logger.info(f"链上获取成功: {token_address_cs} -> Sym: {result_data.get('symbol')}, Dec: {result_data.get('decimals')}")
            await redis_manager.cache_token_info(token_address_cs, result_data)

        future.set_result(result_data)

    except Exception as e_leader:
        logger.error(f"在途请求的领导者任务 {token_address_cs} 失败: {e_leader}", exc_info=True)
        error_result = {
            "address": token_address_cs, # 确保 address 字段存在
            "symbol": "LEADER_TASK_ERROR", 
            "decimals": None, 
            "name": "LEADER_TASK_ERROR"
        }
        result_data = error_result
        if not future.done():
            future.set_result(error_result)
    finally:
        async with _pending_requests_lock:
            if token_address_cs in _pending_token_info_requests:
                del _pending_token_info_requests[token_address_cs]
        logger.debug(f"{token_address_cs} 的在途请求处理完毕，已从字典移除。")

    # --- 最终步骤：更新内存缓存并返回，增加健壮性检查 ---
    async with cache_lock:
        if result_data is None:
            # 这是一个理论上不应该发生的路径，但为了防止上层调用出错，我们提供一个备用值
            result_data = {
                "address": token_address_cs,
                "symbol": "UNEXPECTED_NONE", 
                "decimals": None, 
                "name": "UNEXPECTED_NONE"
            }
        known_tokens_cache[token_address_cs] = result_data
        
    return result_data
'''
async def get_token_info(
    token_address_cs: str,
    w3a_for_construction: "AsyncWeb3",
    known_tokens_cache: dict[str, dict[str, Any]],
    cache_lock: asyncio.Semaphore,
    erc20_abi_fragment: List[Dict[str, Any]],
    # --- 修改点2：修改函数签名，接收 learning_queue ---
    learning_queue: Optional[asyncio.Queue[str]] = None,
    force_rpc: bool = False
) -> Dict[str, Any]:
    """
    获取代币信息。
    - 如果 force_rpc=False (默认, 由 Decoder 调用):
      只查缓存。如果找不到，返回默认值，并将地址通过传入的 learning_queue 提交。
    - 如果 force_rpc=True (由 Learner 调用):
      直接从链上获取并更新缓存。
    """
    
    # Learner 在调用时，应传递 learning_queue=None，因为它自己不产生学习任务
    if force_rpc:
        # --- 强制RPC路径 (由 Learner 调用) ---
        async with _pending_requests_lock:
            if token_address_cs in _pending_token_info_requests:
                return await _pending_token_info_requests[token_address_cs]
            future = asyncio.get_running_loop().create_future()
            _pending_token_info_requests[token_address_cs] = future
        
        result_data = None
        try:
            logger.debug(f"Learner 开始从链上获取 {token_address_cs} 的信息...")
            token_data_to_cache: Dict[str, Any] = {
                "address": token_address_cs,
                "symbol": "ERROR_FETCH",
                "decimals": None,
                "name": "ERROR_FETCH_NAME"
            }
            
            async def _fetch_symbol_lambda(w3a_inst: "AsyncWeb3") -> str:
                return await w3a_inst.eth.contract(
                    address=token_address_cs, 
                    abi=erc20_abi_fragment
                ).functions.symbol().call()
            
            async def _fetch_decimals_lambda(w3a_inst: "AsyncWeb3") -> int:
                return await w3a_inst.eth.contract(
                    address=token_address_cs, 
                    abi=erc20_abi_fragment
                ).functions.decimals().call()
            
            tasks = [
                rpc_dispatcher.schedule_rpc(f, d) 
                for f, d in [
                    (_fetch_symbol_lambda, f"symbol@{token_address_cs[:10]}"),
                    (_fetch_decimals_lambda, f"decimals@{token_address_cs[:10]}")
                ]
            ]
            results = await asyncio.gather(*tasks, return_exceptions=True)
            symbol_result, decimals_result = results[0], results[1]

            if not isinstance(symbol_result, Exception) and isinstance(symbol_result, str):
                token_data_to_cache["symbol"] = symbol_result
            if not isinstance(decimals_result, Exception) and isinstance(decimals_result, int):
                token_data_to_cache["decimals"] = decimals_result
            
            if token_data_to_cache["symbol"] != "ERROR_FETCH":
                token_data_to_cache["name"] = token_data_to_cache["symbol"]
                logger.info(
                    f"链上学习成功: {token_address_cs} -> Sym: {token_data_to_cache['symbol']}, Dec: {token_data_to_cache['decimals']}"
                )
                await redis_manager.cache_token_info(token_address_cs, token_data_to_cache)
                async with cache_lock:
                    known_tokens_cache[token_address_cs] = token_data_to_cache
            
            result_data = token_data_to_cache
            future.set_result(result_data)
        except Exception as e_leader:
            error_result: Dict[str, Any] = {
                "address": token_address_cs,
                "symbol": "LEARN_ERROR",
                "decimals": None,
                "name": "LEARN_ERROR"
            }
            result_data = error_result
            if not future.done():
                future.set_result(error_result)
            logger.error(f"学习者任务 {token_address_cs} 失败: {e_leader}", exc_info=True)
        finally:
            async with _pending_requests_lock:
                if token_address_cs in _pending_token_info_requests:
                    del _pending_token_info_requests[token_address_cs]
        return result_data

    else:
        # --- 默认路径 (由 Decoder 调用，追求速度) ---
        async with cache_lock:
            if token_address_cs in known_tokens_cache:
                return known_tokens_cache[token_address_cs]
        
        cached_from_redis = await redis_manager.get_cached_token_info(token_address_cs)
        if cached_from_redis:
            async with cache_lock:
                known_tokens_cache[token_address_cs] = cached_from_redis
            return cached_from_redis
            
        else:
            default_info: Dict[str, Any] = {
                "address": token_address_cs,
                "symbol": "UNKNOWN",
                "decimals": 18,
                "name": "Learning..."
            }
            async with cache_lock:
                if token_address_cs not in known_tokens_cache:
                    known_tokens_cache[token_address_cs] = default_info
                    # --- 修改点3：使用传递进来的 learning_queue ---
                    if learning_queue is not None:
                        try:
                            learning_queue.put_nowait(token_address_cs)
                        except asyncio.QueueFull:
                            logger.warning(f"学习队列已满，无法添加新代币: {token_address_cs}")
            return default_info
    
    
# --- format_wallet_hit 函数 (保持不变) ---
def format_wallet_hit(wallet_address: str, event_type: str, details: str):
    """格式化并打印钱包命中信息。"""
    logger.info(f"--- 命中钱包 [{wallet_address}] ---")
    logger.info(f"  类型: {event_type}")
    logger.info(f"  时间: {time.strftime('%Y-%m-%d %H:%M:%S')}")
    logger.info(f"  详情: {details}")
    logger.info(f"--------------------------------------")
    
    
async def add_to_set(set_key: str, value: str):
    """向一个 Redis Set 中添加一个或多个成员。"""
    try:
        r = await get_redis_connection()
        await r.sadd(set_key, value)
        logger.debug(f"已将 '{value}' 添加到 Redis Set '{set_key}'")
    except (redis_exceptions.ConnectionError, redis_exceptions.TimeoutError) as e:
        logger.error(f"向 Redis Set '{set_key}' 添加值时出错: {e}")