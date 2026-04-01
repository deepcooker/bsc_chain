# blockchain_monitor/persistence/redis_manager.py

import asyncio
import orjson
import logging
from typing import Optional, Dict, Any, List, Tuple

import redis.asyncio as redis_asyncio_client
from redis import exceptions as redis_exceptions

# 动态导入config，使其在任何地方都能运行
try:
    from .. import config
except ImportError:
    import sys, os
    sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..')))
    from blockchain_monitor import config

logger = logging.getLogger(__name__)

# --- Redis Key 定义 ---
TOKEN_INFO_CACHE_PREFIX = "token_info:"
PAIR_DETAILS_CACHE_PREFIX = "pair_details:"
PAIR_STATE_CACHE_PREFIX = getattr(config, 'PAIR_STATE_CACHE_PREFIX', "pair_state:")

# --- 全局实例和锁 ---
_redis_client_instance: Optional[redis_asyncio_client.Redis] = None
_redis_connection_lock = asyncio.Lock()
REDIS_OP_SEMAPHORE = asyncio.Semaphore(50) # 保留您已有的并发控制

# --- 连接管理 ---
async def connect_redis():
    """建立或验证到Redis的连接。"""
    global _redis_client_instance
    async with _redis_connection_lock:
        if _redis_client_instance:
            try:
                if await _redis_client_instance.ping():
                    logger.debug("Redis 客户端已存在且连接正常。")
                    return
            except Exception as e:
                logger.warning(f"现有 Redis 客户端 ping 失败: {e}. 尝试重新创建。")
                await close_redis_connection() # 调用已有的关闭函数来清理

        logger.info(f"正在连接到 Redis: {config.REDIS_HOST}:{config.REDIS_PORT}")
        try:
            # decode_responses=False 是 orjson 的最佳实践，直接处理 bytes
            _redis_client_instance = redis_asyncio_client.Redis.from_url(
                f"redis://{config.REDIS_HOST}:{config.REDIS_PORT}/{config.REDIS_DB_MAIN}",
                max_connections=100,
                decode_responses=False 
            )
            await _redis_client_instance.ping()
            logger.info("成功连接到 Redis。")
        except Exception as e:
            logger.critical(f"连接 Redis 失败: {e}", exc_info=True)
            _redis_client_instance = None
            raise

async def get_redis_connection() -> redis_asyncio_client.Redis:
    """获取一个可用的Redis连接实例。"""
    if _redis_client_instance is None:
        await connect_redis()
    if _redis_client_instance is None: # 再次检查
        raise redis_exceptions.ConnectionError("无法获取 Redis 连接。")
    return _redis_client_instance

async def close_redis_connection():
    """关闭Redis连接。"""
    global _redis_client_instance
    # 【修改】稍微调整关闭逻辑，确保线程安全和实例清理
    if _redis_client_instance:
        client_to_close = _redis_client_instance
        _redis_client_instance = None # 先将全局实例置空
        try:
            await client_to_close.aclose()
            logger.info("Redis 客户端连接池已关闭。")
        except Exception as e:
            logger.error(f"关闭 Redis 连接池时发生错误: {e}")


# --- Redis Stream 操作 ---

async def stream_add_raw(stream_key: str, data: Dict[bytes, bytes]):
    """
    向Stream添加已经是 bytes 格式的消息。
    这是最高效的方式，供 Fetcher 调用。
    """
    async with REDIS_OP_SEMAPHORE:
        try:
            r = await get_redis_connection()
            await r.xadd(stream_key, data)
        except Exception as e:
            logger.error(f"向Stream '{stream_key}' 添加原始数据失败: {e}", exc_info=True)
            raise

async def stream_create_group(stream_key: str, group_name: str):
    """确保消费者组存在。如果Stream不存在，会自动创建。"""
    async with REDIS_OP_SEMAPHORE:
        try:
            r = await get_redis_connection()
            await r.xgroup_create(stream_key, group_name, id='0', mkstream=True)
            logger.info(f"消费者组 '{group_name}' on stream '{stream_key}' 已确保存在。")
        except redis_exceptions.ResponseError as e:
            if "BUSYGROUP Consumer Group name already exists" in str(e):
                logger.debug(f"消费者组 '{group_name}' on stream '{stream_key}' 已存在。")
            else:
                logger.error(f"创建消费者组 '{group_name}' 失败: {e}", exc_info=True)
                raise

async def stream_read_group(
    stream_key: str,
    group_name: str,
    consumer_name: str,
    count: int = 1,
    block_ms: int = 5000
) -> Optional[List[Tuple[bytes, Dict[bytes, bytes]]]]:
    """
    从消费者组读取消息。返回原始的 bytes，让调用者（Decoder）来解析。
    【修改】调整了返回值类型和错误处理逻辑。
    """
    async with REDIS_OP_SEMAPHORE:
        try:
            r = await get_redis_connection()
            # XREADGROUP 返回格式: [[b'stream_key', [(b'msg_id', {b'field': b'value'})]]]
            messages = await r.xreadgroup(
                group_name, consumer_name, {stream_key: '>'}, count=count, block=block_ms
            )
            if not messages:
                return None
            
            # 提取特定stream的消息列表并返回
            return messages[0][1]
        except redis_exceptions.ConnectionError as e:
            logger.error(f"读取Stream '{stream_key}' 时连接错误: {e}")
            # 重新抛出，让上层处理重连逻辑
            raise
        except Exception as e:
            logger.error(f"读取Stream '{stream_key}' 时发生未知错误: {e}", exc_info=True)
            return None

# 【修改点】: 修改 stream_ack 函数以接受多个 message_id
async def stream_ack(stream_key: str, group_name: str, *message_ids: str):
    """
    确认一个或多个消息已被成功处理。
    使用 *message_ids 来接收任意数量的位置参数。
    """
    if not message_ids:
        return
        
    async with REDIS_OP_SEMAPHORE:
        try:
            r = await get_redis_connection()
            # r.xack 可以一次接收多个 ID，正好与 *message_ids 匹配
            await r.xack(stream_key, group_name, *message_ids)
        except Exception as e:
            # 将 message_ids 转换为字符串以便日志记录
            ids_str = ", ".join(message_ids)
            logger.error(f"确认消息 '{ids_str}' on stream '{stream_key}' 失败: {e}", exc_info=True)


# --- 缓存操作 (您的版本已经很好，几乎无需改动) ---
# (此处省略 get_cached_token_info, cache_token_info 等函数，它们与您提供的版本一致)
async def get_cached_token_info(token_address_cs: str) -> Optional[Dict[str, Any]]:
    async with REDIS_OP_SEMAPHORE:
        try:
            r = await get_redis_connection()
            cache_key = f"{TOKEN_INFO_CACHE_PREFIX}{token_address_cs.lower()}"
            cached_data_bytes = await r.get(cache_key)
            if cached_data_bytes:
                return orjson.loads(cached_data_bytes)
            return None
        except Exception as e:
            logger.error(f"获取代币 {token_address_cs} 缓存时出错: {e}")
            return None

async def cache_token_info(token_address_cs: str, token_info: Dict[str, Any], ex_seconds: int = 3600 * 24 * 7):
    async with REDIS_OP_SEMAPHORE:
        try:
            r = await get_redis_connection()
            cache_key = f"{TOKEN_INFO_CACHE_PREFIX}{token_address_cs.lower()}"
            await r.set(cache_key, orjson.dumps(token_info), ex=ex_seconds)
            logger.info(f"已缓存代币信息到 Redis: {token_address_cs}")
        except Exception as e:
            logger.error(f"缓存代币 {token_address_cs} 信息时出错: {e}")
            
# 【修改点 1】: 新增 add_to_set 函数
async def add_to_set(set_key: str, value: str):
    """
    向一个 Redis Set 中添加一个成员。
    """
    async with REDIS_OP_SEMAPHORE:
        try:
            r = await get_redis_connection()
            # SADD 命令接受字符串或字节。因为 decode_responses=False，我们需要编码。
            await r.sadd(set_key.encode('utf-8'), value.encode('utf-8'))
            logger.debug(f"已将 '{value}' 添加到 Redis Set '{set_key}'")
        except Exception as e:
            logger.error(f"向 Redis Set '{set_key}' 添加值 '{value}' 时出错: {e}", exc_info=True)
            raise
            
            
            

# --- 监控函数 ---

async def get_stream_info(stream_key: str) -> str:
    """获取Stream的摘要信息，用于监控。"""
    async with REDIS_OP_SEMAPHORE:
        try:
            r = await get_redis_connection()
            info = await r.xinfo_stream(stream_key)
            # 【修改】确保所有 bytes 都被解码为 str
            length = info.get(b'length', b'N/A').decode()
            groups = info.get(b'groups', b'N/A').decode()
            return f"Length:{length}, Groups:{groups}"
        except redis_exceptions.ResponseError:
            return "Stream Not Found"
        except Exception as e:
            return f"Query Error: {e}"

async def get_group_info(stream_key: str, group_name: str) -> str:
    """获取消费者组的摘要信息，用于监控。"""
    async with REDIS_OP_SEMAPHORE:
        try:
            r = await get_redis_connection()
            groups_info = await r.xinfo_groups(stream_key)
            group_info = next((g for g in groups_info if g.get(b'name').decode() == group_name), None)
            if group_info:
                # 【修改】确保所有 bytes 都被解码为 str
                consumers = group_info.get(b'consumers', b'N/A').decode()
                pending = group_info.get(b'pending', b'N/A').decode()
                return f"Consumers:{consumers}, Pending:{pending}"
            return "Group Not Found"
        except redis_exceptions.ResponseError:
            return "Stream Not Found"
        except Exception as e:
            return f"Query Error: {e}"

# ... 您提供的其他函数 (get_cached_pair_token_details, cache_pair_token_details, etc.) 保持不变 ...
# ... 测试函数 _test_redis_manager 也保持不变 ...    


async def get_cached_pair_token_details(pair_address_cs: str) -> Optional[Dict[str, Any]]:
    async with REDIS_OP_SEMAPHORE:
        try:
            r = await get_redis_connection()
            cache_key = f"{PAIR_DETAILS_CACHE_PREFIX}{pair_address_cs.lower()}"
            cached_data_bytes = await r.get(cache_key)
            if cached_data_bytes:
                data = orjson.loads(cached_data_bytes)
                # 简单的结构校验
                if isinstance(data, dict) and "token0" in data and "token1" in data:
                    return data
                logger.warning(f"Redis 中 Pair {pair_address_cs} 的缓存数据结构不符合预期。")
                await r.delete(cache_key)
            return None
        except Exception as e:
            logger.error(f"获取 Pair {pair_address_cs} 详情时出错: {e}")
            return None

async def cache_pair_token_details(pair_address_cs: str, pair_details: Dict[str, Any], ex_seconds: int = 3600 * 24 * 30):
    async with REDIS_OP_SEMAPHORE:
        try:
            r = await get_redis_connection()
            cache_key = f"{PAIR_DETAILS_CACHE_PREFIX}{pair_address_cs.lower()}"
            await r.set(cache_key, orjson.dumps(pair_details), ex=ex_seconds)
            logger.info(f"已缓存 Pair 详情到 Redis: {pair_address_cs}")
        except Exception as e:
            logger.error(f"缓存 Pair {pair_address_cs} 详情时出错: {e}")

# --- +++ 修改点3：确保此函数也被信号量包裹 +++ ---
async def get_pair_state_from_redis(pair_address_cs: str) -> Optional[Dict[str, Any]]:
    async with REDIS_OP_SEMAPHORE:
        try:
            r = await get_redis_connection()
            cache_key = f"{PAIR_STATE_CACHE_PREFIX}{pair_address_cs.lower()}"
            cached_data_bytes = await r.hgetall(cache_key)
            if cached_data_bytes:
                # hgetall 返回的是 bytes:bytes 字典，需要解码
                return {k.decode('utf-8'): v.decode('utf-8') for k, v in cached_data_bytes.items()}
            return None
        except Exception as e:
            logger.error(f"获取 Pair {pair_address_cs} 状态时出错: {e}")
            return None

async def update_pair_state_in_redis(pair_address_cs: str, state_data: Dict[str, Any], ex_seconds: Optional[int] = 3600 * 24 * 7):
    async with REDIS_OP_SEMAPHORE:
        try:
            r = await get_redis_connection()
            cache_key = f"{PAIR_STATE_CACHE_PREFIX}{pair_address_cs.lower()}"
            # --- +++ 修改点4：使用 hset 替代废弃的 hmset +++ ---
            await r.hset(cache_key, mapping=state_data)
            if ex_seconds:
                await r.expire(cache_key, ex_seconds)
            logger.info(f"已更新 Pair 状态到 Redis: {pair_address_cs}")
        except Exception as e:
            logger.error(f"更新 Pair {pair_address_cs} 状态时出错: {e}")
            
            
# --- 测试连接和基本操作 (与你提供的一致，但异常捕获已更新) ---
async def _test_redis_manager():
    logging.basicConfig(
        level=logging.DEBUG,
        format='%(asctime)s - %(name)s [%(levelname)s] - %(filename)s:%(lineno)d - %(message)s'
    )
    logger.info("开始 Redis Manager 测试...")
    try:
        await connect_redis()
        r = await get_redis_connection()

        # Test token info cache
        test_token_addr = "0x1234567890123456789012345678901234567890"
        test_token_data = {"symbol": "TST", "decimals": 18, "name": "Test Token"}
        await r.delete(f"{TOKEN_INFO_CACHE_PREFIX}{test_token_addr.lower()}")
        await r.delete(f"{PAIR_DETAILS_CACHE_PREFIX}{test_token_addr.lower()}")
        await r.delete(f"{PAIR_STATE_CACHE_PREFIX}{test_token_addr.lower()}")

        cached_before = await get_cached_token_info(test_token_addr)
        logger.info(f"测试代币缓存 (之前): {test_token_addr} -> {cached_before}")
        await cache_token_info(test_token_addr, test_token_data, ex_seconds=60)
        cached_after = await get_cached_token_info(test_token_addr)
        logger.info(f"测试代币缓存 (之后): {test_token_addr} -> {cached_after}")
        assert cached_after == test_token_data, "代币信息缓存读写不一致"

        # Test pair details cache
        test_pair_details_addr = "0xabcdefabcdefabcdefabcdefabcdefabcdefabcd"
        test_pair_details_data = {
            "token0": {"address": "0xt0...", "symbol": "TKA", "decimals": 18},
            "token1": {"address": "0xt1...", "symbol": "TKB", "decimals": 6}
        }
        await r.delete(f"{TOKEN_INFO_CACHE_PREFIX}{test_pair_details_addr.lower()}")
        await r.delete(f"{PAIR_DETAILS_CACHE_PREFIX}{test_pair_details_addr.lower()}")
        await r.delete(f"{PAIR_STATE_CACHE_PREFIX}{test_pair_details_addr.lower()}")

        cached_pair_details_before = await get_cached_pair_token_details(test_pair_details_addr)
        logger.info(f"测试Pair详情缓存 (之前): {test_pair_details_addr} -> {cached_pair_details_before}")
        await cache_pair_token_details(test_pair_details_addr, test_pair_details_data, ex_seconds=60)
        cached_pair_details_after = await get_cached_pair_token_details(test_pair_details_addr)
        logger.info(f"测试Pair详情缓存 (之后): {test_pair_details_addr} -> {cached_pair_details_after}")
        assert cached_pair_details_after == test_pair_details_data, "Pair详情缓存读写不一致"

        # Test Pair State
        test_pair_state_addr = "0xfedcbafedcbafedcbafedcbafedcbafedcba"
        test_pair_state_data = {
            "reserve0": 1000 * (10**18),
            "reserve1": 2000 * (10**6),
            "price_t0_t1": 0.5,
            "price_t1_t0": 2.0,
            "token0_symbol": "SYM0",
            "token1_symbol": "SYM1",
            "token0_decimals": 18,
            "token1_decimals": 6,
            "token0_address": "0xaddrt0",
            "token1_address": "0xaddrt1",
            "last_sync_timestamp": 1678886400,
            "last_sync_tx_hash": "0xtxsync123"
        }
        await r.delete(f"{TOKEN_INFO_CACHE_PREFIX}{test_pair_state_addr.lower()}")
        await r.delete(f"{PAIR_DETAILS_CACHE_PREFIX}{test_pair_state_addr.lower()}")
        await r.delete(f"{PAIR_STATE_CACHE_PREFIX}{test_pair_state_addr.lower()}")

        cached_state_before = await get_pair_state_from_redis(test_pair_state_addr)
        logger.info(f"测试Pair状态缓存 (之前): {test_pair_state_addr} -> {cached_state_before}")
        await update_pair_state_in_redis(test_pair_state_addr, test_pair_state_data, ex_seconds=60)
        cached_state_after = await get_pair_state_from_redis(test_pair_state_addr)
        logger.info(f"测试Pair状态缓存 (之后): {test_pair_state_addr} -> {cached_state_after}")
        assert cached_state_after is not None
        assert cached_state_after['reserve0'] == test_pair_state_data['reserve0']
        assert cached_state_after['price_t0_t1'] == test_pair_state_data['price_t0_t1']
        assert cached_state_after['token0_symbol'] == test_pair_state_data['token0_symbol']
        assert cached_state_after['last_sync_tx_hash'] == test_pair_state_data['last_sync_tx_hash']

        logger.info("Redis Manager 测试成功完成。")

    except ConnectionRefusedError:  # Python built-in
        logger.error("Redis Manager 测试失败: 连接被拒绝。请确保 Redis 服务器正在运行并配置正确。")
    except redis_exceptions.RedisError as e_redis_test:  # Catch generic RedisError from the alias
        logger.error(f"Redis Manager 测试失败: Redis特定错误 - {type(e_redis_test).__name__}: {e_redis_test}。")
    except AssertionError as e_assert:
        logger.error(f"Redis Manager 测试断言失败: {e_assert}")
    except Exception as e:
        logger.error(f"Redis Manager 测试中发生未知错误: {e}", exc_info=True)
    finally:
        await close_redis_connection()


if __name__ == '__main__':
    asyncio.run(_test_redis_manager())
    
                