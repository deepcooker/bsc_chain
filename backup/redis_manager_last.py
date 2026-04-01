# blockchain_monitor/persistence/redis_manager.py

import asyncio
import orjson
import logging
from typing import Optional, Dict, Any, List, Tuple
# 确保在文件顶部添加这些导入
from web3.datastructures import AttributeDict

import redis.asyncio as redis_asyncio_client
from redis import exceptions as redis_exceptions

try:
    from blockchain_monitor import config
except ImportError:
    import sys
    import os
    current_dir = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.dirname(os.path.dirname(current_dir))
    if project_root not in sys.path:
        sys.path.insert(0, project_root)
    from blockchain_monitor import config
    
# +++ 新增：导入 HexBytes 用于类型检查 +++
from hexbytes import HexBytes

logger = logging.getLogger(__name__)

# --- Redis Key 前缀 ---
TOKEN_INFO_CACHE_PREFIX = "token_info:"
PAIR_DETAILS_CACHE_PREFIX = "pair_details:"
PAIR_STATE_CACHE_PREFIX = getattr(config, 'PAIR_STATE_CACHE_PREFIX', "pair_state:")

_redis_client_instance: Optional[redis_asyncio_client.Redis] = None
_redis_connection_lock = asyncio.Lock()

# --- +++ 修改点1：全局 Redis 操作信号量 +++ ---
# 限制并发访问Redis，防止连接数过多
REDIS_OP_SEMAPHORE = asyncio.Semaphore(50)


def orjson_default(obj):
    if isinstance(obj, HexBytes):
        return obj.hex()
    # 对于 orjson 不认识的其他类型，让它抛出 TypeError
    raise TypeError



async def connect_redis():
    global _redis_client_instance
    async with _redis_connection_lock:
        if _redis_client_instance is not None:
            try:
                if await _redis_client_instance.ping():
                    logger.info("Redis 客户端已存在且连接正常。")
                    return
            except Exception as e:
                logger.warning(f"现有 Redis 客户端 ping 失败: {e}. 尝试重新创建。")
                if _redis_client_instance: await _redis_client_instance.aclose()
                _redis_client_instance = None

        if _redis_client_instance is None:
            logger.info(f"正在连接到 Redis: {config.REDIS_HOST}:{config.REDIS_PORT}")
            try:
                # --- +++ 修改点2：使用 orjson 时，decode_responses=False 效率更高 +++ ---
                _redis_client_instance = redis_asyncio_client.Redis.from_url(
                    f"redis://{config.REDIS_HOST}:{config.REDIS_PORT}/{config.REDIS_DB_MAIN}",
                    max_connections=100,
                    decode_responses=False # orjson 直接处理 bytes 性能更好
                )
                await _redis_client_instance.ping()
                logger.info("成功连接到 Redis。")
            except Exception as e:
                logger.error(f"连接 Redis 失败: {e}", exc_info=True)
                _redis_client_instance = None
                raise

async def get_redis_connection() -> redis_asyncio_client.Redis:
    if _redis_client_instance is None:
        await connect_redis()
    if _redis_client_instance is None:
        raise ConnectionError("无法获取 Redis 连接。")
    return _redis_client_instance

async def close_redis_connection():
    global _redis_client_instance
    async with _redis_connection_lock:
        if _redis_client_instance:
            await _redis_client_instance.aclose()
            _redis_client_instance = None
            logger.info("Redis 客户端已关闭。")

# --- 数据缓存操作函数 (全部使用信号量控制并发) ---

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

# --- +++ 修改点3：确保此函数也被信号量包裹 +++ ---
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

# --- +++ 新增：Redis Stream 操作函数 +++ ---
async def stream_add(stream_key: str, data: Dict[str, Any]):
    """向Stream添加一条消息。数据应已是可序列化的格式。"""
    async with REDIS_OP_SEMAPHORE:
        try:
            r = await get_redis_connection()
            # 现在不需要 default 处理器了，因为数据已经是纯净的
            serialized_data = orjson.dumps(data)
            await r.xadd(stream_key, {"data": serialized_data})
        except Exception as e:
            logger.error(f"向Stream '{stream_key}' 添加数据时失败: {e}", exc_info=True)
            # 在调试时，重新抛出异常以快速定位问题
            raise e

async def stream_create_group(stream_key: str, group_name: str):
    """
    确保消费者组存在。如果Stream不存在，会自动创建。
    """
    try:
        r = await get_redis_connection()
        await r.xgroup_create(stream_key, group_name, id='0', mkstream=True)
        logger.info(f"消费者组 '{group_name}' on stream '{stream_key}' 已确保存在。")
    except redis_exceptions.ResponseError as e:
        if "BUSYGROUP Consumer Group name already exists" in str(e):
            logger.debug(f"消费者组 '{group_name}' on stream '{stream_key}' 已存在。")
        else:
            # 对于其他Redis错误，需要让调用者知道
            logger.error(f"创建消费者组 '{group_name}' 失败: {e}")
            raise

async def stream_read_group(
    stream_key: str,
    group_name: str,
    consumer_name: str,
    count: int = 1,
    block_ms: int = 0
) -> Optional[List[Tuple[str, Dict[str, Any]]]]:
    """从消费者组读取消息并解析"""
    async with REDIS_OP_SEMAPHORE:
        try:
            r = await get_redis_connection()
            messages = await r.xreadgroup(
                group_name, consumer_name, {stream_key: '>'}, count=count, block=block_ms
            )
            
            if not messages:
                return None

            processed_messages = []
            for stream, msg_list in messages:
                for msg_id_bytes, msg_data_bytes in msg_list:
                    try:
                        # 尝试解析数据，假设数据直接包含block_number等字段
                        deserialized_data = {}
                        for k, v in msg_data_bytes.items():
                            # 将字节键转换为字符串，字节值解析为JSON
                            key_str = k.decode('utf-8')
                            try:
                                deserialized_data[key_str] = orjson.loads(v)
                            except:
                                deserialized_data[key_str] = v.decode('utf-8', errors='ignore')
                        
                        # 检查必要字段是否存在
                        if all(k in deserialized_data for k in ["block_number", "block_data", "filtered_logs"]):
                            processed_messages.append((msg_id_bytes.decode(), deserialized_data))
                        else:
                            logger.warning(f"消息 {msg_id_bytes.decode()} 缺少必要字段: {list(deserialized_data.keys())}")
                    
                    except Exception as e:
                        logger.error(f"处理消息 {msg_id_bytes.decode()} 失败: {e}", exc_info=True)
            
            return processed_messages
        except Exception as e:
            logger.error(f"读取Stream失败: {e}", exc_info=True)
            return None


async def stream_ack(stream_key: str, group_name: str, message_id: str):
    """
    确认消息已被成功处理。
    """
    async with REDIS_OP_SEMAPHORE:
        try:
            r = await get_redis_connection()
            await r.xack(stream_key, group_name, message_id)
        except Exception as e:
            logger.error(f"确认消息 '{message_id}' on stream '{stream_key}' 失败: {e}", exc_info=True)

async def get_stream_info(stream_key: str):
    """获取Stream的摘要信息，用于监控"""
    try:
        r = await get_redis_connection()
        info = await r.xinfo_stream(stream_key)
        return f"长度:{info.get('length', 'N/A')}, 组数:{info.get('groups', 'N/A')}"
    except redis_exceptions.ResponseError:
        return "不存在" # Stream 还未被创建
    except Exception:
        return "查询错误"

async def get_group_info(stream_key: str, group_name: str):
    """获取消费者组的摘要信息，用于监控"""
    try:
        r = await get_redis_connection()
        info = await r.xinfo_groups(stream_key)
        group_info = next((g for g in info if g.get('name') == group_name), None)
        if group_info:
            return f"消费者:{group_info.get('consumers', 'N/A')}, 待处理:{group_info.get('pending', 'N/A')}"
        return "组不存在"
    except redis_exceptions.ResponseError:
        return "Stream不存在"
    except Exception:
        return "查询错误"

async def stream_add_json(stream_key: str, data: Dict[str, Any]):
    """向Stream添加JSON数据，彻底解决大整数问题"""
    async with REDIS_OP_SEMAPHORE:
        try:
            r = await get_redis_connection()
            
            # 深度递归处理所有整数，转换为字符串
            def handle_large_integers(obj):
                if isinstance(obj, int):
                    return str(obj)
                elif isinstance(obj, list):
                    return [handle_large_integers(item) for item in obj]
                elif isinstance(obj, dict):
                    return {k: handle_large_integers(v) for k, v in obj.items()}
                return obj
            
            # 处理原始数据中的大整数
            processed_data = handle_large_integers(data)
            
            # 序列化数据，确保键为字符串
            serialized_data = {
                str(k): orjson.dumps(v)
                for k, v in processed_data.items()
            }
            
            await r.xadd(stream_key, serialized_data)
            
        except Exception as e:
            logger.error(f"添加JSON数据失败: {e}", exc_info=True)
            raise

async def stream_add_raw(stream_key: str, data: Dict[bytes, bytes]):
    """向Stream添加已经是 bytes 格式的消息"""
    async with REDIS_OP_SEMAPHORE:
        try:
            r = await get_redis_connection()
            await r.xadd(stream_key, data)
        except Exception as e:
            logger.error(f"向Stream '{stream_key}' 添加原始数据失败: {e}", exc_info=True)
            raise

# --- Pair 实时状态缓存 ---
async def get_pair_state_from_redis(pair_address_cs: str) -> Optional[Dict[str, Any]]:
    try:
        r = await get_redis_connection()
        cache_key = f"{PAIR_STATE_CACHE_PREFIX}{pair_address_cs.lower()}"
        cached_data_dict = await r.hgetall(cache_key)
        if cached_data_dict:
            state = {}
            try:
                state['reserve0'] = int(cached_data_dict.get('reserve0', '0'))
                state['reserve1'] = int(cached_data_dict.get('reserve1', '0'))
                state['price_t0_t1'] = float(cached_data_dict.get('price_t0_t1', '0.0'))
                state['price_t1_t0'] = float(cached_data_dict.get('price_t1_t0', '0.0'))
                state['token0_symbol'] = cached_data_dict.get('token0_symbol')
                state['token1_symbol'] = cached_data_dict.get('token1_symbol')
                state['token0_decimals'] = int(cached_data_dict.get('token0_decimals', '18'))
                state['token1_decimals'] = int(cached_data_dict.get('token1_decimals', '18'))
                state['last_sync_timestamp'] = int(cached_data_dict.get('last_sync_timestamp', '0'))
                state['last_sync_tx_hash'] = cached_data_dict.get('last_sync_tx_hash')
                state['token0_address'] = cached_data_dict.get('token0_address')
                state['token1_address'] = cached_data_dict.get('token1_address')
                logger.debug(
                    f"Redis 缓存命中 (Pair状态): {pair_address_cs} -> Reserves: ({state['reserve0']}, {state['reserve1']})"
                )
                return state
            except (ValueError, TypeError) as e_conv:
                logger.warning(
                    f"Redis 中 Pair {pair_address_cs} 状态数据类型转换失败: {e_conv}. Data: {cached_data_dict}"
                )
                await r.delete(cache_key)
                return None
        logger.debug(f"Redis 缓存未命中 (Pair状态): {pair_address_cs}")
        return None
    except (redis_exceptions.ConnectionError, redis_exceptions.TimeoutError, ConnectionRefusedError) as e:  # 使用导入的别名
        logger.error(f"获取 Pair {pair_address_cs} 状态的 Redis 缓存时连接错误: {e}")
        return None
    except Exception as e_get_state:
        logger.error(f"获取 Pair {pair_address_cs} 状态的 Redis 缓存时发生未知错误: {type(e_get_state)} - {e_get_state}", exc_info=True)
        return None


async def update_pair_state_in_redis(pair_address_cs: str, state_data: Dict[str, Any], ex_seconds: Optional[int] = 3600 * 24 * 7):
    required_keys = ['reserve0', 'reserve1', 'price_t0_t1', 'price_t1_t0', 'last_sync_timestamp']
    if not all(key in state_data for key in required_keys):
        logger.warning(
            f"尝试更新 Pair {pair_address_cs} 状态时数据不完整，缺少必要字段。需要: {required_keys}，得到: {list(state_data.keys())}"
        )
        return
    try:
        r = await get_redis_connection()
        cache_key = f"{PAIR_STATE_CACHE_PREFIX}{pair_address_cs.lower()}"
        mapping_to_set = {k: str(v) for k, v in state_data.items() if v is not None}
        if not mapping_to_set:
            logger.warning(
                f"Pair {pair_address_cs} 状态更新数据转换后为空，不执行 Redis 更新。原始数据: {state_data}"
            )
            return
        async with r.pipeline() as pipe:
            pipe.hmset(cache_key, mapping_to_set)
            if ex_seconds is not None and ex_seconds > 0:
                pipe.expire(cache_key, ex_seconds)
            await pipe.execute()
        logger.info(
            f"已更新 Pair 状态到 Redis: {pair_address_cs} (Reserves: ({state_data.get('reserve0')}, {state_data.get('reserve1')}), Price T0/T1: {state_data.get('price_t0_t1', 'N/A')})"
        )
    except (redis_exceptions.ConnectionError, redis_exceptions.TimeoutError, ConnectionRefusedError) as e:  # 使用导入的别名
        logger.error(f"更新 Pair {pair_address_cs} 状态到 Redis 时连接错误: {e}")
    except Exception as e_update_state:
        logger.error(f"更新 Pair {pair_address_cs} 状态到 Redis 时发生未知错误: {type(e_update_state)} - {e_update_state}", exc_info=True)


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