# 示例：一个简单的 Python 脚本查询 Redis
import asyncio
import json
from blockchain_monitor.persistence import redis_manager # 确保路径正确
from blockchain_monitor import config # 确保路径正确

async def inspect_redis_data():
    await redis_manager.connect_redis()
    r = await redis_manager.get_redis_connection()

    print("--- Token Info Keys ---")
    async for key in r.scan_iter(match=f"{redis_manager.TOKEN_INFO_CACHE_PREFIX}*"):
        print(f"Key: {key}")
        value_json = await r.get(key)
        if value_json:
            try:
                print(f"  Value: {json.loads(value_json)}")
            except json.JSONDecodeError:
                print(f"  Value (raw, JSON decode error): {value_json}")
        else:
            print("  Value: None")
    
    print("\n--- Pair Details Keys ---")
    async for key in r.scan_iter(match=f"{redis_manager.PAIR_DETAILS_CACHE_PREFIX}*"):
        print(f"Key: {key}")
        value_json = await r.get(key)
        if value_json:
            try:
                print(f"  Value: {json.loads(value_json)}")
            except json.JSONDecodeError:
                print(f"  Value (raw, JSON decode error): {value_json}")
        else:
            print("  Value: None")

    print("\n--- Pair State Keys ---")
    async for key in r.scan_iter(match=f"{redis_manager.PAIR_STATE_CACHE_PREFIX}*"):
        print(f"Key: {key}")
        value_dict = await r.hgetall(key)
        if value_dict:
            # 尝试将数值型字符串转回数字以便阅读，但要注意原始存储就是字符串
            processed_value_dict = {}
            for k, v_str in value_dict.items():
                try:
                    processed_value_dict[k] = int(v_str)
                except ValueError:
                    try:
                        processed_value_dict[k] = float(v_str)
                    except ValueError:
                        processed_value_dict[k] = v_str #保持原样
            print(f"  Value: {processed_value_dict}")
        else:
            print("  Value: None")

    await redis_manager.close_redis_connection()

if __name__ == "__main__":
    # 确保 config.py 中的 Redis 配置正确
    # logging.basicConfig(level=logging.INFO) # 可选，看 redis_manager 的日志
    asyncio.run(inspect_redis_data())