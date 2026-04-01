# scripts/populate_token_cache.py

import asyncio
import orjson as json
import logging
import os
from redis.asyncio import Redis

# 配置
REDIS_HOST = 'localhost'
REDIS_PORT = 6379
REDIS_DB = 0  # 与主程序使用的DB一致
TOKEN_INFO_CACHE_PREFIX = "token_info:"

# --- 修改：从本地文件读取 ---
# 假设 'pancakeswap-extended.json' 文件与此脚本在同一目录
# os.path.dirname(__file__) 获取当前脚本所在的目录
# os.path.abspath() 确保我们得到的是绝对路径
LOCAL_TOKEN_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'pancakeswap-extended.json')

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def read_token_list_from_file():
    """从本地JSON文件中读取代币列表。"""
    if not os.path.exists(LOCAL_TOKEN_FILE):
        logging.error(f"错误：代币列表文件未找到！路径: {LOCAL_TOKEN_FILE}")
        return []
    
    try:
        with open(LOCAL_TOKEN_FILE, 'r', encoding='utf-8') as f:
            data = json.loads(f.read())
            return data.get('tokens', [])
    except json.JSONDecodeError as e:
        logging.error(f"解析JSON文件失败: {e}")
        return []
    except Exception as e:
        logging.error(f"读取文件时发生未知错误: {e}")
        return []

async def main():
    redis_client = Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True)
    
    logging.info(f"正在从本地文件 {LOCAL_TOKEN_FILE} 读取代币列表...")
    tokens = read_token_list_from_file()
    
    if not tokens:
        logging.error("未能从本地文件获取到代币，程序退出。")
        await redis_client.close()
        return

    logging.info(f"获取到 {len(tokens)} 个代币，准备写入 Redis...")
    
    # 使用 Redis Pipeline 进行批量写入
    pipe = redis_client.pipeline()
    count = 0
    for token in tokens:
        if 'address' in token and 'symbol' in token and 'decimals' in token:
            # 地址转换为小写，作为统一的key
            address = token['address'].lower()
            key = f"{TOKEN_INFO_CACHE_PREFIX}{address}"
            value = {
                "symbol": token['symbol'],
                "decimals": token['decimals'],
                "name": token.get('name', token['symbol'])
            }
            # 使用 orjson.dumps 将字典序列化为字节串
            pipe.set(key, json.dumps(value))
            count += 1
            if count % 1000 == 0:
                logging.info(f"已准备 {count} 个代币...")

    logging.info(f"准备执行 {count} 次写入操作...")
    try:
        await pipe.execute()
        logging.info(f"成功将 {count} 个代币信息写入 Redis！")
    except Exception as e:
        logging.error(f"写入 Redis 时发生错误: {e}", exc_info=True)
    finally:
        await redis_client.close()
        logging.info("Redis 连接已关闭。")

if __name__ == "__main__":
    # 确保依赖已安装: pip install redis orjson
    asyncio.run(main())