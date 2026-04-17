# blockchain_monitor/config.py

# --- WebSocket Node Configuration ---
QUIKNODE_WSS_URL = 'wss://late-fabled-putty.bsc.quiknode.pro/ef6b9cf921c36d2dbf3b96528303ff6bbc40edf3/' # 你的WSS URL
QUIKNODE_HTTPS_URL = 'https://late-fabled-putty.bsc.quiknode.pro/ef6b9cf921c36d2dbf3b96528303ff6bbc40edf3/' 

# --- RPC Dispatcher Configuration ---
# 这些是 rpc_dispatcher.py 中会用到的，如果 main_monitor.py 传递了这些值
# 你可以在这里定义它们，或者让 rpc_dispatcher.py 使用其内部的默认值
#NUM_RPC_WORKERS_CONFIG = 15              # 并发执行 RPC 的 worker 数量
#RPC_QUEUE_SIZE_CONFIG = 5000             # RPC 请求队列的最大容量
#TARGET_RPS_CONFIG = 100                  # 目标总 RPS (若使用 aiolimiter)  quidenode125rps







NUM_DECODER_PROCESSES = 6 # 假设我们最终会启动6个Decoder进程
TOTAL_RPS_LIMIT = 120 # QuickNode的限制是125，我们留一点余量

# --- RPC Dispatcher Configuration ---
# 每个进程的目标RPS = 总限制 / 进程总数 (这里简单地除以Decoder数量)
TARGET_RPS_CONFIG = TOTAL_RPS_LIMIT / NUM_DECODER_PROCESSES # 结果是 20
NUM_RPC_WORKERS_CONFIG = 25
RPC_QUEUE_SIZE_CONFIG = 5000

# --- Wallets to Monitor ---
# 示例钱包地址，你可以从环境变量、文件或其他配置源加载这些地址
WALLETS_TO_MONITOR_RAW: list[str] = [
    "0xa10d84B6f4ba97f26C3c0E2710aC2444d8a501FB",
    "0x3e8f9370df594e82c9bf5f6cf43ec410fb9d9f8a",
    "0x0fb48ea657dc1fd582765d25b2cd46a80e627a01",
    "0x92be1f0f31be4d82435f9c6Cd35095F9C4DE1f75",
]
WALLETS_TO_MONITOR_CHECKSUM: list[str] = [] # 将在程序启动时填充
# +++ 新增：用于存储新发现的DEX交易对的Redis Key +++


# --- Polling Intervals ---
BNB_BALANCE_POLL_INTERVAL_SECONDS = 60
ERC20_EVENT_POLL_INTERVAL_SECONDS = 10 # <--- 确保这个变量名被定义并赋值

# --- WebSocket Connection Parameters (直接传递给 websockets.connect 的参数) ---
WEBSOCKET_CONNECT_KWARGS = {
    'ping_interval': None,  # <--- 禁用客户端主动PING
    'ping_timeout': 60,   # <--- 如果服务器PING我们，等待PONG的最长时间
    'max_size': None,     # WebSocket消息的最大大小 (None为默认值)
    'open_timeout':  2**24,   # 建立WebSocket连接的超时时间（秒）
    # 'close_timeout': 10, # 可选：关闭连接的超时，通常不需要显式设置
}



# PersistentConnectionProvider 的参数
PERSISTENT_PROVIDER_KWARGS = {
    'request_timeout': 45.0, # RPC请求的默认超时时间
    # 'subscription_response_queue_size': 500, # 可以保持默认
    # 'silence_listener_task_exceptions': False, # 保持默认，以便看到错误
    # 'max_connection_retries': 5, # 保持默认
}
# --- Redis Configuration (占位) ---
REDIS_HOST = 'localhost'
REDIS_PORT = 6379
REDIS_DB_MAIN = 0 # 主数据，如最后处理区块号、钱包余额等
REDIS_DB_TOKEN_INFO = 1 # 代币信息缓存

# --- MySQL Configuration (占位) ---
mysql_host = "rm-bp193qq9h865dwnta5o.mysql.rds.aliyuncs.com"
mysql_port = 3629
mysql_user = "city_walk"
mysql_password = "qEqMKAtqBgmOLc2KK9F9"
mysql_database = "city_walk"





# --- Logging Configuration ---
LOG_LEVEL = "INFO" # DEBUG, INFO, WARNING, ERROR, CRITICAL

# --- Event Signatures (可以移到 event_definitions.py，但在这里放一些也行) ---
# ERC20 Transfer Event Signature
ERC20_TRANSFER_SIGNATURE_HEX = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"

# --- Other Configurations ---
# 例如，你关心的DEX Factory地址或特定的Pair地址
# KNOWN_PANCAKE_FACTORY_V2 = "0xcA143Ce32Fe78f1f7019d7d551a6402fC5350c73"
# MONITORED_PAIRS = {
# "0xSomePairAddress": {"token0_symbol": "CAKE", "token1_symbol": "WBNB"},
# }

# --- Application Settings ---
MAX_BLOCK_BATCH_SIZE_FOR_CATCHUP = 100 # 回补区块时，一次处理多少个区块的日志

# 在程序启动时，我们会将 WALLETS_TO_MONITOR_RAW 转换为 checksum 格式并存到 WALLETS_TO_MONITOR_CHECKSUM


# --- DEX Monitoring ---
# 示例：监控 PancakeSwap 的 WBNB/BUSD 和 CAKE/WBNB (请替换为你想监控的真实、有效的Pair地址)
# 你可以从 बीएससीScan 或 DEX聚合器上找到这些Pair地址
MONITORED_DEX_PAIRS: list[str] = [
    "0xC71B5F631354BE6853eFe9C3Ab6b9590F8302e81", # 示例: PancakeSwap WBNB-BUSD (旧版或示例，请确认)
    "0x55d398326f99059fF775485246999027B3197955", # 示例: PancakeSwap CAKE-WBNB (旧版或示例，请确认)
    # 添加更多你想监控的Pair地址
]
# MONITORED_DEX_PAIRS_CHECKSUM: List[str] = [] # 将在程序启动时填充 (如果需要单独校验这些地址)

# 价格波动百分比阈值，例如 0.05 代表 5%
PRICE_CHANGE_ALERT_THRESHOLD = 0.05

# Redis Key 前缀 for Pair State
PAIR_STATE_CACHE_PREFIX = "pair_state:" # 新增
# +++ 统一并新增：用于存储新发现的DEX交易对的Redis Key +++
REDIS_KEY_NEWLY_DISCOVERED_PAIRS = "all_dex_pairs"


# --- Redis Stream & Consumer Group Keys ---

# 用于在服务之间传递数据的消息队列名称
REDIS_STREAM_RAW_BLOCKS = "stream:raw_blocks"
REDIS_STREAM_DECODED_EVENTS = "stream:decoded_events" # (未来可能使用)
REDIS_STREAM_LEARNING_QUEUE = "stream:learning_queue" # 【需要】为Learner定义Stream
# 【新增】用于从 Decoder 向 Writer 传递解码后数据的 Stream
REDIS_STREAM_DECODED_EVENTS = "stream:decoded_events" 


# 用于让多个进程协同处理一个Stream的消费者组名称
DECODER_CONSUMER_GROUP = "group:decoders"
HANDLER_CONSUMER_GROUP = "group:handlers" # (未来可能使用)
LEARNER_CONSUMER_GROUP = "group:learners" # 【需要】为Learner定义消费者组
# 【新增】Writer 进程的消费者组
WRITER_CONSUMER_GROUP = "group:writers"


NUM_LEARNER_PROCESSES = 2

ENABLE_DECODER_PROFILING = False # 设置为 False 可以关闭性能分析，不影响程序运行

PROFILING_MAX_BLOCKS = 10


# 【新增】定义 Writer 进程数量 (通常1个就足够，因为可以批量写入)
NUM_WRITER_PROCESSES = 1


