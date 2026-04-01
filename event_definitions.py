# blockchain_monitor/event_definitions.py

from typing import Dict, Any, List, TypedDict, Callable, Optional

# --- 类型定义 ---
class ABIEventInput(TypedDict):
    indexed: bool
    internalType: str
    name: str
    type: str

class ABIEvent(TypedDict):
    anonymous: bool
    inputs: List[ABIEventInput]
    name: str
    type: str

class EventDefinition(TypedDict):
    name: str
    signature_topic: str
    abi_fragment: List[ABIEvent]
    decoder_module: Optional[str]
    decoder_function: Optional[str]

# --- 辅助 ABI 片段 ---
ERC20_MINIMAL_ABI_FOR_INFO: List[Dict[str, Any]] = [
    {"constant": True, "inputs": [], "name": "symbol", "outputs": [{"name": "", "type": "string"}], "payable": False, "stateMutability": "view", "type": "function"},
    {"constant": True, "inputs": [], "name": "decimals", "outputs": [{"name": "", "type": "uint8"}], "payable": False, "stateMutability": "view", "type": "function"}
]    
    
DEX_V2_PAIR_ABI_FOR_TOKENS_PARTIAL: List[Dict[str, Any]] = [
    {"constant":True,"inputs":[],"name":"token0","outputs":[{"internalType":"address","name":"","type":"address"}],"payable":False,"stateMutability":"view","type":"function"},
    {"constant":True,"inputs":[],"name":"token1","outputs":[{"internalType":"address","name":"","type":"address"}],"payable":False,"stateMutability":"view","type":"function"}
]

# --- 事件签名常量和 ABI 片段定义 ---

# ERC20 标准事件
ERC20_TRANSFER_SIGNATURE = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
ERC20_TRANSFER_ABI_FRAGMENT: List[ABIEvent] = [{
    "anonymous": False,
    "inputs": [
        {"indexed": True, "internalType": "address", "name": "from", "type": "address"},
        {"indexed": True, "internalType": "address", "name": "to", "type": "address"},
        {"indexed": False, "internalType": "uint256", "name": "value", "type": "uint256"}
    ],
    "name": "Transfer",
    "type": "event"
}]

# 【修改点 1】: 新增非标准 Transfer 事件的 ABI 定义
# 这个事件的 from 和 to 都没有被 indexed
NON_INDEXED_ERC20_TRANSFER_ABI_FRAGMENT: List[ABIEvent] = [{
    "anonymous": False,
    "inputs": [
        {"indexed": False, "internalType": "address", "name": "from", "type": "address"},
        {"indexed": False, "internalType": "address", "name": "to", "type": "address"},
        {"indexed": False, "internalType": "uint256", "name": "value", "type": "uint256"}
    ],
    "name": "Transfer",
    "type": "event"
}]


ERC20_APPROVAL_SIGNATURE = "0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925"
ERC20_APPROVAL_ABI_FRAGMENT: List[ABIEvent] = [{
    "anonymous": False,
    "inputs": [
        {"indexed": True, "internalType": "address", "name": "owner", "type": "address"},
        {"indexed": True, "internalType": "address", "name": "spender", "type": "address"},
        {"indexed": False, "internalType": "uint256", "name": "value", "type": "uint256"}
    ],
    "name": "Approval",
    "type": "event"
}]

# WBNB (Wrapped BNB) 事件
WBNB_DEPOSIT_SIGNATURE = "0xe1fffcc4923d04b559f4d29a8bfc6cda04eb5b0d3c460751c2402c5c5cc9109c"
WBNB_DEPOSIT_ABI_FRAGMENT: List[ABIEvent] = [{
    "anonymous": False,
    "inputs": [
        {"indexed": True, "internalType": "address", "name": "dst", "type": "address"},
        {"indexed": False, "internalType": "uint256", "name": "wad", "type": "uint256"}
    ],
    "name": "Deposit",
    "type": "event"
}]
WBNB_DEPOSIT_NON_INDEXED_ABI_FRAGMENT: List[ABIEvent] = [{
    "anonymous": False,
    "inputs": [
        {"indexed": False, "internalType": "address", "name": "dst", "type": "address"},
        {"indexed": False, "internalType": "uint256", "name": "wad", "type": "uint256"}
    ],
    "name": "Deposit",
    "type": "event"
}]


WBNB_WITHDRAWAL_SIGNATURE = "0x7fcf532c15f0a6db0bd6d0e038bea71d30d808c7d98cb3bf7268a95bf5081b65"
WBNB_WITHDRAWAL_ABI_FRAGMENT: List[ABIEvent] = [{
    "anonymous": False,
    "inputs": [
        {"indexed": True, "internalType": "address", "name": "src", "type": "address"},
        {"indexed": False, "internalType": "uint256", "name": "wad", "type": "uint256"}
    ],
    "name": "Withdrawal",
    "type": "event"
}]
WBNB_WITHDRAWAL_NON_INDEXED_ABI_FRAGMENT: List[ABIEvent] = [{
    "anonymous": False,
    "inputs": [
        {"indexed": False, "internalType": "address", "name": "src", "type": "address"},
        {"indexed": False, "internalType": "uint256", "name": "wad", "type": "uint256"}
    ],
    "name": "Withdrawal",
    "type": "event"
}]



# Uniswap V2 / PancakeSwap V2 Pair 合约事件
DEX_V2_SWAP_SIGNATURE = "0xd78ad95fa46c994b6551d0676f6bd092228993a3489930c6f09e7990f0d27d2d"
DEX_V2_SWAP_ABI_FRAGMENT: List[ABIEvent] = [{
    "anonymous": False,
    "inputs": [
        {"indexed": True, "internalType": "address", "name": "sender", "type": "address"},
        {"indexed": False, "internalType": "uint256", "name": "amount0In", "type": "uint256"},
        {"indexed": False, "internalType": "uint256", "name": "amount1In", "type": "uint256"},
        {"indexed": False, "internalType": "uint256", "name": "amount0Out", "type": "uint256"},
        {"indexed": False, "internalType": "uint256", "name": "amount1Out", "type": "uint256"},
        {"indexed": True, "internalType": "address", "name": "to", "type": "address"}
    ],
    "name": "Swap",
    "type": "event"
}]


DEX_V2_MINT_SIGNATURE = "0x4c209b5fc8ad50758f13e2e1088ba56a560dff690a1c6f9ef26394f4c03821c4"
DEX_V2_MINT_ABI_FRAGMENT: List[ABIEvent] = [{
    "anonymous": False,
    "inputs": [
        {"indexed": True, "internalType": "address", "name": "sender", "type": "address"},
        {"indexed": False, "internalType": "uint256", "name": "amount0", "type": "uint256"},
        {"indexed": False, "internalType": "uint256", "name": "amount1", "type": "uint256"}
    ],
    "name": "Mint",
    "type": "event"
}]

DEX_V2_BURN_SIGNATURE = "0xdccd412f0b1252819cb1fd330b93224ca42612892bb3f4f789976e6d81936496"
DEX_V2_BURN_ABI_FRAGMENT: List[ABIEvent] = [{
    "anonymous": False,
    "inputs": [
        {"indexed": True, "internalType": "address", "name": "sender", "type": "address"},
        {"indexed": False, "internalType": "uint256", "name": "amount0", "type": "uint256"},
        {"indexed": False, "internalType": "uint256", "name": "amount1", "type": "uint256"},
        {"indexed": True, "internalType": "address", "name": "to", "type": "address"}
    ],
    "name": "Burn",
    "type": "event"
}]

DEX_V2_SYNC_SIGNATURE = "0x1c411e9a96e071241c2f21f7726b17ae89e3cab4c78be50e062b03a9fffbbad1"
DEX_V2_SYNC_ABI_FRAGMENT: List[ABIEvent] = [{
    "anonymous": False,
    "inputs": [
        {"indexed": False, "internalType": "uint112", "name": "reserve0", "type": "uint112"},
        {"indexed": False, "internalType": "uint112", "name": "reserve1", "type": "uint112"}
    ],
    "name": "Sync",
    "type": "event"
}]

# Uniswap V2 / PancakeSwap V2 Factory 合约事件
DEX_V2_FACTORY_PAIR_CREATED_SIGNATURE = "0x0d3648bd0f6ba80134a33ba9275ac585d9d315f0ad8355cddefde31afa28d0e9"
DEX_V2_FACTORY_PAIR_CREATED_ABI_FRAGMENT: List[ABIEvent] = [{
    "anonymous":False,
    "inputs":[
        {"indexed":True,"internalType":"address","name":"token0","type":"address"},
        {"indexed":True,"internalType":"address","name":"token1","type":"address"},
        {"indexed":False,"internalType":"address","name":"pair","type":"address"},
        {"indexed":False,"internalType":"uint256","name":"allPairsLength","type":"uint256"}
    ],
    "name":"PairCreated",
    "type":"event"
}]


# --- ERC721 标准事件 (与 ERC20 Transfer 签名相同，但参数不同) ---
ERC721_TRANSFER_ABI_FRAGMENT: List[ABIEvent] = [{
    "anonymous": False,
    "inputs": [
        {"indexed": True, "internalType": "address", "name": "from", "type": "address"},
        {"indexed": True, "internalType": "address", "name": "to", "type": "address"},
        {"indexed": True, "internalType": "uint256", "name": "tokenId", "type": "uint256"}
    ],
    "name": "Transfer",
    "type": "event"
}]


# --- ERC721 的 Approval 事件定义 ---
ERC721_APPROVAL_ABI_FRAGMENT: List[ABIEvent] = [{
    "anonymous": False,
    "inputs": [
        {"indexed": True, "internalType": "address", "name": "owner", "type": "address"},
        {"indexed": True, "internalType": "address", "name": "approved", "type": "address"},
        {"indexed": True, "internalType": "uint256", "name": "tokenId", "type": "uint256"}
    ],
    "name": "Approval",
    "type": "event"
}]


EVENT_DEFINITIONS_REGISTRY: Dict[str, EventDefinition] = {
    ERC20_TRANSFER_SIGNATURE: {
        "name": "Erc20Transfer",
        "signature_topic": ERC20_TRANSFER_SIGNATURE,
        "abi_fragment": ERC20_TRANSFER_ABI_FRAGMENT,
        "decoder_module": None,
        "decoder_function": None
    },
    ERC20_APPROVAL_SIGNATURE: {
        "name": "Erc20Approval",
        "signature_topic": ERC20_APPROVAL_SIGNATURE,
        "abi_fragment": ERC20_APPROVAL_ABI_FRAGMENT,
        "decoder_module": None,
        "decoder_function": None
    },
    WBNB_DEPOSIT_SIGNATURE: {
        "name": "WbnbDeposit",
        "signature_topic": WBNB_DEPOSIT_SIGNATURE,
        "abi_fragment": WBNB_DEPOSIT_ABI_FRAGMENT,
        "decoder_module": None,
        "decoder_function": None
    },
    WBNB_WITHDRAWAL_SIGNATURE: {
        "name": "WbnbWithdrawal",
        "signature_topic": WBNB_WITHDRAWAL_SIGNATURE,
        "abi_fragment": WBNB_WITHDRAWAL_ABI_FRAGMENT,
        "decoder_module": None,
        "decoder_function": None
    },
    DEX_V2_SWAP_SIGNATURE: {
        "name": "DexV2Swap",
        "signature_topic": DEX_V2_SWAP_SIGNATURE,
        "abi_fragment": DEX_V2_SWAP_ABI_FRAGMENT,
        "decoder_module": None,
        "decoder_function": None
    },
    DEX_V2_MINT_SIGNATURE: {
        "name": "DexV2Mint",
        "signature_topic": DEX_V2_MINT_SIGNATURE,
        "abi_fragment": DEX_V2_MINT_ABI_FRAGMENT,
        "decoder_module": None,
        "decoder_function": None
    },
    DEX_V2_BURN_SIGNATURE: {
        "name": "DexV2Burn",
        "signature_topic": DEX_V2_BURN_SIGNATURE,
        "abi_fragment": DEX_V2_BURN_ABI_FRAGMENT,
        "decoder_module": None,
        "decoder_function": None
    },
    DEX_V2_SYNC_SIGNATURE: {
        "name": "DexV2Sync",
        "signature_topic": DEX_V2_SYNC_SIGNATURE,
        "abi_fragment": DEX_V2_SYNC_ABI_FRAGMENT,
        "decoder_module": None,
        "decoder_function": None
    },
    DEX_V2_FACTORY_PAIR_CREATED_SIGNATURE: {
        "name": "DexV2PairCreated",
        "signature_topic": DEX_V2_FACTORY_PAIR_CREATED_SIGNATURE,
        "abi_fragment": DEX_V2_FACTORY_PAIR_CREATED_ABI_FRAGMENT,
        "decoder_module": None,
        "decoder_function": None
    }
}

def get_event_abi_fragment_from_registry(event_signature_topic: str) -> Optional[List[ABIEvent]]:
    definition = EVENT_DEFINITIONS_REGISTRY.get(event_signature_topic)
    return definition["abi_fragment"] if definition else None