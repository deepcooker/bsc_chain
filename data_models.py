# blockchain_monitor/data_models.py

from pydantic import BaseModel, Field, field_validator
from typing import Any, List, Optional
from hexbytes import HexBytes

# --- Base Models & Validators ---

# 【修改点 1】: 创建一个可复用的验证器Mixin，用于处理大整数
class LargeIntValidatorMixin(BaseModel):
    @field_validator(
        'value_raw', 'value_wei', 'gas_price_wei', 'amount_wei', 
        'amount0', 'amount1', 'amount0_in', 'amount1_in', 'amount0_out', 'amount1_out',
        'reserve0', 'reserve1',
        check_fields=False, # 检查所有列出的字段，即使模型中没有全部包含
        mode='before'
    )
    @classmethod
    def validate_large_int(cls, v: Any) -> int:
        if isinstance(v, (float, str)):
            try:
                # 将科学记数法或字符串形式的大数安全地转换为整数
                return int(float(v))
            except (ValueError, TypeError):
                # 如果转换失败，返回0或根据业务逻辑处理
                return 0
        return v

class CustomBaseModel(BaseModel):
    class Config:
        arbitrary_types_allowed = True
        json_encoders = {
            HexBytes: lambda v: v.hex()
        }

class BaseEventData(CustomBaseModel):
    """所有事件/交易数据模型的基础。"""
    transaction_hash: HexBytes
    block_number: int
    block_hash: HexBytes
    timestamp: int
    event_type: str

    # 【修改点 2】: 添加一个验证器，用于将字符串转回 HexBytes
    @field_validator('transaction_hash', 'block_hash', mode='before')
    @classmethod
    def validate_hexbytes(cls, v: Any) -> HexBytes:
        if isinstance(v, str):
            # 确保字符串有 '0x' 前缀
            if not v.startswith('0x'):
                v = '0x' + v
            return HexBytes(v)
        if isinstance(v, bytes):
            return HexBytes(v)
        return v

class BaseContractEventData(BaseEventData):
    """合约事件数据模型的基础。"""
    log_index: int
    contract_address: str

# --- Native Transaction Data Model ---
# 【修改点 3】: 继承 LargeIntValidatorMixin
class NativeTransactionData(LargeIntValidatorMixin, BaseEventData):
    from_address: str
    value_wei: int
    value_bnb: float
    to_address: Optional[str] = None
    gas_used: Optional[int] = None
    gas_price_wei: Optional[int] = None
    input_data: Optional[str] = None
    is_contract_creation: bool = False
    status: Optional[int] = None
    involved_wallets: List[str] = Field(default_factory=list)

# --- ERC20 Token Event Data Models ---
# 【修改点 3】: 继承 LargeIntValidatorMixin
class Erc20TransferData(LargeIntValidatorMixin, BaseContractEventData):
    from_address: str
    to_address: str
    value_raw: int
    value_adjusted: Optional[float] = None
    token_symbol: Optional[str] = None
    token_decimals: Optional[int] = None
    involved_wallets: List[str] = Field(default_factory=list)

# 【修改点 3】: 继承 LargeIntValidatorMixin
class Erc20ApprovalData(LargeIntValidatorMixin, BaseContractEventData):
    owner: str
    spender: str
    value_raw: int
    value_adjusted: Optional[float] = None
    token_symbol: Optional[str] = None
    token_decimals: Optional[int] = None
    involved_wallets: List[str] = Field(default_factory=list)

# --- Wrapped Native Token (WBNB/WETH) Event Data Models ---
# 【修改点 3】: 继承 LargeIntValidatorMixin
class WbnbDepositData(LargeIntValidatorMixin, BaseContractEventData):
    dst_address: str
    amount_wei: int
    amount_bnb: float
    involved_wallets: List[str] = Field(default_factory=list)

# 【修改点 3】: 继承 LargeIntValidatorMixin
class WbnbWithdrawalData(LargeIntValidatorMixin, BaseContractEventData):
    src_address: str
    amount_wei: int
    amount_bnb: float
    involved_wallets: List[str] = Field(default_factory=list)

# --- DEX V2 Factory Event Data Models ---
class DexV2PairCreatedData(BaseContractEventData):
    token0: str
    token1: str
    pair: str
    all_pairs_length: int
    token0_symbol: Optional[str] = None
    token1_symbol: Optional[str] = None
    token0_decimals: Optional[int] = None
    token1_decimals: Optional[int] = None
    involved_wallets: List[str] = Field(default_factory=list)

# --- DEX V2 Pair Event Data Models ---
# 【修改点 3】: 继承 LargeIntValidatorMixin
class DexV2MintData(LargeIntValidatorMixin, BaseContractEventData):
    sender: str
    amount0: int
    amount1: int
    token0_address: Optional[str] = None
    token1_address: Optional[str] = None
    token0_symbol: Optional[str] = None
    token1_symbol: Optional[str] = None
    token0_decimals: Optional[int] = None
    token1_decimals: Optional[int] = None
    involved_wallets: List[str] = Field(default_factory=list)

# 【修改点 3】: 继承 LargeIntValidatorMixin
class DexV2BurnData(LargeIntValidatorMixin, BaseContractEventData):
    sender: str
    to: str
    amount0: int
    amount1: int
    token0_address: Optional[str] = None
    token1_address: Optional[str] = None
    token0_symbol: Optional[str] = None
    token1_symbol: Optional[str] = None
    token0_decimals: Optional[int] = None
    token1_decimals: Optional[int] = None
    involved_wallets: List[str] = Field(default_factory=list)

# 【修改点 3】: 继承 LargeIntValidatorMixin
class DexV2SwapData(LargeIntValidatorMixin, BaseContractEventData):
    sender: str
    to: str
    amount0_in: int
    amount1_in: int
    amount0_out: int
    amount1_out: int
    token0_address: Optional[str] = None
    token1_address: Optional[str] = None
    token0_symbol: Optional[str] = None
    token1_symbol: Optional[str] = None
    token0_decimals: Optional[int] = None
    token1_decimals: Optional[int] = None
    involved_wallets: List[str] = Field(default_factory=list)

# 【修改点 3】: 继承 LargeIntValidatorMixin
class DexV2SyncData(LargeIntValidatorMixin, BaseContractEventData):
    reserve0: int
    reserve1: int
    token0_address: Optional[str] = None
    token1_address: Optional[str] = None
    token0_symbol: Optional[str] = None
    token1_symbol: Optional[str] = None
    token0_decimals: Optional[int] = None
    token1_decimals: Optional[int] = None
    price_t1_div_t0: Optional[float] = None
    price_t0_div_t1: Optional[float] = None
    involved_wallets: List[str] = Field(default_factory=list)
    
class Erc721TransferData(BaseContractEventData):
    from_address: str
    to_address: str
    token_id: int
    token_contract_name: Optional[str] = None
    token_symbol: Optional[str] = None
    involved_wallets: List[str] = Field(default_factory=list)