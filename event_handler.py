# blockchain_monitor/event_handler.py
import logging
# import json  <-- 旧的导入
import orjson as json # <-- 新的导入
from typing import List, Any, TYPE_CHECKING, Optional, Callable, Coroutine, Dict
from hexbytes import HexBytes # 确保导入 HexBytes 用于序列化

from . import data_models
from .utils.helpers import format_wallet_hit
from . import config
from .persistence import redis_manager

if TYPE_CHECKING:
    from web3 import AsyncWeb3

logger = logging.getLogger(__name__) # 使用 __name__

# --- 辅助函数：钱包命中检查 (保持不变) ---
def get_involved_monitored_wallets(
    addresses_to_check: List[Optional[str]],
    wallets_to_monitor_checksum: List[str]
) -> List[str]:
    hits = set()
    wallets_to_monitor_lower = {w.lower() for w in wallets_to_monitor_checksum}
    for addr_raw in addresses_to_check:
        if addr_raw:
            addr_lower = addr_raw.lower()
            if addr_lower in wallets_to_monitor_lower:
                original_checksum_addr = next((w for w in wallets_to_monitor_checksum if w.lower() == addr_lower), addr_raw)
                hits.add(original_checksum_addr)
    return list(hits)

# --- 辅助函数：格式化DEX金额 (保持不变) ---
def _format_dex_amount(amount: int, decimals: Optional[int], symbol: Optional[str]) -> str:
    symbol_str = symbol or ""
    if amount == 0:
        return f"0 {symbol_str}".strip()
    if decimals is not None and decimals >= 0: # 确保 decimals 是有效数字
        try:
            return f"{amount / (10**decimals):.6f} {symbol_str}".strip()
        except ZeroDivisionError: # 以防 decimals 意外为0 (虽然不太可能，但防御一下)
             return f"{amount} (raw_dec_zero) {symbol_str}".strip()
    return f"{amount} (raw_no_dec) {symbol_str}".strip()


# --- 特定事件类型的处理函数 ---
# 每个处理函数接收特定类型的 item，并返回一个布尔值指示是否触发了钱包命中通知

async def _handle_native_transaction(item: data_models.NativeTransactionData, wallets_to_monitor_checksum: List[str]) -> bool:
    """处理原生交易和合约交互。"""
    # item.event_type 在这里是由 block_processor 设置的描述性中文字符串
    logger.info(f"    [原生交易/交互] From: {item.from_address}, To: {item.to_address or '合约创建'}, "
                f"金额: {item.value_bnb:.8f} BNB, 状态: {item.status}, 类型描述: '{item.event_type}'")
    
    # 填充 involved_wallets (如果 block_processor 未填充)
    # 对于 NativeTransactionData，block_processor 应该已经根据 from/to 和监控列表填充了
    if not hasattr(item, 'involved_wallets') or not item.involved_wallets: # 更健壮的检查
        addresses_to_check = [item.from_address]
        if item.to_address: addresses_to_check.append(item.to_address)
        item.involved_wallets = get_involved_monitored_wallets(addresses_to_check, wallets_to_monitor_checksum)

    if item.involved_wallets:
        for wallet in item.involved_wallets:
            details = f"Tx: {item.transaction_hash.hex()}, "
            # 根据 item.event_type (由 block_processor 设置的描述) 来构建更具体的对方信息
            # 或者，直接使用 block_processor 中为 NativeTransactionData 的 event_type 设置的完整描述
            # 以下逻辑是基于 item.event_type 已经是最终描述的前提
            current_event_type_display = item.event_type 

            if item.to_address and "创建" not in current_event_type_display:
                details += f"对方: {item.from_address if item.to_address.lower() == wallet.lower() else item.to_address}, "
            elif item.is_contract_creation and item.to_address:
                 details += f"创建的合约地址: {item.to_address}, "
            elif item.to_address: # 其他目标明确的交互
                 details += f"目标合约/地址: {item.to_address}, "
            
            details += f"金额: {item.value_bnb:.8f} BNB, "
            status_str = "成功" if item.status == 1 else ("失败" if item.status == 0 else "未知状态")
            details += f"状态: {status_str}"
            if item.gas_used is not None and item.gas_price_wei is not None and item.gas_price_wei > 0:
                gas_fee_bnb = (item.gas_used * item.gas_price_wei) / (10**18)
                details += f", Gas费: {gas_fee_bnb:.8f} BNB"
            
            format_wallet_hit(wallet, current_event_type_display, details)
        return True
    return False

async def _handle_erc20_transfer(item: data_models.Erc20TransferData, wallets_to_monitor_checksum: List[str]) -> bool:
    value_str = _format_dex_amount(item.value_raw, item.token_decimals, item.token_symbol)
    #logger.info(f"    [ERC20 转账] 合约: {item.contract_address}, From: {item.from_address}, To: {item.to_address}, 金额: {value_str}, 精度: {item.token_decimals if item.token_decimals is not None else '未知'}")
    if not hasattr(item, 'involved_wallets') or not item.involved_wallets:
         item.involved_wallets = get_involved_monitored_wallets([item.from_address, item.to_address], wallets_to_monitor_checksum)
    if item.involved_wallets:
        for wallet in item.involved_wallets:
            direction = '发送' if item.from_address.lower() == wallet.lower() else '接收'
            tx_type_display = f"ERC20 {item.token_symbol or '代币'} ({direction})"
            details = (f"Tx: {item.transaction_hash.hex()}, "
                       f"对方: {item.from_address if direction == '接收' else item.to_address}, "
                       f"金额: {value_str}, " 
                       f"合约: {item.contract_address} ({item.token_symbol or '?'})")
            format_wallet_hit(wallet, tx_type_display, details)
        return True
    return False

async def _handle_erc20_approval(item: data_models.Erc20ApprovalData, wallets_to_monitor_checksum: List[str]) -> bool:
    value_str = _format_dex_amount(item.value_raw, item.token_decimals, item.token_symbol)
    #logger.info(f"    [ERC20 授权] 合约: {item.contract_address}, Owner: {item.owner}, Spender: {item.spender}, 额度: {value_str}, 精度: {item.token_decimals if item.token_decimals is not None else '未知'}")
    if not hasattr(item, 'involved_wallets') or not item.involved_wallets:
        item.involved_wallets = get_involved_monitored_wallets([item.owner], wallets_to_monitor_checksum)
    if item.involved_wallets:
        for wallet in item.involved_wallets:
            details = (f"Tx: {item.transaction_hash.hex()}, 授权给: {item.spender}, 额度: {value_str}, "
                       f"代币合约: {item.contract_address} ({item.token_symbol or 'TKN'})")
            format_wallet_hit(wallet, f"ERC20授权 ({item.token_symbol or 'TKN'})", details)
        return True
    return False

async def _handle_wbnb_deposit(item: data_models.WbnbDepositData, wallets_to_monitor_checksum: List[str]) -> bool:
    #logger.info(f"    [WBNB 打包] 目标: {item.dst_address}, 金额: {item.amount_bnb:.8f} WBNB (合约: {item.contract_address})")
    if not hasattr(item, 'involved_wallets') or not item.involved_wallets:
        item.involved_wallets = get_involved_monitored_wallets([item.dst_address], wallets_to_monitor_checksum)
    if item.involved_wallets:
        for wallet in item.involved_wallets:
            format_wallet_hit(wallet, "WBNB打包 (BNB->WBNB)", 
                              f"Tx: {item.transaction_hash.hex()}, 获得: {item.amount_bnb:.6f} WBNB (WBNB合约: {item.contract_address})")
        return True
    return False

async def _handle_wbnb_withdrawal(item: data_models.WbnbWithdrawalData, wallets_to_monitor_checksum: List[str]) -> bool:
    #logger.info(f"    [WBNB 解包] 源: {item.src_address}, 金额: {item.amount_bnb:.8f} BNB (合约: {item.contract_address})")
    if not hasattr(item, 'involved_wallets') or not item.involved_wallets:
        item.involved_wallets = get_involved_monitored_wallets([item.src_address], wallets_to_monitor_checksum)
    if item.involved_wallets:
        for wallet in item.involved_wallets:
            format_wallet_hit(wallet, "WBNB解包 (WBNB->BNB)", 
                              f"Tx: {item.transaction_hash.hex()}, 获得: {item.amount_bnb:.6f} BNB (WBNB合约: {item.contract_address})")
        return True
    return False

async def _handle_erc721_transfer(item: data_models.Erc721TransferData, wallets_to_monitor_checksum: List[str]) -> bool:
    token_display = item.token_symbol or item.token_contract_name or f"NFT@{item.contract_address[:10]}"
    #logger.info(f"    [NFT 转账] 合约: {item.contract_address} ({token_display}), From: {item.from_address}, To: {item.to_address}, TokenID: {item.token_id}")
    if not hasattr(item, 'involved_wallets') or not item.involved_wallets:
        item.involved_wallets = get_involved_monitored_wallets([item.from_address, item.to_address], wallets_to_monitor_checksum)
    if item.involved_wallets:
        for wallet in item.involved_wallets:
            direction = '发送' if item.from_address.lower() == wallet.lower() else '接收'
            tx_type_display = f"NFT ({token_display}) {direction}"
            details = (f"Tx: {item.transaction_hash.hex()}, "
                       f"对方: {item.from_address if direction == '接收' else item.to_address}, "
                       f"TokenID: {item.token_id}, NFT合约: {item.contract_address}")
            format_wallet_hit(wallet, tx_type_display, details)
        return True
    return False

async def _handle_dex_v2_sync(item: data_models.DexV2SyncData, wallets_to_monitor_checksum: List[str]) -> bool:
    pair_addr_cs = item.contract_address
    price_t1_t0_str = f"{item.price_t1_div_t0:.8f}" if item.price_t1_div_t0 is not None else "N/A"
    price_t0_t1_str = f"{item.price_t0_div_t1:.8f}" if item.price_t0_div_t1 is not None else "N/A"
    
    #logger.info(
     #    f"    [DEX V2 同步] Pair: {pair_addr_cs} (Tx: {item.transaction_hash.hex()}) | "
     #    f"储备0({item.token0_symbol or 'T0'}): {item.reserve0} (Dec: {item.token0_decimals if item.token0_decimals is not None else '?'}), "
      #   f"储备1({item.token1_symbol or 'T1'}): {item.reserve1} (Dec: {item.token1_decimals if item.token1_decimals is not None else '?'}) | "
     #    f"价格 T1/T0: {price_t1_t0_str}, 价格 T0/T1: {price_t0_t1_str}"
    # )
    # 检查此 Pair 是否在我们配置的监控列表中
    monitored_pairs_lower = {p.lower() for p in config.MONITORED_DEX_PAIRS}
    if pair_addr_cs.lower() in monitored_pairs_lower:
        logger.info(f"      ^-- Pair {pair_addr_cs} 在监控列表中，处理状态更新和价格波动...")
        old_pair_state = await redis_manager.get_pair_state_from_redis(pair_addr_cs)
        new_pair_state_to_cache = {
            "reserve0": item.reserve0, "reserve1": item.reserve1,
            "price_t0_t1": item.price_t0_div_t1, "price_t1_t0": item.price_t1_div_t0,
            "token0_symbol": item.token0_symbol, "token1_symbol": item.token1_symbol,
            "token0_decimals": item.token0_decimals, "token1_decimals": item.token1_decimals,
            "token0_address": item.token0_address, "token1_address": item.token1_address,
            "last_sync_timestamp": item.timestamp, "last_sync_tx_hash": item.transaction_hash.hex()
        }
        if old_pair_state and \
           old_pair_state.get('price_t0_t1') is not None and isinstance(old_pair_state['price_t0_t1'], (int, float)) and old_pair_state['price_t0_t1'] > 1e-18 and \
           new_pair_state_to_cache.get('price_t0_t1') is not None and isinstance(new_pair_state_to_cache['price_t0_t1'], (int, float)):
            
            old_price = old_pair_state['price_t0_t1'] # 使用 T0 相对于 T1 的价格进行比较
            new_price = new_pair_state_to_cache['price_t0_t1']
            
            price_change_percentage = abs(new_price - old_price) / old_price
            if price_change_percentage >= config.PRICE_CHANGE_ALERT_THRESHOLD:
                direction = "上涨" if new_price > old_price else "下跌"
                alert_msg = (f"价格大幅波动! Pair: {pair_addr_cs} ({item.token0_symbol or 'T0'}/{item.token1_symbol or 'T1'}) "
                             f"价格({item.token0_symbol or 'T0'}/{item.token1_symbol or 'T1'}) {direction} {price_change_percentage*100:.2f}%. "
                             f"旧价: {old_price:.8f}, 新价: {new_price:.8f}. Tx: {item.transaction_hash.hex()}")
                logger.warning(alert_msg)
            else:
                logger.info(f"      Pair {pair_addr_cs} 价格平稳 ({price_change_percentage*100:.2f}% 变动). 旧价(T0/T1): {old_price:.8f}, 新价(T0/T1): {new_price:.8f}")
        elif new_pair_state_to_cache.get('price_t0_t1') is not None: # 首次记录或旧价格无效
             logger.info(f"      Pair {pair_addr_cs}: 首次记录价格或旧价格无效。当前价格 (T0/T1): {new_pair_state_to_cache['price_t0_t1']:.8f}")
        
        await redis_manager.update_pair_state_in_redis(pair_addr_cs, new_pair_state_to_cache)
    else:
        logger.debug(f"      Pair {pair_addr_cs} 不在监控列表，跳过Redis更新和价格波动检测。")
    return False # Sync 事件不直接计为钱包命中

async def _handle_dex_v2_swap(item: data_models.DexV2SwapData, wallets_to_monitor_checksum: List[str]) -> bool:
    monitored_pairs_lower = {p.lower() for p in config.MONITORED_DEX_PAIRS}
    is_monitored_pair = item.contract_address.lower() in monitored_pairs_lower
    
    amt0_in_str = _format_dex_amount(item.amount0_in, item.token0_decimals, item.token0_symbol)
    amt1_in_str = _format_dex_amount(item.amount1_in, item.token1_decimals, item.token1_symbol)
    amt0_out_str = _format_dex_amount(item.amount0_out, item.token0_decimals, item.token0_symbol)
    amt1_out_str = _format_dex_amount(item.amount1_out, item.token1_decimals, item.token1_symbol)

    logger.info(
        f"    [DEX V2 交换] Pair: {item.contract_address} {'(监控中)' if is_monitored_pair else ''} (Tx: {item.transaction_hash.hex()}) | "
        f"发起方: {item.sender}, 接收方: {item.to} | "
        f"流入: [{amt0_in_str}, {amt1_in_str}], 流出: [{amt0_out_str}, {amt1_out_str}]"
    )
    if not hasattr(item, 'involved_wallets') or not item.involved_wallets:
        item.involved_wallets = get_involved_monitored_wallets([item.sender, item.to], wallets_to_monitor_checksum)
    if item.involved_wallets:
        for wallet in item.involved_wallets:
            details = f"Tx: {item.transaction_hash.hex()}, Pair: {item.contract_address}. "
            if item.amount0_in > 0: details += f"付出 {amt0_in_str} "
            if item.amount1_in > 0: details += f"{'和 ' if item.amount0_in > 0 else '付出 '}{amt1_in_str} "
            if item.amount0_out > 0 or item.amount1_out > 0 : details += "换得 "
            if item.amount0_out > 0: details += f"{amt0_out_str} "
            if item.amount1_out > 0: details += f"{'和 ' if item.amount0_out > 0 else ''}{amt1_out_str}"
            
            event_type_desc = "参与DEX Swap"
            if wallet.lower() == item.sender.lower() and wallet.lower() == item.to.lower(): event_type_desc = "发起并接收DEX Swap"
            elif wallet.lower() == item.sender.lower(): event_type_desc = "发起DEX Swap"
            elif wallet.lower() == item.to.lower(): event_type_desc = "接收DEX Swap输出"
            format_wallet_hit(wallet, event_type_desc, details.strip())
        return True
    # TODO: 如果 is_monitored_pair 为 True 但没有钱包命中，是否也需要记录一些 Pair 级别的 Swap 数据？
    return False

async def _handle_dex_v2_mint(item: data_models.DexV2MintData, wallets_to_monitor_checksum: List[str]) -> bool:
    amt0_str = _format_dex_amount(item.amount0, item.token0_decimals, item.token0_symbol)
    amt1_str = _format_dex_amount(item.amount1, item.token1_decimals, item.token1_symbol)
    logger.info(f"    [DEX V2 添加流动性] Pair: {item.contract_address} (Tx: {item.transaction_hash.hex()}) | "
                f"提供者: {item.sender} | 金额0: {amt0_str}, 金额1: {amt1_str}")
    if not hasattr(item, 'involved_wallets') or not item.involved_wallets:
        item.involved_wallets = get_involved_monitored_wallets([item.sender], wallets_to_monitor_checksum)
    if item.involved_wallets:
        for wallet in item.involved_wallets:
            details = (f"Tx: {item.transaction_hash.hex()}, Pair: {item.contract_address}, "
                       f"添加 {item.token0_symbol or 'T0'}: {amt0_str}, "
                       f"{item.token1_symbol or 'T1'}: {amt1_str}")
            format_wallet_hit(wallet, "添加流动性 (DEX Mint)", details)
        return True
    return False

async def _handle_dex_v2_burn(item: data_models.DexV2BurnData, wallets_to_monitor_checksum: List[str]) -> bool:
    amt0_str = _format_dex_amount(item.amount0, item.token0_decimals, item.token0_symbol)
    amt1_str = _format_dex_amount(item.amount1, item.token1_decimals, item.token1_symbol)
    logger.info(f"    [DEX V2 移除流动性] Pair: {item.contract_address} (Tx: {item.transaction_hash.hex()}) | "
                f"LP持有者: {item.sender}, 接收至: {item.to} | 金额0: {amt0_str}, 金额1: {amt1_str}")
    if not hasattr(item, 'involved_wallets') or not item.involved_wallets:
        item.involved_wallets = get_involved_monitored_wallets([item.sender, item.to], wallets_to_monitor_checksum)
    if item.involved_wallets:
        for wallet in item.involved_wallets:
            details = (f"Tx: {item.transaction_hash.hex()}, Pair: {item.contract_address}, "
                       f"移除得到 {item.token0_symbol or 'T0'}: {amt0_str}, "
                       f"{item.token1_symbol or 'T1'}: {amt1_str}, 接收到地址: {item.to}")
            format_wallet_hit(wallet, "移除流动性 (DEX Burn)", details)
        return True
    return False

async def _handle_dex_v2_pair_created(item: data_models.DexV2PairCreatedData, wallets_to_monitor_checksum: List[str]) -> bool:
    logger.info(f"    [DEX V2 新建Pair] Factory: {item.contract_address} (Tx: {item.transaction_hash.hex()}) | "
                f"Pair地址: {item.pair} | "
                f"Token0: {item.token0_symbol or item.token0} (Dec: {item.token0_decimals if item.token0_decimals is not None else '?'}), "
                f"Token1: {item.token1_symbol or item.token1} (Dec: {item.token1_decimals if item.token1_decimals is not None else '?'}), "
                f"总Pair数: {item.all_pairs_length}")
    
    if hasattr(config, 'REDIS_KEY_NEWLY_DISCOVERED_PAIRS') and config.REDIS_KEY_NEWLY_DISCOVERED_PAIRS:
        if hasattr(redis_manager, 'add_to_set'):
            try:
                await redis_manager.add_to_set(config.REDIS_KEY_NEWLY_DISCOVERED_PAIRS, item.pair)
                logger.info(f"      新 Pair {item.pair} 已添加到 Redis Set '{config.REDIS_KEY_NEWLY_DISCOVERED_PAIRS}'。")
            except Exception as e_redis_set:
                logger.error(f"      添加到 Redis Set 失败 for pair {item.pair}: {e_redis_set}")
        else:
             logger.warning("redis_manager 中未找到 add_to_set 函数。")
    else:
        logger.warning("      未配置 REDIS_KEY_NEWLY_DISCOVERED_PAIRS 或 redis_manager.add_to_set 不可用，无法记录新 Pair。")
    return False

# --- 事件类型到处理函数的映射 ---
# 键名应与 data_models 的 item.event_type 字符串完全一致
# 这个 event_type 是由 block_processor 根据 event_definitions.EVENT_DEFINITIONS_REGISTRY["name"] 设置的
EVENT_TYPE_HANDLERS: Dict[str, Callable[[Any, List[str]], Coroutine[Any, Any, bool]]] = {
    # "NativeTransaction" 将被特殊处理 (见下文)
    "Erc20Transfer": _handle_erc20_transfer,
    "Erc20Approval": _handle_erc20_approval,
    "Erc721Transfer": _handle_erc721_transfer,
    "WbnbDeposit": _handle_wbnb_deposit,
    "WbnbWithdrawal": _handle_wbnb_withdrawal,
    "DexV2Sync": _handle_dex_v2_sync,
    "DexV2Swap": _handle_dex_v2_swap,
    "DexV2Mint": _handle_dex_v2_mint,
    "DexV2Burn": _handle_dex_v2_burn,
    "DexV2PairCreated": _handle_dex_v2_pair_created,
}

# 文件：blockchain_monitor/event_handler.py

# ... (文件顶部的其他导入，如 logging, json, data_models 等保持不变) ...

async def handle_processed_block_data(
    processed_data_list: List[data_models.BaseEventData],
    wallets_to_monitor_checksum: List[str]
):
    if not processed_data_list:
        return

    block_num_for_log = processed_data_list[0].block_number if processed_data_list else "未知区块"
    logger.info(f"事件处理器: 收到 {len(processed_data_list)} 条待处理数据，来自区块 {block_num_for_log}。")
    
    wallet_hit_in_this_block_count = 0

    for item_index, item in enumerate(processed_data_list):
        logger.debug(f"  事件处理器: 正在处理第 {item_index + 1} 项, 类型: {type(item).__name__}, "
                     f"事件名(event_type): '{item.event_type}', TxHash: {item.transaction_hash.hex()}")

        wallet_was_hit_by_this_item = False
        
        # 1. 优先处理 NativeTransactionData
        if isinstance(item, data_models.NativeTransactionData):
            wallet_was_hit_by_this_item = await _handle_native_transaction(item, wallets_to_monitor_checksum)
        else:
            # 2. 对于其他合约事件，使用字典分发
            handler_func = EVENT_TYPE_HANDLERS.get(item.event_type)
            if handler_func:
                try:
                    wallet_was_hit_by_this_item = await handler_func(item, wallets_to_monitor_checksum)
                except Exception as e_handler:
                    logger.error(f"事件处理器: 调用处理函数 for event_type '{item.event_type}' (Tx: {item.transaction_hash.hex()}) 时发生错误: {e_handler}", exc_info=True)
            else: # 未找到处理函数
                logger.warning(f"    事件处理器: 未找到针对 event_type '{item.event_type}' (数据模型类型: {type(item).__name__}) 的特定处理函数。")
                
                # --- vvvvvvvvvv 这是唯一的改动部分 vvvvvvvvvv ---
                # 打印原始数据以供调试
                # 使用 Pydantic 的 .model_dump_json() 进行高效和安全的序列化
                try:
                    # .model_dump_json() 会自动使用我们在 data_models.py 中配置的 HexBytes 编码器
                    # 它比手动遍历 __dict__ 更快、更安全、更简洁
                    logger.debug(f"      原始数据: {item.model_dump_json(indent=2)}")
                except Exception as e_pydantic_dump:
                    logger.debug(f"      原始数据 (repr, Pydantic序列化失败: {e_pydantic_dump}): {repr(item)}")
                # --- ^^^^^^^^^^ 这是唯一的改动部分 ^^^^^^^^^^ ---

        if wallet_was_hit_by_this_item:
            wallet_hit_in_this_block_count += 1

    if wallet_hit_in_this_block_count > 0:
        logger.info(f"事件处理器: 完成对区块 {block_num_for_log} 中 {wallet_hit_in_this_block_count} 次钱包相关活动的命中格式化输出。")
    else:
        logger.info(f"事件处理器: 区块 {block_num_for_log} 中未发现与监控钱包直接相关的活动。")