# blockchain_monitor/block_processor.py
import asyncio
import logging
import time
from typing import List, Dict, Any, Optional
from hexbytes import HexBytes
from web3 import AsyncWeb3
from web3.types import BlockData, TxReceipt, LogReceipt
from web3.exceptions import Web3RPCError, ProviderConnectionError, LogTopicError

from . import data_models
from . import event_definitions
from . import event_handler
from .utils.helpers import get_token_info # get_token_info 内部已适配 dispatcher
from .persistence import redis_manager
from . import rpc_dispatcher # 导入

try:
    from websockets.exceptions import ConnectionClosedError as WebsocketsConnectionClosedError
except ImportError:
    # Fallback for environments where websockets might not be a direct top-level dep
    # This makes the except block for WebsocketsConnectionClosedError potentially broader
    # if websockets is not installed, but prevents NameError.
    # Ideally, websockets should be a firm dependency.
    WebsocketsConnectionClosedError = ConnectionError # Or a custom dummy exception
    logging.getLogger(__name__).info("websockets.exceptions.ConnectionClosedError not found, aliased to ConnectionError.")

logger = logging.getLogger(__name__)



# +++ 新增：用于在途请求缓存的全局变量和锁 +++
_pending_pair_details_requests: Dict[str, asyncio.Future] = {}
_pending_pair_lock = asyncio.Lock()


async def get_pair_token_details(
    pair_address_cs: str,
    w3a_for_construction: AsyncWeb3,
    known_tokens_cache: dict[str, dict[str, Any]],
    cache_lock: asyncio.Semaphore,
    erc20_abi_fragment: List[Dict[str, Any]]
) -> Optional[Dict[str, Dict[str, Any]]]:
    # 1. 检查 Redis 缓存 (对于 Pair 详情，我们优先检查 Redis)
    cached_pair_info = await redis_manager.get_cached_pair_token_details(pair_address_cs)
    if cached_pair_info is not None:
        return cached_pair_info

    # 2. 检查是否有“在途”请求
    async with _pending_pair_lock:
        if pair_address_cs in _pending_pair_details_requests:
            future = _pending_pair_details_requests[pair_address_cs]
            logger.debug(f"发现 Pair {pair_address_cs} 的在途请求，等待结果...")
            return await future
        
        future = asyncio.get_running_loop().create_future()
        _pending_pair_details_requests[pair_address_cs] = future
        logger.debug(f"Pair {pair_address_cs} 无在途请求，本任务成为领导者。")

    result_data = None
    try:
        # 3. "领导者" 任务执行 RPC 获取
        logger.debug(f"Pair {pair_address_cs} details not in Redis, fetching from chain...")
        
        # (这部分 RPC 调用逻辑保持不变)
        token0_address_cs_raw = await rpc_dispatcher.schedule_rpc(
            lambda w3a_inst: w3a_inst.eth.contract(
                address=pair_address_cs, abi=event_definitions.DEX_V2_PAIR_ABI_FOR_TOKENS_PARTIAL
            ).functions.token0().call(),
            task_description=f"token0@{pair_address_cs[:10]}"
        )
        token1_address_cs_raw = await rpc_dispatcher.schedule_rpc(
            lambda w3a_inst: w3a_inst.eth.contract(
                address=pair_address_cs, abi=event_definitions.DEX_V2_PAIR_ABI_FOR_TOKENS_PARTIAL
            ).functions.token1().call(),
            task_description=f"token1@{pair_address_cs[:10]}"
        )

        token0_address_cs = w3a_for_construction.to_checksum_address(token0_address_cs_raw)
        token1_address_cs = w3a_for_construction.to_checksum_address(token1_address_cs_raw)

        # get_token_info 内部已经有在途请求保护了，所以这里可以安全地并发调用
        token0_details_coro = get_token_info(token0_address_cs, w3a_for_construction, known_tokens_cache, cache_lock, erc20_abi_fragment)
        token1_details_coro = get_token_info(token1_address_cs, w3a_for_construction, known_tokens_cache, cache_lock, erc20_abi_fragment)
        token0_details, token1_details = await asyncio.gather(token0_details_coro, token1_details_coro)

        if token0_details and token0_details.get("symbol") not in ["ERROR_FETCH", "CACHE_MISS", "LEADER_TASK_ERROR"] and \
           token1_details and token1_details.get("symbol") not in ["ERROR_FETCH", "CACHE_MISS", "LEADER_TASK_ERROR"]:
            
            result_data = {
                "token0": {"address": token0_address_cs, "symbol": token0_details["symbol"], "decimals": token0_details["decimals"]},
                "token1": {"address": token1_address_cs, "symbol": token1_details["symbol"], "decimals": token1_details["decimals"]},
            }
            # 成功后，缓存到 Redis
            await redis_manager.cache_pair_token_details(pair_address_cs, result_data)
            logger.info(f"Fetched and cached Pair {pair_address_cs} details: T0={token0_details['symbol']}, T1={token1_details['symbol']}")
        else:
            logger.warning(f"Failed to fully fetch token details for Pair {pair_address_cs}. T0: {token0_details}, T1: {token1_details}")
            result_data = None
        
        # 4. 设置 Future 结果
        future.set_result(result_data)

    except Exception as e_leader:
        logger.error(f"在途请求的领导者任务 (Pair {pair_address_cs}) 失败: {e_leader}", exc_info=True)
        if not future.done():
            future.set_result(None) # 或者 future.set_exception(e_leader)
    finally:
        # 5. 从字典中移除
        async with _pending_pair_lock:
            if pair_address_cs in _pending_pair_details_requests:
                del _pending_pair_details_requests[pair_address_cs]
        logger.debug(f"Pair {pair_address_cs} 的在途请求处理完毕，已从字典移除。")

    return result_data
async def decode_log_entry(
    log_entry: LogReceipt,
    w3a_local: AsyncWeb3,  # 用于本地操作和构造 lambda
    event_registry: Dict[str, Any],
    block_timestamp: int,
    known_tokens_cache_param: Dict[str, Dict[str, Any]],
    token_info_cache_lock_param: asyncio.Semaphore,
    erc20_minimal_abi_for_info_param: List[Dict[str, Any]]
) -> Optional[data_models.BaseEventData]:
    # ... (topic0 标准化和 event_def 获取逻辑与你之前的版本一致) ...
    if not log_entry.topics:
        return None
  
    topic_zero_hexbytes = log_entry.topics[0]
    hex_string_from_topic_no_prefix = topic_zero_hexbytes.hex()
    event_signature_topic_for_lookup = ("0x" + hex_string_from_topic_no_prefix).lower().strip()
    #logger.info(f"  decode_log_entry: Original Topic0: '{hex_string_from_topic_no_prefix}', Lookup Topic0: '{event_signature_topic_for_lookup}'")
    
    event_def = event_registry.get(event_signature_topic_for_lookup)
    #print(event_def)
    if not event_def:
        #logger.warning(f"  decode_log_entry: FAILED to find event_def for '{event_signature_topic_for_lookup}'. Log Addr: {log_entry.address.lower()}, Tx: {log_entry.transactionHash.hex()}")
        return None
        
    #logger.info(f"  decode_log_entry: FOUND event_def for '{event_signature_topic_for_lookup}': {event_def['name']}：{event_def['signature_topic']}")

    try:
        current_contract_address_cs = w3a_local.to_checksum_address(log_entry.address)
        common_event_data_kwargs = {
            "transaction_hash": log_entry.transactionHash, 
            "block_number": log_entry.blockNumber,
            "block_hash": log_entry.blockHash, 
            "timestamp": block_timestamp,
            "event_type": event_def["name"], 
            "log_index": log_entry.logIndex,
            "contract_address": current_contract_address_cs,
        }

        # --- 特殊处理 Transfer 签名 (ERC20 vs ERC721) ---
        if event_def["signature_topic"] == event_definitions.ERC20_TRANSFER_SIGNATURE:
            event_name_in_abi = "Transfer"
            if len(log_entry.topics) == 4:  # ERC721-like
                #logger.info(f"    Detected ERC721-like Transfer (4 topics) on {current_contract_address_cs} for tx {log_entry.transactionHash.hex()}")
                common_event_data_kwargs["event_type"] = "Erc721Transfer"
                erc721_contract_decoder = w3a_local.eth.contract(abi=event_definitions.ERC721_TRANSFER_ABI_FRAGMENT)
                decoded_event = erc721_contract_decoder.events[event_name_in_abi]().process_log(log_entry)
                args = decoded_event.args
                nft_contract_info = await get_token_info(
                    current_contract_address_cs, 
                    w3a_local, 
                    known_tokens_cache_param, 
                    token_info_cache_lock_param, 
                    erc20_minimal_abi_for_info_param
                )
                return data_models.Erc721TransferData(
                    **common_event_data_kwargs, 
                    from_address=w3a_local.to_checksum_address(args.get('from')), 
                    to_address=w3a_local.to_checksum_address(args.get('to')), 
                    token_id=args.get('tokenId'), 
                    token_contract_name=nft_contract_info.get("name", current_contract_address_cs), 
                    token_symbol=nft_contract_info.get("symbol", "NFT")
                )
            elif len(log_entry.topics) == 3:  # ERC20
                #logger.info(f"    Detected ERC20 Transfer (3 topics) on {current_contract_address_cs} for tx {log_entry.transactionHash.hex()}")
                contract_decoder = w3a_local.eth.contract(abi=event_def["abi_fragment"])
                decoded_event = contract_decoder.events[event_name_in_abi]().process_log(log_entry)
                args = decoded_event.args
                token_info = await get_token_info(
                    current_contract_address_cs, 
                    w3a_local, 
                    known_tokens_cache_param, 
                    token_info_cache_lock_param, 
                    erc20_minimal_abi_for_info_param
                )
                value_raw = args.value
                value_adjusted = None
                if token_info.get("decimals") is not None and isinstance(token_info["decimals"], int) and token_info["decimals"] >= 0:
                    value_adjusted = value_raw / (10**token_info["decimals"])
                    
                return data_models.Erc20TransferData(
                    **common_event_data_kwargs, 
                    from_address=w3a_local.to_checksum_address(args.get('from')), 
                    to_address=w3a_local.to_checksum_address(args.get('to')), 
                    value_raw=value_raw, 
                    value_adjusted=value_adjusted, 
                    token_symbol=token_info.get("symbol"), 
                    token_decimals=token_info.get("decimals")
                )
            else:  # Unexpected topic count
                logger.warning(f"    Transfer on {current_contract_address_cs} (tx: {log_entry.transactionHash.hex()}) unexpected topics: {len(log_entry.topics)}. Skip.")
                return None
        else:  # 其他事件
            contract_decoder = w3a_local.eth.contract(abi=event_def["abi_fragment"])
            event_name_in_abi = next((item['name'] for item in event_def['abi_fragment'] if item['type'] == 'event'), None)
            if not event_name_in_abi:
                logger.error(f"    Cannot find event name in ABI for '{event_def['name']}' on {current_contract_address_cs}")
                return None
            
            first_event_in_abi = next((item for item in event_def['abi_fragment'] if item['type'] == 'event'), None)
            if not first_event_in_abi:
                return None  # Should not happen
                
            num_expected_indexed = sum(1 for inp in first_event_in_abi.get('inputs', []) if inp.get('indexed'))
            if len(log_entry.topics) != (num_expected_indexed + 1):
                logger.error(f"    Event '{event_def['name']}' on {current_contract_address_cs} (tx: {log_entry.transactionHash.hex()}) "
                             f"ABI for '{event_name_in_abi}' expects {num_expected_indexed} indexed topics, "
                             f"log has {len(log_entry.topics) - 1}. Skipping.")
                return None

            decoded_event = contract_decoder.events[event_name_in_abi]().process_log(log_entry)
            args = decoded_event.args
            event_name_to_process = event_def["name"]
            #logger.info(f"  Successfully processed log for event '{event_name_to_process}' (ABI: {event_name_in_abi}) on {current_contract_address_cs}. Args: {dict(args)}")

            if event_name_to_process == "Erc20Approval":
                token_info = await get_token_info(
                    current_contract_address_cs, 
                    w3a_local, 
                    known_tokens_cache_param, 
                    token_info_cache_lock_param, 
                    erc20_minimal_abi_for_info_param
                )
                value_raw = args.value
                value_adjusted = None
                if token_info.get("decimals") is not None and isinstance(token_info["decimals"], int) and token_info["decimals"] >= 0:
                    value_adjusted = value_raw / (10**token_info["decimals"])
                    
                return data_models.Erc20ApprovalData(
                    **common_event_data_kwargs, 
                    owner=w3a_local.to_checksum_address(args.owner), 
                    spender=w3a_local.to_checksum_address(args.spender), 
                    value_raw=value_raw, 
                    value_adjusted=value_adjusted, 
                    token_symbol=token_info.get("symbol"), 
                    token_decimals=token_info.get("decimals")
                )
            elif event_name_to_process == "WbnbDeposit":
                return data_models.WbnbDepositData(
                    **common_event_data_kwargs, 
                    dst_address=w3a_local.to_checksum_address(args.dst), 
                    amount_wei=args.wad, 
                    amount_bnb=float(w3a_local.from_wei(args.wad, 'ether'))
                )
            elif event_name_to_process == "WbnbWithdrawal":
                return data_models.WbnbWithdrawalData(
                    **common_event_data_kwargs, 
                    src_address=w3a_local.to_checksum_address(args.src), 
                    amount_wei=args.wad, 
                    amount_bnb=float(w3a_local.from_wei(args.wad, 'ether'))
                )
            elif event_name_to_process in ["DexV2Sync", "DexV2Swap", "DexV2Mint", "DexV2Burn"]:
                pair_token_info = await get_pair_token_details(
                    current_contract_address_cs, 
                    w3a_local, 
                    known_tokens_cache_param, 
                    token_info_cache_lock_param, 
                    erc20_minimal_abi_for_info_param
                )
                t0_addr, t1_addr, t0_sym, t1_sym, t0_dec, t1_dec = (None,) * 6
                if pair_token_info:
                    t0_addr, t1_addr = pair_token_info["token0"].get("address"), pair_token_info["token1"].get("address")
                    t0_sym, t1_sym = pair_token_info["token0"].get("symbol"), pair_token_info["token1"].get("symbol")
                    t0_dec, t1_dec = pair_token_info["token0"].get("decimals"), pair_token_info["token1"].get("decimals")
                    
                if event_name_to_process == "DexV2Sync":
                    p_t1_t0, p_t0_t1 = None, None
                    if isinstance(t0_dec, int) and t0_dec >= 0 and isinstance(t1_dec, int) and t1_dec >= 0 and args.reserve0 > 0 and args.reserve1 > 0:
                        adj_r0, adj_r1 = args.reserve0 / (10**t0_dec), args.reserve1 / (10**t1_dec)
                        if adj_r0 > 1e-18:
                            p_t1_t0 = adj_r1 / adj_r0
                        if adj_r1 > 1e-18:
                            p_t0_t1 = adj_r0 / adj_r1
                    else:
                        logger.warning(f"Pair {current_contract_address_cs} (Sync) data issue for price. T0D={t0_dec},T1D={t1_dec},R0={args.reserve0},R1={args.reserve1}")
                        
                    return data_models.DexV2SyncData(
                        **common_event_data_kwargs, 
                        reserve0=args.reserve0, 
                        reserve1=args.reserve1,
                        token0_address=t0_addr, 
                        token1_address=t1_addr, 
                        token0_symbol=t0_sym, 
                        token1_symbol=t1_sym, 
                        token0_decimals=t0_dec, 
                        token1_decimals=t1_dec, 
                        price_t1_div_t0=p_t1_t0, 
                        price_t0_div_t1=p_t0_t1
                    )
                elif event_name_to_process == "DexV2Swap":
                    print(f'--------------------------------------DexV2Swap------------------------------------------------------')
                    return data_models.DexV2SwapData(
                        **common_event_data_kwargs, 
                        sender=w3a_local.to_checksum_address(args.sender), 
                        to=w3a_local.to_checksum_address(args.to), 
                        amount0_in=args.amount0In, 
                        amount1_in=args.amount1In, 
                        amount0_out=args.amount0Out, 
                        amount1_out=args.amount1Out, 
                        token0_address=t0_addr, 
                        token1_address=t1_addr, 
                        token0_symbol=t0_sym, 
                        token1_symbol=t1_sym, 
                        token0_decimals=t0_dec, 
                        token1_decimals=t1_dec
                    )
                elif event_name_to_process == "DexV2Mint":
                    print(f'--------------------------------------DexV2Mint------------------------------------------------------')
                    return data_models.DexV2MintData(
                        **common_event_data_kwargs, 
                        sender=w3a_local.to_checksum_address(args.sender), 
                        amount0=args.amount0, 
                        amount1=args.amount1, 
                        token0_address=t0_addr, 
                        token1_address=t1_addr, 
                        token0_symbol=t0_sym, 
                        token1_symbol=t1_sym, 
                        token0_decimals=t0_dec, 
                        token1_decimals=t1_dec
                    )
                elif event_name_to_process == "DexV2Burn":
                    print(f'--------------------------------------DexV2PairCreated------------------------------------------------------')
                    return data_models.DexV2BurnData(
                        **common_event_data_kwargs, 
                        sender=w3a_local.to_checksum_address(args.sender), 
                        to=w3a_local.to_checksum_address(args.to), 
                        amount0=args.amount0, 
                        amount1=args.amount1, 
                        token0_address=t0_addr, 
                        token1_address=t1_addr, 
                        token0_symbol=t0_sym, 
                        token1_symbol=t1_sym, 
                        token0_decimals=t0_dec, 
                        token1_decimals=t1_dec
                    )
            elif event_name_to_process == "DexV2PairCreated":
                print(f'--------------------------------------DexV2PairCreated------------------------------------------------------')
                t0_cs, t1_cs, p_cs = w3a_local.to_checksum_address(args.token0), w3a_local.to_checksum_address(args.token1), w3a_local.to_checksum_address(args.pair)
                t0_coro = get_token_info(t0_cs, w3a_local, known_tokens_cache_param, token_info_cache_lock_param, erc20_minimal_abi_for_info_param)
                t1_coro = get_token_info(t1_cs, w3a_local, known_tokens_cache_param, token_info_cache_lock_param, erc20_minimal_abi_for_info_param)
                t0_d, t1_d = await asyncio.gather(t0_coro, t1_coro)
                
                t0_model_d = t0_d if t0_d and t0_d.get("symbol") not in ["ERROR_FETCH", "CACHE_MISS", "UNEXPECTED_CACHE_MISS"] else {"symbol": None, "decimals": None, "address": t0_cs}
                t1_model_d = t1_d if t1_d and t1_d.get("symbol") not in ["ERROR_FETCH", "CACHE_MISS", "UNEXPECTED_CACHE_MISS"] else {"symbol": None, "decimals": None, "address": t1_cs}
                
                if t0_model_d.get("symbol") and t1_model_d.get("symbol"):
                    pair_info_cache = {"token0": t0_model_d, "token1": t1_model_d}
                    if hasattr(redis_manager, 'cache_pair_token_details'):
                        await redis_manager.cache_pair_token_details(p_cs, pair_info_cache)
                        
                return data_models.DexV2PairCreatedData(
                    **common_event_data_kwargs, 
                    token0=t0_cs,
                    token1=t1_cs,
                    pair=p_cs,
                    all_pairs_length=args.allPairsLength,
                    token0_symbol=t0_model_d.get("symbol"),
                    token1_symbol=t1_model_d.get("symbol"),
                    token0_decimals=t0_model_d.get("decimals"),
                    token1_decimals=t1_model_d.get("decimals")
                )
            else:
                logger.warning(f"    未实现事件 '{event_name_to_process}' (合约 {current_contract_address_cs} tx: {log_entry.transactionHash.hex()}) 的解码，跳过。")
                return None
    except Exception as e_decode_inner:
        event_name_for_error = event_def.get('name', 'UnknownEvent')
        logger.error(f"    解码事件 '{event_name_for_error}' (tx: {log_entry.transactionHash.hex()}) 时内部错误: {type(e_decode_inner).__name__} - {e_decode_inner}", exc_info=True)
        return None

    except Exception as e_decode_inner:
        event_name_for_error = event_def.get('name', 'UnknownEvent(NoNameInDef)') if event_def else 'UnknownEvent(NoEventDef)'
        logger.error(f"    解码事件 '{event_name_for_error}' (tx: {log_entry.transactionHash.hex()}) 时发生内部错误: {type(e_decode_inner)} - {e_decode_inner}", exc_info=True)
        return None


async def fetch_receipt_with_retry(
    w3a_for_construction: AsyncWeb3, # 用于构造 lambda
    tx_hash: HexBytes,
    max_retries: int = 2, # 减少这里的重试，因为 dispatcher worker 内部也有重试
    base_delay: float = 0.3,
    max_delay: float = 3.0
):
    for attempt in range(max_retries + 1): # 0, 1, 2
        try:
            receipt = await rpc_dispatcher.schedule_rpc(
                lambda w3a_inst: w3a_inst.eth.get_transaction_receipt(tx_hash),
                task_description=f"getReceipt_{tx_hash.hex()[:12]}",
                timeout=25.0 # 给调度和执行的总超时
            )
            if receipt:
                return receipt
            logger.warning(f"获取交易 {tx_hash.hex()} 收据返回 None (尝试 {attempt + 1}/{max_retries+1}) (via dispatcher).")
            if attempt < max_retries : await asyncio.sleep(min(base_delay * (1.5**attempt), max_delay)) # 调整退避
        except asyncio.TimeoutError: # schedule_rpc 的 timeout
            logger.warning(f"获取交易 {tx_hash.hex()} 收据调度/执行超时 (尝试 {attempt+1}/{max_retries+1}).")
            if attempt < max_retries : await asyncio.sleep(min(base_delay * (1.5**attempt), max_delay))
        except (Web3RPCError, ProviderConnectionError, WebsocketsConnectionClosedError) as e_rpc_disp: # 从 dispatcher 抛出的错误
            logger.warning(f"获取交易 {tx_hash.hex()} 收据失败 (尝试 {attempt+1}/{max_retries+1}) (via dispatcher): {type(e_rpc_disp).__name__} - {e_rpc_disp}")
            if attempt < max_retries : await asyncio.sleep(min(base_delay * (1.5**attempt), max_delay))
            else: break # 最大重试后跳出
        except Exception as e_other: # 其他未知错误
            logger.error(f"获取交易 {tx_hash.hex()} 收据调度时发生未知错误 (尝试 {attempt+1}): {type(e_other).__name__} - {e_other}", exc_info=True)
            if attempt < max_retries : await asyncio.sleep(min(base_delay * (1.5**attempt), max_delay))
            else: break
    logger.error(f"获取交易 {tx_hash.hex()} 收据失败，已达最大重试次数 (via dispatcher)。")
    return None

# --- process_new_block 函数 ---
async def process_new_block(
    block_hash: HexBytes,
    block_number: int,
    w3a_param: AsyncWeb3,  # 用于本地操作和构造 lambda
    wallets_to_monitor_checksum: List[str],
    event_registry: Dict[str, Any],
    known_tokens_info_cache: Dict[str, Dict[str, Any]],
    token_info_cache_lock: asyncio.Semaphore,
    erc20_minimal_abi_for_info: List[Dict[str, Any]]
):
    overall_start_time = time.monotonic()
    logger.info(f"Block Processor: 开始处理区块 {block_number} (Hash: {block_hash.hex()})")
    processed_data_for_handler: List[data_models.BaseEventData] = []

    try:
        t_start_get_block = time.monotonic()
        # get_block 频率低，暂时不通过 dispatcher，但也可以选择通过
        # block_data = await rpc_dispatcher.schedule_rpc(
        #     lambda w3a_inst: w3a_inst.eth.get_block(block_hash, full_transactions=True),
        #     task_description=f"getBlock_{block_number}", timeout=45.0
        # )
        block_data: Optional[BlockData] = await asyncio.wait_for(
            w3a_param.eth.get_block(block_hash, full_transactions=True),
            timeout=30.0  # 保持原超时
        )
        logger.info(f"Block {block_number}: 获取区块数据耗时: {time.monotonic() - t_start_get_block:.4f}s")
        if not block_data:  # ... (处理 block_data 为 None)
            logger.warning(f"Block Processor:未能获取区块 {block_number} 数据。")
            return
        block_timestamp = block_data.timestamp
        num_transactions = len(block_data.get('transactions', []))
        logger.debug(f"Block {block_number}: 时间戳: {block_timestamp}，含 {num_transactions} 笔交易。")

        receipts_map: Dict[HexBytes, TxReceipt] = {}
        t_start_receipts = time.monotonic()
        if num_transactions > 0:
            receipts_fetched_successfully_in_batch = False
            try:
                logger.info(f"Block {block_number}: 尝试批量获取 {num_transactions} 条收据 via dispatcher...")
                batch_receipt_timeout = min(max(20.0, num_transactions * 0.75), 75.0)
                all_receipts_list = await rpc_dispatcher.schedule_rpc(
                    lambda w3a_inst: w3a_inst.eth.get_block_receipts(block_hash),
                    task_description=f"getBlockReceipts_{block_number}",
                    timeout=batch_receipt_timeout
                )
                if all_receipts_list is not None:  # ... (处理批量获取结果，与你之前代码一致)
                    logger.info(f"Block {block_number}: 批量获取成功 {len(all_receipts_list)} 条收据。")
                    for r_item in all_receipts_list:
                        if r_item and r_item.transactionHash:
                            receipts_map[r_item.transactionHash] = r_item
                    if len(receipts_map) == num_transactions:
                        receipts_fetched_successfully_in_batch = True
                    else:
                        logger.warning(f"Block {block_number}: 批量获取收据数量 {len(receipts_map)}/{num_transactions} 不符。")
                else:
                    logger.warning(f"Block {block_number}: 批量获取收据 (via dispatcher) 返回 None。")
            except Exception as e_batch_receipts:
                logger.warning(f"Block {block_number}: 批量获取收据失败 (via dispatcher): {type(e_batch_receipts).__name__} - {e_batch_receipts}")

            if not receipts_fetched_successfully_in_batch and num_transactions > len(receipts_map):
                logger.warning(f"Block {block_number}: 批量获取收据失败/不完整，逐个获取缺失的收据...")
                tx_hashes_to_fetch = [tx.hash for tx in block_data.transactions if tx.hash not in receipts_map]
                if tx_hashes_to_fetch:
                    logger.debug(f"Block {block_number}: 准备逐个获取 {len(tx_hashes_to_fetch)} 个缺失收据...")

                    MAX_CONCURRENT_INDIVIDUAL_FETCH = 30  # 限制并发
                    for i in range(0, len(tx_hashes_to_fetch), MAX_CONCURRENT_INDIVIDUAL_FETCH):
                        batch_hashes = tx_hashes_to_fetch[i:i + MAX_CONCURRENT_INDIVIDUAL_FETCH]
                        # fetch_receipt_with_retry 内部已经使用了 rpc_dispatcher
                        fetch_tasks = [fetch_receipt_with_retry(w3a_param, tx_h) for tx_h in batch_hashes]
                        results = await asyncio.gather(*fetch_tasks, return_exceptions=True)
                        '''
                        for res_item in results:
                            if isinstance(res_item, TxReceipt) and res_item.transactionHash:
                                receipts_map[res_item.transactionHash] = res_item
                            elif isinstance(res_item, Exception):
                                logger.error(f"Block {block_number}: 逐个获取单个收据失败: {res_item}")
                        '''
                        # results = await asyncio.gather(*batch_tasks, return_exceptions=True) # 假设 batch_tasks 是 fetch_receipt_with_retry 的结果
                        for res_item in results:
                            logger.info(f"-----------------------------------------------------》Type of res_item from gather: {type(res_item)}")  # 保持这个调试日志
                            # if isinstance(res_item, TxReceipt) and res_item.transactionHash: # <--- 原来的检查
                            # +++ 修改为更安全的鸭子类型检查 +++
                            if isinstance(res_item, dict) and \
                                    res_item.get("transactionHash") is not None and \
                                    isinstance(res_item.get("logs"), list):  # TxReceipt 必须有 logs 字段 (可以是空列表)

                                # 我们可以假设如果它有这些关键字段，它就是我们期望的 TxReceipt 结构
                                # 但为了类型系统的严谨性，最好还是能正确使用 isinstance
                                # 如果 type(res_item) 打印出来是 web3.types.TxReceipt，那么问题可能更深层
                                # 如果是普通的 dict，那么直接使用它作为 TxReceipt 类型可能不安全

                                # 临时方案：如果它看起来像，就用它
                                try:
                                    tx_hash_from_item = res_item.get("transactionHash")
                                    # web3.py 的 TxReceipt 通常是 AttributeDict，可以直接用属性访问
                                    # 如果 res_item 是普通 dict，AttributeDict(res_item) 可以转换
                                    # 但如果直接用，需要用 .get()
                                    if isinstance(tx_hash_from_item, HexBytes):
                                        receipts_map[tx_hash_from_item] = res_item  # type: ignore # 我们承担类型风险
                                    elif isinstance(tx_hash_from_item, str):  # 有时可能是字符串
                                        receipts_map[HexBytes(tx_hash_from_item)] = res_item  # type: ignore
                                    else:
                                        logger.warning(f"Got item with unexpected transactionHash type: {type(tx_hash_from_item)}")

                                except Exception as e_assign_receipt:
                                    logger.error(f"Error assigning receipt to map: {e_assign_receipt}, item: {res_item}")

                            elif isinstance(res_item, Exception):
                                logger.error(f"Block {block_number}: 逐个获取单个收据时，一个任务返回了异常: {res_item}")
                            # else: (可以不打日志，如果返回 None 代表获取失败而已)

                        if len(tx_hashes_to_fetch) > MAX_CONCURRENT_INDIVIDUAL_FETCH:
                            await asyncio.sleep(0.1)  # 批次间延时
                    logger.info(f"Block {block_number}: 通过逐个获取，总共得到 {len(receipts_map)} 条收据。")
        else:
            logger.info(f"Block {block_number}: 区块中没有交易。")
        logger.info(f"Block {block_number}: 获取所有收据总耗时: {time.monotonic() - t_start_receipts:.4f}s")

        # 3. 处理原生交易 (与你之前的代码一致，使用 w3a_param)
        t_start_native = time.monotonic()
        if block_data.transactions:  # ... (粘贴你完整的原生交易处理逻辑)
            print(f'-------------------------->{len(block_data.transactions)}')
            for tx_data in block_data.transactions:
                # ... (完全同你之前的版本)
                tx_hash = tx_data.hash
                from_addr_raw_str = tx_data.get('from')
                #print(from_addr_raw_str)
                to_addr_raw_str = tx_data.get('to')
                #print(tx_hash)
                tx_from_cs = w3a_param.to_checksum_address(from_addr_raw_str) if from_addr_raw_str else "0x0000000000000000000000000000000000000000"
                #print(tx_from_cs)
                tx_to_cs = w3a_param.to_checksum_address(to_addr_raw_str) if to_addr_raw_str else None
                wallets_lower_set = {w.lower() for w in wallets_to_monitor_checksum}
                #print(wallets_lower_set)
                is_monitored_from = tx_from_cs.lower() in wallets_lower_set
                is_monitored_to = tx_to_cs is not None and tx_to_cs.lower() in wallets_lower_set
                if is_monitored_from or is_monitored_to:
                #if 1==1:
                    tx_receipt = receipts_map.get(tx_hash)
                    #print(tx_receipt)
                    status = tx_receipt.status if tx_receipt else None
                    #print(status)
                    gas_used = tx_receipt.gasUsed if tx_receipt else None
                    gas_price = tx_data.gasPrice
                    if tx_receipt and hasattr(tx_receipt, 'effectiveGasPrice') and tx_receipt.effectiveGasPrice is not None:
                        gas_price = tx_receipt.effectiveGasPrice
                    value_bnb = float(w3a_param.from_wei(tx_data.value, 'ether'))
                    input_data_hex = tx_data.input.hex() if isinstance(tx_data.input, HexBytes) else str(tx_data.input)
                    if not input_data_hex:
                        input_data_hex = "0x"
                    is_contract_creation = (tx_data.to is None and input_data_hex != "0x")
                    native_event_type_desc = "钱包原生操作"
                    involved_wallets_for_tx: List[str] = []
                    if is_contract_creation and is_monitored_from:
                        native_event_type_desc = "合约创建(原生)"
                        involved_wallets_for_tx.append(tx_from_cs)
                    elif input_data_hex != "0x" and is_monitored_from and tx_to_cs is not None:
                        native_event_type_desc = "合约交互(原生)"
                        involved_wallets_for_tx.append(tx_from_cs)
                    elif value_bnb > 0:
                        if is_monitored_from:
                            native_event_type_desc = "BNB转出"
                            involved_wallets_for_tx.append(tx_from_cs)
                        if is_monitored_to and tx_to_cs:
                            native_event_type_desc = "BNB转入" if not is_monitored_from else "BNB内部转账"
                            (not tx_to_cs in involved_wallets_for_tx) and involved_wallets_for_tx.append(tx_to_cs)  # type: ignore
                    elif is_monitored_from:
                        native_event_type_desc = "钱包操作(0值/授权等)"
                        involved_wallets_for_tx.append(tx_from_cs)
                    elif is_monitored_to and tx_to_cs:
                        native_event_type_desc = "钱包接收操作(0值)"
                        involved_wallets_for_tx.append(tx_to_cs)
                    native_tx_obj = data_models.NativeTransactionData(
                        transaction_hash=tx_hash,
                        block_number=block_number,
                        block_hash=block_hash,
                        timestamp=block_timestamp,
                        event_type=native_event_type_desc,
                        from_address=tx_from_cs,
                        value_wei=tx_data.value,
                        value_bnb=value_bnb,
                        to_address=tx_to_cs,
                        gas_used=gas_used,
                        gas_price_wei=gas_price,
                        input_data=input_data_hex,
                        is_contract_creation=is_contract_creation,
                        status=status,
                        involved_wallets=list(set(involved_wallets_for_tx))
                    )
                    processed_data_for_handler.append(native_tx_obj)
        logger.debug(f"Block {block_number}: 处理原生交易耗时: {time.monotonic() - t_start_native:.4f}s")

        # 4. 处理事件日志
        t_start_logs = time.monotonic()
        
        all_logs_from_receipts: List[LogReceipt] = []

        # ... (收集 all_logs_from_receipts 的逻辑与你之前的版本一致) ...
        if receipts_map:
            #print(receipts_map)
            for receipt_item_for_logs in receipts_map.values():
                #print(receipt_item_for_logs)
                if receipt_item_for_logs and receipt_item_for_logs.logs:
                    all_logs_from_receipts.extend(receipt_item_for_logs.logs)

        if all_logs_from_receipts:
            #print('------------------------------------------333333333333333333333333333333333333333333333333')
            logger.info(f"Block {block_number}: 准备并行解码 {len(all_logs_from_receipts)} 个日志条目...")
            MAX_CONCURRENT_DECODES =20  # 保持这个并发限制
            decoded_event_results_all = []
            for i in range(0, len(all_logs_from_receipts), MAX_CONCURRENT_DECODES):
                batch_logs = all_logs_from_receipts[i:i + MAX_CONCURRENT_DECODES]
                log_decode_tasks = [
                    decode_log_entry(
                        log_entry_item, w3a_param, event_registry, block_timestamp,
                        known_tokens_info_cache, token_info_cache_lock,
                        event_definitions.ERC20_MINIMAL_ABI_FOR_INFO  # 直接从 event_definitions 导入
                    ) for log_entry_item in batch_logs
                ]
                batch_results = await asyncio.gather(*log_decode_tasks, return_exceptions=True)
                decoded_event_results_all.extend(batch_results)
                if len(all_logs_from_receipts) > MAX_CONCURRENT_DECODES:
                    await asyncio.sleep(0.05)

            for result in decoded_event_results_all:  # ... (处理结果与你之前的版本一致) ...
                if isinstance(result, data_models.BaseEventData):
                    processed_data_for_handler.append(result)
                elif isinstance(result, Exception):
                    logger.error(f"Block {block_number}: 解码日志时捕获到错误: {type(result)} - {result}", exc_info=result)
        logger.debug(f"Block {block_number}: 处理事件日志耗时: {time.monotonic() - t_start_logs:.4f}s")

        # 5. 将提取到的数据传递给 event_handler (与你之前的版本一致)
        # ... (粘贴你完整的 event_handler 调用和后续日志) ...
        t_start_handler = time.monotonic()
        if processed_data_for_handler:
            print('------------------------------------------444444444444444444444444444')
            logger.info(f"Block {block_number}: 共提取到 {len(processed_data_for_handler)} 条原生交易/已解码事件。")
            for idx, p_data in enumerate(processed_data_for_handler):
                logger.debug(f"    processed_data[{idx}]: Type={type(p_data)}, EventType='{p_data.event_type}', Contract={getattr(p_data, 'contract_address', 'N/A')}")
                if isinstance(p_data, data_models.DexV2SyncData):
                    logger.debug(f"      Found DexV2SyncData in list: {p_data}")
            if hasattr(event_handler, 'handle_processed_block_data'):
                await event_handler.handle_processed_block_data(processed_data_for_handler, wallets_to_monitor_checksum)
            else:
                logger.warning("event_handler.handle_processed_block_data 未定义或未导入。")
        else:
            logger.info(f"Block {block_number}: 未提取到与监控目标相关的原生交易或已定义事件。")
        logger.debug(f"Block {block_number}: Event handler调用耗时: {time.monotonic() - t_start_handler:.4f}s")
        await asyncio.sleep(0.01)
        total_time = time.monotonic() - overall_start_time
        logger.info(f"Block Processor: 区块 {block_number} (Hash: {block_hash.hex()}) 处理完成，总耗时: {total_time:.4f}s。")

    except WebsocketsConnectionClosedError as e_ws_closed:  # ... (异常处理与你之前的版本一致) ...
        logger.error(f"Block Processor: WebSocket 连接在处理区块 {block_number} 时关闭: {e_ws_closed}. 跳过此区块。")
        if hasattr(web3_utils, 'disconnect_node_async'):
            logger.info("Block Processor: 检测到连接关闭，尝试调用 web3_utils.disconnect_node_async()。")
            await web3_utils.disconnect_node_async()
        return
    except asyncio.TimeoutError as e_timeout:
        logger.error(f"Block Processor: 处理区块 {block_number} 时发生顶层超时错误: {e_timeout}. 跳过此区块。")
    except Exception as e:
        logger.error(f"Block Processor: 处理区块 {block_number} 时发生未知严重错误: {type(e)} - {e}", exc_info=True)