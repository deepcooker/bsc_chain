# blockchain_monitor/block_processor.py

import asyncio
import logging
import time
from typing import List, Dict, Any, Optional, Tuple, Set
from hexbytes import HexBytes
from web3 import AsyncWeb3
from web3.types import BlockData, TxReceipt, LogReceipt
from web3.exceptions import Web3RPCError, ProviderConnectionError, LogTopicError, ContractLogicError

from . import data_models
from . import event_definitions
from . import event_handler
from .utils.helpers import get_token_info
from .persistence import redis_manager
from . import rpc_dispatcher
from . import web3_utils

# --- +++ 修改点：添加这行导入以解决 NameError +++ ---
import multiprocessing
from typing import List, Dict, Any, Optional, Tuple, Set
# --- +++ 修改结束 +++ ---


try:
    from websockets.exceptions import ConnectionClosedError as WebsocketsConnectionClosedError
except ImportError:
    WebsocketsConnectionClosedError = ConnectionError

logger = logging.getLogger(__name__)

# --- 已有辅助函数 (保持不变) ---
_pending_pair_details_requests: Dict[str, asyncio.Future] = {}
_pending_pair_lock = asyncio.Lock()

async def get_pair_token_details(
    pair_address_cs: str,
    w3a_for_construction: AsyncWeb3,
    known_tokens_cache: dict[str, dict[str, Any]],
    cache_lock: asyncio.Semaphore,
    erc20_abi_fragment: List[Dict[str, Any]]
) -> Optional[Dict[str, Dict[str, Any]]]:
    cached_pair_info = await redis_manager.get_cached_pair_token_details(pair_address_cs)
    if cached_pair_info is not None:
        return cached_pair_info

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
        logger.debug(f"Pair {pair_address_cs} details not in Redis, fetching from chain...")
        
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

        token0_details_coro = get_token_info(
            token0_address_cs, 
            w3a_for_construction, 
            known_tokens_cache, 
            cache_lock, 
            erc20_abi_fragment
        )
        token1_details_coro = get_token_info(
            token1_address_cs, 
            w3a_for_construction, 
            known_tokens_cache, 
            cache_lock, 
            erc20_abi_fragment
        )
        token0_details, token1_details = await asyncio.gather(token0_details_coro, token1_details_coro)

        if token0_details and "ERROR" not in token0_details.get("symbol", "") and \
           token1_details and "ERROR" not in token1_details.get("symbol", ""):
            
            result_data = {
                # --- 修改：使用 .get() 提供默认值，并确保 address 存在 ---
                "token0": {
                    "address": token0_details.get("address", token0_address_cs),
                    "symbol": token0_details.get("symbol"),
                    "decimals": token0_details.get("decimals")
                },
                "token1": {
                    "address": token1_details.get("address", token1_address_cs),
                    "symbol": token1_details.get("symbol"),
                    "decimals": token1_details.get("decimals")
                },
            }
            await redis_manager.cache_pair_token_details(pair_address_cs, result_data)
     
        else:
            logger.warning(
                f"Failed to fully fetch token details for Pair {pair_address_cs}. "
                f"T0: {token0_details}, T1: {token1_details}"
            )
            result_data = None
        
        future.set_result(result_data)

    except Exception as e_leader:
        logger.error(f"在途请求的领导者任务 (Pair {pair_address_cs}) 失败: {e_leader}", exc_info=True)
        if not future.done():
            future.set_result(None)
    finally:
        async with _pending_pair_lock:
            if pair_address_cs in _pending_pair_details_requests:
                del _pending_pair_details_requests[pair_address_cs]
        logger.debug(f"Pair {pair_address_cs} 的在途请求处理完毕，已从字典移除。")

    return result_data


# 在 block_processor.py 中，临时替换 decode_log_entry 用于测试

async def decode_log_entry_test(
    log_entry: LogReceipt,
    w3a_local: AsyncWeb3,
    event_registry: Dict[str, Any],
    block_timestamp: int,
    # 后面的参数暂时不用了
    known_tokens_cache_param: Dict[str, Dict[str, Any]],
    token_info_cache_lock_param: asyncio.Semaphore,
    erc20_minimal_abi_for_info_param: List[Dict[str, Any]]
) -> Optional[data_models.BaseEventData]:
    if not log_entry.topics:
        return None
  
    event_signature_topic_for_lookup = log_entry.topics[0].hex()
    event_def = event_registry.get(event_signature_topic_for_lookup)
    if not event_def:
        return None
        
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

        # --- 所有 get_token_info 调用都被移除 ---
        contract_decoder = w3a_local.eth.contract(abi=event_def["abi_fragment"])
        event_name_in_abi = next((item['name'] for item in event_def['abi_fragment'] if item['type'] == 'event'), None)
        if not event_name_in_abi: return None
        
        decoded_event = contract_decoder.events[event_name_in_abi]().process_log(log_entry)
        args = decoded_event.args

        if event_def["name"] == "Erc20Transfer":
            print(event_def["name"])
            # 使用默认值，不进行RPC调用
            return data_models.Erc20TransferData(
                **common_event_data_kwargs, 
                from_address=w3a_local.to_checksum_address(args.get('from')), 
                to_address=w3a_local.to_checksum_address(args.get('to')), 
                value_raw=args.value,
                token_symbol="TKN", 
                token_decimals=18 
            )
        # 对于其他事件类型，也同样简化或直接返回None
        # ...

    except Exception:
        # 在测试中，我们可以暂时忽略解码错误
        return None
    
    return None # 默认不处理其他事件



    
    
    
    
async def decode_log_entry(
    log_entry: LogReceipt,
    w3a_local: AsyncWeb3,  # 用于本地操作和构造 lambda
    event_registry: Dict[str, Any],
    block_timestamp: int,
    known_tokens_cache_param: Dict[str, Dict[str, Any]],
    token_info_cache_lock_param: asyncio.Semaphore,
    erc20_minimal_abi_for_info_param: List[Dict[str, Any]],
    # +++ 新增：接收 learning_queue +++
    learning_queue: Optional[asyncio.Queue[str]]
) -> Optional[data_models.BaseEventData]:
    if not log_entry.topics:
        return None

    topic_zero_hexbytes = log_entry.topics[0]
  
    #print('------------------------------------')
    #print(topic_zero_hexbytes)
    #await asyncio.sleep(1000)    
    
    hex_string_from_topic_no_prefix = topic_zero_hexbytes.hex()
    event_signature_topic_for_lookup = ("0x" + hex_string_from_topic_no_prefix).lower().strip()
    
    event_def = event_registry.get(event_signature_topic_for_lookup)
    if not event_def:
        return None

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
                common_event_data_kwargs["event_type"] = "Erc721Transfer"
                erc721_contract_decoder = w3a_local.eth.contract(abi=event_definitions.ERC721_TRANSFER_ABI_FRAGMENT)
                decoded_event = erc721_contract_decoder.events[event_name_in_abi]().process_log(log_entry)
                args = decoded_event.args
                nft_contract_info = await get_token_info(
                    current_contract_address_cs,
                    w3a_local,
                    known_tokens_cache_param,
                    token_info_cache_lock_param,
                    erc20_minimal_abi_for_info_param,learning_queue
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
                contract_decoder = w3a_local.eth.contract(abi=event_def["abi_fragment"])
                decoded_event = contract_decoder.events[event_name_in_abi]().process_log(log_entry)
                args = decoded_event.args
                token_info = await get_token_info(
                    current_contract_address_cs,
                    w3a_local,
                    known_tokens_cache_param,
                    token_info_cache_lock_param,
                    erc20_minimal_abi_for_info_param,learning_queue
                )
                value_raw = args.value
                value_adjusted = None
                if token_info and token_info.get("decimals") is not None and isinstance(token_info["decimals"], int) and token_info["decimals"] >= 0:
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
            else:
                logger.warning(f"    Transfer on {current_contract_address_cs} (tx: {log_entry.transactionHash.hex()}) unexpected topics: {len(log_entry.topics)}. Skip.")
                return None

        # --- 其他事件 ---
        else:
            abi_to_use = event_def["abi_fragment"]
            event_name_to_process = event_def["name"]

            # +++ 修改点：动态选择 ABI 以处理非标准事件 +++
            if event_name_to_process == "WbnbDeposit" and len(log_entry.topics) == 1:
                abi_to_use = event_definitions.WBNB_DEPOSIT_NON_INDEXED_ABI_FRAGMENT
                logger.debug(f"Non-standard WbnbDeposit detected on {current_contract_address_cs}")
            
            elif event_name_to_process == "WbnbWithdrawal" and len(log_entry.topics) == 1:
                abi_to_use = event_definitions.WBNB_WITHDRAWAL_NON_INDEXED_ABI_FRAGMENT
                logger.debug(f"Non-standard WbnbWithdrawal detected on {current_contract_address_cs}")
            
            elif event_name_to_process == "Erc20Approval":
                if len(log_entry.topics) == 4:
                    abi_to_use = event_definitions.ERC721_APPROVAL_ABI_FRAGMENT
                    common_event_data_kwargs["event_type"] = "Erc721Approval"
                    event_name_to_process = "Erc721Approval"
                elif len(log_entry.topics) != 3:
                    logger.warning(f"    Event 'Erc20Approval' on {current_contract_address_cs} (tx: {log_entry.transactionHash.hex()}) has unexpected topic count: {len(log_entry.topics)}. Skipping.")
                    return None
            # --- 修改结束 ---
            
            contract_decoder = w3a_local.eth.contract(abi=abi_to_use)
            event_name_in_abi = next((item['name'] for item in abi_to_use if item['type'] == 'event'), None)
            if not event_name_in_abi:
                return None
            
            decoded_event = contract_decoder.events[event_name_in_abi]().process_log(log_entry)
            args = decoded_event.args

            if event_name_to_process == "Erc20Approval":
                token_info = await get_token_info(
                    current_contract_address_cs,
                    w3a_local,
                    known_tokens_cache_param,
                    token_info_cache_lock_param,
                    erc20_minimal_abi_for_info_param,
                    # +++ 新增：传递 learning_queue +++
                    learning_queue
                )
                value_raw = args.value
                value_adjusted = None
                if token_info and token_info.get("decimals") is not None and isinstance(token_info["decimals"], int) and token_info["decimals"] >= 0:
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
                    t0_addr = pair_token_info.get("token0", {}).get("address")
                    t1_addr = pair_token_info.get("token1", {}).get("address")
                    t0_sym = pair_token_info.get("token0", {}).get("symbol")
                    t1_sym = pair_token_info.get("token1", {}).get("symbol")
                    t0_dec = pair_token_info.get("token0", {}).get("decimals")
                    t1_dec = pair_token_info.get("token1", {}).get("decimals")
                
                if event_name_to_process == "DexV2Sync":
                    p_t1_t0, p_t0_t1 = None, None
                    if (isinstance(t0_dec, int) and t0_dec >= 0 and 
                        isinstance(t1_dec, int) and t1_dec >= 0 and 
                        args.reserve0 > 0 and args.reserve1 > 0):
                        try:
                            adj_r0 = args.reserve0 / (10**t0_dec)
                            adj_r1 = args.reserve1 / (10**t1_dec)
                            if adj_r0 > 1e-18: p_t1_t0 = adj_r1 / adj_r0
                            if adj_r1 > 1e-18: p_t0_t1 = adj_r0 / adj_r1
                        except (TypeError, ValueError) as e_price_calc:
                            logger.warning(f"计算价格时出错 for pair {current_contract_address_cs}: {e_price_calc}")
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
                t0_cs, t1_cs, p_cs = (
                    w3a_local.to_checksum_address(args.token0),
                    w3a_local.to_checksum_address(args.token1),
                    w3a_local.to_checksum_address(args.pair)
                )
                t0_coro = get_token_info(
                    t0_cs, w3a_local, known_tokens_cache_param, token_info_cache_lock_param, erc20_minimal_abi_for_info_param,learning_queue
                )
                t1_coro = get_token_info(
                    t1_cs, w3a_local, known_tokens_cache_param, token_info_cache_lock_param, erc20_minimal_abi_for_info_param,learning_queue
                )
                t0_d, t1_d = await asyncio.gather(t0_coro, t1_coro)
                
                t0_model_d = t0_d if t0_d and "ERROR" not in t0_d.get("symbol", "") else {"symbol": None, "decimals": None, "address": t0_cs}
                t1_model_d = t1_d if t1_d and "ERROR" not in t1_d.get("symbol", "") else {"symbol": None, "decimals": None, "address": t1_cs}
                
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
                return None

    except LogTopicError as e:
        logger.warning(f"解码事件 {event_def.get('name', 'Unknown')} at {log_entry.transactionHash.hex()} 时发生 LogTopicError (可能为非标准实现): {e}")
        return None
    except Exception as e_decode_inner:
        event_name_for_error = event_def.get('name', 'UnknownEvent') if event_def else 'UnknownEvent(NoEventDef)'
        logger.error(f"解码事件 '{event_name_for_error}' (tx: {log_entry.transactionHash.hex()}) 时发生内部错误: {type(e_decode_inner)} - {e_decode_inner}", exc_info=True)
        return None



async def fetch_receipt_with_retry(
    w3a_for_construction: AsyncWeb3,
    tx_hash: HexBytes,
    max_retries: int = 2,
    base_delay: float = 0.3,
    max_delay: float = 3.0
):
    for attempt in range(max_retries + 1):
        try:
            receipt = await rpc_dispatcher.schedule_rpc(
                lambda w3a_inst: w3a_inst.eth.get_transaction_receipt(tx_hash),
                task_description=f"getReceipt_{tx_hash.hex()[:12]}",
                timeout=25.0
            )
            if receipt:
                return receipt
            logger.warning(f"获取交易 {tx_hash.hex()} 收据返回 None (尝试 {attempt + 1})。")
            if attempt < max_retries:
                await asyncio.sleep(min(base_delay * (1.5**attempt), max_delay))
        except (asyncio.TimeoutError, Web3RPCError, ProviderConnectionError, WebsocketsConnectionClosedError) as e:
            logger.warning(f"获取交易 {tx_hash.hex()} 收据失败 (尝试 {attempt+1}): {type(e).__name__}")
            if attempt < max_retries:
                await asyncio.sleep(min(base_delay * (1.5**attempt), max_delay))
            else:
                break
        except Exception as e_other:
            logger.error(f"获取交易 {tx_hash.hex()} 收据调度时发生未知错误 (尝试 {attempt+1}): {e_other}", exc_info=True)
            if attempt < max_retries:
                await asyncio.sleep(min(base_delay * (1.5**attempt), max_delay))
            else:
                break
    logger.error(f"获取交易 {tx_hash.hex()} 收据失败，已达最大重试次数。")
    return None


# +++ 这是必须添加的新辅助函数 +++
async def execute_batch_rpc(w3a: AsyncWeb3, batch_payload: List[Dict]) -> Optional[List[Dict]]:
    """
    直接使用 web3 provider 发送一个 JSON-RPC 批量请求。
    """
    provider = w3a.provider
    if provider is None or not hasattr(provider, 'make_request'):
        logger.error("无法执行批量RPC：provider丢失或不支持 'make_request' 方法。")
        return None
    try:
        response = await provider.make_request(method="", params=batch_payload)
        if isinstance(response, dict) and "error" in response:
            logger.error(f"批量RPC请求顶层失败: {response['error']}")
            return None
        if isinstance(response, list):
            return response
        else:
            logger.error(f"批量RPC响应格式不正确，期望列表，得到: {type(response)}")
            return None
    except Exception as e:
        logger.error(f"执行批量RPC时发生异常: {e}", exc_info=True)
        return None


# --- 重构后的 `fetch_raw_block_data` 函数 ---
async def fetch_raw_block_data(
    block_hash: HexBytes,
    block_number: int,
    w3a_param: AsyncWeb3,
    decoding_queue: asyncio.Queue
):
    logger_fetcher = logging.getLogger("Fetcher")
    fetcher_start_time = time.monotonic()
    
    try:
        logger_fetcher.info(f"开始获取区块 {block_number} 的数据 (eth_getLogs)...")
        event_signatures = list(event_definitions.EVENT_DEFINITIONS_REGISTRY.keys())
        
        block_task = w3a_param.eth.get_block(block_number, full_transactions=True)
        logs_task = w3a_param.eth.get_logs({"fromBlock": block_number, "toBlock": block_number, "topics": [event_signatures]})
        
        results = await asyncio.gather(block_task, logs_task, return_exceptions=True)
        block_data, filtered_logs = results[0], results[1]

        if isinstance(block_data, Exception):
            logger_fetcher.error(f"获取区块 {block_number} 数据失败: {block_data}")
            return
        if not block_data:
            logger_fetcher.warning(f"未能获取区块 {block_number} 数据，跳过。")
            return
            
        if isinstance(filtered_logs, Exception):
            logger_fetcher.error(f"获取区块 {block_number} 日志失败 (eth_getLogs): {filtered_logs}，将仅处理原生交易。")
            filtered_logs = []
        
        num_txns = len(block_data.get('transactions', []))
        logger_fetcher.info(f"区块 {block_number} ({num_txns} txns) 收到 {len(filtered_logs)} 条匹配的日志。")

        package: Tuple[int, BlockData, List[LogReceipt]] = (block_number, block_data, filtered_logs)
        await decoding_queue.put(package)
        
        fetcher_total_time = time.monotonic() - fetcher_start_time
        logger_fetcher.info(f"区块 {block_number} 的数据已成功放入解码队列。获取耗时: {fetcher_total_time:.4f}s。")

    except asyncio.CancelledError:
        logger_fetcher.info(f"获取区块 {block_number} 的任务被取消。")
    except Exception as e:
        logger_fetcher.error(f"获取区块 {block_number} 原始数据时发生未知错误: {e}", exc_info=True)
        
        
        
async def fetch_raw_block_data_new(
    block_hash: HexBytes,
    block_number: int,
    w3a_param: AsyncWeb3
) -> Tuple[Optional[BlockData], List[LogReceipt]]: # 注意，这里没有 decoding_queue 参数了
    """
    获取指定区块的完整数据和经过筛选的日志。
    【新架构适配】: 不再将数据放入队列，而是直接返回。
    """
    logger_fetcher = logging.getLogger("FetcherLogic")
    fetcher_start_time = time.monotonic()
    
    try:
        logger_fetcher.debug(f"开始获取区块 {block_number} 的数据 (eth_getBlock, eth_getLogs)...")
        
        event_signatures = list(event_definitions.EVENT_DEFINITIONS_REGISTRY.keys())
        
        block_task = w3a_param.eth.get_block(block_number, full_transactions=True)
        logs_task = w3a_param.eth.get_logs({
            "fromBlock": block_number, 
            "toBlock": block_number, 
            "topics": [event_signatures]
        })
        
        results = await asyncio.gather(block_task, logs_task, return_exceptions=True)
        
        block_data, filtered_logs = results[0], results[1]

        if isinstance(block_data, Exception):
            logger_fetcher.error(f"获取区块 {block_number} 数据失败: {block_data}")
            return None, []
        if not block_data:
            logger_fetcher.warning(f"未能获取区块 {block_number} 数据，返回空。")
            return None, []
            
        if isinstance(filtered_logs, Exception):
            logger_fetcher.error(f"获取区块 {block_number} 日志失败: {filtered_logs}，将仅处理原生交易。")
            filtered_logs = []
        
        fetcher_total_time = time.monotonic() - fetcher_start_time
        logger_fetcher.debug(f"区块 {block_number} 数据获取完毕，耗时: {fetcher_total_time:.4f}s。")

        # 直接返回获取到的数据
        return block_data, filtered_logs

    except asyncio.CancelledError:
        logger_fetcher.info(f"获取区块 {block_number} 的任务被取消。")
        raise
    except Exception as e:
        logger_fetcher.error(f"获取区块 {block_number} 原始数据时发生未知错误: {e}", exc_info=True)
        return None, []        

'''
# --- +++ 修改点2：decode_and_handle_block_data 被彻底重构 +++ ---
async def decode_and_handle_block_data(
    block_number: int,
    block_data: BlockData,
    filtered_logs: List[LogReceipt],
    wallets_to_monitor_checksum: List[str],
    event_registry: Dict[str, Any],
    known_tokens_info_cache: Dict[str, Dict[str, Any]],
    token_info_cache_lock: asyncio.Semaphore,
    erc20_minimal_abi_for_info: List[Dict[str, Any]]
):
    """
    解码处理器 (Decoder) 的最终优化版。
    基于“能产生日志的交易大概率是成功的”假设，完全移除了获取收据的步骤。
    """
    logger_decoder = logging.getLogger("DecoderHandler")
    overall_start_time = time.monotonic()
    
    w3a_param = await web3_utils.get_global_async_web3()
    block_timestamp = block_data.timestamp
    processed_data_for_handler: List[data_models.BaseEventData] = []
    
    # --- +++ 核心修改：完全移除获取收据的逻辑 +++ ---
    logger_decoder.info(f"Block {block_number}: 开始解码，跳过收据获取。")
    # --- +++ 修改结束 +++ ---

    # --- 步骤1：处理原生交易 (基于假设) ---
    t_start_native = time.monotonic()
    if block_data.transactions:
        wallets_lower_set = {w.lower() for w in wallets_to_monitor_checksum}
        for tx_data in block_data.transactions:
            tx_hash = tx_data.hash
            from_addr_raw_str = tx_data.get('from')
            to_addr_raw_str = tx_data.get('to')
            tx_from_cs = w3a_param.to_checksum_address(from_addr_raw_str) if from_addr_raw_str else "0x0000000000000000000000000000000000000000"
            tx_to_cs = w3a_param.to_checksum_address(to_addr_raw_str) if to_addr_raw_str else None
            
            is_monitored_from = tx_from_cs.lower() in wallets_lower_set
            is_monitored_to = tx_to_cs is not None and tx_to_cs.lower() in wallets_lower_set
            
            if is_monitored_from or is_monitored_to:
                # --- 修改：status 默认为 1 (成功)，gasUsed 为 None ---
                status = 1 
                gas_used = None  # gasUsed 无法在没有收据的情况下知道
                gas_price = tx_data.gasPrice  # 仍然可以使用交易对象中的 gasPrice
                # --- 修改结束 ---
                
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
                        if tx_to_cs not in involved_wallets_for_tx:
                            involved_wallets_for_tx.append(tx_to_cs)
                elif is_monitored_from:
                    native_event_type_desc = "钱包操作(0值/授权等)"
                    involved_wallets_for_tx.append(tx_from_cs)
                elif is_monitored_to and tx_to_cs:
                    native_event_type_desc = "钱包接收操作(0值)"
                    involved_wallets_for_tx.append(tx_to_cs)
                
                native_tx_obj = data_models.NativeTransactionData(
                    transaction_hash=tx_hash,
                    block_number=block_number,
                    block_hash=block_data.hash,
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
    logger_decoder.info(f"Block {block_number}: 处理原生交易耗时: {time.monotonic() - t_start_native:.4f}s")

    # --- 步骤2：解码事件日志 (现在是主要耗时部分) ---
    t_start_decode = time.monotonic()
    
    # +++ 修改点：确保 decoded_event_results_all 被初始化 +++
    decoded_event_results_all: list = []

    if filtered_logs:
        # +++ 修改点：增加分批并发控制 +++
        MAX_CONCURRENT_DECODES = 100  # 一次最多并发解码100个日志任务
        
        for i in range(0, len(filtered_logs), MAX_CONCURRENT_DECODES):
            batch_logs = filtered_logs[i:i + MAX_CONCURRENT_DECODES]
            log_decode_tasks = [
                decode_log_entry(
                    log,
                    w3a_param,
                    event_registry,
                    block_timestamp,
                    known_tokens_info_cache,
                    token_info_cache_lock,
                    erc20_minimal_abi_for_info
                )
                for log in batch_logs
            ]
            batch_results = await asyncio.gather(*log_decode_tasks, return_exceptions=True)
            decoded_event_results_all.extend(batch_results)
            await asyncio.sleep(0.01)  # 在批次间短暂让步，防止事件循环饥饿

    # 循环处理所有解码结果
    for result in decoded_event_results_all:
        if isinstance(result, data_models.BaseEventData):
            processed_data_for_handler.append(result)
        elif isinstance(result, Exception):
            logger_decoder.error(f"Block {block_number}: 解码日志时捕获到错误: {result}", exc_info=result)

    logger_decoder.debug(f"Block {block_number}: 并行解码事件耗时: {time.monotonic() - t_start_decode:.4f}s")
    
    # --- 步骤3：将数据传递给 event_handler (重复的逻辑已移除) ---
    if processed_data_for_handler:
        logger_decoder.info(f"Block {block_number}: 共提取到 {len(processed_data_for_handler)} 条数据，交由 event_handler 处理。")
        await event_handler.handle_processed_block_data(processed_data_for_handler, wallets_to_monitor_checksum)
    else:
        logger_decoder.info(f"Block {block_number}: 未提取到与监控目标相关的原生交易或已定义事件。")
        
    total_time = time.monotonic() - overall_start_time
    logger_decoder.info(f"区块 {block_number} 解码和处理完成，总耗时: {total_time:.4f}s。")   
'''


# ==============================================================================
# 核心解码与处理函数
# ==============================================================================

# --- decode_and_handle_block_data 函数 (使用您提供的最终版本) ---
async def decode_and_handle_block_data(
    block_number: int,
    block_data: dict, # 注意：从Redis Stream出来的是普通字典
    filtered_logs: List[dict], # 注意：从Redis Stream出来的是普通字典列表
    wallets_to_monitor_checksum: List[str],
    event_registry: Dict[str, Any],
    known_tokens_info_cache: Dict[str, Dict[str, Any]],
    token_info_cache_lock: asyncio.Semaphore,
    erc20_minimal_abi_for_info: List[Dict[str, Any]],
    learning_queue: multiprocessing.Queue
):
    
    print('--------------start---------------------------')
    print(f"区块高度: {block_number}")
    #print(f"区块数据类型: {type(block_data)}")
    #print(f"区块哈希: {block_data.get('hash', 'N/A')}")
    #print(f"日志数量: {len(filtered_logs)}")
    if filtered_logs:
        #print(f"第一条日志类型: {type(filtered_logs[0])}")
        print(f"第一条日志地址: {filtered_logs[0].get('address', 'N/A')}")
    print('---------------end--------------------------')
    #return
    """
    解码处理器 (Decoder) 的最终优化版。
    基于“能产生日志的交易大概率是成功的”假设，完全移除了获取收据的步骤。
    """
    logger_decoder = logging.getLogger("DecoderHandler")
    overall_start_time = time.monotonic()
    
    # 在子进程中，每次都需要获取 w3a 实例
    w3a_param = await web3_utils.get_global_async_web3()
    block_timestamp = block_data.get("timestamp")
    processed_data_for_handler: List[data_models.BaseEventData] = []
    
    logger_decoder.debug(f"Block {block_number}: 开始解码，跳过收据获取。")

    # --- 步骤1：处理原生交易 (基于假设) ---
    t_start_native = time.monotonic()
    transactions = block_data.get("transactions", [])
    if transactions:
        wallets_lower_set = {w.lower() for w in wallets_to_monitor_checksum}
        for tx_data in transactions:
            # 注意：tx_data 现在是字典，使用 .get() 访问
            tx_hash = HexBytes(tx_data.get('hash'))
            from_addr_raw_str = tx_data.get('from')
            to_addr_raw_str = tx_data.get('to')
            tx_from_cs = w3a_param.to_checksum_address(from_addr_raw_str) if from_addr_raw_str else "0x0000000000000000000000000000000000000000"
            tx_to_cs = w3a_param.to_checksum_address(to_addr_raw_str) if to_addr_raw_str else None
            
            is_monitored_from = tx_from_cs.lower() in wallets_lower_set
            is_monitored_to = tx_to_cs is not None and tx_to_cs.lower() in wallets_lower_set
            
            if is_monitored_from or is_monitored_to:
                status = 1 
                gas_used = None
                gas_price = tx_data.get('gasPrice')
                value_bnb = float(w3a_param.from_wei(tx_data.get('value', 0), 'ether'))
                input_data_hex = tx_data.get('input', "0x")
                is_contract_creation = (tx_data.get('to') is None and input_data_hex != "0x")
                
                native_event_type_desc = "钱包原生操作"
                involved_wallets_for_tx: List[str] = []
                if is_contract_creation and is_monitored_from:
                    native_event_type_desc = "合约创建(原生)"; involved_wallets_for_tx.append(tx_from_cs)
                elif input_data_hex != "0x" and is_monitored_from and tx_to_cs is not None:
                    native_event_type_desc = "合约交互(原生)"; involved_wallets_for_tx.append(tx_from_cs)
                elif value_bnb > 0:
                    if is_monitored_from: native_event_type_desc = "BNB转出"; involved_wallets_for_tx.append(tx_from_cs)
                    if is_monitored_to and tx_to_cs and tx_to_cs not in involved_wallets_for_tx:
                        native_event_type_desc = "BNB转入" if not is_monitored_from else "BNB内部转账"; involved_wallets_for_tx.append(tx_to_cs)
                elif is_monitored_from: native_event_type_desc = "钱包操作(0值/授权等)"; involved_wallets_for_tx.append(tx_from_cs)
                elif is_monitored_to and tx_to_cs: native_event_type_desc = "钱包接收操作(0值)"; involved_wallets_for_tx.append(tx_to_cs)
                
                native_tx_obj = data_models.NativeTransactionData(
                    transaction_hash=tx_hash, block_number=block_number, block_hash=HexBytes(block_data.get('hash')),
                    timestamp=block_timestamp, event_type=native_event_type_desc, from_address=tx_from_cs,
                    value_wei=tx_data.get('value', 0), value_bnb=value_bnb, to_address=tx_to_cs, gas_used=gas_used,
                    gas_price_wei=gas_price, input_data=input_data_hex, is_contract_creation=is_contract_creation,
                    status=status, involved_wallets=list(set(involved_wallets_for_tx))
                )
                processed_data_for_handler.append(native_tx_obj)
    logger_decoder.debug(f"Block {block_number}: 处理原生交易耗时: {time.monotonic() - t_start_native:.4f}s")

    # --- 步骤2：解码事件日志 ---
    t_start_decode = time.monotonic()
    decoded_event_results_all: list = []
    if filtered_logs:
        MAX_CONCURRENT_DECODES = 100
        for i in range(0, len(filtered_logs), MAX_CONCURRENT_DECODES):
            batch_logs = filtered_logs[i:i + MAX_CONCURRENT_DECODES]
            log_decode_tasks = [
                decode_log_entry(
                    log, w3a_param, event_definitions.EVENT_DEFINITIONS_REGISTRY,
                    block_timestamp, known_tokens_info_cache, token_info_cache_lock,
                    erc20_minimal_abi_for_info, learning_queue
                ) for log in batch_logs
            ]
            batch_results = await asyncio.gather(*log_decode_tasks, return_exceptions=True)
            decoded_event_results_all.extend(batch_results)
            await asyncio.sleep(0.01)

    for result in decoded_event_results_all:
        if isinstance(result, data_models.BaseEventData):
            processed_data_for_handler.append(result)
        elif isinstance(result, Exception):
            logger_decoder.error(f"Block {block_number}: 解码日志时捕获到错误: {result}", exc_info=result)
    logger_decoder.debug(f"Block {block_number}: 并行解码事件耗时: {time.monotonic() - t_start_decode:.4f}s")
    
    # --- 步骤3：将数据传递给 event_handler ---
    if processed_data_for_handler:
        logger_decoder.info(f"Block {block_number}: 共提取到 {len(processed_data_for_handler)} 条数据，交由 event_handler 处理。")
        await event_handler.handle_processed_block_data(processed_data_for_handler, wallets_to_monitor_checksum)
    else:
        logger_decoder.info(f"Block {block_number}: 未提取到与监控目标相关的原生交易或已定义事件。")
        
    total_time = time.monotonic() - overall_start_time
    logger_decoder.info(f"区块 {block_number} 解码和处理完成，总耗时: {total_time:.4f}s。")
    
    
  