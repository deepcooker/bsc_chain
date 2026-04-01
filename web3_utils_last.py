# blockchain_monitor/web3_utils.py

import asyncio
import logging
from typing import Optional

from web3 import WebSocketProvider, AsyncWeb3 # AsyncWeb3 for type hint
from web3.middleware.proof_of_authority import ExtraDataToPOAMiddleware
from web3.exceptions import ProviderConnectionError, Web3RPCError # Added Web3RPCError for completeness
try:
    from websockets.exceptions import ConnectionClosed, ConnectionClosedOK, ConnectionClosedError as WebsocketsConnectionClosedError
except ImportError:
    WebsocketsConnectionClosedError = ConnectionError # type: ignore

from . import config 

web3_async_instance: Optional[AsyncWeb3] = None
logger = logging.getLogger(__name__)
_connection_lock = asyncio.Lock()
_is_connecting = False # Flag to indicate if a connection process is ongoing

async def get_global_async_web3(force_reconnect: bool = False) -> AsyncWeb3:
    """
    获取全局的 AsyncWeb3 实例。
    如果实例未初始化、连接断开，或 force_reconnect=True，则尝试（重新）建立连接。
    """
    global web3_async_instance, _is_connecting
    
    # 1. 快速路径检查 (如果不是强制重连)
    if not force_reconnect and web3_async_instance is not None and hasattr(web3_async_instance, 'provider') and web3_async_instance.provider is not None:
        if hasattr(web3_async_instance, 'is_connected'): # is_connected 可能是个方法或属性
            is_connected_result = False
            try:
                # is_connected() 可能本身就会触发网络IO或状态检查
                if asyncio.iscoroutinefunction(web3_async_instance.is_connected):
                    is_connected_result = await asyncio.wait_for(web3_async_instance.is_connected(), timeout=2.0)
                elif callable(web3_async_instance.is_connected): # 有些版本可能是同步方法
                     is_connected_result = web3_async_instance.is_connected()
                else: # 或者是一个属性
                     is_connected_result = bool(web3_async_instance.is_connected)
                
                if is_connected_result:
                    logger.debug("get_global_async_web3: Reusing existing connected instance.")
                    return web3_async_instance
                else:
                    logger.warning("get_global_async_web3: Existing instance reports NOT connected.")
            except asyncio.TimeoutError:
                logger.warning("get_global_async_web3: Timeout checking existing connection status.")
            except Exception as e_check:
                logger.warning(f"get_global_async_web3: Error checking existing connection: {type(e_check).__name__} - {e_check}")
        else: # hasattr is_connected is False
             logger.warning("get_global_async_web3: Existing web3_async_instance lacks 'is_connected' attribute/method.")
    elif force_reconnect:
        logger.info("get_global_async_web3: Forced reconnect requested.")
    elif web3_async_instance is None:
        logger.info("get_global_async_web3: Instance is None, initial connection needed.")
    else: # web3_async_instance is not None, but provider might be None
        logger.warning("get_global_async_web3: Instance exists but provider might be missing or other issue.")


    # 2. 获取连接锁，准备连接或重连
    async with _connection_lock:
        # 2a. 双重检查锁定：在获取锁后，再次检查是否其他协程已完成连接（且我们不是强制重连）
        if not force_reconnect and _is_connecting: # 另一个协程正在连接
            logger.debug("get_global_async_web3: Another connection is already in progress, waiting...")
            while _is_connecting: # 等待它完成
                await asyncio.sleep(0.1) 
            # 再次检查实例状态
            if not force_reconnect and web3_async_instance is not None and \
               hasattr(web3_async_instance, 'is_connected') and \
               (await web3_async_instance.is_connected() if asyncio.iscoroutinefunction(web3_async_instance.is_connected) else web3_async_instance.is_connected()): # type: ignore
                logger.debug("get_global_async_web3: Waited connection completed by another task.")
                return web3_async_instance # type: ignore
            else:
                 logger.warning("get_global_async_web3: Waited connection attempt by another task seems to have failed, or force_reconnect is needed. Proceeding.")

        # 2b. 如果仍然需要连接（例如，这是第一个尝试，或等待后仍然无效，或 force_reconnect）
        #     再次进行快速路径检查，以防在上述等待中实例已被正确设置（非 _is_connecting 路径）
        if not force_reconnect and web3_async_instance is not None and \
            hasattr(web3_async_instance, 'is_connected') and \
            (await web3_async_instance.is_connected() if asyncio.iscoroutinefunction(web3_async_instance.is_connected) else web3_async_instance.is_connected()): # type: ignore
            logger.debug("get_global_async_web3: Instance became available while waiting for lock (not _is_connecting path).")
            return web3_async_instance # type: ignore

        # 3. 执行连接/重连逻辑
        _is_connecting = True # 标记本协程正在进行连接
        logger.info(f"get_global_async_web3: Acquiring lock and initiating connection ({'FORCED' if force_reconnect else 'INITIAL/NEEDED'}).")
        
        # 3a. 如果是重连或强制重连，先清理旧实例
        if web3_async_instance is not None:
            logger.info("get_global_async_web3: Disconnecting existing instance before (re)connecting...")
            current_provider = web3_async_instance.provider
            if current_provider and hasattr(current_provider, 'disconnect') and asyncio.iscoroutinefunction(current_provider.disconnect):
                try:
                    await current_provider.disconnect()
                    logger.info("get_global_async_web3: Successfully disconnected old provider.")
                except Exception as e_dis:
                    logger.warning(f"Error disconnecting old provider: {e_dis}")
            web3_async_instance = None # 清理全局实例

        # 3b. 调用 connect_node_async 来创建并设置新的全局实例
        try:
            await connect_node_async(config.QUIKNODE_WSS_URL) # connect_node_async 会设置 web3_async_instance
        except Exception as e_connect_node:
            logger.critical(f"get_global_async_web3: connect_node_async call failed: {type(e_connect_node).__name__} - {e_connect_node}", exc_info=True)
            web3_async_instance = None # 确保失败时实例为空
            _is_connecting = False # 出错时也要重置
            raise ProviderConnectionError(f"Failed to connect/reconnect node via connect_node_async: {e_connect_node}") from e_connect_node
        finally:
            _is_connecting = False # 无论 connect_node_async 成功与否，连接过程结束

        # 3c. 最终检查
        if web3_async_instance is None:
             raise ProviderConnectionError("get_global_async_web3: web3_async_instance is None after connect_node_async.")
        
        is_connected_final_check = False
        if hasattr(web3_async_instance, 'is_connected'):
            try:
                if asyncio.iscoroutinefunction(web3_async_instance.is_connected):
                    is_connected_final_check = await asyncio.wait_for(web3_async_instance.is_connected(), timeout=5.0)
                elif callable(web3_async_instance.is_connected):
                     is_connected_final_check = web3_async_instance.is_connected()
                else:
                     is_connected_final_check = bool(web3_async_instance.is_connected)
            except Exception as e_final_conn_check:
                logger.error(f"Error during final connection check: {e_final_conn_check}")
        
        if not is_connected_final_check:
            raise ProviderConnectionError("get_global_async_web3: Failed to establish a valid Web3 connection (final check failed).")
            
        logger.info("get_global_async_web3: Connection established/re-established successfully.")
        return web3_async_instance


# in blockchain_monitor/web3_utils.py

# (文件顶部的其他导入，如 asyncio, logging, web3, config 等保持不变)

# +++ 修改点1：增加返回类型提示 -> AsyncWeb3 +++
async def connect_node_async(wss_url: str) -> AsyncWeb3:
    global web3_async_instance
    logger.info(f"connect_node_async: 尝试连接到: {wss_url}")
    
    new_provider = None
    try:
        websocket_connect_args = config.WEBSOCKET_CONNECT_KWARGS
        persistent_provider_args = config.PERSISTENT_PROVIDER_KWARGS
        
        logger.debug(f"connect_node_async: 实例化 WebSocketProvider with kwargs: ws={websocket_connect_args}, provider={persistent_provider_args}")
        new_provider = WebSocketProvider(
            wss_url, 
            websocket_kwargs=websocket_connect_args, 
            **persistent_provider_args 
        )
        
        if hasattr(new_provider, 'connect') and asyncio.iscoroutinefunction(new_provider.connect):
            #logger.info("connect_node_async: 尝试显式连接 WebSocketProvider...")
            connect_timeout = websocket_connect_args.get('open_timeout', 10) + 5.0
            await asyncio.wait_for(new_provider.connect(), timeout=connect_timeout)
            #logger.info("connect_node_async: WebSocketProvider.connect() 调用完成。")
        
        #logger.debug("connect_node_async: 使用 provider 实例化 AsyncWeb3...")
        temp_w3 = AsyncWeb3(new_provider)

        #logger.info("connect_node_async: AsyncWeb3 初始化完成，尝试首次 RPC 调用 (eth_blockNumber)...")
        first_call_timeout = persistent_provider_args.get('request_timeout', 20) + 10.0
        await asyncio.wait_for(temp_w3.eth.block_number, timeout=first_call_timeout) 
        logger.info("connect_node_async: 首次 RPC 调用 (block_number) 成功。")

        # --- PoA 中间件注入逻辑 ---
        poa_middleware_name_to_check = 'proof_of_authority'
        poa_exists = False
        if hasattr(temp_w3.middleware_onion, 'middlewares') and isinstance(temp_w3.middleware_onion.middlewares, tuple):
            try:
                if any(m_tuple[0] == poa_middleware_name_to_check for m_tuple in temp_w3.middleware_onion.middlewares if isinstance(m_tuple, tuple) and len(m_tuple) > 0):
                    poa_exists = True
            except TypeError as e_iter_mw: 
                logger.warning(f"connect_node_async: 迭代 middleware_onion.middlewares 出错: {e_iter_mw}. 将尝试注入 PoA。")
        
        if not poa_exists and hasattr(temp_w3.middleware_onion, 'get'):
            try:
                if temp_w3.middleware_onion.get(poa_middleware_name_to_check) is not None:
                    poa_exists = True
            except (AttributeError, KeyError): pass 
        
        if not poa_exists:
            #logger.info(f"connect_node_async: PoA 中间件 ('{poa_middleware_name_to_check}') 未找到，尝试注入。")
            try:
                temp_w3.middleware_onion.inject(ExtraDataToPOAMiddleware, name=poa_middleware_name_to_check, layer=0)
                #logger.info(f"connect_node_async: PoA 中间件 ('{poa_middleware_name_to_check}') 注入成功。")
            except Exception as e_inject:
                logger.error(f"connect_node_async: 注入 PoA 中间件 ('{poa_middleware_name_to_check}') 失败: {e_inject}", exc_info=True)
        else:
             logger.info(f"connect_node_async: PoA 中间件 ('{poa_middleware_name_to_check}') 已存在。")
        # --- PoA 逻辑结束 ---

        # 设置全局实例以兼容旧代码
        web3_async_instance = temp_w3
        logger.info(f"connect_node_async: AsyncWeb3 已成功连接到 {wss_url} 并正确配置。")
        
        # --- +++ 修改点2：在函数成功结束前，返回创建的实例 +++ ---
        return temp_w3
        
    except Exception as e:
        logger.error(f"connect_node_async: 连接过程中发生错误: {type(e).__name__} - {e}", exc_info=True)
        if new_provider and hasattr(new_provider, 'disconnect') and asyncio.iscoroutinefunction(new_provider.disconnect):
            try:
                logger.debug("connect_node_async: 尝试在失败时断开 provider 连接...")
                await new_provider.disconnect()
            except Exception as e_dis_on_fail:
                logger.error(f"在连接失败时断开 provider 出错: {e_dis_on_fail}")
        
        if isinstance(e, (ProviderConnectionError, asyncio.TimeoutError)): 
            raise
        elif isinstance(e, (WebsocketsConnectionClosedError, ConnectionClosed, ConnectionClosedOK)):
            raise ProviderConnectionError(f"底层WebSocket连接已关闭: {e}") from e
        else:
            raise ProviderConnectionError(f"连接节点时发生未知错误: {e}") from e


async def disconnect_node_async():
    global web3_async_instance, _is_connecting # 确保 _is_connecting 也被重置
    
    # 加锁以避免在断开连接时，其他协程尝试使用或重新创建实例
    async with _connection_lock:
        # 标记为正在“操作”连接状态，即使是断开
        # 这可以防止 get_global_async_web3 中的 _is_connecting 检查过早通过
        _is_connecting = True 
        try:
            if web3_async_instance and web3_async_instance.provider:
                logger.info("disconnect_node_async: 尝试断开 WebSocket provider 连接...")
                provider_to_close = web3_async_instance.provider
                try:
                    if hasattr(provider_to_close, 'disconnect') and asyncio.iscoroutinefunction(provider_to_close.disconnect):
                        await provider_to_close.disconnect()
                    elif hasattr(provider_to_close, 'close') and asyncio.iscoroutinefunction(provider_to_close.close):
                        await provider_to_close.close()
                    logger.info("disconnect_node_async: Provider 已成功断开/关闭。")
                except Exception as e:
                    logger.error(f"disconnect_node_async: 断开/关闭 provider 时出错: {type(e).__name__} - {e}")
                finally: # 无论断开是否成功，都清理全局实例
                    web3_async_instance = None
            else:
                logger.info("disconnect_node_async: 没有活动的 provider 或 Web3 实例可断开。")
        finally:
            _is_connecting = False # 完成断开操作，重置标记