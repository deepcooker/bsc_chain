# blockchain_monitor/rpc_dispatcher.py

import asyncio
import logging
import random
import time
from functools import partial
from typing import Callable, Any, Coroutine, Tuple, Dict, List, Optional

from . import web3_utils
# --- +++ 修改点：在这里添加导入 +++ ---
from web3.exceptions import Web3RPCError, ProviderConnectionError, ContractLogicError
# --- +++ 修改结束 +++ ---

try:
    from websockets.exceptions import ConnectionClosedError as WebsocketsConnectionClosedError
except ImportError:
    WebsocketsConnectionClosedError = ConnectionError # type: ignore

try:
    from aiolimiter import AsyncLimiter
    AIOLIMITER_AVAILABLE = True
except ImportError:
    AIOLIMITER_AVAILABLE = False
    AsyncLimiter = None # type: ignore
    logging.getLogger("RPCDispatcher").warning(
        "未安装aiolimiter库。精确的RPS控制将不太有效。请使用：pip install aiolimiter"
    )


logger_dispatcher = logging.getLogger("RPCDispatcher")

# --- 模块级配置的默认值 ---
DEFAULT_RPC_REQUEST_QUEUE_MAX_SIZE = 5000
DEFAULT_NUM_RPC_WORKERS = 15
DEFAULT_TARGET_TOTAL_RPS = 100
DEFAULT_WORKER_W3A_REFRESH_INTERVAL = 300 # 秒

# --- 模块级变量 (将在 initialize_rpc_dispatcher 中根据实际参数或默认值设置) ---
RPC_REQUEST_QUEUE: Optional[asyncio.Queue[Tuple[Callable[[web3_utils.AsyncWeb3], Coroutine[Any, Any, Any]], asyncio.Future, str]]] = None
RPC_WORKERS_LIST: List[asyncio.Task] = []
GLOBAL_RPC_RATE_LIMITER: Optional[AsyncLimiter] = None

actual_num_rpc_workers: int = DEFAULT_NUM_RPC_WORKERS
actual_target_total_rps: int = DEFAULT_TARGET_TOTAL_RPS
actual_queue_max_size: int = DEFAULT_RPC_REQUEST_QUEUE_MAX_SIZE
fallback_worker_sleep_per_request: float = (DEFAULT_NUM_RPC_WORKERS / DEFAULT_TARGET_TOTAL_RPS) \
                                            if (DEFAULT_TARGET_TOTAL_RPS > 0 and DEFAULT_NUM_RPC_WORKERS > 0) \
                                            else 0.01

_rpc_call_counts: Dict[str, int] = {}
_rpc_call_counts_lock = asyncio.Lock()

async def increment_rpc_stat(task_description: str):
    """异步安全地增加RPC调用计数。"""
    async with _rpc_call_counts_lock:
        _rpc_call_counts[task_description] = _rpc_call_counts.get(task_description, 0) + 1

async def get_rpc_stats_and_reset() -> Dict[str, int]:
    """异步安全地获取并重置RPC调用计数。"""
    async with _rpc_call_counts_lock:
        current_counts = dict(_rpc_call_counts)
        _rpc_call_counts.clear()
        return current_counts

# ... (increment_rpc_stat, get_rpc_stats_and_reset 函数定义) ...

# blockchain_monitor/rpc_dispatcher.py

async def _execute_rpc_task_with_retry_and_limit(
    worker_name: str,
    w3a_instance_to_use: web3_utils.AsyncWeb3,
    rpc_lambda_constructor: Callable[[web3_utils.AsyncWeb3], Coroutine[Any, Any, Any]],
    task_description: str
) -> Any:
    max_rpc_level_retries = 2
    base_delay = 0.6

    for attempt in range(max_rpc_level_retries + 1):
        await increment_rpc_stat(f"{task_description}_exec_attempt_{attempt+1}")
        try:
            actual_rpc_awaitable = rpc_lambda_constructor(w3a_instance_to_use)
            
            if GLOBAL_RPC_RATE_LIMITER:
                async with GLOBAL_RPC_RATE_LIMITER:
                    result = await actual_rpc_awaitable
            else:
                if attempt > 0 or actual_num_rpc_workers > actual_target_total_rps:
                    current_fallback_delay = fallback_worker_sleep_per_request
                    sleep_duration = current_fallback_delay + random.uniform(0, current_fallback_delay * 0.2)
                    if sleep_duration > 0: await asyncio.sleep(sleep_duration)
                result = await actual_rpc_awaitable
            
            await increment_rpc_stat(f"{task_description}_success")
            return result
        
        # +++ 修改点：新增此 except 块 +++
        except ContractLogicError as e_logic:
            # 合约逻辑错误是确定的失败，不应该重试。
            # 我们记录一个警告，然后直接重新抛出异常，让 rpc_worker 来处理。
            logger_dispatcher.warning(f"Worker {worker_name}: RPC '{task_description}' 合约逻辑错误 (不重试): {e_logic}")
            await increment_rpc_stat(f"{task_description}_error_contract_logic")
            raise # 直接重新抛出
        # +++ 修改结束 +++

        except Web3RPCError as e_rpc:
            await increment_rpc_stat(f"{task_description}_error_rpc_specific")
            if e_rpc.args and isinstance(e_rpc.args[0], dict) and e_rpc.args[0].get('code') == -32007:
                if attempt < max_rpc_level_retries:
                    delay = min(base_delay * (2**attempt), 8.0); msg = e_rpc.args[0].get('message', str(e_rpc))
                    logger_dispatcher.warning(f"Worker {worker_name}: RPC '{task_description}' 节点限速 (尝试 {attempt+1}), {delay:.2f}秒后重试. 错误: {msg}")
                    await asyncio.sleep(delay)
                else:
                    msg = e_rpc.args[0].get('message', str(e_rpc)); logger_dispatcher.error(f"Worker {worker_name}: RPC '{task_description}' 节点限速, 已达最大重试次数. 错误: {msg}")
                    raise
            else:
                logger_dispatcher.error(f"Worker {worker_name}: RPC '{task_description}'失败 (尝试 {attempt+1}): {type(e_rpc).__name__} - {e_rpc}", exc_info=(attempt == max_rpc_level_retries))
                if attempt == max_rpc_level_retries: raise
                await asyncio.sleep(min(base_delay * (1.5**attempt), 8.0))
        
        except (WebsocketsConnectionClosedError, ProviderConnectionError) as e_conn:
            await increment_rpc_stat(f"{task_description}_error_connection_in_execute")
            logger_dispatcher.warning(f"Worker {worker_name}: RPC '{task_description}' 在执行时连接已关闭 (尝试 {attempt+1}): {type(e_conn).__name__}. 上报给worker。")
            raise
        
        except asyncio.TimeoutError as e_timeout:
            await increment_rpc_stat(f"{task_description}_error_timeout_in_execute")
            if attempt < max_rpc_level_retries:
                delay = min(base_delay * (2**attempt), 10.0)
                logger_dispatcher.warning(f"Worker {worker_name}: RPC '{task_description}' 执行超时 (尝试 {attempt+1}), {delay:.2f}秒后重试.")
                await asyncio.sleep(delay)
            else:
                logger_dispatcher.error(f"Worker {worker_name}: RPC '{task_description}' 执行超时, 已达最大重试次数.")
                raise
    
    final_error_msg = f"Worker {worker_name}: RPC '{task_description}' failed after all retries in _execute_rpc (unexpected)."
    logger_dispatcher.critical(final_error_msg)
    await increment_rpc_stat(f"{task_description}_error_max_retries_in_execute_unhandled")
    raise Exception(final_error_msg)

'''
async def rpc_worker2(name: str, w3a_getter: Callable[[bool], Coroutine[Any, Any, web3_utils.AsyncWeb3]]):
    logger_dispatcher.info(f"RPC Worker {name} 启动。")
    w3a_instance_for_worker: Optional[web3_utils.AsyncWeb3] = None
    # last_w3a_refresh_time 和 worker_w3a_refresh_interval 的逻辑暂时移除，依赖出错时刷新

    while True:
        task_package = None
        rpc_lambda_constructor = None
        result_future: Optional[asyncio.Future] = None
        task_desc_for_log = "NoTaskYetInWorkerLoop"

        try:
            if asyncio.current_task().cancelled(): # type: ignore
                logger_dispatcher.info(f"RPC Worker {name} 在获取新任务前被取消。")
                break
            task_package = await RPC_REQUEST_QUEUE.get() # type: ignore
            
            if task_package is None: 
                logger_dispatcher.info(f"RPC Worker {name} 收到哨兵值，退出。")
                break # finally 会调用 task_done
            
            rpc_lambda_constructor, result_future, task_desc_for_log = task_package

            if result_future.done():
                logger_dispatcher.debug(f"Worker {name}: Future for '{task_desc_for_log}' already done, skipping.")
                continue # finally 会调用 task_done

            # --- 获取或确认 w3a 实例 ---
            if w3a_instance_for_worker is None or not await w3a_instance_for_worker.is_connected(): # type: ignore
                logger_dispatcher.info(f"Worker {name}: w3a instance for '{task_desc_for_log}' is needed/disconnected, getting/refreshing.")
                try:
                    # 调用 get_global_async_web3 时使用 force_reconnect=False
                    # 让 get_global_async_web3 自己决定是否需要真正执行重连
                    w3a_instance_for_worker = await asyncio.wait_for(w3a_getter(force_reconnect=False), timeout=45.0)
                    if not await w3a_instance_for_worker.is_connected(): # type: ignore
                        raise ProviderConnectionError("Fetched w3a instance for worker is not connected.")
                    logger_dispatcher.info(f"Worker {name}: Successfully obtained/verified w3a instance.")
                except Exception as e_get_w3a:
                    logger_dispatcher.error(f"Worker {name}: 获取 w3a 实例失败 for '{task_desc_for_log}': {type(e_get_w3a).__name__} - {e_get_w3a}")
                    if not result_future.done(): result_future.set_exception(ProviderConnectionError(f"Worker {name} failed to get w3a: {e_get_w3a}"))
                    w3a_instance_for_worker = None # 清理，下次会再次尝试获取
                    # 当前任务失败，继续下一个任务 (task_done 在 finally)
                    continue 

            # --- 执行 RPC 任务 ---
            result = await _execute_rpc_task_with_retry_and_limit(
                name, w3a_instance_for_worker, rpc_lambda_constructor, task_desc_for_log
            )
            if not result_future.done(): result_future.set_result(result)

        except (ProviderConnectionError, WebsocketsConnectionClosedError) as e_conn_in_worker_main:
            # 这个 catch 块捕获 _execute_... 抛出的连接错误，或者获取 w3a 时的连接错误
            logger_dispatcher.warning(f"Worker {name}: Task '{task_desc_for_log}' 遭遇连接问题: {type(e_conn_in_worker_main).__name__}. 将标记 w3a 失效。")
            w3a_instance_for_worker = None # 强制下次刷新 w3a
            if task_package and result_future and not result_future.done():
                result_future.set_exception(e_conn_in_worker_main) # 将原始连接错误传递给 future
        except Exception as e_task_exec_final: # 捕获 _execute... 抛出的其他所有最终错误
            logger_dispatcher.error(f"Worker {name}: 执行任务 '{task_desc_for_log}' 时最终失败: {type(e_task_exec_final).__name__} - {e_task_exec_final}", exc_info=False)
            if task_package and result_future and not result_future.done():
                result_future.set_exception(e_task_exec_final)
        except asyncio.CancelledError:
            logger_dispatcher.info(f"RPC Worker {name} 主循环被取消。")
            if task_package and result_future and not result_future.done():
                result_future.set_exception(asyncio.CancelledError(f"Worker {name} cancelled for task '{task_desc_for_log}'"))
            break 
        except Exception as e_worker_main_loop:
            logger_dispatcher.critical(f"RPC Worker {name} 主循环发生未知错误: {type(e_worker_main_loop).__name__} - {e_worker_main_loop}", exc_info=True)
            if task_package and result_future and not result_future.done():
                result_future.set_exception(e_worker_main_loop)
            await asyncio.sleep(random.uniform(1, 3)) # 避免快速失败
        finally:
            if task_package is not None:
                 RPC_REQUEST_QUEUE.task_done() # type: ignore
'''                    
                    
async def rpc_worker(name: str, w3a_getter: Callable[[bool], Coroutine[Any, Any, web3_utils.AsyncWeb3]]):
    logger_dispatcher.info(f"RPC Worker {name} 启动。")
    w3a_instance_for_worker: Optional[web3_utils.AsyncWeb3] = None

    while True:
        task_package = None
        rpc_lambda_constructor = None
        result_future: Optional[asyncio.Future] = None
        task_desc_for_log = "NoTaskYetInWorkerLoop"

        try:
            if asyncio.current_task().cancelled(): # type: ignore
                logger_dispatcher.info(f"RPC Worker {name} 在获取新任务前被取消。")
                break
                
            task_package = await RPC_REQUEST_QUEUE.get() # type: ignore
            
            if task_package is None: 
                logger_dispatcher.info(f"RPC Worker {name} 收到哨兵值，退出。")
                RPC_REQUEST_QUEUE.task_done()
                break
            
            rpc_lambda_constructor, result_future, task_desc_for_log = task_package

            if result_future.done():
                logger_dispatcher.debug(f"Worker {name}: Future for '{task_desc_for_log}' already done, skipping.")
                RPC_REQUEST_QUEUE.task_done()
                continue

            if w3a_instance_for_worker is None or not await w3a_instance_for_worker.is_connected(): # type: ignore
                logger_dispatcher.info(f"Worker {name}: w3a instance for '{task_desc_for_log}' is needed/disconnected, getting/refreshing.")
                try:
                    w3a_instance_for_worker = await asyncio.wait_for(w3a_getter(force_reconnect=False), timeout=45.0)
                    if not await w3a_instance_for_worker.is_connected(): # type: ignore
                        raise ProviderConnectionError("Fetched w3a instance for worker is not connected.")
                    logger_dispatcher.info(f"Worker {name}: Successfully obtained/verified w3a instance.")
                except Exception as e_get_w3a:
                    logger_dispatcher.error(f"Worker {name}: 获取 w3a 实例失败 for '{task_desc_for_log}': {type(e_get_w3a).__name__} - {e_get_w3a}")
                    w3a_instance_for_worker = None
                    raise ProviderConnectionError(f"Worker {name} failed to get w3a: {e_get_w3a}") from e_get_w3a

            result = await _execute_rpc_task_with_retry_and_limit(
                name, w3a_instance_for_worker, rpc_lambda_constructor, task_desc_for_log
            )
            if not result_future.done():
                result_future.set_result(result)

            RPC_REQUEST_QUEUE.task_done()

        except (ProviderConnectionError, WebsocketsConnectionClosedError) as e_conn_in_worker_main:
            logger_dispatcher.warning(f"Worker {name}: 遭遇连接错误 ({type(e_conn_in_worker_main).__name__}) for task '{task_desc_for_log}'. 将任务放回队列并刷新连接。")
            w3a_instance_for_worker = None

            if task_package and RPC_REQUEST_QUEUE is not None:
                try:
                    RPC_REQUEST_QUEUE.put_nowait(task_package)
                    logger_dispatcher.info(f"Worker {name}: 任务 '{task_desc_for_log}' 已被成功放回队列重试。")
                except asyncio.QueueFull:
                    logger_dispatcher.error(f"Worker {name}: 尝试放回任务 '{task_desc_for_log}' 失败，队列已满。任务将失败。")
                    if result_future and not result_future.done():
                        result_future.set_exception(e_conn_in_worker_main)
            
            RPC_REQUEST_QUEUE.task_done()
            await asyncio.sleep(random.uniform(1, 3))
            
        except Exception as e_task_exec_final:
            # +++ 修改点：对 ContractLogicError 使用更低的日志级别 +++
            if isinstance(e_task_exec_final, ContractLogicError):
                # 这是一个预期的失败（例如，合约没有某个函数），使用 DEBUG 级别避免刷屏
                logger_dispatcher.debug(f"Worker {name}: 任务 '{task_desc_for_log}' 因合约逻辑错误而失败: {e_task_exec_final}")
            else:
                # 对于其他所有未知异常，仍然使用 ERROR 级别
                logger_dispatcher.error(f"Worker {name}: 执行任务 '{task_desc_for_log}' 时最终失败: {type(e_task_exec_final).__name__} - {e_task_exec_final}", exc_info=False)
            # +++ 修改结束 +++

            if result_future and not result_future.done():
                result_future.set_exception(e_task_exec_final)
            RPC_REQUEST_QUEUE.task_done()

        except asyncio.CancelledError:
            logger_dispatcher.info(f"RPC Worker {name} 主循环被取消。")
            if result_future and not result_future.done():
                result_future.set_exception(asyncio.CancelledError(f"Worker {name} cancelled for task '{task_desc_for_log}'"))
            break 
            
        except Exception as e_worker_main_loop:
            logger_dispatcher.critical(f"RPC Worker {name} 主循环发生未知错误: {type(e_worker_main_loop).__name__} - {e_worker_main_loop}", exc_info=True)
            if result_future and not result_future.done():
                result_future.set_exception(e_worker_main_loop)
            RPC_REQUEST_QUEUE.task_done()
            await asyncio.sleep(random.uniform(1, 3))                    


async def initialize_rpc_dispatcher(
    # +++ 修改这里的参数名以匹配 main_monitor.py 中的调用 +++
    num_workers: int = DEFAULT_NUM_RPC_WORKERS, 
    queue_size: int = DEFAULT_RPC_REQUEST_QUEUE_MAX_SIZE,
    target_rps: int = DEFAULT_TARGET_TOTAL_RPS
):
    global RPC_REQUEST_QUEUE, RPC_WORKERS_LIST, GLOBAL_RPC_RATE_LIMITER
    global actual_num_rpc_workers, actual_target_total_rps, actual_queue_max_size
    global fallback_worker_sleep_per_request

    if RPC_WORKERS_LIST:
        logger_dispatcher.warning("RPC dispatcher 已初始化，请先调用 shutdown_rpc_dispatcher()。")
        return

    # 使用传入的参数更新模块级实际配置变量
    actual_num_rpc_workers = num_workers
    actual_queue_max_size = queue_size
    actual_target_total_rps = target_rps
    
    if actual_target_total_rps > 0 and actual_num_rpc_workers > 0:
        fallback_worker_sleep_per_request = actual_num_rpc_workers / actual_target_total_rps
    else: 
        fallback_worker_sleep_per_request = 0.01 
        if actual_target_total_rps <= 0 : 
            logger_dispatcher.warning(f"目标 RPS ({actual_target_total_rps}) 不是正数，fallback sleep 可能无效。")

    RPC_REQUEST_QUEUE = asyncio.Queue(maxsize=actual_queue_max_size)
    
    if AIOLIMITER_AVAILABLE and actual_target_total_rps > 0:
        GLOBAL_RPC_RATE_LIMITER = AsyncLimiter(actual_target_total_rps, 1.0)
        logger_dispatcher.info(f"RPC速率限制器已启用，目标RPS: {actual_target_total_rps}")
    else:
        GLOBAL_RPC_RATE_LIMITER = None # type: ignore
        logger_dispatcher.warning(f"RPC速率限制器未启用。Workers: {actual_num_rpc_workers}, Fallback Sleep Base Per Req (粗略): {fallback_worker_sleep_per_request:.4f}s")

    RPC_WORKERS_LIST.clear()
    for i in range(actual_num_rpc_workers):
        worker_task = asyncio.create_task(
            rpc_worker(f"RPCWorker-{i+1}", web3_utils.get_global_async_web3), 
            name=f"RPCWorker-{i+1}"
        )
        RPC_WORKERS_LIST.append(worker_task)
    logger_dispatcher.info(f"已启动 {actual_num_rpc_workers} 个 RPC worker，队列大小 {actual_queue_max_size}。")

async def shutdown_rpc_dispatcher(graceful_timeout: float = 10.0):
    if not RPC_WORKERS_LIST or RPC_REQUEST_QUEUE is None:
        logger_dispatcher.info("没有活动的 RPC worker 或队列可停止。")
        return

    num_workers_to_stop = len(RPC_WORKERS_LIST)
    logger_dispatcher.info(f"正在停止 {num_workers_to_stop} 个 RPC worker (优雅关闭超时: {graceful_timeout}s)...")
    
    # 1. 向队列发送哨兵值
    for i in range(num_workers_to_stop):
        try:
            await asyncio.wait_for(RPC_REQUEST_QUEUE.put(None), timeout=0.5)
        except (asyncio.QueueFull, asyncio.TimeoutError):
            logger_dispatcher.warning(f"放入第 {i+1} 个哨兵值到 RPC 队列失败。")
            # 继续尝试为其他 worker 发送哨兵
    
    # 2. 等待队列清空
    # 这个 join 超时应该给足时间让 worker 处理完当前任务 + 哨兵
    # 如果 worker 卡在 RPC 调用（例如，速率限制器的 acquire），join 可能会超时
    join_timeout_actual = graceful_timeout * 0.8 # 例如，用 80% 的时间等待 join
    if join_timeout_actual < 1.0: join_timeout_actual = 1.0 # 至少1秒
    try:
        logger_dispatcher.info(f"等待 RPC 队列中的任务被取出 (最多 {join_timeout_actual:.1f}s)...")
        await asyncio.wait_for(RPC_REQUEST_QUEUE.join(), timeout=join_timeout_actual)
        logger_dispatcher.info("RPC 队列中的所有任务（包括哨兵）已被取出并标记完成。")
    except asyncio.TimeoutError:
        logger_dispatcher.warning(f"等待 RPC 队列清空超时 ({join_timeout_actual:.1f}s)。")
    except Exception as e_join:
        logger_dispatcher.error(f"RPC_REQUEST_QUEUE.join() 发生错误: {e_join}")

    # 3. 明确取消所有 worker 任务，并等待它们结束
    logger_dispatcher.info("正在明确取消并等待所有 RPC worker 任务终止...")
    for task in RPC_WORKERS_LIST:
        if not task.done():
            task.cancel()
            
    # 等待所有 worker 任务结束（无论它们是正常退出、被取消还是出错）
    # gather 的超时应该是剩余的 graceful_timeout
    remaining_gather_timeout = graceful_timeout - (graceful_timeout * 0.8) # 粗略分配剩余时间
    if remaining_gather_timeout < 1.0: remaining_gather_timeout = 1.0

    results = await asyncio.gather(*RPC_WORKERS_LIST, return_exceptions=True)
    
    for i, task_obj_or_exc in enumerate(results):
        worker_task = RPC_WORKERS_LIST[i] 
        task_name = worker_task.get_name()
        if isinstance(task_obj_or_exc, asyncio.CancelledError) or worker_task.cancelled():
            logger_dispatcher.info(f"RPC Worker {task_name} 已被取消。")
        elif isinstance(task_obj_or_exc, Exception):
            exc = task_obj_or_exc
            logger_dispatcher.error(f"RPC Worker {task_name} 退出时带有异常: {type(exc).__name__} - {exc}", exc_info=exc)
        elif worker_task.done(): 
            logger_dispatcher.info(f"RPC Worker {task_name} 正常结束。")
        else: 
             logger_dispatcher.warning(f"RPC Worker {task_name} 状态未知。")

    RPC_WORKERS_LIST.clear()
    _rpc_call_counts.clear() # 清理统计
    logger_dispatcher.info("所有 RPC worker 已停止，统计已重置。")


async def schedule_rpc(
    rpc_lambda_constructor: Callable[[web3_utils.AsyncWeb3], Coroutine[Any, Any, Any]],
    task_description: Optional[str] = None,
    timeout: float = 60.0
) -> Any:
    if RPC_REQUEST_QUEUE is None or not RPC_WORKERS_LIST :
        logger_dispatcher.critical("RPC dispatcher 未初始化！")
        raise RuntimeError("RPC dispatcher not initialized.")

    desc_for_log = task_description or "lambda_task"
    if isinstance(rpc_lambda_constructor, partial):
        func_name = getattr(rpc_lambda_constructor.func, '__qualname__', None) or \
                    getattr(rpc_lambda_constructor.func, '__name__', 'partial_func')
        desc_for_log = task_description or func_name
    elif hasattr(rpc_lambda_constructor, '__qualname__') and rpc_lambda_constructor.__qualname__ != '<lambda>':
        desc_for_log = task_description or rpc_lambda_constructor.__qualname__
    elif hasattr(rpc_lambda_constructor, '__name__') and rpc_lambda_constructor.__name__ != '<lambda>':
         desc_for_log = task_description or rpc_lambda_constructor.__name__
    
    result_future = asyncio.Future()
    try:
        logger_dispatcher.debug(f"调度 RPC 调用: '{desc_for_log}'")
        await RPC_REQUEST_QUEUE.put((rpc_lambda_constructor, result_future, desc_for_log))
        return await asyncio.wait_for(result_future, timeout=timeout)
    except asyncio.QueueFull:
        err_msg = f"RPC 调用队列已满！无法调度 '{desc_for_log}'."
        logger_dispatcher.error(err_msg)
        if not result_future.done(): result_future.set_exception(asyncio.QueueFull(err_msg))
        raise asyncio.QueueFull(err_msg)
    except asyncio.TimeoutError as e_timeout_wait_future:
        err_msg = f"等待 RPC 调用 '{desc_for_log}' 结果超时 ({timeout}s)."
        logger_dispatcher.error(err_msg)
        internal_exc = result_future.exception() if result_future.done() else None
        if internal_exc:
            logger_dispatcher.error(f"  Timeout for '{desc_for_log}' was due to internal worker error: {type(internal_exc).__name__} - {internal_exc}")
            if isinstance(internal_exc, asyncio.TimeoutError):
                 raise asyncio.TimeoutError(f"Internal RPC for '{desc_for_log}' also timed out.") from internal_exc
            raise internal_exc # type: ignore
        else:
            if not result_future.done(): result_future.cancel(f"Schedule RPC wait_for '{desc_for_log}' timed out")
            raise asyncio.TimeoutError(err_msg) from e_timeout_wait_future
    except Exception as e_schedule:
        err_msg = f"调度 RPC 调用 '{desc_for_log}' 时发生错误: {type(e_schedule).__name__} - {e_schedule}"
        logger_dispatcher.error(err_msg, exc_info=True)
        if not result_future.done(): result_future.set_exception(e_schedule)
        raise