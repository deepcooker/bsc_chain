# blockchain_monitor/main_monitor_test.py

import logging
import time
import os
import multiprocessing
from typing import List

from . import config
from .processes.fetcher_process import fetcher_process_entrypoint
from .processes.decoder_process import decoder_process_entrypoint
from .processes.learner_process import learner_process_entrypoint
# 【新增】导入 Writer 进程入口
from .processes.writer_process import writer_process_entrypoint

logging.basicConfig(
    level=getattr(config, 'LOG_LEVEL', 'INFO').upper(),
    format='%(asctime)s - %(processName)-15s [%(levelname)s] - %(name)s: %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)

def main():
    """主程序入口，负责启动和管理所有子进程"""
    logger = logging.getLogger("MainProcess")
    logger.info("主进程启动，开始创建子进程...")
    
    processes: List[multiprocessing.Process] = []
    
    try:
        # 启动一个 Fetcher 进程
        processes.append(multiprocessing.Process(
            target=fetcher_process_entrypoint, 
            name="Fetcher"
        ))
        
        # 启动多个 Decoder 进程
        num_decoders = getattr(config, 'NUM_DECODER_PROCESSES', 2)
        logger.info(f"将启动 {num_decoders} 个 Decoder 进程。")
        for i in range(num_decoders):
            processes.append(multiprocessing.Process(
                target=decoder_process_entrypoint, 
                args=(i,),
                name=f"Decoder-{i}"
            ))
        
        # 启动多个 Learner 进程
        num_learners = getattr(config, 'NUM_LEARNER_PROCESSES', 1)
        logger.info(f"将启动 {num_learners} 个 Learner 进程。")
        for i in range(num_learners):
            processes.append(multiprocessing.Process(
                target=learner_process_entrypoint, 
                args=(i,),
                name=f"Learner-{i}"
            ))

        # 【新增】启动 Writer 进程
        num_writers = getattr(config, 'NUM_WRITER_PROCESSES', 1)
        logger.info(f"将启动 {num_writers} 个 Writer 进程。")
        for i in range(num_writers):
            processes.append(multiprocessing.Process(
                target=writer_process_entrypoint, 
                args=(i,),
                name=f"Writer-{i}"
            ))

        # 启动所有进程
        for p in processes:
            p.start()
            time.sleep(0.5)

        logger.info(f"已启动 {len(processes)} 个子进程，主进程进入等待模式。按 Ctrl+C 退出。")
        for p in processes:
            p.join()

    except KeyboardInterrupt:
        logger.info("主进程收到中断信号...")
    finally:
        logger.info("正在终止所有子进程...")
        for p in processes:
            if p.is_alive():
                p.terminate()
        for p in processes:
            p.join(timeout=5)
            if p.is_alive():
                p.kill()
        logger.info("所有子进程已终止。")

if __name__ == "__main__":
    try:
        # 在Linux/macOS上，'fork' 通常更快，但 'spawn' 更安全、跨平台性更好
        multiprocessing.set_start_method("spawn", force=True)
    except RuntimeError:
        pass
    main()