"""ARQ Worker 进程入口文件。

部署方式:
    arq aap.services.run_worker.WorkerSettings
或:
    python -m server.worker_main

ARQ 框架启动时会自动发现并导入 WorkerSettings，然后按其 functions
列表注册 job handler，按 on_startup / on_shutdown 管理生命周期。
"""

import asyncio                                                # 异步事件循环管理（Windows 兼容需要）
import os                                                     # 路径拼接
import sys                                                    # sys.path 操作 + 平台判断

# ===== Windows 平台特殊处理 =====
# arq 在 Windows 上默认用 ProactorEventLoop，但 psycopg/asyncpg 还不完全支持，
# 这里强制切到 SelectorEventLoop；同时把项目根目录加入 sys.path 让模块导入可用。
# 必须放在最顶层！
if sys.platform == "win32":                                  # 检测是否为 Windows 平台
    # os.path.abspath(__file__) = .../server/worker_main.py
    # dirname * 2 后退到项目根目录 AAP
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

# ===== 导入 WorkerSettings =====
# 这行 import 触发 run_worker.py 的模块级代码执行（WORKER_ID 生成等），
# 然后 WorkerSettings 类被导出给 ARQ 框架使用。
from aap.services.run_worker import WorkerSettings

__all__ = ["WorkerSettings"]                                 # 明确导出符号，供 arq CLI 自动发现