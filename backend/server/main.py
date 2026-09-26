# =============================================================================
# 阶段 1.1: 导入标准库 & 平台兼容性处理
# -----------------------------------------------------------------------------
# Python 解释器加载 main.py 时，顶层 import 立即执行。
# 这里最先加载的是异步 IO、操作系统、系统模块，因为接下来要做 Windows 特判。
# =============================================================================
import asyncio  # 异步 I/O 核心库，整个后端所有并发能力的基石
import os        # 读取环境变量 (如 POSTGRES_URL, JWT_SECRET_KEY 等)
import sys       # 判断当前操作系统平台 (win32 / darwin / linux)


# =============================================================================
# 阶段 1.2: Windows 平台事件循环补丁
# -----------------------------------------------------------------------------
# psycopg (PostgreSQL 异步驱动) 默认不支持 Windows 的 ProactorEventLoop，
# 会抛出 NotImplementedError。在 Windows 上必须切换到 SelectorEventLoop。
# 这段代码必须放在任何 FastAPI / 数据库相关 import 之前，
# 否则后续模块导入时事件循环策略已被锁定。
# =============================================================================
if sys.platform == "win32":
    # 将 AAP 根目录 (main.py 向上两级) 加入 Python 模块搜索路径，
    # 确保 server.* 和 aap.* 包能被正确 import
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    # 强制使用基于 Selector 的事件循环（兼容 psycopg 异步模式）
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())


# =============================================================================
# 阶段 1.3: 导入第三方库 & 项目内部模块
# -----------------------------------------------------------------------------
# Windows 补丁之后，开始导入项目真正依赖的组件。
# time: 单调时钟，用于限流的高精度计时
# collections: defaultdict + deque，构造内存中的滑动窗口
# uvicorn: ASGI 服务器，负责承载 FastAPI app
# fastapi: Web 框架核心 (FastAPI 应用, 请求/响应对象, 状态码)
# CORSMiddleware: 跨域资源共享中间件，允许前端跨域调用
# JSONResponse: 构造 JSON 格式的 HTTP 响应
# BaseHTTPMiddleware: Starlette 中间件基类，用于自定义中间件
# server.routers: 业务路由聚合模块 (注册所有 API endpoint)
# server.utils.lifespan: FastAPI 生命周期管理器 (启动/关闭钩子)
# server.utils.common_utils: 日志初始化工具
# server.utils.access_log_middleware: 访问日志中间件 (记录请求耗时)
# =============================================================================
import time  # 高精度单调时钟，用于限流时间戳
from collections import defaultdict, deque  # defaultdict: 键不存在时自动创建默认值; deque: 高效双向队列

import uvicorn  # ASGI 服务器实现，将 HTTP 请求转交给 FastAPI 应用处理
from fastapi import FastAPI, Request, status  # FastAPI: 应用入口; Request: 请求对象; status: HTTP 状态码常量
from fastapi.middleware.cors import CORSMiddleware  # CORS 中间件，控制浏览器跨域访问
from fastapi.responses import JSONResponse  # 手动构造 JSON 响应 (限流返回时使用)
from starlette.middleware.base import BaseHTTPMiddleware  # 中间件基类，自定义中间件需继承

from server.routers import router  # 聚合了所有业务子路由的总路由对象
from server.utils.lifespan import lifespan  # FastAPI 生命周期管理器 (负责启动/关闭所有后端服务)
from server.utils.common_utils import setup_logging  # 日志初始化函数
from server.utils.access_log_middleware import AccessLogMiddleware  # 自定义访问日志中间件


# =============================================================================
# 阶段 1.4: 初始化日志系统
# -----------------------------------------------------------------------------
# setup_logging() 必须在任何 logger.info/warning/error 调用之前执行，
# 否则早期输出会走 Python 默认的 stderr，格式混乱。
# =============================================================================
setup_logging()


# =============================================================================
# 阶段 1.5: 定义运行时常量
# -----------------------------------------------------------------------------
# RATE_LIMIT_*: 登录接口的内存限流参数 (每个 worker 进程独立)
# CORS_*: 跨域配置相关常量
# =============================================================================
RATE_LIMIT_MAX_ATTEMPTS = 10           # 单个 IP 在窗口期内最多允许的登录尝试次数
RATE_LIMIT_WINDOW_SECONDS = 60          # 限流滑动窗口的长度 (秒)
RATE_LIMIT_ENDPOINTS = {("/api/auth/token", "POST")}  # 需要限流的端点集合 (路径, 方法)

DEFAULT_DEVELOPMENT_CORS_ORIGINS = ("http://localhost:5173", "http://127.0.0.1:5173")  # 开发环境默认允许的前端源
EXPLICIT_CORS_METHODS = ("DELETE", "GET", "HEAD", "OPTIONS", "PATCH", "POST", "PUT")   # 显式允许的 HTTP 方法 (避免 "*" 通配)
EXPLICIT_CORS_HEADERS = ("Accept", "Authorization", "Content-Type", "Last-Event-ID", "X-Requested-With")  # 显式允许的请求头


# =============================================================================
# 阶段 1.6: 定义进程内登录限流状态
# -----------------------------------------------------------------------------
# _login_attempts: 内存中按 IP 维护的登录尝试时间戳队列 (滑动窗口核心数据结构)
# _attempt_lock: asyncio 锁，保护 _login_attempts 的并发安全
# 注意：这是进程内限流，多 worker 部署时每个 worker 独立计数。
# =============================================================================
_login_attempts: defaultdict[str, deque[float]] = defaultdict(deque)  # 键为客户端 IP，值为该 IP 的登录时间戳队列
_attempt_lock = asyncio.Lock()  # 保护 _login_attempts 在并发请求下的线程安全


# =============================================================================
# 阶段 1.7: 跨域配置解析函数
# -----------------------------------------------------------------------------
# _parse_cors_origins(): 从环境变量或当前运行模式决定允许的 CORS 源
# _build_cors_options(): 将源列表转换为 CORSMiddleware 需要的完整配置字典
# =============================================================================
def _parse_cors_origins() -> list[str]:
    """解析 CORS 允许的 Origin 列表。

    优先级：环境变量 AAP_CORS_ORIGINS > 根据 AAP_ENV 判断
    - 生产环境 (production/prod): 默认不允许任何源 (空列表)
    - 开发环境 (development): 默认允许 localhost:5173 (Vite 默认端口)
    """
    # 优先读取环境变量 AAP_CORS_ORIGINS，支持逗号分隔多个源
    value = os.getenv("AAP_CORS_ORIGINS")
    origins = [origin.strip() for origin in (value or "").split(",") if origin.strip()]
    if origins:
        return origins  # 环境变量显式配置了就直接使用

    # 没有配置环境变量时，根据运行模式决定默认行为
    environment = (os.getenv("AAP_ENV") or "development").strip().lower()
    if environment in {"production", "prod"}:
        return []  # 生产环境不允许跨域 (前端应同域部署)

    # 开发环境返回默认的 Vite dev server 地址
    return list(DEFAULT_DEVELOPMENT_CORS_ORIGINS)


def _build_cors_options(origins: list[str] | None = None) -> dict[str, object]:
    """构建 CORSMiddleware 的完整配置字典。

    特殊处理：如果 Origins 中包含 "*"，则不能同时 allow_credentials=True
    (这是浏览器 CORS 安全规范禁止的组合)。
    """
    # 如果没有显式传入 origins，从环境变量和运行模式自动解析
    allow_origins = _parse_cors_origins() if origins is None else origins

    # 通配符 "*" 场景：禁用凭据、全部通配
    if "*" in allow_origins:
        return {
            "allow_origins": ["*"],
            "allow_credentials": False,  # 与 "*" 不兼容
            "allow_methods": ["*"],      # 允许所有 HTTP 方法
            "allow_headers": ["*"],      # 允许所有请求头
        }

    # 指定具体源的场景：启用凭据 (Cookie / Authorization header)
    return {
        "allow_origins": allow_origins,  # 精确允许的源列表
        "allow_credentials": True,       # 允许前端携带 Cookie
        "allow_methods": list(EXPLICIT_CORS_METHODS),
        "allow_headers": list(EXPLICIT_CORS_HEADERS),
        "expose_headers": ["Content-Disposition", "X-Lock-Remaining"],  # 暴露给前端 JS 的响应头
    }


# =============================================================================
# 阶段 1.8: 创建 FastAPI 应用实例
# -----------------------------------------------------------------------------
# lifespan=lifespan: 将自定义生命周期管理器挂载到应用，
# uvicorn 启动时会调用 lifespan 中的 _startup()，
# uvicorn 关闭时会调用 lifespan 中的 _shutdown_component()。
# =============================================================================
app = FastAPI(lifespan=lifespan)


# =============================================================================
# 阶段 1.9: 注册业务路由
# -----------------------------------------------------------------------------
# server.routers.router 聚合了所有业务子路由 (auth/chat/agent/knowledge...)
# 统一挂载到 /api 前缀下，使所有业务接口路径格式为 /api/{子路由}/*
# =============================================================================
app.include_router(router, prefix="/api")


# =============================================================================
# 阶段 1.10: 添加中间件栈
# -----------------------------------------------------------------------------
# FastAPI 中间件的执行顺序是栈式的 (最后添加的最先执行):
# 请求方向: CORSMiddleware -> AccessLogMiddleware -> LoginRateLimitMiddleware -> 路由处理
# 响应方向: 路由处理 -> LoginRateLimitMiddleware -> AccessLogMiddleware -> CORSMiddleware
# =============================================================================

# 10-a: CORS 跨域中间件 (最外层，最先拦截请求，最后处理响应)
app.add_middleware(
    CORSMiddleware,
    **_build_cors_options(),  # 展开字典为关键字参数传入
)


def _extract_client_ip(request: Request) -> str:
    """从请求中提取客户端真实 IP。

    优先级: X-Forwarded-For 头 (反向代理场景) > request.client.host > unknown
    X-Forwarded-For 可能包含多个 IP (代理链)，取第一个即最原始客户端的 IP。
    """
    # 先尝试从反向代理传递的头中取 IP
    forwarded_for = request.headers.get("x-forwarded-for")
    if forwarded_for:
        return forwarded_for.split(",")[0].strip()  # 代理链中第一个就是原始客户端 IP
    # 没有反向代理时直接取连接的远端 IP
    if request.client:
        return request.client.host
    # 极端情况下无法识别
    return "unknown"


class LoginRateLimitMiddleware(BaseHTTPMiddleware):
    """登录接口内存限流中间件。

    对 POST /api/auth/token 接口进行 IP 级别的滑动窗口限流。
    - 同一 IP 在 60 秒内最多 10 次登录尝试
    - 超过阈值返回 HTTP 429 (Too Many Requests) + Retry-After 头
    - 登录成功 (status < 400) 后自动清除该 IP 的历史记录
    """

    async def dispatch(self, request: Request, call_next):
        # 标准化路径：去掉尾部斜杠，避免 "/api/auth/token/" 和 "/api/auth/token" 被识别为不同端点
        normalized_path = request.url.path.rstrip("/") or "/"
        request_signature = (normalized_path, request.method.upper())  # 用 (路径, 方法) 二元组做签名

        # 仅对需要限流的端点进行检查，其他端点直接放行
        if request_signature in RATE_LIMIT_ENDPOINTS:
            client_ip = _extract_client_ip(request)  # 获取真实客户端 IP
            now = time.monotonic()                     # 获取当前单调时钟时间戳 (不受系统时间调整影响)

            # 进入临界区，操作共享的 _login_attempts 字典
            async with _attempt_lock:
                attempt_history = _login_attempts[client_ip]  # 自动创建空 deque (defaultdict 行为)

                # 清理滑动窗口外的旧记录: 弹出所有超过 RATE_LIMIT_WINDOW_SECONDS 秒的时间戳
                while attempt_history and now - attempt_history[0] > RATE_LIMIT_WINDOW_SECONDS:
                    attempt_history.popleft()  # deque.popleft() 是 O(1)，比 list.pop(0) 高效

                # 检查当前窗口内尝试次数是否已达上限
                if len(attempt_history) >= RATE_LIMIT_MAX_ATTEMPTS:
                    # 计算 Retry-After: 距离最早那条记录过期还有多少秒
                    retry_after = int(max(1, RATE_LIMIT_WINDOW_SECONDS - (now - attempt_history[0])))
                    # 返回 429 状态码，告诉客户端稍后重试
                    return JSONResponse(
                        status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                        content={"detail": "登录尝试过于频繁，请稍后再试"},
                        headers={"Retry-After": str(retry_after)},  # RFC 7231 标准头
                    )

                # 记录本次尝试的时间戳到滑动窗口
                attempt_history.append(now)

            # 限流检查通过，执行实际的登录请求
            response = await call_next(request)

            # 登录成功后 (状态码 < 400)，清除该 IP 的历史记录，避免成功后残留计数
            if response.status_code < 400:
                async with _attempt_lock:
                    _login_attempts.pop(client_ip, None)  # None 是 pop 的默认值: key 不存在时不抛异常

            return response

        # 非限流端点: 直接放行，不做任何处理
        return await call_next(request)


# 10-b: 访问日志中间件 (记录每个请求的处理耗时、状态码、客户端 IP)
app.add_middleware(AccessLogMiddleware)

# 10-c: 登录限流中间件 (最内层，先处理限流检查再进入访问日志)
app.add_middleware(LoginRateLimitMiddleware)


# =============================================================================
# 阶段 1.11: 主入口 - 启动 uvicorn ASGI 服务器
# -----------------------------------------------------------------------------
# uvicorn.run() 完成以下工作:
#   1. 创建事件循环 (AsyncIOEventLoop)
#   2. 导入目标 app (这里用字符串 "server.main:app" 支持热重载)
#   3. 调用 lifespan 的 _startup()，依次初始化所有后端组件
#   4. 开始监听 HTTP 请求并分发给 FastAPI 路由
#   5. 收到中断信号 (SIGTERM/SIGINT) 时调用 lifespan 的 shutdown 清理资源
# =============================================================================
if __name__ == "__main__":
    # 注: 被注释掉的旧配置 (threads=10, workers=10) 是多 worker 多线程模式，
    # 与当前 reload=True 冲突 (热重载只能单 worker)

    uvicorn.run(
        "server.main:app",          # 目标应用的 "模块路径:变量名" 格式字符串 (支持 reload 时重新导入)
        host="0.0.0.0",             # 监听所有网卡 (Docker 容器内必须 0.0.0.0 而非 localhost)
        port=5050,                   # 监听端口
        reload=True,                 # 开发模式热重载: 检测到代码文件变更自动重启
        # reload_dirs 告诉 uvicorn 监控哪些目录的文件变更
        # 默认只监控 server/ 目录，加上 package/ 是因为 aap.* 包也在不断开发迭代中
        reload_dirs=["server", "package"],
    )