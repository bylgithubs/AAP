# =============================================================================
# 阶段 1.10-b: AccessLogMiddleware - 自定义访问日志中间件
# -----------------------------------------------------------------------------
# 替代 uvicorn.access 默认访问日志，格式类似 Nginx combined log format：
#   client_ip - "METHOD /path HTTP/ver" status_code - Xms
# 额外多了一个处理耗时 (ms)，方便排查慢接口。
# =============================================================================
import time             # 记录请求开始/结束的精确时间戳 (用 perf_counter，精度最高)
import logging          # Python 标准日志模块
from collections.abc import Callable  # 类型注解: 可调用对象

from fastapi import Request, Response          # FastAPI 请求/响应对象
from starlette.middleware.base import BaseHTTPMiddleware  # Starlette 中间件基类


# ---------------------------------------------------------------------------
# 创建专用的访问日志记录器
# logging.getLogger("access_logger") 获取的是层级命名 logger，
# 独立于 uvicorn.access 和根 logger，避免日志重复输出。
# ---------------------------------------------------------------------------
access_logger = logging.getLogger("access_logger")


# ---------------------------------------------------------------------------
# 只在第一次导入时配置 handler，防止 app 热重载或模块被多次 import 时
# 重复添加 handler 导致日志重复输出。
# ---------------------------------------------------------------------------
if not access_logger.handlers:
    handler = logging.StreamHandler()  # 输出到 stderr (和 uvicorn 保持一致)
    formatter = logging.Formatter(fmt="%(asctime)s %(levelname)s: %(message)s", datefmt="%m-%d %H:%M:%S")
    handler.setFormatter(formatter)
    access_logger.addHandler(handler)
    access_logger.setLevel(logging.INFO)
    # propagate=False 非常关键: 避免 access_logger 的消息被传递到根 logger，
    # 否则根 logger 的 handler 会再输出一遍同样的日志，造成重复。
    access_logger.propagate = False


def _extract_client_ip(request: Request) -> str:
    """从请求头或连接信息中提取客户端 IP。

    优先级: X-Forwarded-For (反向代理场景) > request.client.host (直连) > unknown
    X-Forwarded-For 头可能包含多个 IP 地址 (代理链)，格式如 "1.2.3.4, 5.6.7.8"，
    第一个 IP 就是原始客户端的真实 IP。
    """
    forwarded_for = request.headers.get("x-forwarded-for")
    if forwarded_for:
        return forwarded_for.split(",")[0].strip()  # 取代理链的第一个即最原始 IP
    if request.client:
        return request.client.host
    return "unknown"


class AccessLogMiddleware(BaseHTTPMiddleware):
    """访问日志中间件 - 记录每个 HTTP 请求的客户端、路径、状态码和耗时。"""

    def __init__(self, app, logger: logging.Logger = None):
        """构造函数。

        Args:
            app: Starlette/FastAPI 应用实例 (由中间件框架自动传入)
            logger: 可选的自定义 logger，默认使用模块级的 access_logger
        """
        super().__init__(app)  # 调用父类 BaseHTTPMiddleware.__init__ 注册 app
        self.logger = logger or access_logger  # 使用传入 logger 或回退到默认

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        """拦截单个请求，记录开始时间，处理后记录结束时间并输出日志。

        Args:
            request: FastAPI/Starlette 请求对象
            call_next: 下一个中间件或路由处理器的 awaitable

        Returns:
            下游返回的 Response 对象 (透传给上游)
        """
        # ---------- 请求前: 记录开始时间和客户端 IP ----------
        start_time = time.perf_counter()  # 高精度单调时钟 (纳秒级)，不受系统时间调整影响
        client_ip = _extract_client_ip(request)

        # ---------- 实际处理请求 ----------
        response = await call_next(request)  # 执行下游中间件 + 路由 handler

        # ---------- 请求后: 计算耗时并输出日志 ----------
        process_time = time.perf_counter() - start_time  # 耗时 (秒)
        process_time_ms = int(process_time * 1000)        # 转换为毫秒 (int 取整)

        # 构造 Nginx 风格的访问日志格式
        log_message = (
            f"{client_ip}:{request.client.port if request.client else 'unknown'} - "  # IP:端口
            f'"{request.method} {request.url.path}{"?" + request.url.query if request.url.query else ""} '  # 请求行 (含 query string)
            f'HTTP/{request.scope["http_version"]}" '  # HTTP 版本 (如 "1.1")
            f"{response.status_code} - {process_time_ms}ms"  # 状态码 + 耗时
        )

        # 输出 INFO 级别的访问日志
        self.logger.info(log_message)

        # 透传响应，上游中间件继续处理
        return response