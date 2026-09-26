# =============================================================================
# 阶段 1.4 (续): setup_logging() - Python logging 系统初始化
# -----------------------------------------------------------------------------
# Python 自带 logging 模块是全项目的日志基础设施。
# 这里用 logging.basicConfig() 一次性配置根 logger，所有项目内的
# logger.info/warning/error 都会自动使用这里定义的格式和级别。
# =============================================================================
import logging  # Python 标准库的日志模块


def setup_logging() -> None:
    """初始化全局日志配置。

    做两件事：
    1. 调用 basicConfig 设置根 logger 的级别、格式、日期格式
       - level=INFO: 只输出 INFO/WARNING/ERROR/CRITICAL 级别 (跳过 DEBUG)
       - force=True: 即使根 logger 已有 handler 也强制覆盖
    2. 清理 uvicorn.access 的默认 handler 并统一格式化
       (uvicorn.access 是独立的子 logger，不受 basicConfig 影响)
    """

    # ===== 配置根 logger =====
    logging.basicConfig(
        level=logging.INFO,                                     # 全局最低输出级别
        format="%(asctime)s %(levelname)s: %(message)s",        # 日志格式: 时间 级别: 消息
        datefmt="%Y-%m-%d %H:%M:%S",                            # 日期格式: 年-月-日 时:分:秒
        force=True,                                             # 强制覆盖已有 handler (避免重复输出)
    )

    # ===== 配置 uvicorn 子 logger =====
    # uvicorn 内部有三个子 logger:
    #   - "uvicorn": 服务器自身的启动/关闭日志
    #   - "uvicorn.access": HTTP 请求访问日志 (我们用 AccessLogMiddleware 替代了它)
    #   - "uvicorn.error": 服务器错误日志
    uvicorn_logger = logging.getLogger("uvicorn")  # 获取 uvicorn 根 logger

    # 清空 uvicorn.access 的 handler，因为我们的 AccessLogMiddleware 会自己记录访问日志
    logging.getLogger("uvicorn.access").handlers.clear()

    # 创建精简格式的 Formatter (用短日期 mm-dd HH:MM:SS，避免日志太长)
    formatter = logging.Formatter(fmt="%(asctime)s %(levelname)s: %(message)s", datefmt="%m-%d %H:%M:%S")

    # 将 uvicorn 根 logger 的所有 handler 都应用新格式
    for handler in uvicorn_logger.handlers:
        handler.setFormatter(formatter)