# =============================================================================
# 阶段 2: lifespan.py - FastAPI 生命周期管理器 (启动/关闭的核心)
# -----------------------------------------------------------------------------
# 被 main.py 中的 app = FastAPI(lifespan=lifespan) 挂载。
# uvicorn 启动 ASGI 应用时，会先调用 lifespan() 异步上下文管理器的
# __aenter__ 部分 (_startup)；收到中断信号时调用 __aexit__ 部分 (_shutdown_*)。
#
# 启动顺序非常严格 (每个组件依赖前一个的产出):
#   1. AuthUtils.require_security_secrets()    校验 JWT/API_KEY/SANDBOX 密钥
#   2. pg_manager.initialize()                建立 PostgreSQL 异步连接池
#   3. pg_manager.require_current_schema()    校验数据库 Schema 版本一致性
#   4. ensure_options_in_db()                 确保系统配置项在 DB 中存在
#   5. ensure_builtin_mcp_servers_in_db()     注册内置 MCP Server
#   6. init_builtin_skills()                  安装内置 Skills
#   7. ensure_default_agent()                 创建默认 Agent 定义
#   8. ensure_builtin_model_providers_in_db() 注册内置模型供应商
#   9. model_cache.rebuild()                  重建进程内模型缓存
#  10. knowledge_base.initialize()            初始化知识库后端 (非 LITE 模式)
#  11. Redis ping                             预热 Run 队列 Redis
#  12. init_sandbox_provider()                初始化 Sandbox 提供器
#  13. tasker.start()                         启动后台任务队列
# =============================================================================

import inspect                      # 用于检测 operation 返回值是否是协程 (awaitable)
from collections.abc import Callable  # 类型注解: 可调用对象
from contextlib import asynccontextmanager  # 将函数标记为异步上下文管理器 (async with 用的)

from fastapi import FastAPI       # 仅用于类型注解 (app 参数的类型)
from aap.config.runtime import lite_mode_enabled  # 判断是否是 LITE 轻量模式
from aap.services.task_service import tasker      # 全局后台任务队列实例 (单例)
from aap.agents.mcp.service import ensure_builtin_mcp_servers_in_db  # 确保内置 MCP Server 注册到 DB
from aap.models.providers.service import ensure_builtin_model_providers_in_db  # 确保内置模型供应商注册到 DB
from aap.services.run_queue_service import close_queue_clients, get_redis_client  # Run 队列 Redis 客户端 (预热/关闭)
from aap.storage.postgres.manager import pg_manager  # 全局 PostgreSQL 管理器 (单例，封装 SQLAlchemy engine + psycopg pool)
from aap.utils import logger                         # 全局 logger
from aap.agents.backends.sandbox import init_sandbox_provider, shutdown_sandbox_provider  # Sandbox 提供器生命周期
from aap import get_version                         # 返回 AAP 版本号 (启动 banner 展示)
from aap.utils.auth_utils import AuthUtils          # 鉴权工具类 (安全密钥校验)


class RequiredStartupComponentError(RuntimeError):
    """标记某个 required=True 的启动组件失败的自定义异常。

    _initialize_startup_component 捕获异常后:
      - required=True  → 抛出此异常 → 终止启动 → 让 uvicorn 退出
      - required=False → 仅记录错误日志 → 继续启动 (组件标记为 error)
    """

    def __init__(self, component: str, code: str):
        self.component = component  # 组件名称 (如 "security_secrets", "postgres")
        self.code = code            # 异常类型名 (如 "ValueError", "RuntimeError")
        super().__init__(f"Required startup component failed: component={component}, type={code}")


async def _initialize_startup_component(
    app: FastAPI,
    *,
    name: str,
    required: bool,
    operation: Callable[[], object],
) -> None:
    """执行单个启动组件的初始化函数，并将结果状态写入 app.state。

    所有组件的状态都会被记录到 app.state.startup_components 字典中，
    供 /api/system/healthz 或 readiness probe 查询使用。

    Args:
        app: FastAPI 应用实例 (状态写入 app.state)
        name: 组件名称 (用于日志和状态字典的 key)
        required: True=失败抛异常终止启动; False=失败仅记录错误
        operation: 要执行的初始化 callable。既可以是普通同步函数，
                   也可以是 async def 定义的协程函数 (自动检测并 await)
    """
    try:
        result = operation()  # 先执行 callable
        # 自动检测返回值是否需要 await:
        # inspect.isawaitable 可以区分 "同步函数返回普通值" vs "async def 返回协程对象"
        if inspect.isawaitable(result):
            await result
    except Exception as exc:
        # 捕获所有异常 (包括 ValueError, RuntimeError, ConnectionError 等)
        code = type(exc).__name__  # 异常类型名作为错误码 (简洁可读)
        # 将失败状态写入 app.state，供 readiness probe 读取
        app.state.startup_components[name] = {
            "status": "error",    # 状态标记为错误
            "required": required,  # 记录是否是必须组件
            "code": code,          # 错误码
        }
        logger.error(f"Startup component failed: component={name}, required={required}, type={code}")
        if required:
            # 必须组件失败 → 直接抛 RequiredStartupComponentError → 终止整个启动
            raise RequiredStartupComponentError(name, code) from None
            # from None: 隐藏原始异常的 traceback，让堆栈更干净
    else:
        # 没有进入 except 分支 = 成功 → 状态标记为 ok
        app.state.startup_components[name] = {"status": "ok", "required": required}


async def _startup(app: FastAPI) -> None:
    """核心启动序列 — 按严格顺序初始化所有后端依赖。

    uvicorn 启动时会调用此函数。任何 required 组件失败都会让此函数抛异常，
    lifespan 的 finally 块仍然会执行，确保已获得的资源被正确清理。
    """

    # 初始化应用状态 (这两项在整个启动过程中都会被 readiness probe 查询)
    app.state.startup_complete = False     # 启动中 → 未 complete
    app.state.startup_components = {}      # 清空组件状态字典
    lite_mode = lite_mode_enabled()        # 读取 LITE_MODE 环境变量 (决定是否跳过知识库)


    # ===============================================================
    # 步骤 1: 安全密钥校验 (必须组件)
    # ---------------------------------------------------------------
    # 三个密钥 JWT_SECRET_KEY / API_KEY_DERIVATION_SECRET /
    # SANDBOX_PROVISIONER_TOKEN 必须在 .env 或环境变量中配置好，
    # 每个至少 32 字符，且不能互相复用。
    # AuthUtils.require_security_secrets() 会逐一校验，任何一个缺失/太短/复用 → ValueError
    # ===============================================================
    await _initialize_startup_component(
        app,
        name="security_secrets",
        required=True,
        operation=AuthUtils.require_security_secrets,
    )


    # ===============================================================
    # 步骤 2: PostgreSQL 管理器初始化
    # ---------------------------------------------------------------
    # pg_manager 是一个单例 (SingletonMeta)，模块 import 时已创建空实例。
    # .initialize() 做的事情:
    #   a. 读取 POSTGRES_URL 环境变量
    #   b. 创建 SQLAlchemy 异步引擎 (async_engine) — 业务代码用
    #   c. 创建 psycopg_pool 连接池 (langgraph_pool) — LangGraph checkpoint 用
    #   d. 创建异步会话工厂 (AsyncSession)
    #
    # 之后 .require_current_schema() 校验 DB 中的 Schema 版本号 (business / knowledge 域)
    # 是否与代码预期一致 — 如果不一致说明 storage-migrator 没跑完或版本不兼容，拒绝启动。
    # ===============================================================
    pg_manager.initialize()
    await pg_manager.require_current_schema(include_knowledge=not lite_mode)
    # include_knowledge=not lite_mode: LITE 模式下不校验 knowledge 域的 Schema，
    # 因为 Lite 部署根本不会创建知识相关的表


    # ===============================================================
    # 步骤 3: 确保系统配置项存在
    # ---------------------------------------------------------------
    # aap.config.options 管理系统级的 key-value 配置 (如默认模型、功能开关等)。
    # ensure_options_in_db() 会在独立事务中 INSERT 缺失的默认配置项。
    # invalidate_option_cache() 清理进程内的配置缓存，让后续读取到最新值。
    # ===============================================================
    from aap.config.options import (
        ensure_options_in_db,     # 确保 DB 中存在所有系统配置项 (INSERT IF NOT EXISTS)
        invalidate_option_cache,  # 清理进程内配置缓存
        system_options,           # 系统配置的 Redis 缓存 key (用于 invalidate)
    )

    async with pg_manager.get_async_session_context() as session:
        await ensure_options_in_db(session)  # 在事务内执行 INSERT
        await session.commit()                # 提交变更
    # 配置已更新到 DB 后，清理内存缓存让后续读取从 DB 重新加载
    await invalidate_option_cache(system_options.key)


    # ===============================================================
    # 步骤 4: 注册内置 MCP Server (非必须组件)
    # ---------------------------------------------------------------
    # MCP = Model Context Protocol, 让 Agent 可以调用外部工具服务。
    # ensure_builtin_mcp_servers_in_db() 会把 aap.agents.mcp.service
    # 中预定义的内置 MCP Server 注册到数据库。
    # 设为 required=False: 即使 MCP 注册失败也不阻塞启动 (MCP 是可选项)
    # ===============================================================
    await _initialize_startup_component(
        app,
        name="builtin_mcp_servers",
        required=False,
        operation=ensure_builtin_mcp_servers_in_db,
    )


    # ===============================================================
    # 步骤 5: 安装内置 Skills (必须组件)
    # ---------------------------------------------------------------
    # Skills 是 Agent 可以复用的能力包 (如 OCR、知识库查询等)。
    # init_builtin_skills() 会扫描内置 Skills 目录并写入 DB。
    # 独立事务: Skill 安装失败不会影响其他初始化步骤的数据一致性。
    # ===============================================================
    async def initialize_builtin_skills() -> None:
        """在独立事务中安装内置 Skills。"""

        from aap.agents.skills.service import init_builtin_skills

        async with pg_manager.get_async_session_context() as session:
            await init_builtin_skills(session)

    await _initialize_startup_component(
        app,
        name="builtin_skills",
        required=True,
        operation=initialize_builtin_skills,
    )


    # ===============================================================
    # 步骤 6: 确保默认 Agent 存在 (必须组件)
    # ---------------------------------------------------------------
    # 新部署的数据库可能是空的，需要预先创建几个默认 Agent：
    #   - default agent (主智能体)
    #   - general_purpose_subagent (通用子 Agent)
    #   - web_search_subagent (网页搜索子 Agent)
    #   - deep_research_agents (深度研究 Agent 组)
    # AgentRepository.ensure_* 方法都是 "INSERT IF NOT EXISTS" 的幂等操作。
    # ===============================================================
    async def initialize_default_agents() -> None:
        """确保平台至少具有可用的默认 Agent 定义。"""

        from aap.repositories.agent_repository import AgentRepository

        async with pg_manager.get_async_session_context() as session:
            repository = AgentRepository(session)
            await repository.ensure_default_agent()                  # 主 Agent
            await repository.ensure_general_purpose_subagent()        # 通用子 Agent
            await repository.ensure_web_search_subagent()            # 网页搜索子 Agent
            await repository.ensure_deep_research_agents()           # 深度研究 Agent 组

    await _initialize_startup_component(
        app,
        name="default_agents",
        required=True,
        operation=initialize_default_agents,
    )


    # ===============================================================
    # 步骤 7: 注册内置模型供应商 (必须组件)
    # ---------------------------------------------------------------
    # 模型供应商是 "谁提供 LLM 服务" 的配置 (如 SiliconFlow、OpenAI、本地 vLLM 等)。
    # ensure_builtin_model_providers_in_db() 把预定义的供应商配置写入 DB，
    # 每个供应商可能包含多个模型 (如 gpt-4o, deepseek-v3 等)。
    # ===============================================================
    async def initialize_model_providers() -> None:
        """确保内置模型供应商定义可以从数据库读取。"""

        async with pg_manager.get_async_session_context() as session:
            await ensure_builtin_model_providers_in_db(session)

    await _initialize_startup_component(
        app,
        name="model_providers",
        required=True,
        operation=initialize_model_providers,
    )


    # ===============================================================
    # 步骤 8: 重建进程内模型缓存 (必须组件)
    # ---------------------------------------------------------------
    # 模型选择 (select_model) 是高频操作，每次从 DB 查太慢。
    # model_cache 是进程内的 TTL 缓存，启动时从 DB 全量加载一次。
    # rebuild() 会读取所有已启用的模型供应商，构建快速查找索引。
    # ===============================================================
    async def initialize_model_cache() -> None:
        """用 PostgreSQL 当前供应商事实重建进程内模型缓存。"""

        from aap.models.providers.cache import model_cache
        from aap.models.providers.service import get_all_model_providers

        async with pg_manager.get_async_session_context() as session:
            providers = await get_all_model_providers(session)  # 从 DB 取所有供应商
            model_cache.rebuild(providers)                       # 重建进程内缓存

    await _initialize_startup_component(
        app,
        name="model_cache",
        required=True,
        operation=initialize_model_cache,
    )


    # ===============================================================
    # 步骤 9: 初始化知识库管理器 (必须组件，LITE 模式跳过)
    # ---------------------------------------------------------------
    # KnowledgeBaseManager 管理多种知识库后端 (Milvus / Dify / Notion)。
    # initialize() 会查询 DB 中已有哪些知识库在使用，只为这些类型创建执行器实例。
    # LITE 模式 (LITE_MODE=true) 跳过此步骤，因为 Lite 部署不具备知识检索能力。
    # ===============================================================
    if lite_mode:
        logger.info("LITE_MODE enabled, skipping knowledge base initialization")
        # 仍然在状态字典中记录，但标记为 skipped (而非 error)
        app.state.startup_components["knowledge_base"] = {
            "status": "skipped",
            "required": False,
            "code": "lite_mode",
        }
    else:
        from aap.knowledge.runtime import knowledge_base  # 全局 KnowledgeBaseManager 单例

        await _initialize_startup_component(
            app,
            name="knowledge_base",
            required=True,
            operation=knowledge_base.initialize,
        )


    # ===============================================================
    # 步骤 10: 预热 Redis (Run 队列)
    # ---------------------------------------------------------------
    # Redis 在 AAP 里有两个用途:
    #   a. Run 队列 (agent 执行调度): Pub/Sub 通道 + Stream 事件流
    #   b. 配置缓存 (模型选择、知识库配置等)
    # 这里的 Redis ping 是 best-effort (不阻塞启动)：
    #   - Redis 挂了 → 记 warning 继续启动 (后续 Run 操作才会真正用到 Redis)
    #   - Redis 正常 → 提前建立好连接池，首次 Run 不会有冷启动延迟
    # ===============================================================
    try:
        redis = await get_redis_client()  # 获取全局异步 Redis 客户端 (底层单例连接池)
        await redis.ping()                 # 发送 PING，收到 PONG 表示连接正常
    except Exception as e:
        logger.warning(f"Run queue redis unavailable on startup: {e}")


    # ===============================================================
    # 步骤 11: 初始化 Sandbox 提供器 (必须组件)
    # ---------------------------------------------------------------
    # Sandbox 是 Agent 执行代码/命令的隔离容器 (基于 Docker + sandbox-provisioner)。
    # init_sandbox_provider() 创建 ProvisionerSandboxProvider 单例:
    #   - 读取 SANDBOX_PROVISIONER_URL 和 SANDBOX_PROVISIONER_TOKEN
    #   - 后续 Agent 需要执行命令时，通过 provider.acquire() 获取/创建沙箱容器
    # ===============================================================
    await _initialize_startup_component(
        app,
        name="sandbox_provider",
        required=True,
        operation=init_sandbox_provider,
    )


    # ===============================================================
    # 步骤 12: 启动后台任务队列 (必须组件)
    # ---------------------------------------------------------------
    # tasker 是一个进程内的 asyncio 任务队列 (不是 Celery/Arq 那种分布式队列):
    #   - 默认 2 个 worker coroutine 并发消费任务
    #   - 任务持久化到 DB (重启后能恢复终态任务列表)
    #   - 用于运行知识库索引、OCR、文件解析等耗时后台任务
    # .start() 完成:
    #   a. 从 DB 加载上次未完成的任务 (重启后标记为 failed)
    #   b. 启动 worker coroutine 循环消费队列
    # ===============================================================
    await tasker.start()


    # ===============================================================
    # 完成标记 + Banner
    # ---------------------------------------------------------------
    # 所有 required 组件都初始化完毕后，设置 startup_complete=True。
    # 之后 /api/system/healthz 会返回 HTTP 200，负载均衡器才会开始转发流量进来。
    # logger.info 输出 ASCII Art 横幅 + 版本号，方便运维确认启动成功。
    # ===============================================================
    app.state.startup_complete = True
    logger.info(f"""

░██     ░██                       ░██
 ░██   ░██
  ░██ ░██   ░██    ░██ ░██    ░██ ░██
   ░████    ░██    ░██  ░██  ░██  ░██
    ░██     ░██    ░██   ░█████   ░██
    ░██     ░██   ░███  ░██  ░██  ░██
    ░██      ░█████░██ ░██    ░██ ░██  v{get_version()}

    """)
    logger.info("AAP backend startup complete")


async def _shutdown_component(name: str, operation: Callable[[], object]) -> None:
    """尽力关闭单个已启动的组件 (失败不阻塞其他组件的清理)。

    生命周期原则: 先启动的组件后关闭，且每个组件都要包 try-except，
    防止某个组件的清理异常导致后续组件没机会清理。
    """
    try:
        result = operation()  # 执行清理 callable
        if inspect.isawaitable(result):
            await result       # 自动 await 异步清理函数
    except Exception as exc:
        # 清理阶段的异常只记录日志，不向上传播
        # 因为 shutdown 的目标是"尽可能清理所有资源"，而不是"让清理中途失败"
        logger.error(f"Shutdown component failed: component={name}, type={type(exc).__name__}")


def _close_neo4j_connection() -> object:
    """关闭 Neo4j 图数据库连接。

    仅在 FULL 模式 (非 LITE) 下被调用，因为 LITE 模式根本不会 import Neo4j，
    所以这里用延迟 import 避免破坏 LITE 模式的轻量边界。
    """
    from aap.storage.neo4j import close_shared_neo4j_connection  # 延迟 import

    return close_shared_neo4j_connection()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """FastAPI 生命周期管理器 (入口函数)。

    asynccontextmanager 装饰器让此函数成为异步上下文管理器:
      - yield 之前的代码 = ASGI 启动阶段 (调用 _startup)
      - yield 之后的代码 = ASGI 关闭阶段 (调用 shutdown 清理)
      - finally 块确保即使 _startup 中途抛异常，shutdown 也能执行

    调用顺序 (关闭阶段):
      1. tasker.shutdown()       停止后台任务 worker
      2. sandbox_provider        释放所有沙箱容器
      3. close_queue_clients()   关闭 Redis 连接池
      4. neo4j (FULL only)       关闭 Neo4j 驱动
      5. pg_manager.close()      关闭 PostgreSQL 异步引擎
    """

    # 初始状态 (即使在 _startup 抛异常的情况下，finally 也会执行清理)
    app.state.startup_complete = False
    app.state.startup_components = {}
    lite_mode = lite_mode_enabled()  # 再次读取 shutdown 阶段是否需要处理 Neo4j

    try:
        # ---------- 启动阶段 ----------
        await _startup(app)  # 完整的启动序列 (步骤 1-12)
        yield                # yield 出去: ASGI 应用正式对外开始服务
    finally:
        # ---------- 关闭阶段 ----------
        # 注意: 即使 _startup 在步骤 1 就失败了，finally 也会执行。
        # 此时某些 "还没启动成功" 的组件 shutdown 会是空操作 (shutdown 内部自己会判断)。
        app.state.startup_complete = False

        # 关闭顺序与启动顺序大致相反 (先启动的后关闭)
        await _shutdown_component("tasker", tasker.shutdown)
        await _shutdown_component("sandbox_provider", shutdown_sandbox_provider)
        await _shutdown_component("queue_clients", close_queue_clients)
        if not lite_mode:
            await _shutdown_component("neo4j", _close_neo4j_connection)  # LITE 不需要关闭
        await _shutdown_component("postgres", pg_manager.close)