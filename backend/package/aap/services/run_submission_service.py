# =============================================================================
# 链路 Step 2: submit_run_command —— 统一的消息型 Run 提交入口
# -----------------------------------------------------------------------------
# 上游调用方 (任意一个):
#   - agent_router.create_agent_run()         → Web Chat 入口
#   - agent_invocation_call_router.create_agent_call_run()  → Agent Call API 入口
#   - agent_invocation_channel_router.receive_channel_message()  → Channel/CLI 入口
#   - agent_invocation_eval_router.create_agent_eval_run()  → 评估入口
#
# 下游调用链:
#   intake_request()          ← 入队决策 (创建 Request + Message + 可能的 Run)
#     └── _dispatch_ready_head()
#          └── _dispatch_locked_head()   ← 真正派发: 创建 AgentRun ORM 记录
#   finalize_intake()         ← 提交事务 + ARQ 投递
#     └── finalize_dispatch() ← commit → ensure_bound_user_workdir → enqueue_agent_run
#          └── enqueue_agent_run()  ← ARQ enqueue_job("process_agent_run", run_id)
#
# 该函数的职责: 做作用域校验 + request_id 幂等 + Conversation 获取/创建,
# 然后把完整的 RunSubmissionCommand 交给队列层 (intake_request) 做入队/派发决策.
# =============================================================================

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from fastapi import HTTPException
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from aap.agents.buildin import agent_manager
from aap.repositories.agent_repository import AgentRepository
from aap.repositories.agent_run_repository import AgentRunRepository
from aap.repositories.agent_run_request_repository import AgentRunRequestRepository
from aap.repositories.conversation_repository import ConversationRepository
from aap.services.agent_request_queue_service import finalize_intake, intake_request
from aap.services.input_message_service import AgentRunInputMessage
from aap.services.project_service import create_implicit_project
from aap.services.workdir_service import resolve_conversation_workdir_binding
from aap.storage.postgres.models_business import User


@dataclass(frozen=True)
class RunOrigin:
    """描述一次 Run 请求的入口来源与传输通道。

    作用：跨入口统一的来源标记，写入 Request.origin_metadata 用于审计/追踪。

    参数：
        source:       入口来源标签，如 "chat"（Web Chat）、"agent_call"（API）、"channel"（CLI）。
        channel:      传输通道标签，如 "web"、"api"、"cli"、"eval"。
        external_id:  外部系统的请求 ID（可选），用于关联外部调用链。
        metadata:     额外的来源元数据（可选），过滤掉 source/channel/external_id 后透传。
    """

    source: str
    channel: str
    external_id: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class RunSubmissionCommand:
    """统一的消息型 Run 提交命令。

    作用：把来自不同入口（Web Chat / Agent Call / Channel / Eval）的请求，
    统一抽象为一个不可变命令对象，再交给 submit_run_command 执行。

    参数：
        agent_slug:          目标智能体的 slug（URL 友好标识）。
        thread_id:           目标对话线程 ID。
        request_id:          客户端生成的幂等请求 ID，相同 request_id 重试不会重复创建。
        input_message:       解析后的输入消息（含文本 + 图片 + metadata）。
        origin:              RunOrigin 对象，标记入口来源。
        request_metadata:    请求级元数据（可选），会合并入 Message.extra_metadata。
        model_spec:          对话级模型覆盖（可选），优先级高于 Agent 配置。
        tool_approval_mode:  本次 Run 的工具审批模式覆盖（可选）。
        queue_policy:        排队策略："enqueue"（默认）、"reject"（运行中拒绝）、"steer"（优先接替）。
        create_conversation: 仅外部入口使用：Conversation 不存在时是否自动创建。
        conversation_title:  自动创建 Conversation 时的初始标题（可选）。
        agent_kind:          Agent 类型筛选："main"（主 Agent）或 "subagent"（子 Agent）。
    """

    agent_slug: str
    thread_id: str
    request_id: str
    input_message: AgentRunInputMessage
    origin: RunOrigin
    request_metadata: dict[str, Any] = field(default_factory=dict)
    model_spec: str | None = None
    tool_approval_mode: str | None = None
    queue_policy: str = "enqueue"
    create_conversation: bool = False
    conversation_title: str | None = None
    agent_kind: str = "main"


async def submit_run_command(
    *,
    command: RunSubmissionCommand,
    current_user: User,
    db: AsyncSession,
) -> dict[str, Any]:
    """校验作用域、写入 Request 并在提交后投递消息型 AgentRun。

    作用：整个 Chat Run 主流程的**统一入口函数**。任何入口想创建一个普通对话 Run，
    都必须通过本函数。它不关心协议细节，只做：
    1. 校验 RunOrigin / Agent / Conversation / request_id 幂等性
    2. 把命令交给 intake_request 创建 Request + Message + （可能的）Run
    3. 调用 finalize_intake 提交事务并投递 ARQ Worker

    参数：
        command:      RunSubmissionCommand，封装了来自入口的完整请求意图。
        current_user: 当前登录用户（数据库 User 对象），用于权限校验。
        db:           SQLAlchemy 异步会话（由 FastAPI Depends(get_db) 注入）。

    返回：
        dict: 包含 request_id、status、run_id、stream_url 等客户端需要的信息。
        status 可以是 "dispatched"（立即执行）、"queued"（排队中）、"rejected"（被拒绝）。

    --- 代码位置 ---
    调用方：backend/server/routers/agent_router.py:306
    下游：intake_request → finalize_intake
    """

    # --- Step 1: 校验 RunOrigin ---
    origin = command.origin                                           # 取出入口来源对象
    if not origin.source.strip() or not origin.channel.strip():       # source/channel 不能为空
        raise HTTPException(status_code=422, detail="Run origin source/channel 不能为空")
    if len(origin.source) > 32:                                       # source 长度限制
        raise HTTPException(status_code=422, detail="Run origin source 不能超过 32 个字符")
    if len(origin.channel) > 32:                                      # channel 长度限制
        raise HTTPException(status_code=422, detail="Run origin channel 不能超过 32 个字符")
    external_id = str(origin.external_id).strip() if origin.external_id is not None else None  # 清洗 external_id
    if external_id == "":                                             # 空字符串归一化为 None
        external_id = None
    origin_metadata = {                                               # 过滤掉保留键后透传的来源 metadata
        key: value for key, value in origin.metadata.items() if key not in {"source", "channel", "external_id"}
    }

    # --- Step 2: 查找目标 Agent ---
    agent_repo = AgentRepository(db)                                  # 初始化 Agent 仓储
    agent_item = await agent_repo.get_visible_by_slug(                # 按 slug + 用户可见性查找 Agent
        slug=command.agent_slug,                                     #   目标 slug
        user=current_user,                                           #   当前用户（权限过滤）
        kind=command.agent_kind,                                     #   Agent 类型（main/subagent）
    )
    if not agent_item:                                                # 找不到 → 404
        raise HTTPException(status_code=404, detail="智能体不存在")

    # --- Step 3: request_id 幂等性检查 ---
    # 先查 AgentRunRequest 表，再查 AgentRun 表，判断是否已有相同 request_id 的记录
    existing_request = await AgentRunRequestRepository(db).get_by_request_id(command.request_id)  # 查询 Request 表
    existing_run = await AgentRunRepository(db).get_run_by_request_id(command.request_id)         # 查询 Run 表

    # 场景 A：已有 Run 但没有 Request（可能是子 Agent 或旧版本遗留）
    # → 做严格的作用域校验，确保同一个 request_id 没有被用来请求不同 Agent/线程
    if existing_run and not existing_request:
        if existing_run.uid != str(current_user.uid):                 # 用户归属必须一致
            raise HTTPException(status_code=409, detail="request_id 冲突")
        if existing_run.agent_slug != agent_item.slug or existing_run.run_type != "chat":  # Agent slug 和 run_type 必须匹配
            raise HTTPException(status_code=409, detail="request_id 冲突")
        if command.thread_id and existing_run.conversation_thread_id != command.thread_id:  # 线程 ID 必须匹配
            raise HTTPException(status_code=409, detail="request_id 冲突")
        # 作用域一致 → 直接返回已有 run 的信息（幂等成功）
        return {
            "request_id": command.request_id,                        # 原始 request_id
            "status": existing_run.status,                           # 已有 run 的状态
            "queue_policy": command.queue_policy,                     # 原始排队策略
            "queue_position": 0,                                      # 已存在 = 队头
            "message_id": existing_run.input_message_id,              # 输入消息 ID
            "run_id": existing_run.id,                                # 已有 run 的 ID
            "stream_url": f"/api/agent/runs/{existing_run.id}/events",  # SSE 事件流地址
            "request_events_url": None,                               # 已派发无需 request 级事件
            "thread_id": existing_run.conversation_thread_id,         # 线程 ID
        }

    # 场景 B：已有 Request 且 thread_id 不一致 → 作用域冲突
    if existing_request and command.thread_id and existing_request.conversation_thread_id != command.thread_id:
        raise HTTPException(
            status_code=409,
            detail={"code": "request_id_conflict", "message": "request_id 已用于其他请求作用域"},
        )

    # --- Step 4: 获取 Agent 后端（backend） ---
    # backend 是 Agent 的执行引擎工厂，agent_manager 按 backend_id 查找
    agent_backend = agent_manager.get_agent(agent_item.backend_id)   # 从全局注册中心找 backend 实例
    if not agent_backend:                                             # 找不到 → 404
        raise HTTPException(status_code=404, detail=f"智能体后端 {agent_item.backend_id} 不存在")

    # --- Step 5: 获取或创建 Conversation ---
    conversation_repo = ConversationRepository(db)                    # 初始化 Conversation 仓储
    conversation = await conversation_repo.get_conversation_by_thread_id(command.thread_id)  # 按 thread_id 查找 Conversation

    # Conversation 不存在的场景处理
    if not conversation:
        if not command.create_conversation:                           # Web Chat 路径：必须预先创建 → 404
            raise HTTPException(status_code=404, detail="对话线程不存在")
        # 外部入口路径：自动创建 Project + Conversation（在嵌套事务中）
        try:
            async with db.begin_nested():                              # 嵌套事务，允许部分成功后回滚
                project = await create_implicit_project(              # 创建隐式 Project（如不存在）
                    uid=str(current_user.uid),
                    db=db,
                )
                conversation = await conversation_repo.add_conversation(  # 创建 Conversation
                    uid=str(current_user.uid),
                    agent_id=agent_item.slug,                          #   绑定 Agent slug
                    title=command.conversation_title,                 #   初始标题
                    thread_id=command.thread_id,                       #   线程 ID（外部传入）
                    metadata={                                        #   元数据写入 origin 信息
                        **origin_metadata,
                        "source": origin.source,
                        "channel": origin.channel,
                    },
                    project_id=project.id,                             #   绑定 Project
                )
        except IntegrityError:                                        # 并发场景：其他请求刚创建了相同 thread_id 的 Conversation
            conversation = await conversation_repo.get_conversation_by_thread_id(command.thread_id)  # 再查一次
            if not conversation:                                      # 还是找不到 → 真的出错了
                raise

    # --- Step 6: 构建最终的 request_metadata ---
    request_metadata = dict(command.request_metadata or {})           # 复制入口传入的 metadata
    request_metadata["channel"] = origin.channel                      # 强制写入 channel（来自 origin）
    for key, value in origin_metadata.items():                        # origin_metadata 中非保留键的部分
        if key in {"source", "channel"}:                              # 跳过保留键
            continue
        request_metadata.setdefault(key, value)                       # setdefault：入口 metadata 优先

    # --- Step 7: 入队决策（核心！调用 agent_request_queue_service） ---
    # intake_request 会：
    #   1. 校验 queue_policy 合法性
    #   2. 检查幂等（相同 request_id 已存在直接返回）
    #   3. 检查 Conversation 锁、活跃 Run、最新 Run 状态
    #   4. 创建 AgentRunRequest + Message（flush 但不 commit）
    #   5. 尝试立即派发队头 → 如果成功创建 AgentRun
    intake = await intake_request(                                    # 入队决策函数
        db=db,                                                        #   SQLAlchemy 会话
        request_id=command.request_id,                                #   客户端幂等 ID
        uid=str(current_user.uid),                                    #   用户 ID
        agent_slug=agent_item.slug,                                   #   Agent slug
        thread_id=command.thread_id,                                 #   线程 ID
        source=origin.source,                                        #   入口来源
        channel=origin.channel,                                       #   传输通道
        external_id=external_id,                                      #   外部 ID
        origin_metadata=origin_metadata,                              #   来源 metadata
        queue_policy=command.queue_policy,                            #   排队策略
        input_message=command.input_message,                          #   解析后的输入消息
        agent_item=agent_item,                                        #   Agent ORM 对象（含 config_json）
        agent_backend=agent_backend,                                  #   Agent backend 实例（含 context_schema）
        model_spec=command.model_spec,                                #   模型覆盖
        tool_approval_mode=command.tool_approval_mode,                #   工具审批模式覆盖
        meta=request_metadata,                                        #   最终的 request metadata
    )

    # --- Step 8: 解析 Workdir 绑定 ---
    # 决定 Conversation 绑定的工作目录路径和 Project 模式
    workdir_path, project = await resolve_conversation_workdir_binding(
        conversation=conversation,                                   #   Conversation ORM 对象
        uid=str(current_user.uid),                                    #   用户 ID
        db=db,                                                         #   数据库会话
    )

    # --- Step 9: 提交事务 + 投递 ARQ ---
    # finalize_intake 内部：
    #   - 如果 intake.status == dispatched → 调 finalize_dispatch → commit + ensure_bound_user_workdir + enqueue_agent_run
    #   - 如果 intake.status == queued/rejected → 直接 commit
    await finalize_intake(
        db=db,                                                         #   数据库会话
        intake=intake,                                                 #   intake_request 返回的决策结果
        uid=str(current_user.uid),                                    #   用户 ID
        workdir_path=workdir_path,                                     #   工作目录相对路径
        materialize_managed=project is not None and project.directory_mode == "managed",  # Project 是否为 managed 模式（需要物化目录）
    )

    # --- Step 10: 返回客户端响应 ---
    return {
        "request_id": intake.request_id,                              # 客户端的幂等 ID
        "status": intake.status,                                       # dispatched / queued / rejected
        "queue_policy": intake.queue_policy,                           # 最终采用的排队策略
        "queue_position": intake.queue_position,                       # queued 时的队内位置（dispatched 时为 None）
        "message_id": intake.message_id,                               # 持久化的用户消息 ID
        "run_id": intake.run_id,                                       # dispatched 时的 Run ID（queued 时为 None）
        "stream_url": f"/api/agent/runs/{intake.run_id}/events" if intake.run_id else None,  # dispatched 时的 SSE 事件流地址
        "request_events_url": (                                        # queued 时的 Request 级 SSE 地址（追踪排队位置）
            f"/api/agent/requests/{intake.request_id}/events" if intake.status == "queued" else None
        ),
        "thread_id": intake.thread_id,                                 # 线程 ID
    }