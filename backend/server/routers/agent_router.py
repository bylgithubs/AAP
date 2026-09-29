from __future__ import annotations

import uuid
from typing import Any

from fastapi import APIRouter, Depends, Header, HTTPException, Query
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession
from aap.agents.buildin import agent_manager
from aap.agents.context import filter_config_by_role
from aap.repositories.agent_repository import (
    AgentRepository,
    is_builtin_agent,
    user_can_access_agent,
    user_can_manage_agent,
)
from aap.services.agent_request_queue_service import (
    cancel_queued_request as cancel_queued_request_svc,
    continue_thread_queue,
    finalize_dispatch,
    get_request as get_request_svc,
    get_thread_queue_snapshot,
    steer_queued_request,
    stream_request_events,
)
from aap.services.agent_run_service import (
    cancel_agent_run_view,
    create_agent_run_view,
    get_active_run_by_thread,
    get_agent_run_langfuse_link,
    get_agent_run_result,
    get_agent_run_view,
    stream_agent_run_events,
)
from aap.services.input_message_service import build_chat_input_message
from aap.services.run_submission_service import RunOrigin, RunSubmissionCommand, submit_run_command
from aap.storage.postgres.manager import pg_manager
from aap.storage.postgres.models_business import User

from server.utils.auth_middleware import get_admin_user, get_db, get_required_user, get_superadmin_user

agent_router = APIRouter(prefix="/agent", tags=["agent"])


class AgentCreate(BaseModel):
    name: str
    backend_id: str = "ChatbotAgent"
    slug: str | None = None
    description: str | None = None
    icon: str | None = None
    pics: list[str] | None = None
    config_json: dict | None = None
    share_config: dict | None = None
    is_subagent: bool | None = None
    set_default: bool = False


class AgentUpdate(BaseModel):
    name: str | None = None
    description: str | None = None
    icon: str | None = None
    pics: list[str] | None = None
    config_json: dict | None = None
    share_config: dict | None = None
    is_subagent: bool | None = None


class AgentRunCreate(BaseModel):
    query: str | None = Field(None, description="用户输入的问题")
    agent_slug: str = Field(..., description="智能体 slug")
    thread_id: str = Field(..., description="会话线程 ID")
    meta: dict = Field(default_factory=dict, description="可选，请求追踪信息，例如 request_id")
    image_content: str | None = Field(None, description="可选，base64 图片内容")
    model_spec: str | None = Field(None, description="可选，对话级模型覆盖，优先级高于智能体配置")
    tool_approval_mode: str | None = Field(None, description="可选，本次运行的工具审批模式覆盖")
    resume: Any | None = Field(None, description="可选，恢复时传给 LangGraph 的输入载荷，非布尔值")
    created_by_run_id: str | None = Field(None, description="可选，创建本 run 的父 run ID；resume 时为被恢复的 run ID")
    queue_policy: str = Field(
        "enqueue",
        description="排队策略：enqueue（默认排队）、reject（运行中拒绝）或 steer（优先接替）",
    )


def _backend_info(info: dict) -> dict:
    data = dict(info)
    data["backend_id"] = data.pop("id", None)
    data["type"] = "agent_backend"
    return data


def _filter_agent_config_json(backend_id: str, config_json: dict | None, role: str | None) -> dict:
    backend = agent_manager.get_agent(backend_id)
    context_schema = backend.context_schema if backend else None
    return filter_config_by_role(config_json or {}, role, context_schema=context_schema)


async def _serialize_agent(
    repo: AgentRepository,
    item,
    user: User,
    *,
    include_configurable_items: bool = False,
    backend_info_cache: dict[tuple[str, bool, str], dict] | None = None,
) -> dict:
    data = await repo.serialize(
        item,
        user=user,
        include_configurable_items=include_configurable_items,
        backend_info_cache=backend_info_cache,
    )
    data["config_json"] = _filter_agent_config_json(item.backend_id, data.get("config_json"), user.role)
    return data


@agent_router.get("/backends")
async def list_agent_backends(current_user: User = Depends(get_required_user)):
    infos = await agent_manager.get_agents_info(include_configurable_items=False)
    return {"backends": [_backend_info(info) for info in infos]}


@agent_router.get("/backends/{backend_id}")
async def get_agent_backend(
    backend_id: str,
    current_user: User = Depends(get_required_user),
    db: AsyncSession = Depends(get_db),
):
    backend = agent_manager.get_agent(backend_id)
    if not backend:
        raise HTTPException(status_code=404, detail=f"智能体后端 {backend_id} 不存在")
    return _backend_info(await backend.get_info(user_role=current_user.role, db=db, user=current_user))


@agent_router.get("")
async def list_agents(
    include_subagents: bool = Query(False),
    current_user: User = Depends(get_required_user),
    db: AsyncSession = Depends(get_db),
):
    repo = AgentRepository(db)
    await repo.ensure_default_agent()
    items = await repo.list_visible(user=current_user, include_subagent_definitions=include_subagents)
    backend_info_cache: dict[tuple[str, bool, str], dict] = {}
    agents = [await _serialize_agent(repo, item, current_user, backend_info_cache=backend_info_cache) for item in items]
    return {"agents": agents}


@agent_router.get("/default")
async def get_default_agent(current_user: User = Depends(get_required_user), db: AsyncSession = Depends(get_db)):
    repo = AgentRepository(db)
    item = await repo.ensure_default_agent()
    if not item or not user_can_access_agent(current_user, item):
        raise HTTPException(status_code=404, detail="默认智能体不可访问")
    return {"agent": await _serialize_agent(repo, item, current_user, include_configurable_items=True)}


@agent_router.post("")
async def create_agent(
    payload: AgentCreate, current_user: User = Depends(get_required_user), db: AsyncSession = Depends(get_db)
):
    if not agent_manager.get_agent(payload.backend_id):
        raise HTTPException(status_code=404, detail=f"智能体后端 {payload.backend_id} 不存在")
    if payload.set_default:
        raise HTTPException(status_code=422, detail="默认智能体已固定为内置智能助手")

    repo = AgentRepository(db)
    try:
        item = await repo.create(
            name=payload.name,
            slug=payload.slug,
            backend_id=payload.backend_id,
            description=payload.description,
            icon=payload.icon,
            pics=payload.pics,
            config_json=_filter_agent_config_json(payload.backend_id, payload.config_json, current_user.role),
            share_config=payload.share_config,
            is_default=payload.set_default,
            is_subagent=payload.is_subagent,
            created_by=str(current_user.uid),
            creator=current_user,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return {"agent": await _serialize_agent(repo, item, current_user, include_configurable_items=True)}


@agent_router.get("/{agent_id}")
async def get_agent(agent_id: str, current_user: User = Depends(get_required_user), db: AsyncSession = Depends(get_db)):
    repo = AgentRepository(db)
    agent_slug = agent_id  # 兼容既有路径参数名；这里实际是 Agent.slug。
    item = await repo.get_visible_by_slug(slug=agent_slug, user=current_user, kind="any")
    if not item:
        raise HTTPException(status_code=404, detail="智能体不存在")
    return {"agent": await _serialize_agent(repo, item, current_user, include_configurable_items=True)}


@agent_router.put("/{agent_id}")
async def update_agent(
    agent_id: str,
    payload: AgentUpdate,
    current_user: User = Depends(get_required_user),
    db: AsyncSession = Depends(get_db),
):
    repo = AgentRepository(db)
    agent_slug = agent_id  # 兼容既有路径参数名；这里实际是 Agent.slug。
    item = await repo.get_visible_by_slug(slug=agent_slug, user=current_user, kind="any")
    if not item:
        raise HTTPException(status_code=404, detail="智能体不存在")
    if not user_can_manage_agent(current_user, item):
        raise HTTPException(status_code=403, detail="不能编辑非自己创建的智能体")

    try:
        fields_set = payload.model_fields_set
        if "description" in fields_set and payload.description is None:
            item.description = None
        if "icon" in fields_set and payload.icon is None:
            item.icon = None

        updated = await repo.update(
            item,
            name=payload.name,
            description=payload.description,
            icon=payload.icon,
            pics=payload.pics,
            config_json=_filter_agent_config_json(item.backend_id, payload.config_json, current_user.role)
            if payload.config_json is not None
            else None,
            share_config=payload.share_config,
            is_subagent=payload.is_subagent,
            updated_by=str(current_user.uid),
            updater=current_user,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return {"agent": await _serialize_agent(repo, updated, current_user, include_configurable_items=True)}


@agent_router.delete("/{agent_id}")
async def delete_agent(
    agent_id: str, current_user: User = Depends(get_required_user), db: AsyncSession = Depends(get_db)
):
    repo = AgentRepository(db)
    agent_slug = agent_id  # 兼容既有路径参数名；这里实际是 Agent.slug。
    item = await repo.get_visible_by_slug(slug=agent_slug, user=current_user, kind="any")
    if not item:
        raise HTTPException(status_code=404, detail="智能体不存在")
    if not user_can_manage_agent(current_user, item):
        raise HTTPException(status_code=403, detail="不能删除非自己创建的智能体")
    if is_builtin_agent(item):
        raise HTTPException(status_code=409, detail="内置智能体不能删除")
    await repo.delete(agent=item)
    return {"success": True}


@agent_router.post("/{agent_id}/set_default")
async def set_agent_default(
    agent_id: str,
    current_user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    repo = AgentRepository(db)
    agent_slug = agent_id  # 兼容既有路径参数名；这里实际是 Agent.slug。
    item = await repo.get_by_slug(agent_slug)
    if not item:
        raise HTTPException(status_code=404, detail="智能体不存在")
    try:
        updated = await repo.set_default(agent=item, updated_by=str(current_user.uid))
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return {"agent": await _serialize_agent(repo, updated, current_user, include_configurable_items=True)}


# =============================================================================
# 链路 Step 1: HTTP 入口 —— POST /api/agent/runs
# -----------------------------------------------------------------------------
# 这是整个消息投递流程的**最外层入口端点**，前端发送消息时命中这里。
# 被中间件栈 (LoginRateLimitMiddleware → AccessLogMiddleware → CORSMiddleware) 包裹后，
# 请求到达此 handler。之后的链路是：
#   create_agent_run → submit_run_command → intake_request → finalize_intake → finalize_dispatch → enqueue_agent_run → ARQ Worker → process_agent_run
#
# 有两条分叉路径：
#   resume 路径: payload.resume 不为 None → 跳过队列，直接调用 create_agent_run_view 从 LangGraph checkpoint 恢复
#   chat 路径:  普通对话消息 → 进入统一的 submit_run_command 入队/派发流程
# =============================================================================
@agent_router.post("/runs")
async def create_agent_run(
    payload: AgentRunCreate,                                          # Pydantic 请求体，包含 agent_slug, query, thread_id 等
    current_user: User = Depends(get_required_user),                  # FastAPI Depends: 鉴权中间件注入当前登录用户
    db: AsyncSession = Depends(get_db),                                # FastAPI Depends: 注入 SQLAlchemy 异步会话
):
    # --- 分叉 A: resume 路径 ---
    # 场景: Agent 在 LangGraph 执行中被 interrupted (等人类审批/回答问题)，
    #       用户点"继续"时 payload.resume 携带上一个 Run 的 checkpoint 信息。
    # 特点: 跳过所有队列逻辑，直接创建一个新的 AgentRun (run_type="resume")
    #       从旧 Run 的 checkpoint 恢复执行。queue_policy 在此路径下必须是 "enqueue" (默认值)。
    if payload.resume is not None:                                     # 判断是否是恢复请求
        if payload.queue_policy != "enqueue":                          # resume 不支持 reject/steer 策略
            raise HTTPException(status_code=422, detail="queue_policy 仅支持普通 Chat 请求")
        input_message = None                                           # resume 可以没有输入消息 (只是继续)
        if payload.query:                                              # 有 query → 构造输入消息
            input_message = build_chat_input_message(payload.query, payload.image_content)
        # 直接调用 create_agent_run_view 创建 resume 类型的 Run，不走队列
        return await create_agent_run_view(
            input_message=input_message,
            agent_slug=payload.agent_slug,
            thread_id=payload.thread_id,
            meta=dict(payload.meta or {}),
            model_spec=payload.model_spec,
            tool_approval_mode=payload.tool_approval_mode,
            current_uid=str(current_user.uid),
            db=db,
            resume=payload.resume,                                     # ← resume 专用参数，包含 LangGraph checkpoint 信息
            created_by_run_id=payload.created_by_run_id,                # 指向被恢复的原始 Run ID
        )

    # ===========================================================================
    # 分叉 B: 普通 Chat 路径 —— 这条是主链路
    # ===========================================================================

    # --- Step 1: 准备 request_id (幂等键) ---
    # request_id 是客户端生成的唯一 ID，用于重试时的幂等保证：
    #   同一个 request_id 到达两次 → 第二次直接返回第一次的结果，不重复创建
    #   前端用 uuid() 或类似机制生成；没有的话后端自动生成一个
    meta = dict(payload.meta or {})                                    # 复制入口的 meta dict
    request_id = meta.get("request_id") or str(uuid.uuid4())           # 优先用前端传入，否则自动生成 UUID4
    meta["request_id"] = request_id                                    # 写回 meta，后续会持久化到 DB

    # --- Step 2: 构造输入消息 ---
    # input_message 是标准化的消息结构，支持纯文本 + base64 图片
    # 内部会解析 image_content 并转为 LangChain HumanMessage 的 content 格式
    input_message = build_chat_input_message(payload.query or "", payload.image_content)

    # --- Step 3: 调用统一入口 submit_run_command ---
    # 把所有参数打包成 RunSubmissionCommand (不可变 dataclass)，交给服务层处理。
    # 服务层会做：Agent 查找 → request_id 幂等检查 → Conversation 获取/创建
    #           → 入队决策 (intake_request) → 提交事务 + ARQ 投递 (finalize_intake)
    return await submit_run_command(
        command=RunSubmissionCommand(
            agent_slug=payload.agent_slug,                              # 目标 Agent (URL 友好 slug)
            thread_id=payload.thread_id,                                # 目标对话线程 ID
            request_id=request_id,                                       # 幂等请求 ID
            input_message=input_message,                                 # 标准化后的用户输入 (文本 + 可选图片)
            origin=RunOrigin(source="chat", channel="web"),              # 标记来源: Web Chat 入口 (用于审计/追踪)
            request_metadata={**meta, "tool_approval_mode": payload.tool_approval_mode},  # 额外元数据
            model_spec=payload.model_spec,                               # 可选模型覆盖 (如 "openai/gpt-4o")
            tool_approval_mode=payload.tool_approval_mode,               # 可选工具审批模式覆盖 (如 "manual")
            queue_policy=payload.queue_policy,                            # 排队策略: enqueue(默认) / reject / steer
        ),
        current_user=current_user,                                       # 当前登录用户 (用于权限校验)
        db=db,                                                           # 同一个 SQLAlchemy 会话
    )


@agent_router.get("/requests/{request_id}")
async def get_request(
    request_id: str,
    current_user: User = Depends(get_required_user),
    db: AsyncSession = Depends(get_db),
):
    result = await get_request_svc(db=db, request_id=request_id, uid=str(current_user.uid))
    if not result:
        raise HTTPException(status_code=404, detail="请求不存在")
    return {"request": result}


@agent_router.get("/thread/{thread_id}/requests")
async def list_thread_requests(
    thread_id: str,
    current_user: User = Depends(get_required_user),
    agent_slug: str = Query(..., description="智能体 slug"),
    db: AsyncSession = Depends(get_db),
):
    return await get_thread_queue_snapshot(
        db=db,
        uid=str(current_user.uid),
        agent_slug=agent_slug,
        thread_id=thread_id,
    )


@agent_router.post("/thread/{thread_id}/requests/continue")
async def continue_thread_requests(
    thread_id: str,
    current_user: User = Depends(get_required_user),
    agent_slug: str = Query(..., description="智能体 slug"),
    db: AsyncSession = Depends(get_db),
):
    dispatch = await continue_thread_queue(
        db=db,
        uid=str(current_user.uid),
        agent_slug=agent_slug,
        thread_id=thread_id,
    )
    await finalize_dispatch(db=db, dispatch=dispatch)
    return {"status": "dispatched", "request_id": dispatch.request_id, "run_id": dispatch.run_id}


@agent_router.post("/requests/{request_id}/cancel")
async def cancel_request(
    request_id: str,
    current_user: User = Depends(get_required_user),
    db: AsyncSession = Depends(get_db),
):
    status = await cancel_queued_request_svc(request_id=request_id, current_uid=str(current_user.uid), db=db)
    await db.commit()
    return {"request_id": request_id, "status": status}


@agent_router.post("/requests/{request_id}/steer")
async def steer_request(
    request_id: str,
    current_user: User = Depends(get_required_user),
    db: AsyncSession = Depends(get_db),
):
    result = await steer_queued_request(request_id=request_id, current_uid=str(current_user.uid), db=db)
    await db.commit()
    return {
        "request_id": result.request_id,
        "thread_id": result.thread_id,
        "status": result.status,
        "queue_policy": result.queue_policy,
        "queue_position": result.queue_position,
        "request_events_url": f"/api/agent/requests/{result.request_id}/events",
    }


@agent_router.get("/requests/{request_id}/events")
async def stream_request_events_route(
    request_id: str,
    current_user: User = Depends(get_required_user),
):
    return StreamingResponse(
        stream_request_events(
            request_id=request_id,
            uid=str(current_user.uid),
            db_session_factory=pg_manager.get_async_session_context,
        ),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
    )


@agent_router.get("/runs/{run_id}")
async def get_agent_run(
    run_id: str, current_user: User = Depends(get_required_user), db: AsyncSession = Depends(get_db)
):
    return await get_agent_run_view(run_id=run_id, current_uid=str(current_user.uid), db=db)


@agent_router.get("/runs/{run_id}/result")
async def get_agent_run_result_route(
    run_id: str, current_user: User = Depends(get_required_user), db: AsyncSession = Depends(get_db)
):
    return await get_agent_run_result(run_id=run_id, current_uid=str(current_user.uid), db=db)


@agent_router.get("/runs/{run_id}/langfuse")
async def get_agent_run_langfuse_link_route(
    run_id: str, current_user: User = Depends(get_superadmin_user), db: AsyncSession = Depends(get_db)
):
    return await get_agent_run_langfuse_link(run_id=run_id, current_uid=str(current_user.uid), db=db)


@agent_router.post("/runs/{run_id}/cancel")
async def cancel_agent_run(
    run_id: str, current_user: User = Depends(get_required_user), db: AsyncSession = Depends(get_db)
):
    return await cancel_agent_run_view(run_id=run_id, current_uid=str(current_user.uid), db=db)


@agent_router.get("/runs/{run_id}/events")
async def stream_run_events(
    run_id: str,
    after_seq: str = "0-0",
    verbose: bool = Query(default=True, description="是否返回完整事件载荷；false 时仅返回 UI/客户端消费所需字段"),
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
    current_user: User = Depends(get_required_user),
):
    cursor = last_event_id or after_seq
    return StreamingResponse(
        stream_agent_run_events(run_id=run_id, after_seq=cursor, current_uid=str(current_user.uid), verbose=verbose),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
    )


@agent_router.get("/thread/{thread_id}/active_run")
async def get_thread_active_run(
    thread_id: str,
    current_user: User = Depends(get_required_user),
    db: AsyncSession = Depends(get_db),
):
    return await get_active_run_by_thread(thread_id=thread_id, current_uid=str(current_user.uid), db=db)