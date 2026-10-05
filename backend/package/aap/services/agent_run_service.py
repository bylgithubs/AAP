"""AgentRun lifecycle service.

【模块职责】AgentRun 的 **生命周期编排层**（Run 创建 → 入队 → 事件流 → 结果查询 → 取消）。

本模块是 AgentRun 持久化契约的唯一所有者，负责：
  1. Run 创建边界校验（幂等性检查 + 同 agent+thread 串行约束）
  2. 输入消息持久化（AgentRunInputMessage → Message 表）
  3. AgentRun 行创建 + 入队（调用 run_queue_service.get_arq_pool().enqueue_job）
  4. Run 事件流（SSE 拉取端点的事件查询逻辑）
  5. 终态结果查询（get_agent_run_view / get_agent_run_progress）
  6. 取消请求（publish_cancel_signal）

【设计原则】
  本模块 **故意** 不感知调用来源。Normal chat（前端）、外部 API、subagent tool
  都可能创建 AgentRun，但每个调用方应先把自己的请求翻译成这个模块的公共 API 再调。
  Worker 端（run_worker）执行所有 Run 都走同一条路径（ARQ 队列 → chat_service），
  所以这个模块绝对不能依赖 agent-call / evaluation / subagent 的展示细节。

调用入口（创建侧）：
  - run_submission_service.submit_run_command → prepare_agent_run_creation_scope / persist_agent_run_record / enqueue_agent_run
  - subagent_run_service.SubagentRunService.start → 同上（委托本模块）
  - agent_router（API 层）→ create_agent_run → submit_run_command → 本模块

调用入口（查询侧）：
  - agent_router.stream_agent_run_events → list_run_stream_events（Redis Stream 拉取）
  - agent_router.get_agent_run_result → get_agent_run_view（Run 终态结果）
  - agent_router.get_agent_run_progress → get_agent_run_progress（Run 中间进度）
  - agent_router.cancel_agent_run → publish_cancel_signal（发布取消信号）
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any, Literal

from fastapi import HTTPException
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from aap.agents.buildin import agent_manager
from aap.agents.tool_approval import DEFAULT_TOOL_APPROVAL_MODE, normalize_tool_approval_mode
from aap.config.options import system_options
from aap.models.providers.cache import model_cache
from aap.repositories.agent_repository import AgentRepository
from aap.repositories.agent_run_output_repository import AgentRunOutputRepository
from aap.repositories.agent_run_repository import TERMINAL_RUN_STATUSES, AgentRunRepository
from aap.repositories.conversation_repository import ConversationRepository
from aap.services.input_message_service import (
    AgentRunInputMessage,
    build_resume_input_message,
)
from aap.services.langfuse_service import get_trace_url_by_id_async
from aap.services.run_queue_service import (
    build_run_event_envelope,
    get_arq_pool,
    get_last_run_stream_seq,
    list_recent_run_stream_events,
    list_run_stream_events,
    normalize_after_seq,
    publish_cancel_signal,
)
from aap.storage.postgres.manager import pg_manager
from aap.storage.postgres.models_business import Message, User
from aap.utils.datetime_utils import utc_now_naive
from aap.utils.hash_utils import hash_id
from aap.utils.logging_config import logger
from aap.utils.sse_utils import (
    SSE_HEARTBEAT_SECONDS,
    SSE_MAX_CONNECTION_MINUTES,
    SSE_POLL_INTERVAL_SECONDS,
    format_heartbeat,
    format_sse,
)

RUN_PROGRESS_RECENT_EVENT_SCAN_LIMIT = 100
RUN_PROGRESS_MESSAGE_LIMIT = 3
RUN_PROGRESS_CONTENT_MAX_CHARS = 800


def _resolve_agent_run_request_id(
    *,
    meta: dict,
    run_type: Literal["chat", "resume"],
    resume: object | None,
    created_by_run_id: str | None,
) -> str:
    raw_request_id = meta.get("request_id")
    if raw_request_id:
        return str(raw_request_id)
    if run_type == "resume":
        resume_key = json.dumps(resume, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
        return hash_id("resume:", f"{created_by_run_id}:{resume_key}", length=64)
    return str(uuid.uuid4())


class AgentRunWaitTimeout(Exception):
    """等待结束但 run 尚未进入终态。"""

    def __init__(self, result: dict[str, Any]) -> None:
        self.result = result
        status = str(result.get("status") or "unknown")
        run_id = str(result.get("agent_run_id") or result.get("run_id") or "")
        super().__init__(f"agent run {run_id} is still {status} after waiting")


def load_agent_run_context(agent_item, agent_backend):
    """用 Agent 配置的 context 片段实例化并填充运行上下文，供 run 解析器读取配置字段。"""
    context = agent_backend.context_schema()
    config_json = getattr(agent_item, "config_json", None) or {}
    config_context = config_json.get("context") if isinstance(config_json, dict) else {}
    if isinstance(config_context, dict):
        context.update_from_dict(config_context)
    return context


async def resolve_agent_run_model_spec(
    requested_model: str | None,
    configured_model: str | None,
    db: AsyncSession | None = None,
) -> str:
    """按请求、Agent 配置、系统默认的顺序解析并校验聊天模型。"""
    model_spec = next(
        (
            candidate.strip()
            for candidate in (requested_model, configured_model)
            if isinstance(candidate, str) and candidate.strip()
        ),
        None,
    )
    if model_spec is None:
        model_spec = str((await system_options.get(db))["default_model"]).strip()

    info = model_cache.get_model_info(model_spec)
    if not info or info.model_type != "chat":
        raise HTTPException(status_code=422, detail=f"未找到可用聊天模型: '{model_spec}'")
    return model_spec


def resolve_agent_run_tool_approval_mode(requested_mode: str | None, configured_mode: str | None) -> str:
    """解析本次 run 的工具审批模式：显式覆盖优先，否则使用 Agent 配置与默认值。"""
    source = requested_mode if requested_mode is not None else configured_mode or DEFAULT_TOOL_APPROVAL_MODE
    try:
        return normalize_tool_approval_mode(source)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


async def resolve_agent_run_config(
    model_spec: str | None,
    tool_approval_mode: str | None,
    agent_item,
    agent_backend,
    db: AsyncSession | None = None,
) -> tuple[str, str]:
    """一次性解析 model_spec 与 tool_approval_mode，共享同一份运行上下文。"""
    context = load_agent_run_context(agent_item, agent_backend)
    resolved_model_spec = await resolve_agent_run_model_spec(
        model_spec,
        getattr(context, "model", None),
        db,
    )
    resolved_tool_approval_mode = resolve_agent_run_tool_approval_mode(
        tool_approval_mode,
        getattr(context, "tool_approval_mode", None),
    )
    return resolved_model_spec, resolved_tool_approval_mode


def _build_run_response(run) -> dict:
    return {
        "run_id": run.id,
        "thread_id": run.conversation_thread_id,
        "status": run.status,
        "request_id": run.request_id,
        "stream_url": f"/api/agent/runs/{run.id}/events",
    }


def _validate_resume_input(resume: object) -> None:
    if not isinstance(resume, dict) or "decisions" not in resume:
        return
    decisions = resume.get("decisions")
    if not isinstance(decisions, list) or not decisions:
        raise HTTPException(status_code=422, detail="decisions 必须是非空数组")
    for decision in decisions:
        if not isinstance(decision, dict) or decision.get("type") not in {"approve", "reject"}:
            raise HTTPException(status_code=422, detail="decision.type 只支持 approve 或 reject")


def _compact_message_dict(message: dict) -> dict:
    compact = {
        key: message[key] for key in ("id", "role", "content", "type", "message_type") if message.get(key) is not None
    }
    extra_metadata = message.get("extra_metadata")
    if isinstance(extra_metadata, dict) and extra_metadata.get("attachments"):
        compact["extra_metadata"] = {"attachments": extra_metadata["attachments"]}
    return compact


def _compact_semantic_stream_event(stream_event: dict) -> dict:
    event_type = stream_event.get("type")
    if event_type == "message_delta":
        return {
            key: stream_event[key]
            for key in ("type", "message_id", "content", "reasoning_content", "additional_reasoning_content")
            if stream_event.get(key)
        }

    if event_type in {"tool_call", "tool_call_delta"}:
        compact = {
            key: stream_event[key]
            for key in ("type", "message_id", "tool_call_id", "name", "args", "args_delta")
            if stream_event.get(key) is not None and stream_event.get(key) != ""
        }
        if stream_event.get("index"):
            compact["index"] = stream_event["index"]
        return compact

    return {key: value for key, value in stream_event.items() if key not in {"thread_id", "namespace"}}


def _compact_tool_stream_event(event: dict) -> dict:
    compact = {key: event[key] for key in ("method",) if event.get(key)}
    data = event.get("data")
    if isinstance(data, dict):
        compact_data = {
            key: data[key]
            for key in ("event", "tool_call_id", "tool_name", "output", "error")
            if data.get(key) is not None and data.get(key) != ""
        }
        if compact_data:
            compact["data"] = compact_data
    return compact


def _compact_stream_chunk(chunk: dict) -> dict:
    compact = {
        key: chunk[key]
        for key in (
            "status",
            "run_id",
            "message",
            "error_type",
            "error_message",
            "retryable",
            "job_try",
            "questions",
            "approval",
            "interrupt_info",
            "source",
            "agent_state",
            "compression",
        )
        if chunk.get(key) is not None and chunk.get(key) != ""
    }
    if isinstance(chunk.get("msg"), dict):
        compact["msg"] = _compact_message_dict(chunk["msg"])
    if isinstance(chunk.get("stream_event"), dict):
        compact["stream_event"] = _compact_semantic_stream_event(chunk["stream_event"])
    if isinstance(chunk.get("event"), dict):
        compact["event"] = _compact_tool_stream_event(chunk["event"])
    return compact


def _request_id_from_chunk(chunk: object) -> str | None:
    if not isinstance(chunk, dict):
        return None
    request_id = chunk.get("request_id")
    if isinstance(request_id, str) and request_id:
        return request_id
    msg = chunk.get("msg")
    extra_metadata = msg.get("extra_metadata") if isinstance(msg, dict) else None
    if isinstance(extra_metadata, dict):
        request_id = extra_metadata.get("request_id")
        if isinstance(request_id, str) and request_id:
            return request_id
    return None


def _request_id_from_payload(payload: object) -> str | None:
    if not isinstance(payload, dict):
        return None
    request_id = payload.get("request_id")
    if isinstance(request_id, str) and request_id:
        return request_id
    request_id = _request_id_from_chunk(payload.get("chunk"))
    if request_id:
        return request_id
    items = payload.get("items")
    if isinstance(items, list):
        for item in items:
            request_id = _request_id_from_chunk(item)
            if request_id:
                return request_id
    return None


def _compact_run_event_payload(event_type: str, payload: dict | None) -> dict:
    if not isinstance(payload, dict):
        return {}

    if event_type == "messages":
        compact: dict = {}
        if isinstance(payload.get("items"), list):
            compact["items"] = [
                _compact_stream_chunk(item) if isinstance(item, dict) else item for item in payload["items"]
            ]
        if isinstance(payload.get("chunk"), dict):
            compact["chunk"] = _compact_stream_chunk(payload["chunk"])
        return compact

    compact = {key: value for key, value in payload.items() if key not in {"chunk", "request_id"}}
    if isinstance(payload.get("chunk"), dict):
        compact["chunk"] = _compact_stream_chunk(payload["chunk"])
    return compact


def _is_empty_agent_state(agent_state: object) -> bool:
    if not isinstance(agent_state, dict):
        return False
    return all(not value for value in agent_state.values())


def _compact_run_event_envelope(envelope: dict) -> dict | None:
    event_type = str(envelope.get("event") or "")
    payload = envelope.get("payload")
    if event_type == "metadata":
        compact = {key: envelope[key] for key in ("run_id", "thread_id") if key in envelope}
        compact["payload"] = {
            key: payload[key] for key in ("run_type", "source") if isinstance(payload, dict) and key in payload
        }
        return compact
    if event_type == "custom" and isinstance(payload, dict) and payload.get("name") == "aap.agent_state":
        state = payload.get("agent_state")
        chunk = payload.get("chunk") if isinstance(payload.get("chunk"), dict) else {}
        if _is_empty_agent_state(state) or _is_empty_agent_state(chunk.get("agent_state")):
            return None

    compact = {key: envelope[key] for key in ("run_id", "thread_id") if key in envelope}
    request_id = _request_id_from_payload(payload)
    if request_id:
        compact["request_id"] = request_id
    compact["payload"] = _compact_run_event_payload(event_type, payload)
    return compact


def _progress_message_from_chunk(chunk: dict, *, seq: str) -> dict | None:
    """把单个消息 chunk 转成 status 可展示的一条进度。"""
    stream_event = chunk.get("stream_event")
    if not isinstance(stream_event, dict):
        return None
    stream_type = stream_event.get("type")
    message_id = str(stream_event.get("message_id") or "").strip()

    content = ""
    kind = ""
    if stream_type == "message_delta":
        content = (
            stream_event.get("content")
            or stream_event.get("reasoning_content")
            or stream_event.get("additional_reasoning_content")
            or ""
        )
        kind = "assistant_message" if stream_event.get("content") else "assistant_reasoning"
    elif stream_type in {"tool_call", "tool_call_delta"}:
        tool_name = str(stream_event.get("name") or stream_event.get("tool_call_id") or "工具").strip()
        content = f"调用工具 {tool_name}" if stream_type == "tool_call" else f"正在准备工具 {tool_name}"
        kind = stream_type
    else:
        return None

    content = str(content).strip()
    if not content:
        return None
    if len(content) > RUN_PROGRESS_CONTENT_MAX_CHARS:
        content = "..." + content[-RUN_PROGRESS_CONTENT_MAX_CHARS:]

    base = {"seq": seq}
    if message_id:
        base["message_id"] = message_id
    tool_call_id = str(stream_event.get("tool_call_id") or "").strip()
    if tool_call_id:
        base["tool_call_id"] = tool_call_id
    return {**base, "kind": kind, "content": content}


async def get_agent_run_progress(run_id: str, *, message_limit: int = RUN_PROGRESS_MESSAGE_LIMIT) -> dict:
    """读取适合 status 轮询返回的轻量运行进度快照。"""
    try:
        events = await list_recent_run_stream_events(run_id, limit=RUN_PROGRESS_RECENT_EVENT_SCAN_LIMIT)
    except Exception as e:
        logger.warning(f"Failed to read run progress events for run {run_id}: {e}")
        return {"last_seq": "0-0", "messages": []}

    last_seq = str(events[0]["seq"]) if events else "0-0"
    limit = max(1, int(message_limit or RUN_PROGRESS_MESSAGE_LIMIT))
    messages = []

    for event in events:
        envelope = event.get("payload") if isinstance(event.get("payload"), dict) else {}
        if event.get("event_type") != "messages" and envelope.get("event") != "messages":
            continue
        payload = envelope.get("payload")
        if not isinstance(payload, dict):
            continue

        chunks = []
        if isinstance(payload.get("chunk"), dict):
            chunks.append(payload["chunk"])
        if isinstance(payload.get("items"), list):
            chunks.extend(item for item in payload["items"] if isinstance(item, dict))

        for chunk in reversed(chunks):
            message = _progress_message_from_chunk(chunk, seq=str(event.get("seq") or ""))
            if message:
                messages.append(message)
            if len(messages) >= limit:
                return {"last_seq": last_seq, "messages": list(reversed(messages))}

    return {"last_seq": last_seq, "messages": list(reversed(messages))}


# =============================================================================
# 链路 Step 1-B: create_agent_run_view —— 直接创建 Run (跳过队列层)
# -----------------------------------------------------------------------------
# 与 run_submission_service.submit_run_command() 的关系:
#   submit_run_command → intake_request → finalize_intake (走完整队列决策)
#   create_agent_run_view → 直接创建 Run → commit → enqueue_agent_run (跳过队列)
#
# 调用场景 (3 个上游):
#   1. agent_router.create_agent_run() resume 路径 → LangGraph checkpoint 恢复
#   2. subagent_run_service.SubagentRunService.start() → 子代理 Run (subagent 不能排队)
#   3. agent_run_router.create_agent_run_direct() → 管理后台直接创建
#
# 为什么跳过队列?
#   - resume: 用户正在等答案, 不能让恢复请求再排队
#   - subagent: 主 Run 已经在执行, 子代理必须在同一 LangGraph 线程内启动
#   - 直接创建: 管理需求, 跳过队列策略
#
# 执行流程 (8 步, 见下方 inline 注释):
#   Step 1:  参数校验 (input_message/resume 二选一)
#   Step 2:  解析 run_type + request_id (幂等键)
#   Step 3:  prepare_agent_run_creation_scope (加载 Agent + 锁定 Conversation + 幂等检查)
#   Step 4:  幂等命中 → 直接返回 (不重复创建)
#   Step 5:  解析模型配置 (resume 从父 Run 继承, chat 从 Agent 配置解析)
#   Step 6:  构造 + 持久化 AgentRunInputMessage (输入正文存入 message 表)
#   Step 7:  persist_agent_run_record 创建 AgentRun ORM 记录
#   Step 8:  _commit_and_enqueue → db.commit() + enqueue_agent_run() 投递 ARQ
# =============================================================================
async def create_agent_run_view(
    *,
    # --- 核心必填参数 ---
    input_message: AgentRunInputMessage | None,        # 用户输入消息 (chat 场景必填, resume 可选)
    agent_slug: str,                                    # 目标 Agent 的 URL 友好 slug
    thread_id: str,                                     # 目标对话线程 ID
    meta: dict,                                         # 附加元数据 (request_id / attachment_file_ids 等)
    current_uid: str,                                   # 当前用户 UID (权限校验)
    db: AsyncSession,                                   # SQLAlchemy 异步会话
    # --- 可选覆盖参数 ---
    model_spec: str | None = None,                      # 可选模型覆盖 (如 "openai/gpt-4o")
    tool_approval_mode: str | None = None,              # 可选工具审批模式覆盖 (如 "manual")
    # --- resume 专用 ---
    resume: object | None = None,                       # LangGraph checkpoint 数据 (仅 resume 场景有值)
    created_by_run_id: str | None = None,               # 父 Run ID (resume/subagent 场景)
    # --- 来源标记 ---
    source: str | None = None,                          # 来源 (chat / channel / api / subagent 等)
    channel: str | None = None,                         # 渠道 (web / cli / slack / feishu 等)
    external_id: str | None = None,                     # 外部系统 ID (渠道对接时用)
    origin_metadata: dict[str, Any] | None = None,      # 来源元数据 (渠道 payload 等)
) -> dict:
    """创建 chat/resume run 的 HTTP 入口，输入正文由 Message 承载，run 只登记运行元数据。

    本函数跳过 run_submission_service 的队列决策层，直接创建 AgentRun 并投递 ARQ Worker。
    适用于 resume 恢复、subagent 子代理、管理后台直接创建等不需要排队的场景。

    返回: _build_run_response(run) —— 包含 run_id、status、stream_url 等客户端需要的字段
    """

    # =========================================================================
    # Step 1: 参数校验
    # =========================================================================
    meta = meta or {}                                                    # 兜底空 dict
    if input_message is None and resume is None:                         # 二选一必填: 普通对话要 input_message, 恢复要 resume
        raise HTTPException(status_code=422, detail="input_message 或 resume 不能为空")
    if resume is not None:                                               # resume 有值 → 校验 checkpoint 结构合法性
        _validate_resume_input(resume)                                   # 检查 interrupt_type / checkpoint_id / resume_input 等字段

    # =========================================================================
    # Step 2: 解析 run_type + request_id (幂等键)
    # =========================================================================
    run_type = "resume" if resume is not None else "chat"                # 二选一: resume=从 LangGraph checkpoint 恢复, chat=新对话
    run_created_by_id = created_by_run_id if run_type == "resume" else None  # 只有 resume 场景才记录父 Run ID
    # _resolve_agent_run_request_id 优先级: meta.request_id > resume.request_id > 自动生成 UUID4
    request_id = _resolve_agent_run_request_id(
        meta=meta,
        run_type=run_type,
        resume=resume,
        created_by_run_id=run_created_by_id,
    )

    # =========================================================================
    # Step 3: prepare_agent_run_creation_scope —— 一次性完成所有前置校验
    # -------------------------------------------------------------------------
    # 内部做:
    #   1. 加载 Agent (agent_slug → Agent ORM + agent_backend 实例)
    #   2. 锁定 Conversation (SELECT FOR UPDATE, 防并发)
    #   3. request_id 幂等检查 (同一个 request_id 已存在 Run → existing_run 字段有值)
    #   4. active run 冲突检查 (同一线程已有 running Run)
    #   5. subagent 场景: 加载 parent_run
    # 返回 AgentRunCreationScope dataclass
    # =========================================================================
    scope = await prepare_agent_run_creation_scope(
        agent_slug=agent_slug,
        conversation_thread_id=thread_id,
        current_uid=current_uid,
        db=db,
        request_id=request_id,
        run_type=run_type,
        agent_kind="main",
        created_by_run_id=run_created_by_id,
    )

    # =========================================================================
    # Step 4: 幂等命中 —— 已存在相同 request_id 的 Run
    # -------------------------------------------------------------------------
    # 场景: 前端重试 / 网络超时后重发, request_id 相同 → 直接返回第一次的 Run
    # 如果那个 Run 还在 pending 状态 (可能上次 enqueue 没成功), 补一次 commit + enqueue
    # =========================================================================
    if scope.existing_run:                                                # 幂等命中: 已有相同 request_id 的 Run
        if scope.existing_run.status == "pending":                       # Run 还在 pending → 补一次 enqueue (防止上次丢了)
            await _commit_and_enqueue(db, scope.existing_run.id)         #   commit 当前会话 + 投递 ARQ
        return _build_run_response(scope.existing_run)                   #   直接返回已有 Run, 不重复创建

    # =========================================================================
    # Step 5: 解析模型配置 (model_spec + tool_approval_mode)
    # -------------------------------------------------------------------------
    # chat 场景: 前端可能传了 model_spec/tool_approval_mode 覆盖 → resolve_agent_run_config 合并 Agent 默认值
    # resume 场景: 模型配置必须与父 Run 一致 (LangGraph checkpoint 是用旧模型执行的)
    # =========================================================================
    if run_type == "resume":                                             # resume → 继承父 Run 的模型配置 (保证与 checkpoint 一致)
        resolved_model_spec = scope.parent_run.input_payload["model_spec"]  # 从父 Run 的 input_payload 直接取
        # 旧版本的 input_payload 没有 tool_approval_mode 字段 → 兜底默认值, 兼容历史 interrupted run
        resolved_tool_approval_mode = scope.parent_run.input_payload.get(
            "tool_approval_mode", DEFAULT_TOOL_APPROVAL_MODE
        )
    else:                                                                # chat → 正常解析 (前端覆盖 + Agent 默认 + 后端兜底)
        resolved_model_spec, resolved_tool_approval_mode = await resolve_agent_run_config(
            model_spec, tool_approval_mode, scope.agent_item, scope.agent_backend, db
        )

    # =========================================================================
    # Step 6: 构造 + 持久化 AgentRunInputMessage (输入正文)
    # -------------------------------------------------------------------------
    # AgentRunInputMessage 是独立的 message 记录: 存用户的原始输入文本 + 图片 + resume checkpoint
    # Run ORM 本身只存元数据 (model_spec, tool_approval_mode 等), 不存输入正文
    # 这样设计: 输入消息和运行元数据分离, 一条输入可以被多个 Run 引用
    # =========================================================================
    run_input_message = _prepare_run_input_message(                      # 构造标准输入消息 dict
        run_type=run_type,                                               #   chat → 带 input_message, resume → 带 resume checkpoint
        input_message=input_message,
        resume=resume,
        request_id=request_id,
        model_spec=resolved_model_spec,
        tool_approval_mode=resolved_tool_approval_mode,
        meta=meta,
    )

    persisted_input_message = await create_agent_run_input_message(      # 写入 message ORM 表 (flush, 还没 commit)
        db=db,
        conversation_id=scope.conversation.id,
        request_id=request_id,
        input_message=run_input_message,
    )

    # =========================================================================
    # Step 7: 构造 input_payload + 继承父 Run 来源信息 (resume 场景)
    # -------------------------------------------------------------------------
    # input_payload 存在 Run ORM 里, 是 Worker 启动时需要的配置快照
    # resume 场景必须继承父 Run 的 source/channel/external_id/origin_metadata
    #   (因为 checkpoint 是在那个来源下创建的, 恢复也要保持一致)
    # =========================================================================
    input_payload = {                                                    # 固化本次运行的模型配置快照
        "model_spec": resolved_model_spec,
        "tool_approval_mode": resolved_tool_approval_mode,
    }

    if run_type == "resume" and scope.parent_run is not None:            # resume → 从父 Run 继承来源信息
        if source is None:                                               #   source 没显式传 → 用父 Run 的
            source = getattr(scope.parent_run, "source", None) or "chat"
        if channel is None:
            channel = getattr(scope.parent_run, "channel", None) or "web"
        if external_id is None:
            external_id = getattr(scope.parent_run, "external_id", None)
        if origin_metadata is None:
            origin_metadata = getattr(scope.parent_run, "origin_metadata", None) or {}
    else:                                                                # chat / subagent → 用默认值
        source = source or "chat"
        channel = channel or "web"

    # =========================================================================
    # Step 8: persist_agent_run_record 创建 AgentRun ORM + commit + enqueue
    # -------------------------------------------------------------------------
    # 内部做:
    #   1. 创建 AgentRun ORM (status="pending", input_payload 存模型配置, message_id 关联输入消息)
    #   2. 返回 (run, created) —— created=False 表示已存在 (并发窗口的二次幂等检查)
    #   3. 只有 created=True 才调 _commit_and_enqueue
    #      (保证 Run 先 commit 到 PostgreSQL, ARQ Worker 启动后才能查到)
    # =========================================================================
    run, created = await persist_agent_run_record(
        agent_slug=agent_slug,
        conversation_thread_id=thread_id,
        current_uid=current_uid,
        db=db,
        request_id=request_id,
        conversation_id=scope.conversation.id,
        run_type=run_type,
        input_payload=input_payload,
        persisted_input_message=persisted_input_message,
        created_by_run_id=run_created_by_id,
        source=source,
        channel=channel,
        external_id=external_id,
        origin_metadata=origin_metadata,
    )

    if created:                                                          # 新创建的 Run (不是并发冲突下已有的)
        await _commit_and_enqueue(db, run.id)                            #   commit 持久化 + 投递 ARQ Worker

    return _build_run_response(run)                                      # 返回标准响应 dict (含 run_id / stream_url / status 等)


async def _commit_and_enqueue(db: AsyncSession, run_id: str) -> None:
    await db.commit()
    await enqueue_agent_run(run_id)


@dataclass(frozen=True)
class AgentRunCreationScope:
    """Run 创建前置校验后的"已解析作用域"。

    prepare_agent_run_creation_scope 一次性完成所有前置准备（加载 agent、校验 conversation、
    幂等性检查、active run 冲突检查）后，把结果打包进这个 scope 返回。
    调用方直接消费 scope 里的字段，不需要再重复查 DB。

    Attributes:
        conversation: 已锁定（SELECT FOR UPDATE）的 Conversation 行
        agent_item: Agent 记录（含 config_json）
        agent_backend: Agent 实现实例（BaseAgent 子类）
        existing_run: 幂等命中的已有 Run（非 None 时直接用，不新建）
        parent_run: 父 Run 记录（subagent 场景才有值）
    """

    conversation: Any
    agent_item: Any
    agent_backend: Any
    existing_run: Any | None
    parent_run: Any | None = None


def _prepare_run_input_message(
    *,
    run_type: Literal["chat", "resume"],
    input_message: AgentRunInputMessage | None,
    resume: object | None,
    request_id: str,
    model_spec: str,
    meta: dict,
    tool_approval_mode: str | None = None,
) -> AgentRunInputMessage:
    metadata: dict[str, Any] = {"request_id": request_id}
    if attachment_file_ids := (meta.get("attachment_file_ids") or []):
        metadata["attachment_file_ids"] = attachment_file_ids
    if source := meta.get("source"):
        metadata["source"] = source
    if isinstance(meta.get("agent_invocation_meta"), dict):
        metadata["agent_invocation_meta"] = meta["agent_invocation_meta"]
    if run_type == "chat":
        if input_message is None:
            raise HTTPException(status_code=422, detail="input_message 不能为空")
        if raw_message := input_message.raw_message():
            metadata["raw_message"] = raw_message
        if tool_approval_mode is not None:
            metadata["tool_approval_mode"] = tool_approval_mode  # already normalized by resolve_agent_run_config
        return input_message.with_metadata(metadata)

    metadata["resume"] = resume
    metadata["source"] = "ask_user_question_resume"
    return build_resume_input_message(resume).with_metadata(metadata)


def _same_run_request_scope(
    run,
    *,
    uid: str,
    agent_slug: str,
    conversation_thread_id: str,
    run_type: str,
    created_by_run_id: str | None = None,
    subagent_thread_relation_id: int | None = None,
) -> bool:
    """判断幂等命中的 run 是否确实属于同一次语义创建请求。"""
    return (
        run.uid == str(uid)
        and run.agent_slug == agent_slug
        and run.conversation_thread_id == conversation_thread_id
        and run.run_type == run_type
        and run.created_by_run_id == created_by_run_id
        and getattr(run, "subagent_thread_relation_id", None) == subagent_thread_relation_id
    )


def _run_busy_exception(*, active_run, agent_slug: str, conversation_thread_id: str) -> HTTPException:
    return HTTPException(
        status_code=409,
        detail={
            "code": "run_busy",
            "message": "该智能体线程正在运行，请等待、查询或取消当前运行后再继续",
            "active_run_id": active_run.id,
            "active_run_status": active_run.status,
            "agent_slug": agent_slug,
            "thread_id": conversation_thread_id,
        },
    )


async def create_agent_run_input_message(
    *,
    db: AsyncSession,
    conversation_id: int,
    request_id: str,
    input_message: AgentRunInputMessage,
    delivery_status: str = "complete",
) -> Message:
    """先落库输入消息；run 创建后再回填 run_id，避免 Message 外键先指向不存在的 run。"""
    message = Message(
        conversation_id=conversation_id,
        role="user",
        content=input_message.content,
        message_type=input_message.message_type,
        image_content=input_message.image_content,
        request_id=request_id,
        delivery_status=delivery_status,
        extra_metadata=input_message.extra_metadata,
    )
    db.add(message)
    await db.flush()
    return message


async def persist_agent_run_record(
    *,
    agent_slug: str,
    conversation_thread_id: str,
    runtime_scope_id: str | None = None,
    current_uid: str,
    db: AsyncSession,
    request_id: str,
    conversation_id: int,
    run_type: str,
    input_payload: dict,
    persisted_input_message: Message,
    created_by_run_id: str | None = None,
    subagent_thread_relation_id: int | None = None,
    source: str = "chat",
    channel: str = "api",
    external_id: str | None = None,
    origin_metadata: dict | None = None,
) -> tuple[Any, bool]:
    """登记一条 AgentRun 并绑定已创建的输入消息，返回是否为本次新建。

    执行流程：
      1. 生成 run_id（uuid4）
      2. db.begin_nested() —— 用 savepoint 包裹，遇到 IntegrityError 可回滚到 savepoint
      3. AgentRunRepository.create_run —— 写入 status="queued" 的 Run 行
      4. persisted_input_message.run_id = run_id —— 关联输入消息
      5. db.flush() —— 让数据库分配 ID
      6. IntegrityError 兜底 —— 其他并发请求恰好也用了相同 request_id 时，
         查回已有 Run 返回（还是幂等的）

    Returns:
        tuple[AgentRun, bool]: (Run 实例, True=新建 / False=幂等命中已有)

    调用入口：
      - run_submission_service.submit_run_command
      - subagent_run_service.SubagentRunService._create_run_record
    """
    run_id = str(uuid.uuid4())
    try:
        async with db.begin_nested():
            run = await AgentRunRepository(db).create_run(
                run_id=run_id,
                conversation_thread_id=conversation_thread_id,
                runtime_scope_id=runtime_scope_id,
                agent_slug=agent_slug,
                uid=str(current_uid),
                request_id=request_id,
                input_payload=input_payload,
                source=source,
                channel=channel,
                external_id=external_id,
                origin_metadata=origin_metadata,
                conversation_id=conversation_id,
                created_by_run_id=created_by_run_id,
                subagent_thread_relation_id=subagent_thread_relation_id,
                run_type=run_type,
                input_message_id=persisted_input_message.id,
            )
            persisted_input_message.run_id = run_id
            await db.flush()
    except IntegrityError:
        run_repo = AgentRunRepository(db)
        existing = await run_repo.get_run_by_request_id(request_id)
        if existing and _same_run_request_scope(
            existing,
            uid=str(current_uid),
            agent_slug=agent_slug,
            conversation_thread_id=conversation_thread_id,
            run_type=run_type,
            created_by_run_id=created_by_run_id,
            subagent_thread_relation_id=subagent_thread_relation_id,
        ):
            await db.delete(persisted_input_message)
            await db.flush()
            return existing, False
        active_run = await run_repo.get_active_run_by_thread_for_user(
            agent_slug=agent_slug,
            conversation_thread_id=conversation_thread_id,
            uid=str(current_uid),
        )
        if active_run:
            raise _run_busy_exception(
                active_run=active_run,
                agent_slug=agent_slug,
                conversation_thread_id=conversation_thread_id,
            )
        raise HTTPException(status_code=409, detail="request_id 冲突")

    return run, True


async def prepare_agent_run_creation_scope(
    *,
    agent_slug: str,
    conversation_thread_id: str,
    current_uid: str,
    db: AsyncSession,
    request_id: str,
    run_type: Literal["chat", "resume", "subagent"],
    agent_kind: Literal["main", "subagent"],
    created_by_run_id: str | None = None,
    subagent_thread_relation_id: int | None = None,
) -> AgentRunCreationScope:
    """校验 Run 创建作用域——一次性完成所有前置检查，返回 AgentRunCreationScope。

    这是 Run 创建链路中 **最重要的边界校验函数**，负责：
      1. 加载并锁定 conversation（SELECT FOR UPDATE）—— 同一 thread 的并发请求串行化
      2. 校验 conversation 存在性 + agent_slug 绑定（已有线程不能切换 agent）
      3. 加载 agent 记录 + backend 实现
      4. 幂等性检查：按 request_id 查已有 Run → 命中则返回 scope.existing_run
      5. 活跃 Run 检查：同一 conversation_thread_id 上不能有 queued/running 的 Run
         （串行执行模型保证对话上下文不混乱）

    Args:
        agent_slug: 目标 Agent 标识
        conversation_thread_id: 对话线程 ID（LangGraph checkpoint 键）
        current_uid: 当前用户 ID
        db: 数据库会话
        request_id: 幂等请求 ID（同一 request_id 重入 → 返回已有 Run）
        run_type: Run 类型（chat / resume / subagent）
        agent_kind: Agent 来源（main / subagent）—— 决定 AgentRepository 查询 kind
        created_by_run_id: 父 Run id（subagent 场景才有）
        subagent_thread_relation_id: SubagentThread 记录 id（subagent 场景才有）

    Returns:
        AgentRunCreationScope: 已解析作用域（含 conversation + agent_item + agent_backend + existing_run）
            如果 scope.existing_run 非 None → 调用方应直接返回，不新建 Run

    Raises:
        HTTPException: 404 对话不存在 / 409 agent 不匹配 / 409 run_busy（同线程有活跃 Run）/ 422 参数缺失

    调用入口：
      - run_submission_service.submit_run_command（主流程）
      - subagent_run_service.SubagentRunService._create_run_record（子 Run）
    """
    if not conversation_thread_id:
        raise HTTPException(status_code=422, detail="conversation_thread_id 不能为空")

    conversation = await ConversationRepository(db).lock_conversation_by_thread_id(conversation_thread_id)
    if not conversation or conversation.uid != str(current_uid) or conversation.status == "deleted":
        raise HTTPException(status_code=404, detail="对话线程不存在")
    # Conversation.agent_id 是历史字段名，实际保存的是 Agent.slug。
    if conversation.agent_id != agent_slug:
        raise HTTPException(status_code=409, detail="已有线程已绑定智能体，不能切换")

    user_result = await db.execute(select(User).where(User.uid == str(current_uid)))
    current_user = user_result.scalar_one_or_none()
    if not current_user:
        raise HTTPException(status_code=404, detail="用户不存在")

    agent_repo = AgentRepository(db)
    agent_item = await agent_repo.get_visible_by_slug(slug=agent_slug, user=current_user, kind=agent_kind)
    if not agent_item:
        raise HTTPException(status_code=404, detail="智能体不存在")

    agent_backend = agent_manager.get_agent(agent_item.backend_id)
    if not agent_backend:
        raise HTTPException(status_code=404, detail=f"智能体后端 {agent_item.backend_id} 不存在")

    run_repo = AgentRunRepository(db)
    existing = await run_repo.get_run_by_request_id(request_id)
    if existing and existing.uid != str(current_uid):
        raise HTTPException(status_code=409, detail="request_id 冲突")
    if existing and not _same_run_request_scope(
        existing,
        uid=str(current_uid),
        agent_slug=agent_slug,
        conversation_thread_id=conversation_thread_id,
        run_type=run_type,
        created_by_run_id=created_by_run_id,
        subagent_thread_relation_id=subagent_thread_relation_id,
    ):
        raise HTTPException(status_code=409, detail="request_id 冲突")
    parent_run = None
    if run_type == "resume":
        if not created_by_run_id:
            raise HTTPException(status_code=422, detail="created_by_run_id 不能为空")
        if not existing:
            parent_run = await run_repo.get_run_for_user(created_by_run_id, str(current_uid))
            if (
                not parent_run
                or parent_run.conversation_thread_id != conversation_thread_id
                or parent_run.agent_slug != agent_slug
            ):
                raise HTTPException(status_code=404, detail="被恢复的运行任务不存在")
            if parent_run.status != "interrupted":
                raise HTTPException(status_code=409, detail="只有 interrupted run 可以恢复")
            latest_run = await run_repo.get_latest_chat_or_resume_run(
                uid=str(current_uid),
                agent_slug=agent_slug,
                conversation_thread_id=conversation_thread_id,
            )
            if latest_run and latest_run.id != parent_run.id:
                raise HTTPException(
                    status_code=409,
                    detail={"code": "resume_superseded", "message": "中断运行已被后续运行超越"},
                )
            parent_payload = parent_run.input_payload
            if not isinstance(parent_payload, dict) or not parent_payload.get("model_spec"):
                raise HTTPException(status_code=409, detail="被恢复的运行任务缺少模型快照")
    if not existing:
        active_run = await run_repo.get_active_run_by_thread_for_user(
            agent_slug=agent_slug,
            conversation_thread_id=conversation_thread_id,
            uid=str(current_uid),
        )
        if active_run:
            raise _run_busy_exception(
                active_run=active_run,
                agent_slug=agent_slug,
                conversation_thread_id=conversation_thread_id,
            )
    return AgentRunCreationScope(
        conversation=conversation,
        agent_item=agent_item,
        agent_backend=agent_backend,
        existing_run=existing,
        parent_run=parent_run,
    )


# =============================================================================
# 链路阶段 2 → 阶段 3 转折点: enqueue_agent_run —— 把 Run 投递到 ARQ Worker 队列
# -----------------------------------------------------------------------------
# 上游调用方（均在事务 commit 之后调用，保证 Run 已持久化到 PostgreSQL）：
#   - agent_request_queue_service.finalize_dispatch()        ← Web API 侧 dispatched 场景
#   - agent_request_queue_service.dispatch_next_request()    ← 阶段 4：Run 完成后派发下一个排队请求
#   - agent_request_queue_service.recover_pending_dispatches() ← Worker 重启恢复 pending Run
#   - SubagentRunService.start()                              ← subagent 启动子代理 Run
#
# 幂等保障: job_id 固定为 f"run:{run_id}"，ARQ 内部用 job_id 做去重，
#          同一个 job_id 重复 enqueue 会被静默忽略（不会重复执行）。
#
# 下游: ARQ Worker 收到 job → run_worker.process_agent_run(ctx, run_id)  ← 阶段 3 主入口
# =============================================================================
async def enqueue_agent_run(run_id: str) -> None:
    """把已持久化的 Run 投递到 ARQ 后台 Worker 队列（链路阶段 2 → 阶段 3 转折点）。

    这是整条 ARQ 消费链路的**分界点**——调用本函数之前一切发生在 Web API 进程中
    （PostgreSQL 事务），调用之后控制权交给 ARQ Worker 进程（Redis 任务队列）。

    为什么必须 "先 commit 再 enqueue"？
      finalize_dispatch 严格保证 db.commit() 在 enqueue_agent_run() 之前：
      如果反过来（先 enqueue 后 commit），ARQ Worker 可能在 PostgreSQL 还没写入时就收到
      job → run_worker.process_agent_run() → _get_run(run_id) 返回 None → Run 丢失。
      这个顺序在 finalize_dispatch() 中有显式注释保障。

    幂等保障:
      job_id 固定为 f"run:{run_id}"——ARQ 框架内部用它做幂等：同一个 job_id 重复 enqueue_job
      会被静默忽略。以下场景可能导致重复 enqueue，但不会出问题：
        - recover_pending_dispatches 重启恢复时的重复投递
        - dispatch_next_request 的并发调用（同一 thread 有 PG 锁串行化，极端情况下也安全）

    Run 状态此时还是 "queued"，Worker 收到后会先 mark_run_running() CAS 抢占 lease 再执行。

    完整跨文件链路定位:
      Web API 侧:
        run_submission_service → agent_request_queue_service.finalize_dispatch
          → db.commit()  ★ Run 必须先持久化
          → enqueue_agent_run(run_id)  ★ 本函数：写入 ARQ Redis 队列
      ARQ Worker 侧（run_worker.py）:
        ARQ Worker 收到 job → 回调 process_agent_run(ctx, run_id)
          → mark_run_running() CAS 抢占 lease
          → LangGraph 执行
          → dispatch_next_request()  ★ 阶段 4：派发同线程下一个排队请求

    调用入口：
      - agent_request_queue_service.finalize_dispatch()    （Web API 侧 dispatched 场景）
      - agent_request_queue_service.dispatch_next_request() （阶段 4：Run 完成后派发队头）
      - agent_request_queue_service.recover_pending_dispatches() （Worker 重启恢复）
      - SubagentRunService.start()                          （subagent 创建 Run）
    """
    queue = await get_arq_pool()                                       # 获取 ARQ 专用 Redis 连接池（全局单例）
    # enqueue_job 把任务序列化后写入 Redis 列表，ARQ Worker 监听并消费
    # job_id=f"run:{run_id}" 保证同一个 Run 不会被 Worker 重复处理（ARQ 内部幂等）
    await queue.enqueue_job("process_agent_run", run_id, _job_id=f"run:{run_id}")


async def get_agent_run_view(*, run_id: str, current_uid: str, db: AsyncSession) -> dict:
    repo = AgentRunRepository(db)
    run = await repo.get_run_for_user(run_id, str(current_uid))
    if not run:
        raise HTTPException(status_code=404, detail="运行任务不存在")
    return {"run": run.to_dict()}


async def get_agent_run_result(*, run_id: str, current_uid: str, db: AsyncSession) -> dict:
    """加载某个 run 的最终结果（状态/输出/Langfuse trace/错误），供 chat/eval/cron 等统一复用。"""
    run = await AgentRunRepository(db).get_run_for_user(run_id, str(current_uid))
    if not run:
        return {
            "status": "failed",
            "agent_run_id": run_id,
            "output": "",
            "error": {"type": "run_not_found", "message": "运行任务不存在"},
        }

    output_message = None
    if run.conversation_id is not None:
        output_message = await AgentRunOutputRepository(db).get_output_message(
            run_id=run.id,
            conversation_id=run.conversation_id,
            output_message_id=run.output_message_id,
            allow_legacy_fallback=run.status == "completed",
        )
    output_metadata = (
        output_message.extra_metadata if output_message and isinstance(output_message.extra_metadata, dict) else {}
    )

    payload: dict[str, Any] = {
        "status": run.status,
        "output": output_message.content if output_message else "",
        "agent_slug": run.agent_slug,
        "thread_id": run.conversation_thread_id,
        "conversation_id": run.conversation_id,
        "agent_run_id": run.id,
        "request_id": run.request_id,
        "final_message_id": output_message.id if output_message else None,
        "langfuse_trace_id": output_metadata.get("langfuse_trace_id"),
        "token_usage": getattr(run, "token_usage", None) or {},
    }
    if run.error_type or run.error_message:
        payload["error"] = {"type": run.error_type, "message": run.error_message}
    return payload


async def get_agent_run_langfuse_link(*, run_id: str, current_uid: str, db: AsyncSession) -> dict:
    """按用户可见 Run 的权威输出绑定解析 Langfuse 跳转地址。"""
    result = await get_agent_run_result(run_id=run_id, current_uid=current_uid, db=db)
    if result.get("error", {}).get("type") == "run_not_found":
        raise HTTPException(status_code=404, detail="运行任务不存在")

    trace_id = result.get("langfuse_trace_id")
    if not isinstance(trace_id, str) or not trace_id.strip():
        return {"run_id": run_id, "available": False, "reason": "trace_not_available"}

    # 远端项目解析可能等待数秒，先结束只读事务并归还数据库连接。
    await db.commit()
    trace_url = await get_trace_url_by_id_async(trace_id)
    if not trace_url:
        return {"run_id": run_id, "available": False, "reason": "langfuse_unavailable"}

    return {"run_id": run_id, "available": True, "url": trace_url}


async def load_agent_run_result(*, run_id: str, current_uid: str) -> dict:
    """自开独立会话读取 run 结果，用于流结束/后台调用等请求会话已不可用的场景。"""
    async with pg_manager.get_async_session_context() as db:
        return await get_agent_run_result(run_id=run_id, current_uid=current_uid, db=db)


async def await_agent_run_result(*, run_id: str, current_uid: str) -> dict:
    """阻塞至 run 终结并返回最终结果，供 cron 等 in-process 调用。

    复用有限事件流 ``stream_agent_run_events``：它在 run 终结或超时后自然结束，
    因此排空即等待，无需额外轮询。等待上限继承事件流内部的 ``SSE_MAX_CONNECTION_MINUTES``。
    如果等待结束后 run 仍非终态，抛出 ``AgentRunWaitTimeout``，避免调用方把非终态误当最终结果。
    """
    async for _ in stream_agent_run_events(run_id=run_id, after_seq="0-0", current_uid=current_uid, verbose=False):
        pass
    result = await load_agent_run_result(run_id=run_id, current_uid=current_uid)
    if str(result.get("status") or "") not in TERMINAL_RUN_STATUSES:
        raise AgentRunWaitTimeout(result)
    return result


async def request_cancel_agent_run(
    *,
    run_id: str,
    current_uid: str,
    db: AsyncSession,
    cascade_children: bool = False,
):
    """请求取消一个 Run，并可同时向仍活跃的子 Run 发布取消信号。

    两阶段取消：
      阶段 1（PostgreSQL）：AgentRunRepository.request_cancel_execution_tree —— CAS 把 Run 状态
        从 queued/running 改为 cancelling（只能改自己的，cascade_children=True 时也改后代）
      阶段 2（Redis）：publish_cancel_signal —— 对所有被标记 cancelled 的 run_id 发 Redis key + Pub/Sub

    注意：PostgreSQL 的 CAS 成功了才会发 Redis 信号。如果 Run 已经是终态，CAS 会失败，
    cancelled_ids 为空，不会发任何信号——这保证了"不重复取消"。

    Args:
        run_id: 要取消的 Run 主键
        current_uid: 当前用户 ID
        db: 数据库会话
        cascade_children: True = 同时取消所有活跃的后代（subagent）Run

    Returns:
        AgentRun: 被取消的 Run 实例（已持久化）

    调用入口：
      - agent_router.cancel_agent_run → cancel_agent_run_view → request_cancel_agent_run(cascade_children=True)
    """
    repo = AgentRunRepository(db)
    run, cancelled_ids = await repo.request_cancel_execution_tree(
        run_id=run_id,
        uid=str(current_uid),
        cascade_descendants=cascade_children,
    )
    if run is None:
        raise HTTPException(status_code=404, detail="运行任务不存在")
    await db.commit()
    await asyncio.gather(*(publish_cancel_signal(cid) for cid in cancelled_ids))
    return run


async def cancel_agent_run_view(*, run_id: str, current_uid: str, db: AsyncSession) -> dict:
    """HTTP 取消入口：取消父 run 时默认级联取消活跃子 run。"""
    run = await request_cancel_agent_run(run_id=run_id, current_uid=current_uid, db=db, cascade_children=True)
    return {"run": run.to_dict() if run else None}


# =============================================================================
# 链路 Step 7: stream_agent_run_events —— SSE 事件流 (前端订阅 Run 输出)
# -----------------------------------------------------------------------------
# 上游: 前端通过 FastAPI StreamingResponse 端点订阅 (GET /agent/runs/{run_id}/events)
# 下游: list_run_stream_events(run_id, after_seq) —— 从 Redis Stream 拉取事件
#       (Redis Stream 由 run_worker.process_agent_run 在执行期间通过 append_run_stream_event 写入)
#
# 完整事件流链路:
#   run_worker.process_agent_run 执行 LangGraph  → append_run_stream_event 写入 Redis Stream
#                                              ↑↓ XADD                      ↓ XREAD
#   list_run_stream_events 返回新事件 ←────────────────────────────────────────
#       ↓
#   stream_agent_run_events yield SSE format → FastAPI StreamingResponse → 前端
#
# 核心机制:
#   1. 轮询 Redis Stream (XREAD) —— Worker 每产生一个 token/chunk 就 XADD
#   2. 前端断线重连: 传 after_seq=上次最后一条事件的 event_id → 只拉增量
#   3. 心跳: 定期发 SSE 注释行保持长连接
#   4. 终态兜底: 若 Redis Stream 没收到 "end" 事件但 DB 里 Run 已终态 → 补一条 synthetic "end"
# =============================================================================
async def stream_agent_run_events(
    *,
    run_id: str,                                                        # AgentRun 主键
    after_seq: str,                                                     # 前端传来的游标 (上次最后一条事件的 event_id)
    current_uid: str,                                                   # 当前用户 (权限校验: 只能读自己的 Run)
    verbose: bool = True,                                               # True=完整 envelope, False=压缩版 (subagent 内部工具用)
) -> AsyncIterator[str]:                                                # 异步生成器, 逐条 yield SSE 格式字符串
    """SSE 事件流端点——前端订阅 Run 执行事件的核心循环。

    工作原理（轮询 + 心跳 + 终态兜底）：
      1. 循环查 PostgreSQL：Run 是否存在？状态是什么？
      2. list_run_stream_events(after_seq=last_seq) —— 从 Redis Stream 拉取新事件
      3. 遍历事件 → yield SSE formatted JSON（每条带 event_id=seq，用于前端断线重连）
      4. 收到 event_type="end" → 正常退出（Run 已发终态事件）
      5. Run 已终态但没收到 "end" 事件（Worker 崩了）→ 根据 DB 状态补发一条 synthetic "end"
      6. 每 SSE_POLL_INTERVAL_SECONDS 轮询一次；期间发心跳保持连接
      7. 超过 SSE_MAX_CONNECTION_MINUTES → 主动断开（前端重连续上）

    Args:
        run_id: AgentRun 主键
        after_seq: 前端传来的游标（上次收到的最后一条事件的 seq）；"0-0" 表示从头读
        current_uid: 当前用户（权限校验——只能读自己的 Run）
        verbose: True = 完整 envelope；False = 压缩（给 subagent 内部工具用）

    Yields:
        str: SSE 格式的事件字符串（event: {event_type}\\nid: {seq}\\ndata: {json}\\n\\n）

    调用入口：agent_router.stream_agent_run_events —— FastAPI StreamingResponse 端点
    """
    started_at = utc_now_naive()                                        # SSE 连接建立时间 (用于超时判定)
    last_heartbeat_ts = started_at                                       # 上次心跳时间

    last_seq = normalize_after_seq(after_seq)                            # 归一化游标: "0-0" 或 Redis Stream event_id

    try:
        while True:                                                      # 主循环: 查 DB → 拉 Redis Stream → 发事件 → 等下次
            try:
                # 每轮循环都查一次 PostgreSQL, 确认 Run 仍存在且归属正确
                async with pg_manager.get_async_session_context() as db:
                    repo = AgentRunRepository(db)
                    run = await repo.get_run_for_user(run_id, str(current_uid))  # 归属校验 + 状态读取
                    if not run:
                        yield format_sse({"run_id": run_id, "message": "运行任务不存在"}, event="error")
                        return                                           # Run 不存在 → 发 error 事件后退出
            except asyncio.CancelledError:
                raise                                                    # 客户端断连 → 不吞掉, 让上层处理
            except Exception as e:
                logger.warning(f"Run SSE DB error for run {run_id}: {e}")
                yield format_sse(                                        # DB 异常 → 发 error 事件后退出
                    {
                        "run_id": run_id,
                        "message": "运行事件流暂时不可用，请重连",
                        "reason": "db_error",
                    },
                    event="error",
                )
                return

            # 从 Redis Stream 拉取增量事件 (只拉 after_seq 之后的, 最多 200 条)
            try:
                events = await list_run_stream_events(run_id, after_seq=last_seq, limit=200)
            except Exception as e:
                logger.warning(f"Run SSE redis error for run {run_id}: {e}")
                yield format_sse(                                        # Redis 异常 → 发 error 事件后退出
                    {
                        "run_id": run_id,
                        "message": "运行事件流暂时不可用，请重连",
                        "reason": "redis_error",
                    },
                    event="error",
                )
                return

            emitted_terminal = False                                     # 本轮是否发过终态事件
            for event in events:                                         # 遍历每条 Redis Stream 事件
                seq = str(event.get("seq") or "0-0")                     # event_id (Redis Stream 的 ID, 如 "1719822945000-0")
                last_seq = seq                                           # 更新游标 (下次轮询从这里继续)
                event_type = event.get("event_type") or "message"        # 事件类型: messages / tool_call / metadata / end / error 等
                envelope = event.get("payload") or {}                    # envelope JSON (Worker 写入时的完整包装)
                if not verbose and isinstance(envelope, dict):           # 非 verbose 模式: 压缩 envelope
                    envelope = _compact_run_event_envelope(envelope)
                    if envelope is None:
                        continue
                yield format_sse(envelope, event=event_type, event_id=seq)  # 格式化为 SSE: event: xxx\nid: yyy\ndata: {...}\n\n
                if event_type == "end":                                  # Worker 已发终态事件
                    emitted_terminal = True                              # 标记已收到终态

            if emitted_terminal:                                         # Worker 正常发了 end → 结束 SSE 流
                return

            # --- 终态兜底 ---
            # 如果 Run 在 PostgreSQL 里已经是终态, 但 Redis Stream 里没有事件
            # (可能 Worker 在发 end 事件前就崩了), 则补发一条 synthetic end 事件后退出
            if (
                run.status in TERMINAL_RUN_STATUSES                      # Run 在 DB 里已是终态
                and not bool(getattr(run, "runtime_cleanup_pending", False))  # 且没有待清理的 runtime
                and not events                                           # 且 Redis Stream 没任何事件可发
            ):
                terminal_seq = last_seq                                  # 复用最后一条 event_id (或从头查)
                if terminal_seq in {"", "0-0"}:
                    terminal_seq = await get_last_run_stream_seq(run_id)  # 查 Redis Stream 的最后一条 event_id
                if terminal_seq in {"", "0-0"}:
                    terminal_seq = None
                # 构造 synthetic end envelope
                terminal_envelope = build_run_event_envelope(
                    run_id=run_id,
                    thread_id=run.conversation_thread_id,
                    event_type="end",
                    payload={"status": run.status, "request_id": run.request_id},  # 从 DB 状态构造
                    created_at=utc_now_naive().isoformat(),
                )
                if not verbose:
                    terminal_envelope = _compact_run_event_envelope(terminal_envelope)
                yield format_sse(
                    terminal_envelope,
                    event="end",
                    event_id=terminal_seq,
                )
                return

            # --- 心跳 + 超时 ---
            now = utc_now_naive()
            elapsed_seconds = (now - started_at).total_seconds()          # SSE 总连接时长
            heartbeat_elapsed = (now - last_heartbeat_ts).total_seconds() # 距上次心跳时长
            if heartbeat_elapsed >= SSE_HEARTBEAT_SECONDS:                # 到达心跳间隔 (默认 15s)
                yield format_heartbeat()                                  # 发 SSE 注释行 (": heartbeat\\n\\n")
                last_heartbeat_ts = now

            if elapsed_seconds >= SSE_MAX_CONNECTION_MINUTES * 60:        # 超过最大连接时长 (默认 2h)
                return                                                    # 主动断开 (前端应该重连)

            await asyncio.sleep(SSE_POLL_INTERVAL_SECONDS)                # 轮询间隔 (默认 0.5s)
    except asyncio.CancelledError:                                        # 客户端断连 → 正常退出
        return


async def get_active_run_by_thread(*, thread_id: str, current_uid: str, db: AsyncSession) -> dict:
    """读取线程当前仍需前端关注的最近一个 chat/resume run。"""
    from aap.storage.postgres.models_business import AgentRun

    # 线程内的 run 是串行的，最近一条 run 即代表线程当前状态。
    # 已被回复的 interrupted run 会被更晚创建的 resume run 取代，因此不会再被当作待处理中断返回。
    result = await db.execute(
        select(AgentRun)
        .where(
            AgentRun.conversation_thread_id == thread_id,
            AgentRun.uid == str(current_uid),
            AgentRun.run_type.in_(["chat", "resume"]),
        )
        .order_by(AgentRun.created_at.desc())
        .limit(1)
    )
    run = result.scalar_one_or_none()
    if run and run.status in ("pending", "running", "cancel_requested", "interrupted"):
        return {"run": run.to_dict()}
    return {"run": None}