# =============================================================================
# 链路阶段 2 + 阶段 4: agent_request_queue_service —— 请求队列与派发核心
# -----------------------------------------------------------------------------
# 【阶段 2: Web API 侧 → ARQ 投递】
#   run_submission_service.submit_run_command()
#     → intake_request()           创建 AgentRunRequest + Message，决策 queued/dispatched/rejected
#     → finalize_intake()           commit 事务
#         → finalize_dispatch()    dispatched 场景: 先 commit Run 持久化 → 再 enqueue_agent_run 投 ARQ
#                                     queued/rejected 场景: 直接 commit，不投 ARQ
#
# 【阶段 4: Run 完成后自动派发下一个排队请求】
#   run_worker.process_agent_run() 的 finally 块
#     → dispatch_next_request()    自管事务，SELECT FOR UPDATE 锁 Conversation
#                                   队头派发 → 创建新 AgentRun → commit + enqueue_agent_run
#                                   → 回到【阶段 2】的 enqueue_agent_run，形成 FIFO 串行执行闭环
#
# 【后台恢复】
#   run_worker._worker_startup()
#     → recover_pending_dispatches()  启动后扫描 pending Run + queued Request，重投 ARQ
#
# 队列模型:
#   每个 (uid, agent_slug, conversation_thread_id) 三元组 = 一个 FIFO 队列
#   同一时刻每个队列**只有一个** AgentRun 在执行 (PostgreSQL 唯一约束保障)
#   queue_policy 三种:
#     - enqueue (默认)   → 正常入队排队，队头执行完后自动派发
#     - reject            → 有活跃 Run 立即拒绝 (不排队)
#     - steer             → 升级为"引导请求"，当前 Run 结束后**优先**执行 (排在其他 enqueue 请求前面)
#
# 完整跨文件链路:
#   Web API 侧 → intake_request → finalize_dispatch → enqueue_agent_run
#               → ARQ Redis 队列 【阶段 2 结束】
#               → run_worker.process_agent_run 【阶段 3 —— run_worker.py 主入口】
#               → finally 块 → dispatch_next_request 【阶段 4 —— 本文件】
#               → 回到 ARQ 队列 → 下个 Run 开始 【形成闭环】
#
# 上游调用: run_submission_service.submit_run_command()
# 下游调用: agent_run_service.enqueue_agent_run() → ARQ Worker → run_worker.process_agent_run()
# =============================================================================

"""Agent request queue service.

提供请求入队、FIFO 派发、取消和恢复扫描的完整事务逻辑。
不调用 agent_run_service 私有函数。
``recover_pending_dispatches`` 自管会话，提交后才调 ``enqueue_agent_run``。

--- 调用方 ---
- run_submission_service.submit_run_command()     intake_request + finalize_intake
- run_worker.process_agent_run()                 dispatch_next_request（完成后派发下一个）
- lifespan.py startup                            recover_pending_dispatches（重启恢复）
- agent_request_queue_router.py                  steer / cancel / stream_request_events

--- 核心概念 ---
- 每个 (uid, agent_slug, conversation_thread_id) 三元组 = 一个 FIFO 队列
- 同一时刻每个队列只有一个 AgentRun 在执行（PostgreSQL 唯一约束保障）
- queue_policy 控制新请求遇到活跃 Run 时的行为：
  * enqueue  → 正常入队排队
  * reject   → 有活跃 Run 立即拒绝（除非能立刻成为队头）
  * steer    → 升级为引导请求（优先接替当前 Run）
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any

from fastapi import HTTPException
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from aap.repositories.agent_run_repository import AgentRunRepository
from aap.repositories.agent_run_request_repository import AgentRunRequestRepository
from aap.repositories.conversation_repository import ConversationRepository
from aap.services.agent_run_service import (
    create_agent_run_input_message,
    enqueue_agent_run,
    resolve_agent_run_config,
)
from aap.services.input_message_service import AgentRunInputMessage
from aap.services.workdir_service import resolve_conversation_workdir_binding, resolve_conversation_workdir_path
from aap.storage.postgres.manager import pg_manager
from aap.storage.postgres.models_business import AgentRun, AgentRunRequest, Message
from aap.utils.datetime_utils import utc_now_naive
from aap.utils.logging_config import logger
from aap.utils.sse_utils import (
    SSE_HEARTBEAT_SECONDS,
    SSE_MAX_CONNECTION_MINUTES,
    SSE_POLL_INTERVAL_SECONDS,
    format_heartbeat,
    format_sse,
)
from aap.workspace.paths import ensure_bound_user_workdir

SUPPORTED_QUEUE_POLICIES = ("enqueue", "reject", "steer")          # 支持的排队策略
NOT_IMPLEMENTED_QUEUE_POLICIES = ("guided", "bridge")              # 声明但未实现的策略

# AgentRunRequest 生命周期状态常量
REQUEST_STATUS_QUEUED = "queued"                                   # 已入队等待执行
REQUEST_STATUS_DISPATCHED = "dispatched"                           # 已派发为 AgentRun
REQUEST_STATUS_CANCELLED = "cancelled"                             # 被用户取消
REQUEST_STATUS_REJECTED = "rejected"                               # 被队列策略拒绝
REQUEST_STATUS_FAILED = "failed"                                   # 入队过程中失败
REQUEST_TERMINAL_STATUSES = frozenset({REQUEST_STATUS_CANCELLED, REQUEST_STATUS_REJECTED, REQUEST_STATUS_FAILED})  # 终态集合

# Message.delivery_status 对齐的投递状态
DELIVERY_STATUS_QUEUED = "queued"                                  # 消息已入队
DELIVERY_STATUS_DISPATCHED = "dispatched"                          # 消息已派发
DELIVERY_STATUS_REJECTED = "rejected"                              # 消息被拒绝


@dataclass(frozen=True)
class IntakeResult:
    """入队决策结果。

    作用：intake_request 返回的不可变决策结果，描述请求最终处于什么状态。

    参数：
        request_id:       客户端传入的幂等请求 ID。
        status:           决策结果状态：queued / dispatched / rejected。
        queue_policy:     最终采用的排队策略。
        message_id:       持久化的用户消息 ID。
        thread_id:        目标对话线程 ID。
        run_id:           仅 dispatched 时有值，指向创建的 AgentRun。
        queue_position:   仅 queued 时有值，表示 FIFO 队内位置（从 1 开始）。
    """

    request_id: str
    status: str
    queue_policy: str
    message_id: int | None
    thread_id: str
    run_id: str | None = None
    queue_position: int | None = None


@dataclass(frozen=True)
class DispatchResult:
    """一次已提交前的 FIFO 队头派发结果。

    作用：_dispatch_locked_head 返回的派发结果，供 finalize_dispatch 提交事务后投递 ARQ。

    参数：
        request_id:              被派发的 AgentRunRequest.request_id。
        run_id:                  新创建的 AgentRun.id（UUID）。
        uid:                     用户 ID 字符串。
        workdir_path:            Conversation 绑定的工作目录相对路径。
        materialize_managed:     是否需要物化 managed 模式的目录。
    """

    request_id: str
    run_id: str
    uid: str
    workdir_path: str
    materialize_managed: bool = False


def validate_queue_policy(queue_policy: str) -> str:
    """校验 queue_policy，对未实现策略返回 422。

    作用：统一的排队策略校验入口，在 intake_request 最开始调用。

    参数：
        queue_policy: 用户传入的排队策略字符串。

    返回：
        校验通过的 queue_policy 原值。

    抛出：
        HTTPException(422): 策略未实现或不支持。
    """
    if queue_policy in NOT_IMPLEMENTED_QUEUE_POLICIES:               # 已声明但未实现
        raise HTTPException(
            status_code=422,
            detail=f"queue_policy '{queue_policy}' 暂未实现",
        )
    if queue_policy not in SUPPORTED_QUEUE_POLICIES:                  # 完全不认识
        raise HTTPException(status_code=422, detail=f"不支持的 queue_policy: {queue_policy}")
    return queue_policy


# =============================================================================
# 链路 Step 3-1: intake_request —— 入队决策核心函数
# -----------------------------------------------------------------------------
# 上游: submit_run_command() 调用此函数
# 核心职责:
#   1. 校验 queue_policy 合法性
#   2. request_id 幂等检查 (两次: 一次在锁定 Conversation 之前，一次在之后)
#   3. 锁定 Conversation (SELECT FOR UPDATE) 防止并发竞态
#   4. 查询队列状态 (队头请求 / 活跃 Run / 最新 Run)
#   5. 冲突检查 (Run interrupted / steer 冲突等)
#   6. 根据 queue_policy 决定最终状态: queued / dispatched / rejected
#   7. 创建 AgentRunRequest + Message (flush, 不 commit)
#   8. 尝试立即派发队头: _dispatch_ready_head → _dispatch_locked_head
#      如果派发成功且是自己的请求 → status=dispatched
#      如果派发失败 (有活跃 Run) → status=queued (排队等待)
#
# 事务说明: 本函数只 flush 不 commit, commit 由调用方 finalize_intake 负责.
#          这样可以让 finalize_intake 在 dispatched 场景下,
#          保证 Run 记录先持久化再投递 ARQ (避免 Worker 先启动却查不到 Run)
# =============================================================================
async def intake_request(
    *,
    db: AsyncSession,
    request_id: str,
    uid: str,
    agent_slug: str,
    thread_id: str,
    source: str = "chat",
    channel: str = "web",
    external_id: str | None = None,
    origin_metadata: dict | None = None,
    queue_policy: str = "enqueue",
    input_message: AgentRunInputMessage,
    agent_item: Any,
    agent_backend: Any,
    model_spec: str | None = None,
    tool_approval_mode: str | None = None,
    meta: dict | None = None,
) -> IntakeResult:
    """创建 request + Message，尝试立即派发。

    这是整个 AAP 消息投递流程的**队列大脑**——所有普通 Chat 请求都必须经过本函数的
    入队决策。它只做 flush 不 commit，事务提交由调用方 finalize_intake() 负责，
    这样可以保证 dispatched 场景下 Run 先持久化到 PostgreSQL 再投递 ARQ Worker。

    三队列策略对比:
        ┌──────────────┬─────────────────────────────┬──────────────────────────────┐
        │ queue_policy │ 有活跃 Run 时的行为          │ 有排队请求时的行为             │
        ├──────────────┼─────────────────────────────┼──────────────────────────────┤
        │ enqueue      │ 排队等待 (FIFO)              │ 排队等待 (FIFO)               │
        │ reject       │ 立即返回 rejected            │ 立即返回 rejected              │
        │ steer        │ 等当前 Run 结束后**优先**执行 │ 插队到队头 (steer 请求排最前)  │
        └──────────────┴─────────────────────────────┴──────────────────────────────┘

    幂等三层保障 (三次检查 + 嵌套事务):
        第一次检查 (Step 3): 不加锁 → 快速路径, 命中直接返回, 没命中走下面
        第二次检查 (Step 5): 加 Conversation 锁后 → 覆盖 Step 3 与 Step 4 之间的竞态窗口
        IntegrityError 恢复 (Step 10 except): 嵌套事务回滚 savepoint, 第三次查幂等

    事务安全说明:
        本函数全程用 db.begin_nested() 嵌套事务包裹写入 (Step 10), 即使 IntegrityError
        也不会污染外层事务, 可以安全地再查幂等或重新抛出异常。
        真正的 db.commit() 由 finalize_intake() → finalize_dispatch() 执行。

    参数：
        db:                   SQLAlchemy 异步会话（由调用方管理事务）。
        request_id:          客户端幂等 ID。
        uid:                  用户 ID（字符串）。
        agent_slug:           Agent slug。
        thread_id:            对话线程 ID。
        source:               入口来源标签。
        channel:              传输通道标签。
        external_id:          外部系统请求 ID（可选）。
        origin_metadata:      来源元数据字典。
        queue_policy:         排队策略（enqueue/reject/steer）。
        input_message:        解析后的输入消息。
        agent_item:           Agent ORM 对象。
        agent_backend:         Agent backend 实例。
        model_spec:           模型覆盖字符串（可选）。
        tool_approval_mode:    工具审批模式覆盖（可选）。
        meta:                 请求级元数据字典。

    返回：
        IntakeResult: 决策结果，status 为 queued/dispatched/rejected 之一。

    --- 代码位置 ---
    调用方：run_submission_service.submit_run_command():156
    下游：_dispatch_ready_head → _dispatch_locked_head
    """
    # =========================================================================
    # Step 1: 校验入口合法性 + 基础初始化
    # -------------------------------------------------------------------------
    # queue_policy 三种合法值: enqueue / reject / steer
    # steer 策略只允许主会话 (chat / channel) 使用, subagent / api 不能引导主 Run
    # =========================================================================
    policy = validate_queue_policy(queue_policy)                       # 白名单校验: 非法值直接抛 422
    if policy == "steer" and source not in {"chat", "channel"}:        # steer 策略入口限制
        raise HTTPException(status_code=422, detail="queue_policy 'steer' 仅支持主会话 Chat/Channel")
    meta = meta or {}                                                  # 兜底空 dict, 防止后续 .get() 报错
    uid_str = str(uid)                                                 # 统一转字符串 (兼容 UUID/int/str 传入)
    repo = AgentRunRequestRepository(db)                                # 初始化 Request 仓储 (本函数最常用的 DAO)

    # =========================================================================
    # Step 2: 定义幂等检查闭包 existing_intake_result()
    # -------------------------------------------------------------------------
    # 设计成闭包的好处: 捕获了 request_id / uid_str / agent_slug 等上下文参数,
    # 可以在 Step 3 (锁前)、Step 5 (锁后)、Step 10 (IntegrityError 后) 三处复用。
    # 这是"三次幂等检查"防并发竞态的核心抽象。
    # =========================================================================
    async def existing_intake_result() -> IntakeResult | None:
        """幂等查询: 相同 request_id 已存在时返回既有 IntakeResult, 不存在返回 None。"""
        existing = await repo.get_by_request_id(request_id)            # request_id 有唯一索引, 查询很快
        if not existing:                                               # 不存在 → 返回 None 让主流程继续
            return None
        # 已存在 → 做作用域校验 (防止 request_id 被恶意复用) 并构建既有 IntakeResult
        return await _build_existing_intake_result(
            repo=repo,
            request=existing,
            uid=uid_str,
            agent_slug=agent_slug,
            thread_id=thread_id,
            source=source,
            channel=channel,
            external_id=external_id,
            queue_policy=policy,
        )

    # =========================================================================
    # Step 3: 第一次幂等检查 —— 快速路径 (不加锁)
    # -------------------------------------------------------------------------
    # 大部分请求是正常的非重试请求, request_id 不存在 → 这一步返回 None, 继续往下走。
    # 但前端重试时, request_id 相同 → 命中 → 直接返回第一次的 IntakeResult,
    # 不再创建新 Request/Message, 实现了幂等。
    # 为什么不在这一步加锁? 因为加锁代价高 (排队等锁), 大部分请求不需要, 先查一次再说。
    # =========================================================================
    if result := await existing_intake_result():
        return result

    # =========================================================================
    # Step 4: 锁定 Conversation —— SELECT FOR UPDATE
    # -------------------------------------------------------------------------
    # 这是整个并发控制的核心。同一 (uid, agent_slug, thread_id) 三元组 = 同一个 Conversation
    # 并发请求对同一 Conversation 的操作必须串行化:
    #   - 请求 A 先到 → 拿到行锁 → 执行完整的 intake 流程 → 释放锁
    #   - 请求 B 同时到 → 等待 A 释放锁 → 拿到锁 → 此时 Step 5 的二次幂等检查会发现
    #     A 已经创建了相同 request_id 的 Request → 直接返回 A 的结果
    # 锁的范围: 只锁 Conversation 这一行, 不锁整个表, 不同 thread_id 的请求互不影响。
    # =========================================================================
    conversation = await _get_thread_conversation(
        db=db,
        uid=uid_str,
        agent_slug=agent_slug,
        thread_id=thread_id,
        lock=True,                                                     # ← 关键: 加 SELECT FOR UPDATE 行锁
    )

    # =========================================================================
    # Step 5: 第二次幂等检查 —— 锁后检查 (覆盖竞态窗口)
    # -------------------------------------------------------------------------
    # 竞态窗口 = Step 3 查幂等 与 Step 4 拿到锁 之间的时间差。
    # 假设 A/B 同时到达: 两者在 Step 3 都查不到 request_id → 都往下走 →
    # A 先拿到锁 → 执行 Step 6-10 创建 Request → 释放锁 →
    # B 拿到锁 → Step 5 再查一次 → 发现 A 已经创建了 → 直接返回 A 的结果。
    # 如果没有这个二次检查, A 和 B 都会创建 Request → request_id 唯一约束冲突 → IntegrityError。
    # =========================================================================
    if result := await existing_intake_result():
        return result

    # =========================================================================
    # Step 6: 查询当前队列状态 —— 3 条查询勾勒队列全貌
    # -------------------------------------------------------------------------
    # 这三条查询是后续所有决策的输入:
    #   existing_head:   队头 queued 请求 (FIFO 第一个) —— 判断是否有排队中请求
    #   active_run:       活跃 Run (pending/running/interrupted) —— 判断是否有 Run 在执行
    #   latest_run:       最新 chat/resume Run (任意状态) —— 判断线程是否被 interrupt 暂停
    # 注意: Conversation 锁已经持有, 这些查询不会看到其他事务的中间状态。
    # =========================================================================
    existing_requests = await repo.list_queued(                        # 查所有 queued 状态的 Request
        uid=uid_str,
        agent_slug=agent_slug,
        conversation_thread_id=thread_id,
    )
    existing_head = existing_requests[0] if existing_requests else None  # FIFO 队头 (第一个) 或 None

    active_run = await AgentRunRepository(db).get_active_run_by_thread_for_user(  # 查活跃 Run
        agent_slug=agent_slug,
        conversation_thread_id=thread_id,
        uid=uid_str,
    )
    # active_run.status ∈ {"pending", "running", "interrupted"}
    # pending = 刚创建还没被 Worker 取走
    # running = Worker 正在执行
    # interrupted = LangGraph interrupt (等人类审批/回答)

    latest_run = await AgentRunRepository(db).get_latest_chat_or_resume_run(  # 查最新 chat/resume Run
        uid=uid_str,
        agent_slug=agent_slug,
        conversation_thread_id=thread_id,
    )
    # latest_run 可能是 terminal 状态 (finished/error/cancelled) —— 用来判断线程是否已完成

    # =========================================================================
    # Step 7: 冲突检查 —— 3 种不允许入队的情况
    # -------------------------------------------------------------------------
    # 任何一个冲突条件命中 → 立即抛 HTTPException 返回给前端
    # =========================================================================
    if latest_run is not None and latest_run.status == "interrupted":  # 冲突 1: 线程在 interrupt 等待
        # LangGraph interrupt (如: 工具需要审批 / Agent 暂停等待用户回答)
        # 此时必须用户点"继续"→ 走 resume 路径, 不能发新消息入队
        raise _queue_conflict("run_interrupted", "线程正在等待用户回答或审批")

    # 冲突 2: steer 策略, 但当前 Run 不支持引导
    # steer 的本质是: 等当前 Run 结束后让新请求优先执行
    # 但有些 Run (比如正在处理非消息型任务) 是不可引导的 → 拒绝 steer
    if policy == "steer" and active_run is not None and not await _is_steerable_message_run(db=db, run=active_run):
        raise _queue_conflict("run_not_steerable", "当前运行不支持引导")

    # 冲突 3: 同一线程已经有一个 pending steer 请求
    # 多个 steer 请求排队没有意义 (steer 本身就是"插队"语义), 只允许一个 pending steer
    if policy == "steer" and await repo.get_pending_steer(
        uid=uid_str,
        agent_slug=agent_slug,
        conversation_thread_id=thread_id,
    ):
        raise _queue_conflict("steer_already_pending", "线程已有等待执行的引导请求")

    # =========================================================================
    # Step 8: 根据 queue_policy 决定请求的初始状态
    # -------------------------------------------------------------------------
    # 核心分支: reject_without_immediate_dispatch
    #   True  → 直接拒绝路径 (Step 12), 不创建 Run, 不入队
    #   False → 正常入队 + 尝试派发 (Step 9-11)
    #
    # 为什么 reject 策略要"先试派发再拒绝"?
    #   reject_without_immediate_dispatch = True 只表示"有活跃 Run 或队头存在"
    #   但如果没有活跃 Run 且队头就是自己 (理论上不会), reject 也应该正常派发
    #   实际逻辑是: reject 策略下, 只有"有活跃 Run 或已有队头"才立即拒绝
    # =========================================================================
    reject_without_immediate_dispatch = policy == "reject" and (active_run is not None or existing_head is not None)
    #                                       ↑ reject 策略 AND  (有活跃 Run    OR    有已排队头)
    #                                       → 两个条件同时满足才走直接拒绝

    if reject_without_immediate_dispatch:                              # 直接拒绝路径
        request_status = REQUEST_STATUS_REJECTED                       # Request ORM status = "rejected"
        delivery_status = DELIVERY_STATUS_REJECTED                     # Message ORM delivery_status = "rejected"
        input_payload = {}                                             # rejected 不存模型配置 (空 dict)
        # 此时不会 resolve_agent_run_config → 不查模型配置, 减少一次 DB 查询
    else:                                                              # 正常入队/可能立即派发
        request_status = REQUEST_STATUS_QUEUED                         # 初始状态 = "queued"
        delivery_status = DELIVERY_STATUS_QUEUED                       # Message delivery_status = "queued"
        # --- 解析模型配置: 三级 fallback 链 ---
        # 优先级: 前端传入 model_spec > Conversation 级持久化 model_spec > Agent 默认值
        # Conversation 级 model_spec 会在 Step 11 成功派发后 set_model_spec 持久化
        conversation_model_spec = (conversation.extra_metadata or {}).get("model_spec")
        requested_model_spec = (                                       # 选择入口级 or Conversation 级
            model_spec if isinstance(model_spec, str) and model_spec.strip() else conversation_model_spec
        )
        resolved_model_spec, resolved_tool_approval_mode = await resolve_agent_run_config(
            requested_model_spec, tool_approval_mode, agent_item, agent_backend, db
        )
        input_payload = {                                               # 固化到 Request ORM (Worker 启动时读取)
            "model_spec": resolved_model_spec,
            "tool_approval_mode": resolved_tool_approval_mode,
        }

    # =========================================================================
    # Step 9: 构建消息 metadata —— 附加来源信息到输入消息
    # -------------------------------------------------------------------------
    # 把 request_id / source / attachment_file_ids 等嵌入 AgentRunInputMessage.metadata
    # 这些 metadata 会持久化到 message 表, 便于事后审计和追踪
    # =========================================================================
    run_input_message = input_message.with_metadata(
        _build_message_metadata(request_id=request_id, source=source, input_message=input_message, meta=meta)
    )

    # =========================================================================
    # Step 10: 持久化 AgentRunRequest + Message —— 嵌套事务防并发竞态
    # -------------------------------------------------------------------------
    # 关键设计: async with db.begin_nested() —— 保存点 (savepoint)
    #   如果 IntegrityError 发生 (唯一约束冲突), 只会回滚到这个 savepoint,
    #   外层事务 (以及 Step 4 获取的 Conversation 锁) 不受影响, 可以安全地
    #   在 Step 10 之后再查一次幂等 (existing_intake_result).
    #   如果不用嵌套事务, IntegrityError 会导致整个事务被标记为 aborted,
    #   后续所有 SQL 都会失败, 连回滚重查都做不到.
    # =========================================================================
    try:
        async with db.begin_nested():                                   # 开启 savepoint, IntegrityError 可安全恢复

            # --- 10a: 附件绑定 (仅 queued/dispatched 时) ---
            # rejected 请求不绑定附件 —— 附件是用户上传的文件, rejected 了没必要浪费
            attachment_file_ids = _normalize_attachment_file_ids(meta.get("attachment_file_ids"))
            if not reject_without_immediate_dispatch and attachment_file_ids:
                # bind_attachments_to_request 内部会: 检查附件存在 → 检查未被使用 → 绑定到 Request
                bound_attachments = await ConversationRepository(db).bind_attachments_to_request(
                    conversation.id,                                    # Conversation 主键
                    request_id,                                          # 目标 Request ID
                    attachment_file_ids,                                 # 规范化后的附件 ID 列表
                )
                bound_ids = {str(item.get("file_id")) for item in bound_attachments}  # 已成功绑定的附件 ID set
                missing_ids = [file_id for file_id in attachment_file_ids if file_id not in bound_ids]  # 差集
                if missing_ids:                                          # 有未绑定附件 → 422, 提示哪些附件有问题
                    raise HTTPException(
                        status_code=422,
                        detail=f"附件不存在、已被使用或已被删除: {', '.join(missing_ids)}",
                    )

            # --- 10b: 创建 Message ORM —— 用户输入正文持久化 ---
            # delivery_status 字段追踪消息投递状态: queued → dispatched → consumed → ...
            persisted_message = await create_agent_run_input_message(
                db=db,
                conversation_id=conversation.id,
                request_id=request_id,
                input_message=run_input_message,
                delivery_status=delivery_status,                         # queued 或 rejected
            )

            # --- 10c: 创建 AgentRunRequest ORM —— 队列项核心记录 ---
            # status = queued 表示这个 Request 在 FIFO 队列中排队
            # 等队头的 Run 完成后, dispatch_next_request() 会把它变成 dispatched
            persisted_request = await repo.create(
                request_id=request_id,
                uid=uid_str,
                agent_slug=agent_slug,
                conversation_thread_id=thread_id,
                source=source,
                channel=channel,
                external_id=external_id,
                origin_metadata=origin_metadata,
                queue_policy=policy,
                input_message_id=persisted_message.id,                   # 关联 Step 10b 创建的 Message
                input_payload=input_payload,                             # 模型配置快照 (Worker 读取)
                status=request_status,                                   # queued 或 rejected
            )
    except IntegrityError:                                               # 唯一约束冲突 (request_id 被并发重复写入)
        # 竞态来源: Step 5 与 Step 10 之间, 有另一个并发事务也创建了相同 request_id
        # 嵌套事务 savepoint 已自动回滚, 外层事务完好 → 可以安全地再查一次幂等
        if result := await existing_intake_result():                     # 第三次幂等检查 (IntegrityError 恢复路径)
            return result                                                # 命中 → 返回对方创建的结果
        raise                                                            # 不是已知冲突 (比如 Conversation id 被改了) → 重新抛出

    # =========================================================================
    # Step 11: 尝试立即派发队头 —— _dispatch_ready_head
    # -------------------------------------------------------------------------
    # 进入条件: 不是"直接拒绝"路径 (reject_without_immediate_dispatch=False)
    # 这是把"刚入队"或"之前排队中"的请求变成 AgentRun 的关键一步.
    # _dispatch_ready_head → _dispatch_locked_head 是真正创建 AgentRun ORM 的地方.
    #
    # expected_request_id 参数:
    #   reject 策略: 传入自己的 request_id → 只允许派发自己 (防止把 reject 请求后面的 queued 请求派发了)
    #   其他策略: 传 None → 允许派发队头 (不一定是自己, 可能是之前排队的 steer 请求)
    # =========================================================================
    if not reject_without_immediate_dispatch:
        # 先把 Conversation 级 model_spec 持久化 (下次请求来可以复用)
        # steer 策略例外: 要等派发成功后再 set (因为 steer 要插队, 派发的可能是别人)
        if policy != "reject":
            await ConversationRepository(db).set_model_spec(conversation, resolved_model_spec)

        dispatched = await _dispatch_ready_head(
            db=db,
            uid=uid_str,
            agent_slug=agent_slug,
            thread_id=thread_id,
            conversation_id=conversation.id,
            workdir_path=await resolve_conversation_workdir_path(conversation=conversation, uid=uid_str, db=db),
            expected_request_id=request_id if policy == "reject" else None,
        )

        # ---- 分支 A: 派发成功, 且派发的是自己 ----
        if dispatched and dispatched.request_id == request_id:
            # reject 策略派发成功 → 也需要把 model_spec 持久化 (上面跳过了)
            if policy == "reject":
                await ConversationRepository(db).set_model_spec(conversation, resolved_model_spec)
            return IntakeResult(                                        # dispatched 终态: 请求立即执行, 返回 run_id
                request_id=request_id,
                status=REQUEST_STATUS_DISPATCHED,
                queue_policy=policy,
                message_id=persisted_message.id,
                thread_id=thread_id,
                run_id=dispatched.run_id,                               # ← 关键: 返回新建的 AgentRun ID, 前端可以用它订阅 SSE
            )

        # ---- 分支 B: reject 策略, 但派发失败 (说明有活跃 Run 或队头阻塞) ----
        # Step 11 进来时 reject_without_immediate_dispatch=False, 说明进入 Step 8 时
        # 判定"可以尝试派发" (没有活跃 Run + 没有队头). 但派发还是失败了 → 说明
        # 在 Step 8 和 Step 11 之间有并发变化 (另一个事务在锁释放瞬间创建了 Run/Request)
        # 此时把 persisted_request 改成 rejected, 不再排队
        if policy == "reject":
            persisted_request.status = REQUEST_STATUS_REJECTED           # 改 Request.status
            persisted_request.input_payload = {}                         # 清空 (rejected 不需要模型配置)
            persisted_request.updated_at = utc_now_naive()               # 更新 updated_at 时间戳
            persisted_message.delivery_status = DELIVERY_STATUS_REJECTED  # 同步改 Message.delivery_status
            await db.flush()                                             # flush 到 DB (还没 commit, 外层 finalize_intake 会 commit)
            return IntakeResult(
                request_id=request_id,
                status=REQUEST_STATUS_REJECTED,
                queue_policy=policy,
                message_id=persisted_message.id,
                thread_id=thread_id,
            )

    # =========================================================================
    # Step 12: reject 直接拒绝路径 —— Step 8 已判定 "有活跃 Run 或队头阻塞"
    # -------------------------------------------------------------------------
    # 此时 persisted_request.status / persisted_message.delivery_status
    # 在 Step 8 已经设为 REJECTED, Step 10 已经 flush 了.
    # 这里直接返回 rejected 状态即可.
    # =========================================================================
    if reject_without_immediate_dispatch:
        return IntakeResult(
            request_id=request_id,
            status=REQUEST_STATUS_REJECTED,
            queue_policy=policy,
            message_id=persisted_message.id,
            thread_id=thread_id,
        )

    # =========================================================================
    # Step 13: 正常排队路径 —— 派发失败, 请求在 FIFO 队列中等待
    # -------------------------------------------------------------------------
    # 触发条件 (同时满足):
    #   1. 不是 reject_without_immediate_dispatch  (没有活跃 Run + 没有队头阻塞)
    #   2. Step 11 _dispatch_ready_head 返回 None   (但还是没派发成功...)
    #   3. dispatched.request_id != request_id       (派发的是别人, 不是自己)
    #
    # 典型场景: FIFO 队列中已有 queued 请求, 新请求排到队尾 → Step 11 会派发队头
    # (可能是 steer 请求插队到前面了) → 新请求自己还在 queued → 走到这里返回 queued.
    #
    # queue_position: 查 FIFO 队内位置 (从 1 开始), 告诉前端排第几个.
    # 注意: 此时还是"锁内", queue_position 准确 (没有并发修改队列).
    # =========================================================================
    return IntakeResult(
        request_id=request_id,
        status=REQUEST_STATUS_QUEUED,
        queue_policy=policy,
        message_id=persisted_message.id,
        thread_id=thread_id,
        queue_position=await repo.get_queue_position(request_id),           # FIFO 队内位置 (1=队头, 2=第二...)
    )

    # =========================================================================
    # ⚠️ 事务还没 commit!
    # -------------------------------------------------------------------------
    # intake_request 全程只 flush, 不 commit.
    # 调用链:
    #   intake_request → 返回 IntakeResult (flush 已执行)
    #   finalize_intake → finalize_dispatch → db.commit() + enqueue_agent_run()
    #
    # 为什么不在这里 commit?
    #   如果 dispatched 场景下, commit 和 enqueue_agent_run 之间崩了:
    #   - Run 已持久化到 PostgreSQL
    #   - ARQ Worker 还没收到 job → Run 永远停在 pending
    #   - 但因为用了 request_id 幂等, 前端重试会命中已有 Run → 补一次 enqueue
    #   - finalize_dispatch 的"先 commit 后 enqueue"顺序保证了 Worker 启动后一定能查到 Run
    # ========================================================================


async def steer_queued_request(
    *,
    request_id: str,
    current_uid: str,
    db: AsyncSession,
) -> IntakeResult:
    """把普通 Chat 排队请求提升为下一条执行的 Steer。

    作用：前端在 Run 执行中需要插入紧急消息时，调用本函数把一条 queued 的普通 enqueue 请求
    升级为 steer 策略请求。升级后的请求会在当前 Run 结束后优先执行（在其他 enqueue 请求之前）。

    参数：
        request_id:   要升级的请求 ID。
        current_uid:  当前用户 ID（归属校验）。
        db:           SQLAlchemy 异步会话。

    返回：
        IntakeResult: 升级后的决策结果（queue_position 固定为 1，表示下一个）。

    抛出：
        HTTPException(404): 请求不存在或越权。
        HTTPException(409): 不满足 steer 条件（已有 pending steer / 当前 Run 不支持 steer 等）。

    --- 代码位置 ---
    调用方：agent_request_queue_router.py
    """
    repo = AgentRunRequestRepository(db)
    existing = await repo.get_by_request_id(request_id)                # 查找请求
    if existing is None or existing.uid != str(current_uid):           # 不存在或越权
        raise HTTPException(status_code=404, detail={"code": "request_not_found", "message": "请求不存在"})

    await _get_thread_conversation(                                    # 锁定 Conversation
        db=db,
        uid=existing.uid,
        agent_slug=existing.agent_slug,
        thread_id=existing.conversation_thread_id,
        lock=True,
    )

    request = await repo.lock_by_request_id(request_id)                # 再次锁定请求行
    if request is None or request.uid != str(current_uid):
        raise HTTPException(status_code=404, detail={"code": "request_not_found", "message": "请求不存在"})

    # 已升级的幂等路径
    if request.queue_policy == "steer" and request.status == REQUEST_STATUS_QUEUED:
        return await _build_existing_intake_result(
            repo=repo,
            request=request,
            uid=request.uid,
            agent_slug=request.agent_slug,
            thread_id=request.conversation_thread_id,
            source=request.source,
            channel=request.channel,
            external_id=request.external_id,
            queue_policy="steer",
        )

    # 前置条件检查：只能升级 queue_policy=enqueue、source=chat、status=queued 的请求
    if request.status != REQUEST_STATUS_QUEUED or request.queue_policy != "enqueue" or request.source != "chat":
        raise _queue_conflict("request_not_queued", "只有普通 Chat 排队请求可以升级为引导")

    # 同一线程不能同时有多个 steer
    pending_steer = await repo.get_pending_steer(
        uid=request.uid,
        agent_slug=request.agent_slug,
        conversation_thread_id=request.conversation_thread_id,
    )
    if pending_steer and pending_steer.request_id != request_id:
        raise _queue_conflict("steer_already_pending", "线程已有等待执行的引导请求")

    # 当前活跃 Run 必须支持 steer
    active_run = await AgentRunRepository(db).get_active_run_by_thread_for_user(
        uid=request.uid,
        agent_slug=request.agent_slug,
        conversation_thread_id=request.conversation_thread_id,
    )
    if active_run is None or not await _is_steerable_message_run(db=db, run=active_run):
        raise _queue_conflict("run_not_steerable", "当前运行不支持引导")

    # 执行升级：更新 queue_policy + 刷新时间
    request.queue_policy = "steer"
    request.updated_at = utc_now_naive()
    await db.flush()

    # 返回升级后的 IntakeResult（queue_position=1 表示下一个执行）
    return IntakeResult(
        request_id=request.request_id,
        status=request.status,
        queue_policy=request.queue_policy,
        message_id=request.input_message_id,
        thread_id=request.conversation_thread_id,
        queue_position=1,
    )


async def should_end_run_for_steer(run_id: str) -> bool:
    """判断当前 Chat Run 是否应在模型调用前让位给 Steer。

    作用：由 middleware 在模型调用前调用，检查是否有 steer 请求在等待。
    如果有且当前 Run 可被引导，则当前 Run 主动结束并让 steer 请求执行。

    参数：
        run_id: 当前 Run 的 ID。

    返回：
        bool: True 表示当前 Run 应让位。

    --- 代码位置 ---
    调用方：SteerMiddleware
    """
    async with pg_manager.get_async_session_context() as db:           # 自管会话
        run = await AgentRunRepository(db).get_run(run_id)              # 查找 Run
        if run is None or not await _is_steerable_message_run(db=db, run=run):  # 不存在或不可引导
            return False
        request = await AgentRunRequestRepository(db).get_pending_steer(  # 查有没有 pending steer
            uid=run.uid,
            agent_slug=run.agent_slug,
            conversation_thread_id=run.conversation_thread_id,
        )
        return request is not None                                     # 有 → 应让位


async def finalize_intake(
    *,
    db: AsyncSession,
    intake: IntakeResult,
    uid: str,
    workdir_path: str,
    materialize_managed: bool = False,
) -> None:
    """调用方在 intake_request 后提交事务，并条件性将派发的 run 投入 ARQ。

    作用：intake_request 只做 flush 不做 commit，finalize_intake 负责提交事务，
    然后根据 intake.status 决定是否需要投递 ARQ Worker（仅 dispatched 时需要）。

    参数：
        db:                   SQLAlchemy 异步会话（与 intake_request 同一个）。
        intake:               intake_request 返回的决策结果。
        uid:                  用户 ID 字符串。
        workdir_path:         工作目录相对路径。
        materialize_managed:  是否需要物化 managed 模式的目录。

    --- 代码位置 ---
    调用方：run_submission_service.submit_run_command():179
    """
    # 如果已派发 → 走 finalize_dispatch 路径
    dispatch = (
        DispatchResult(
            request_id=intake.request_id,
            run_id=intake.run_id,
            uid=str(uid),
            workdir_path=workdir_path,
            materialize_managed=materialize_managed,
        )
        if intake.status == REQUEST_STATUS_DISPATCHED and intake.run_id  # 必须是 dispatched 且有 run_id
        else None
    )

    if dispatch:
        await finalize_dispatch(db=db, dispatch=dispatch)               # 提交 + 物化 + ARQ 投递
        return

    # queued / rejected 路径：直接 commit（不需要 ARQ 投递）
    await db.commit()
    if materialize_managed:                                            # managed 目录仍需要物化
        ensure_bound_user_workdir(str(uid), workdir_path)


async def finalize_dispatch(
    *,
    db: AsyncSession,
    dispatch: DispatchResult,
) -> None:
    """提交事务并物化 Workdir，随后才把已创建的 run 投递给 ARQ。

    作用：关键的顺序保障——必须先 commit，确保 AgentRun 记录持久化到 PostgreSQL，
    然后再投递 ARQ（Worker 启动后能查到 run）。

    参数：
        db:       SQLAlchemy 异步会话。
        dispatch: DispatchResult（来自 finalize_intake 构造）。

    --- 代码位置 ---
    调用方：finalize_intake():408
    """
    await db.commit()                                                  # 先提交事务（run 必须持久化）
    if dispatch.materialize_managed:                                   # managed 模式物化目录
        ensure_bound_user_workdir(dispatch.uid, dispatch.workdir_path)
    await enqueue_agent_run(dispatch.run_id)                           # 再投递 ARQ Worker


async def dispatch_next_request(
    *,
    uid: str,
    agent_slug: str,
    thread_id: str,
) -> str | None:
    """派发线程队头请求（链路阶段 4 —— FIFO 串行执行闭环）。

    作用：在某个 Run 完成后，自动派发队列中下一个请求。
    也供 recover_pending_dispatches 在 Worker 重启后恢复使用。

    为什么需要本函数？
      串行执行模型下，同一 (uid, agent_slug, thread_id) 三元组同时只能有一个
      running 的 Run（PG 唯一约束保障）。当前 Run 终态后，必须有人把下一个排队请求
      取出来变成新的 AgentRun 并投到 ARQ 队列——本函数就是干这个的"接力棒"。

      run_worker.process_agent_run() 的 finally 块调本函数 →
        本函数 enqueue_agent_run() →
        回到 ARQ 队列 →
        下一个 Run 的 process_agent_run() 开始 →
        执行完 finally 块又调 dispatch_next_request() →
        ... 如此循环直到队列为空。

    与 intake_request 中的 _dispatch_ready_head 的区别：
      本函数**自管会话**（不依赖调用方传入 db），因为它是从 process_agent_run 的
      finally 块中独立被调用的（没有外层事务上下文）。

    执行步骤（自管事务）：
      Step 1:  SELECT FOR UPDATE 锁 Conversation（同一 thread 的请求必须串行化派发）
      Step 2:  归属校验（uid + agent_slug 必须匹配）
      Step 3:  解析 Workdir 绑定（managed 模式需要物化目录）
      Step 4:  检查活跃 Run（pending 则直接补 ARQ 投递，queued 则正常派发队头）
      Step 5:  commit 事务 → enqueue_agent_run(run_id) 投 ARQ

    参数：
        uid:         用户 ID 字符串。
        agent_slug:  Agent slug。
        thread_id:   对话线程 ID。

    返回：
        str | None:  成功派发返回 AgentRun ID，无队头返回 None。

    --- 代码位置 ---
    调用方：
      - run_worker.process_agent_run()  finally 块（completed 且无 cleanup pending 时调）
      - recover_pending_dispatches()   （Worker 启动恢复 pending Run 时调）
    下游：
      - enqueue_agent_run()             → ARQ Redis 队列
    """
    run_id = None                                                      # 派发结果 run_id
    workdir_path = None                                                # 工作目录路径
    materialize_managed = False                                        # 是否需要物化

    # --- Step 1: 自管事务（整个派发过程在独立事务中） ---
    async with pg_manager.get_async_session_context() as db:
        # 锁定 Conversation（SELECT FOR UPDATE）
        conversation = await ConversationRepository(db).lock_conversation_by_thread_id(thread_id)
        if not _conversation_matches(conversation, uid=uid, agent_slug=agent_slug):  # 归属校验
            return None

        # 解析 Workdir 绑定
        workdir_path, project = await resolve_conversation_workdir_binding(
            conversation=conversation,
            uid=str(uid),
            db=db,
        )
        materialize_managed = project.directory_mode == "managed"

        # 检查是否仍有活跃 Run（可能恢复扫描期间其他 Worker 已接手）
        active_run = await AgentRunRepository(db).get_active_run_by_thread_for_user(
            uid=str(uid),
            agent_slug=agent_slug,
            conversation_thread_id=thread_id,
        )
        if active_run:                                                 # 有活跃 Run → 不派发
            if active_run.status == "pending":                         # 但如果 pending（未投递 ARQ）
                run_id = active_run.id                                 # → 直接用它（ARQ 投递可能丢失）
        else:
            # 没有活跃 Run → 正常派发队头
            dispatch = await _dispatch_ready_head(
                db=db,
                uid=str(uid),
                agent_slug=agent_slug,
                thread_id=thread_id,
                conversation_id=conversation.id,
                workdir_path=workdir_path,
                materialize_managed=materialize_managed,
            )
            if dispatch:
                run_id = dispatch.run_id                               # 记录派发结果

    # --- Step 2: 事务已提交，物化目录 + 投递 ARQ ---
    if run_id:
        if not workdir_path:                                           # Workdir 缺失异常保护
            raise RuntimeError(f"Conversation {thread_id} 缺少 Workdir 绑定，无法派发 Run")
        if materialize_managed:                                        # 物化 managed 目录
            ensure_bound_user_workdir(str(uid), workdir_path)
        await enqueue_agent_run(run_id)                                # 投递 ARQ Worker
        return run_id
    return None


async def recover_pending_dispatches() -> None:
    """恢复 pending 投递及 completed hook 留下的 ready 队列。

    作用：进程重启后的恢复入口。扫描所有有 pending Run 或 queued Request 的作用域，
    并发调 dispatch_next_request 让它们重新进入执行流程。

    场景：Worker 重启后，PostgreSQL 里可能有 status=pending 的 Run（已创建但 ARQ 投递丢失）
    或 status=queued 的 Request（Worker 崩溃时未来得及派发）。

    --- 代码位置 ---
    调用方：server/utils/lifespan.py startup
    """
    async with pg_manager.get_async_session_context() as db:
        # 收集所有有 pending Run 的作用域
        pending_result = await db.execute(
            select(AgentRun.uid, AgentRun.agent_slug, AgentRun.conversation_thread_id).where(
                AgentRun.status == "pending"
            )
        )
        # 收集所有有 queued Request 的作用域
        scopes_result = await db.execute(
            select(
                AgentRunRequest.uid,
                AgentRunRequest.agent_slug,
                AgentRunRequest.conversation_thread_id,
            )
            .where(AgentRunRequest.status == REQUEST_STATUS_QUEUED)
            .distinct()
        )
        # 合并两个集合（tuple 形式便于去重）
        scopes = {tuple(row) for row in pending_result.all()}
        scopes.update(tuple(row) for row in scopes_result.all())

    # 并发恢复所有作用域（每个作用域独立事务）
    recovered = await asyncio.gather(
        *(
            dispatch_next_request(uid=uid, agent_slug=agent_slug, thread_id=thread_id)
            for uid, agent_slug, thread_id in scopes
        ),
        return_exceptions=True,                                        # 单个失败不影响整体
    )
    for result in recovered:
        if isinstance(result, BaseException):                          # 异常记录日志
            logger.error(f"Failed to recover pending run scope: {result}")
            continue
        run_id = result
        if run_id:                                                     # 恢复成功
            logger.info(f"Recovered pending run or queue: {run_id}")


async def cancel_queued_request(
    *,
    request_id: str,
    current_uid: str,
    db: AsyncSession,
) -> str:
    """取消一个 queued 请求；已 dispatched 的不可取消。

    作用：用户想取消排队中的请求时调用。已派发的请求需要通过 Run 取消接口。
    为了防止与 SteerMiddleware 的安全点竞争，Steer 请求在有活跃 Run 时拒绝取消。

    参数：
        request_id:   要取消的请求 ID。
        current_uid:  当前用户 ID。
        db:           SQLAlchemy 异步会话。

    返回：
        str: 最终状态字符串（通常是 "cancelled"）。

    抛出：
        HTTPException(404): 请求不存在或越权。
        HTTPException(409): 已派发请用 Run 取消 / Steer 进行中不能取消。

    --- 代码位置 ---
    调用方：agent_request_queue_router.py
    """
    repo = AgentRunRequestRepository(db)
    existing = await repo.get_by_request_id(request_id)                # 查找请求
    if existing is None or existing.uid != str(current_uid):           # 不存在或越权
        raise HTTPException(status_code=404, detail="请求不存在")

    await _get_thread_conversation(                                    # 锁定 Conversation（SELECT FOR UPDATE）
        db=db,
        uid=existing.uid,
        agent_slug=existing.agent_slug,
        thread_id=existing.conversation_thread_id,
        lock=True,
    )

    request = await repo.lock_by_request_id(request_id)                # 锁定请求行
    if request is None or request.uid != str(current_uid):
        raise HTTPException(status_code=404, detail="请求不存在")

    # 已派发 → 走 Run 取消接口
    if request.status == REQUEST_STATUS_DISPATCHED:
        raise HTTPException(
            status_code=409,
            detail={
                "code": "request_already_dispatched",
                "message": "请求已派发，请通过 run 取消接口取消正在进行的运行",
                "run_id": request.dispatched_run_id,
            },
        )

    # 已是终态 → 直接返回
    if request.status in REQUEST_TERMINAL_STATUSES:
        return request.status

    # Steer 在有活跃 Run 时不能取消（避免与 middleware 安全点竞争）
    if request.queue_policy == "steer":
        active_run = await AgentRunRepository(db).get_active_run_by_thread_for_user(
            uid=request.uid,
            agent_slug=request.agent_slug,
            conversation_thread_id=request.conversation_thread_id,
        )
        if active_run is not None:
            raise _queue_conflict("steer_in_progress", "引导已等待当前运行结束，暂时不能取消")

    # 执行取消：更新状态 + 时间戳
    request.status = REQUEST_STATUS_CANCELLED
    request.updated_at = utc_now_naive()
    await db.flush()
    return REQUEST_STATUS_CANCELLED


async def get_request(*, db: AsyncSession, request_id: str, uid: str) -> dict | None:
    """按 request_id 查询请求（含 uid 归属校验）。

    参数：
        db:           SQLAlchemy 异步会话。
        request_id:   要查询的请求 ID。
        uid:          当前用户 ID（归属校验）。

    返回：
        dict | None:  Request ORM 对象的 dict 视图，不存在或越权返回 None。

    --- 代码位置 ---
    调用方：agent_request_queue_router.py
    """
    repo = AgentRunRequestRepository(db)
    request = await repo.get_by_request_id(request_id)
    if not request or request.uid != str(uid):
        return None
    return request.to_dict()


async def get_thread_queue_snapshot(*, db: AsyncSession, uid: str, agent_slug: str, thread_id: str) -> dict:
    """读取队列请求与最小状态投影。

    作用：获取某对话线程的队列快照，包括所有排队请求和队列整体状态。

    参数：
        db:         SQLAlchemy 异步会话。
        uid:        用户 ID。
        agent_slug: Agent slug。
        thread_id:  对话线程 ID。

    返回：
        dict: 包含 requests 列表和 queue 状态投影的字典。

    --- 代码位置 ---
    调用方：agent_request_queue_router.py
    """
    await _get_thread_conversation(db=db, uid=uid, agent_slug=agent_slug, thread_id=thread_id)  # 归属校验
    repo = AgentRunRequestRepository(db)
    items = await repo.list_queued(uid=str(uid), agent_slug=agent_slug, conversation_thread_id=thread_id)  # 所有 queued

    # 批量查询消息内容（用于前端展示预览）
    message_ids = [request.input_message_id for request in items if request.input_message_id is not None]
    contents: dict[int, str] = {}
    if message_ids:
        result = await db.execute(select(Message.id, Message.content).where(Message.id.in_(message_ids)))
        contents = {row[0]: row[1] for row in result.all()}

    # 构建请求列表（带位置和内容）
    requests = []
    for position, request in enumerate(items, start=1):
        data = request.to_dict()
        if request.input_message_id is not None:
            data["content"] = contents.get(request.input_message_id, "")  # 消息内容预览
        data["queue_position"] = position                                # 队内位置
        requests.append(data)

    # 获取队列整体状态投影
    status, metadata = await _get_queue_state(
        db=db,
        uid=str(uid),
        agent_slug=agent_slug,
        thread_id=thread_id,
        head=items[0] if items else None,                                # 队头（可能为 None）
    )
    return {"requests": requests, "queue": {"status": status, **metadata}}


async def continue_thread_queue(
    *,
    db: AsyncSession,
    uid: str,
    agent_slug: str,
    thread_id: str,
) -> DispatchResult:
    """在同一事务内确认 paused 状态并派发 FIFO 队头。

    作用：当队列处于 paused 状态（最新 Run failed/cancelled 且早于队头请求）时，
    人工继续派发。与 dispatch_next_request 不同的是本函数在**同一事务**内完成，
    因为它需要先确认 paused 状态再派发。

    参数：
        db:         SQLAlchemy 异步会话（调用方传入，同一事务）。
        uid:        用户 ID。
        agent_slug: Agent slug。
        thread_id:  对话线程 ID。

    返回：
        DispatchResult: 派发结果。

    抛出：
        HTTPException(409): 队列不处于 paused 状态（run_active / run_interrupted / queue_empty）。

    --- 代码位置 ---
    调用方：agent_request_queue_router.py
    """
    conversation = await _get_thread_conversation(                     # 锁定 Conversation
        db=db,
        uid=uid,
        agent_slug=agent_slug,
        thread_id=thread_id,
        lock=True,
    )
    repo = AgentRunRequestRepository(db)
    head = await repo.get_queue_head(                                  # 获取队头
        uid=str(uid),
        agent_slug=agent_slug,
        conversation_thread_id=thread_id,
    )
    if not head:                                                       # 队列为空
        raise _queue_conflict("queue_empty", "队列为空")

    status, _ = await _get_queue_state(                                # 获取当前队列状态
        db=db,
        uid=str(uid),
        agent_slug=agent_slug,
        thread_id=thread_id,
        head=head,
    )
    if status == "running":                                            # 有活跃 Run
        raise _queue_conflict("run_active", "线程已有正在执行的运行")
    if status == "interrupted":                                        # 有 Run 在 interrupt
        raise _queue_conflict("run_interrupted", "线程正在等待用户回答或审批")
    if status != "paused":                                             # 不是 paused
        raise _queue_conflict("queue_not_paused", "当前队列不需要人工继续")

    # 派发队头
    workdir_path, project = await resolve_conversation_workdir_binding(
        conversation=conversation,
        uid=str(uid),
        db=db,
    )
    dispatched = await _dispatch_locked_head(
        db=db,
        head=head,
        uid=str(uid),
        agent_slug=agent_slug,
        thread_id=thread_id,
        conversation_id=conversation.id,
        workdir_path=workdir_path,
        materialize_managed=project.directory_mode == "managed",
    )
    if dispatched:
        return dispatched

    # 派发失败（竞态：其他 Worker 已接手）
    active_run = await AgentRunRepository(db).get_active_run_by_thread_for_user(
        uid=str(uid),
        agent_slug=agent_slug,
        conversation_thread_id=thread_id,
    )
    if active_run:
        raise _queue_conflict("run_active", "线程已有正在执行的运行")
    raise _queue_conflict("queue_not_paused", "当前队列状态已变化")


async def stream_request_events(
    *,
    request_id: str,
    uid: str,
    db_session_factory,
) -> AsyncIterator[str]:
    """Request SSE：发送 queued 心跳、位置变化，dispatched 时发送 run_created 并结束。

    作用：客户端在 queued 时订阅本 SSE 端点，实时追踪排队位置变化。
    当请求被派发时发送 run_created 事件（含 run_id 和 stream_url），客户端随后切换到 Run SSE。

    参数：
        request_id:         要订阅的请求 ID。
        uid:                当前用户 ID（归属校验）。
        db_session_factory: SQLAlchemy 会话工厂（自管会话轮询）。

    产出：
        SSE 事件流：
        - queued 事件：位置变化时发送 {"position": N}
        - heartbeat：SSE_HEARTBEAT_SECONDS 间隔
        - run_created：派发时发送 {"run_id": ..., "stream_url": ...}
        - cancelled/rejected：终态事件
        - error：请求不存在

    --- 代码位置 ---
    调用方：agent_request_queue_router.py → GET /api/agent/requests/{request_id}/events
    """
    started_at = utc_now_naive()                                       # SSE 连接开始时间
    last_heartbeat_ts = started_at                                     # 上次心跳时间
    last_position = -1                                                 # 上次上报的排队位置

    try:
        while True:
            async with db_session_factory() as db:                     # 自管会话（每次迭代独立事务）
                repo = AgentRunRequestRepository(db)
                request = await repo.get_by_request_id(request_id)      # 查询请求
                if not request or request.uid != str(uid):             # 不存在或越权
                    yield format_sse({"request_id": request_id, "message": "请求不存在"}, event="error")
                    return

                if request.status == REQUEST_STATUS_DISPATCHED:        # 已派发 → 发送 run_created 并结束
                    yield format_sse(
                        {
                            "request_id": request_id,
                            "run_id": request.dispatched_run_id,
                            "stream_url": f"/api/agent/runs/{request.dispatched_run_id}/events",
                        },
                        event="run_created",
                    )
                    return

                if request.status in REQUEST_TERMINAL_STATUSES:        # 终态 → 发送终态事件并结束
                    yield format_sse(
                        {"request_id": request_id, "status": request.status},
                        event=request.status,
                    )
                    return

                # queued 状态：查询当前排队位置（O(1) COUNT 查询）
                position = await repo.get_queue_position_for(request)
                if position != last_position:                           # 位置变化 → 上报
                    last_position = position
                    yield format_sse(
                        {"request_id": request_id, "status": REQUEST_STATUS_QUEUED, "position": position},
                        event=REQUEST_STATUS_QUEUED,
                    )

            # 心跳检查
            now = utc_now_naive()
            if (now - last_heartbeat_ts).total_seconds() >= SSE_HEARTBEAT_SECONDS:
                yield format_heartbeat()                                # 发送注释心跳（防代理超时）
                last_heartbeat_ts = now

            # 超时保护
            if (now - started_at).total_seconds() >= SSE_MAX_CONNECTION_MINUTES * 60:
                return

            await asyncio.sleep(SSE_POLL_INTERVAL_SECONDS)             # 轮询间隔
    except asyncio.CancelledError:                                      # 客户端断开 → 正常退出
        return


def _queue_conflict(code: str, message: str) -> HTTPException:
    """构造 409 Conflict 的快捷方法。

    参数：
        code:    机器可读的冲突代码（如 "run_interrupted"）。
        message: 人类可读的冲突描述。

    返回：
        HTTPException(409)。
    """
    return HTTPException(status_code=409, detail={"code": code, "message": message})


async def _build_existing_intake_result(
    *,
    repo: AgentRunRequestRepository,
    request: AgentRunRequest,
    uid: str,
    agent_slug: str,
    thread_id: str,
    source: str,
    channel: str,
    external_id: str | None,
    queue_policy: str,
) -> IntakeResult:
    """为已存在的 AgentRunRequest 构建 IntakeResult（含作用域校验）。

    作用：幂等检查时，如果找到已存在的 request，需要校验其作用域（uid/agent_slug/thread_id/source/channel/external_id/queue_policy）
    是否与当前请求一致。不一致 → 409 request_id_conflict。

    参数：
        repo:            AgentRunRequestRepository 实例（带会话）。
        request:         已存在的 AgentRunRequest ORM 对象。
        uid:             当前请求的 uid（字符串）。
        agent_slug:      当前请求的 agent_slug。
        thread_id:       当前请求的 thread_id。
        source:          当前请求的 source。
        channel:         当前请求的 channel。
        external_id:     当前请求的 external_id。
        queue_policy:    当前请求的 queue_policy。

    返回：
        IntakeResult: 已存在请求的决策结果视图。

    抛出：
        HTTPException(409): 作用域不匹配。
    """
    # 构建期望作用域元组
    expected_scope = (str(uid), agent_slug, thread_id, source, channel, external_id, queue_policy)
    # 构建实际作用域元组
    actual_scope = (
        request.uid,
        request.agent_slug,
        request.conversation_thread_id,
        request.source,
        request.channel,
        request.external_id,
        request.queue_policy,
    )
    if actual_scope != expected_scope:                                  # 不一致 → 冲突
        raise _queue_conflict("request_id_conflict", "request_id 已用于其他请求作用域")

    # 构建返回结果（queued 时查排队位置）
    return IntakeResult(
        request_id=request.request_id,
        status=request.status,
        queue_policy=request.queue_policy,
        message_id=request.input_message_id,
        thread_id=request.conversation_thread_id,
        run_id=request.dispatched_run_id,
        queue_position=await repo.get_queue_position(request.request_id)
        if request.status == REQUEST_STATUS_QUEUED
        else None,
    )


def _build_message_metadata(
    *, request_id: str, source: str, input_message: AgentRunInputMessage, meta: dict
) -> dict[str, Any]:
    """构建 Message.extra_metadata：request_id + source + raw_message + 附加上下文。

    作用：把请求级上下文写入 Message.extra_metadata，便于后续追踪和调试。

    参数：
        request_id:      请求 ID。
        source:          入口来源。
        input_message:   解析后的输入消息。
        meta:            请求级 metadata 字典。

    返回：
        dict: 要写入 Message.extra_metadata 的完整字典。
    """
    metadata: dict[str, Any] = {"request_id": request_id}             # 基础：request_id
    if source:
        metadata["source"] = source                                     # 入口来源
    if channel := meta.get("channel"):
        metadata["channel"] = channel                                   # 传输通道
    if raw_message := input_message.raw_message():                     # 原始消息 JSON（调试用）
        metadata["raw_message"] = raw_message
    if attachment_file_ids := meta.get("attachment_file_ids"):          # 附件 ID 列表
        metadata["attachment_file_ids"] = attachment_file_ids
    if isinstance(meta.get("agent_invocation_meta"), dict):             # 外部 Agent 调用元数据
        metadata["agent_invocation_meta"] = meta["agent_invocation_meta"]
    if meta.get("tool_approval_mode") is not None:                      # 工具审批模式
        metadata["tool_approval_mode"] = meta["tool_approval_mode"]
    return metadata


def _normalize_attachment_file_ids(value: object) -> list[str]:
    """规范化请求附件 ID，保持原始顺序并去重。

    作用：从 meta 中提取 attachment_file_ids 并规范化。

    参数：
        value: meta.get("attachment_file_ids") 的值（可能不是 list）。

    返回：
        list[str]: 去重后的附件 ID 列表。
    """
    if not isinstance(value, list):                                    # 不是 list → 返回空
        return []
    normalized: list[str] = []
    seen: set[str] = set()
    for file_id in value:
        current = str(file_id).strip()                                 # 转字符串 + 去空格
        if current and current not in seen:                             # 去重 + 过滤空字符串
            seen.add(current)
            normalized.append(current)                                  # 保持原始顺序
    return normalized


async def _is_steerable_message_run(*, db: AsyncSession, run: AgentRun) -> bool:
    """确认 Run 正在运行且来自支持 Steer 的消息入口。

    作用：判断某个 Run 是否可以被 Steer 请求抢占。
    条件：run 状态为 running、run_type 为 chat、来源是 chat 或 channel。

    参数：
        db:    SQLAlchemy 异步会话。
        run:   AgentRun ORM 对象。

    返回：
        bool: True 表示可被引导。
    """
    if run.status != "running" or run.run_type != "chat":              # 必须 running + chat 类型
        return False
    request = await AgentRunRequestRepository(db).get_by_request_id(run.request_id)  # 查原始 Request
    return request is not None and request.source in {"chat", "channel"}  # 来源必须是 chat/channel


async def _get_thread_conversation(
    *,
    db: AsyncSession,
    uid: str,
    agent_slug: str,
    thread_id: str,
    lock: bool = False,
):
    """获取 Conversation 并做归属校验（可选加行锁）。

    作用：队列系统所有操作的前置校验。确保 Conversation 存在、未删除、归属当前用户和 Agent。

    参数：
        db:         SQLAlchemy 异步会话。
        uid:        用户 ID（字符串）。
        agent_slug: Agent slug。
        thread_id:  对话线程 ID。
        lock:       是否加行锁（SELECT FOR UPDATE），入队/取消等写操作需要。

    返回：
        Conversation ORM 对象。

    抛出：
        HTTPException(404): Conversation 不存在或归属不匹配。
    """
    repo = ConversationRepository(db)
    conversation = (
        await repo.lock_conversation_by_thread_id(thread_id)            # 加行锁版本
        if lock
        else await repo.get_conversation_by_thread_id(thread_id)        # 普通查询版本
    )
    if _conversation_matches(conversation, uid=uid, agent_slug=agent_slug):  # 归属校验
        return conversation
    raise HTTPException(status_code=404, detail="对话线程不存在")


def _conversation_matches(conversation, *, uid: str, agent_slug: str) -> bool:
    """线程归属校验：存在、未删除、归属当前用户与 agent。

    参数：
        conversation: Conversation ORM 对象（可能为 None）。
        uid:          用户 ID 字符串。
        agent_slug:   Agent slug。

    返回：
        bool: True 表示归属匹配。
    """
    return (
        conversation is not None
        and conversation.uid == str(uid)                                # 用户归属
        and conversation.status != "deleted"                             # 未删除
        and conversation.agent_id == agent_slug                          # Agent 归属
    )


async def _get_queue_state(
    *,
    db: AsyncSession,
    uid: str,
    agent_slug: str,
    thread_id: str,
    head: AgentRunRequest | None,
) -> tuple[str, dict]:
    """基于队头、active run 与最新顶层 run 派生队列状态。

    作用：从多个数据源综合判断队列当前处于什么状态，供调度逻辑决定是否可以派发。

    状态机：
      idle        → 队列为空，无活跃 Run
      running     → 有活跃 Run，正在执行
      interrupted → 最新 Run 在 interrupt，等待用户决策
      paused      → 最新 Run failed/cancelled 且早于队头请求，需要人工 continue
      ready       → 无活跃 Run，队头请求可以被派发

    参数：
        db:         SQLAlchemy 异步会话。
        uid:        用户 ID。
        agent_slug: Agent slug。
        thread_id:  对话线程 ID。
        head:       当前队头 AgentRunRequest（可能为 None）。

    返回：
        tuple[str, dict]: (状态字符串, 状态元数据字典)。
        元数据含 paused_reason / blocking_run_id / can_continue。
    """
    if head is None:                                                    # 队列为空 → idle
        return "idle", {"paused_reason": None, "blocking_run_id": None, "can_continue": False}

    run_repo = AgentRunRepository(db)
    # 查活跃 Run（含 subagent scope 的 runtime_scope_id）
    active_run = await run_repo.get_active_run_by_runtime_scope_for_user(uid=str(uid), runtime_scope_id=thread_id)
    if active_run:                                                      # 有活跃 Run → running
        return "running", {"paused_reason": None, "blocking_run_id": None, "can_continue": False}

    # 查最新顶层 Run（判断是否 interrupt 或 paused）
    latest_run = await run_repo.get_latest_chat_or_resume_run(
        uid=str(uid), agent_slug=agent_slug, conversation_thread_id=thread_id
    )
    if latest_run and latest_run.status == "interrupted":               # interrupt → 等待用户
        return "interrupted", {
            "paused_reason": None,
            "blocking_run_id": latest_run.id,
            "can_continue": False,
        }

    # Sanity check：终态 Run 必须有 finished_at
    if latest_run and latest_run.status in {"failed", "cancelled"} and latest_run.finished_at is None:
        raise RuntimeError(f"Terminal run {latest_run.id} is missing finished_at")

    # paused 判断：最新 Run failed/cancelled 且早于队头创建时间
    if latest_run and latest_run.status in {"failed", "cancelled"} and head.created_at <= latest_run.finished_at:
        return "paused", {
            "paused_reason": latest_run.status,                         # failed / cancelled
            "blocking_run_id": latest_run.id,                           # 阻塞的 Run ID
            "can_continue": True,                                       # 可以人工 continue
        }

    # 正常可派发状态
    return "ready", {"paused_reason": None, "blocking_run_id": None, "can_continue": False}


async def _dispatch_ready_head(
    *,
    db: AsyncSession,
    uid: str,
    agent_slug: str,
    thread_id: str,
    conversation_id: int,
    workdir_path: str,
    materialize_managed: bool = False,
    expected_request_id: str | None = None,
) -> DispatchResult | None:
    """只在 ready 状态派发 FIFO 队头。

    作用：先查队头，再用 _get_queue_state 判断是否 ready，是则调 _dispatch_locked_head 派发。
    不提交事务（由调用方 finalize_dispatch 负责）。

    参数：
        db:                  SQLAlchemy 异步会话。
        uid:                 用户 ID。
        agent_slug:          Agent slug。
        thread_id:           对话线程 ID。
        conversation_id:     Conversation 主键（加速查询）。
        workdir_path:        工作目录路径。
        materialize_managed: 是否需要物化 managed 目录。
        expected_request_id: 仅当队头是此 request_id 时才派发（reject 策略使用）。

    返回：
        DispatchResult | None: 成功派发返回结果，无队头或状态不对返回 None。
    """
    repo = AgentRunRequestRepository(db)
    head = await repo.get_queue_head(                                   # 查队头请求
        uid=uid,
        agent_slug=agent_slug,
        conversation_thread_id=thread_id,
    )
    if not head:                                                        # 无队头
        return None
    if expected_request_id is not None and head.request_id != expected_request_id:  # reject 策略：队头不是自己
        return None

    # 判断队列状态
    status, _ = await _get_queue_state(
        db=db,
        uid=uid,
        agent_slug=agent_slug,
        thread_id=thread_id,
        head=head,
    )
    if status != "ready":                                               # 非 ready → 不能派发
        return None

    # 执行实际派发
    return await _dispatch_locked_head(
        db=db,
        head=head,
        uid=uid,
        agent_slug=agent_slug,
        thread_id=thread_id,
        conversation_id=conversation_id,
        workdir_path=workdir_path,
        materialize_managed=materialize_managed,
    )


async def _dispatch_locked_head(
    *,
    db: AsyncSession,
    head: AgentRunRequest,
    uid: str,
    agent_slug: str,
    thread_id: str,
    conversation_id: int,
    workdir_path: str,
    materialize_managed: bool = False,
) -> DispatchResult | None:
    """将已锁定的 queued 队头转换为 AgentRun，不提交事务。

    作用：实际的派发逻辑。创建 AgentRun ORM 记录（status=pending），
    同时更新 Message.run_id 和 AgentRunRequest 状态为 dispatched。
    使用嵌套事务包裹，IntegrityError（同一线程已有活跃 Run）时安全回滚。

    参数：
        db:                  SQLAlchemy 异步会话。
        head:                队头 AgentRunRequest（必须已锁定 Conversation）。
        uid:                 用户 ID。
        agent_slug:          Agent slug。
        thread_id:           对话线程 ID。
        conversation_id:     Conversation 主键。
        workdir_path:        工作目录路径。
        materialize_managed: 是否需要物化 managed 目录。

    返回：
        DispatchResult | None: 成功派发返回结果，IntegrityError 时返回 None。
    """
    repo = AgentRunRequestRepository(db)
    run_repo = AgentRunRepository(db)
    run_id = str(uuid.uuid4())                                          # 生成新的 Run UUID
    try:
        async with db.begin_nested():                                   # 嵌套事务（IntegrityError 可安全回滚）
            # 创建 AgentRun ORM 记录（status=pending）
            await run_repo.create_run(
                run_id=run_id,
                conversation_thread_id=thread_id,
                runtime_scope_id=thread_id,
                agent_slug=agent_slug,
                uid=uid,
                request_id=head.request_id,
                input_payload=head.input_payload or {},                  # 存储模型/审批配置
                source=head.source,
                channel=head.channel,
                external_id=head.external_id,
                origin_metadata=head.origin_metadata,
                conversation_id=conversation_id,
                run_type="chat",                                         # 普通 chat 类型
                input_message_id=head.input_message_id,
            )
            # 关联 Message → Run（更新 run_id + delivery_status）
            msg = await db.get(Message, head.input_message_id)
            if msg:
                msg.run_id = run_id                                     # 绑定到新 Run
                msg.delivery_status = DELIVERY_STATUS_DISPATCHED         # 消息状态也更新
            await db.flush()
            # 更新 AgentRunRequest → dispatched（标记已派发）
            await repo.mark_dispatched(head.request_id, run_id=run_id)
    except IntegrityError as exc:                                        # 唯一约束冲突
        cause = getattr(exc.orig, "__cause__", None)
        constraint_name = getattr(exc.orig, "constraint_name", None) or getattr(cause, "constraint_name", None)
        # 如果是 "每个线程只能有一个活跃 Run" 的约束冲突 → 正常竞态，返回 None
        if constraint_name != "uq_agent_runs_one_active_per_thread":
            raise                                                       # 其他约束冲突 → 重新抛出
        logger.info(f"Dispatch conflict for request {head.request_id}, keeping queued")
        return None

    # 成功 → 返回 DispatchResult（后续由 finalize_dispatch 提交事务并投递 ARQ）
    return DispatchResult(
        request_id=head.request_id,
        run_id=run_id,
        uid=uid,
        workdir_path=workdir_path,
        materialize_managed=materialize_managed,
    )