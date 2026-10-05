"""ARQ Worker 核心模块 —— Run 执行引擎

【在 ARQ 消费链路中的角色】
本模块是 ARQ Worker 的唯一业务入口，属于整条链路的【阶段 1 / 阶段 3 / 阶段 5】：

  阶段 1: WorkerSettings + _worker_startup/_worker_shutdown —— 进程生命周期管理
  阶段 3: process_agent_run —— 主消费循环（从 ARQ Redis 队列取任务 → 执行 LangGraph → 落库 + 事件流）
  阶段 5: _reconcile_agent_run_leases_forever —— 后台自治协程（收敛过期 lease + 恢复 pending dispatch）

完整链路（跨文件）：
  Web API 侧 → agent_request_queue_service.intake_request → finalize_dispatch
              → agent_run_service.enqueue_agent_run
              → ARQ Redis 队列 【阶段 2 结束】
              → run_worker.process_agent_run 【阶段 3 开始 —— 本模块主入口】
              → 执行结束 finally 块 → agent_request_queue_service.dispatch_next_request 【阶段 4】
              → 回到 ARQ 队列 → 下个 Run 的 process_agent_run

文件结构概览（按链路顺序排列）：
  --- 基础设施层 ---
  - RetryableRunError / RuntimeCleanupPendingError / NonRetryableRunError: 异常分类
  - RunContext: 三层取消监控（Redis Pub/Sub + PG 兜底 + 心跳续租）
  - ChunkedEventWriter: loading 事件批量缓冲 + 节流 flush
  - TerminalTransition: 终态转换结果封装

  --- 状态机层（CAS lease 保障并发安全）---
  - mark_run_running:   queued → running（CAS 抢占 lease，入场券）
  - renew_run_lease:    心跳续租（每 30s 调一次，防 Worker 崩溃后被抢占）
  - release_run_lease_for_retry: 可重试异常时释放 lease 让 ARQ 重试
  - mark_run_terminal:  统一终态转换（CAS + 后代 subagent 收敛）

  --- Runtime 管理层 ---
  - _validate_run_workdir_binding: Conversation → Workdir 归属校验（安全闸门）
  - persist_run_manifest: write-once 固化运行清单（重试复用，保证可复现）
  - _release_runtime_if_idle / _require_runtime_cleanup: sandbox runtime 串行回收

  --- 执行层 ---
  - _consume_stream_with_cancel: 可取消的 async generator 消费（asyncio.wait + FIRST_COMPLETED）
  - process_agent_run: 【★ 主入口】ARQ job handler（11 步执行流程，见函数 docstring）

  --- 后台自治层 ---
  - reconcile_expired_run_leases:  扫描过期 lease，收回 queued 让别的 Worker 重试
  - reconcile_pending_runtime_cleanups: 清理标记了 cleanup pending 但上一轮失败的 Run
  - _reconcile_agent_run_leases_forever:  永不停歇的周期收敛协程（30s 一轮）

  --- Worker 配置 ---
  - WorkerSettings:  ARQ 配置类（functions=[process_agent_run], max_tries=2, job_timeout=1h）
  - _worker_startup: 启动钩子（初始化连接池 + schema 校验 + 启动时 reconcile + 启动后台协程）
  - _worker_shutdown: 关闭钩子（cancel 后台协程 + 关闭 Redis/PG 连接池）

调用入口：
  - server/worker_main.py 导入 WorkerSettings，ARQ 框架自动启动 Worker。
  - agent_run_service.enqueue_agent_run() → ARQ Redis 队列 → 回调 process_agent_run(ctx, run_id)
  - agent_request_queue_service.dispatch_next_request() → 同上

下游调用（process_agent_run 执行期间）：
  1. chat_service.stream_agent_chat() / stream_agent_resume() —— LangGraph 流式执行
  2. run_queue_service.append_run_stream_event() —— Redis Stream 事件流（前端 EventSource 拉取）
  3. AgentRunRepository —— Run 状态持久化（mark_running / set_terminal_status）
  4. sandbox.provider.release() —— sandbox runtime 清理
  5. agent_request_queue_service.dispatch_next_request() —— 终态后派发同线程下一个排队请求
"""

from __future__ import annotations

import asyncio  # 异步并发：stream 消费、取消监控、心跳续租
import json  # LangGraph stream 输出按行 JSON 解析
import os  # 读取 AAP_JOB_TIMEOUT_SECONDS 环境变量
import time  # ChunkedEventWriter 的 flush 节流时间戳
import uuid  # 生成 WORKER_ID 和每次 attempt 的 owner token
from dataclasses import dataclass, field  # TerminalTransition / RunContext / ChunkedEventWriter
from datetime import datetime  # reconcile_expired_run_leases 的 now 参数

from arq.worker import RetryJob  # 标记可重试的 ARQ 异常
from sqlalchemy import select, text  # SQL 查询 + pg_advisory_xact_lock runtime cleanup 锁
from sqlalchemy.exc import OperationalError  # DB 连接异常判定为可重试
from aap.agents.backends.paths import runtime_workdir_path  # 拼装 sandbox runtime 的工作目录绝对路径
from aap.agents.backends.sandbox.provider import get_sandbox_provider  # 获取 sandbox 提供者做 runtime 清理
from aap.agents.mcp.service import ensure_builtin_mcp_servers_in_db  # Worker 启动时确保内置 MCP server 入库
from aap.agents.skills.service import init_builtin_skills  # Worker 启动时初始化内置 skill
from aap.config.runtime import lite_mode_enabled  # lite 模式跳过知识库 schema 检查
from aap.repositories.agent_run_repository import TERMINAL_RUN_STATUSES, AgentRunRepository  # Run 状态机操作
from aap.services.agent_request_queue_service import (  # Worker 终态后派发同线程下一个排队请求
    dispatch_next_request,
    recover_pending_dispatches,
)
from aap.services.agent_run_manifest_service import build_run_manifest_result, compute_manifest_fingerprint  # 运行清单固化
from aap.services.chat_service import get_agent_state_view, stream_agent_chat, stream_agent_resume  # LangGraph 执行 & 状态快照
from aap.services.input_message_service import restore_chat_input_message  # 从 Message.extra_metadata 恢复 chat 输入
from aap.services.run_queue_service import (  # Redis 事件/取消/健康检查
    RUN_RECONCILIATION_SECONDS,
    WORKER_HEALTH_INTERVAL_SECONDS,
    WORKER_HEALTH_KEY,
    WORKER_RECONCILIATION_HEALTH_KEY,
    WORKER_RECONCILIATION_HEALTH_TTL_SECONDS,
    append_run_stream_event,
    clear_cancel_signal,
    get_redis_client,
    has_cancel_signal,
    publish_cancel_signal,
    wait_for_cancel_signal,
)
from aap.services.workdir_service import (  # Conversation → 工作目录路径解析 & 授权绑定
    AuthorizedWorkdir,
    resolve_authorized_workdir,
    resolve_conversation_workdir_path,
)
from aap.storage.postgres.manager import pg_manager  # 异步 DB session 上下文管理器
from aap.storage.postgres.models_business import AgentRun, Conversation, Message, User  # ORM 模型
from aap.storage.redis import get_arq_redis_settings  # ARQ Worker 连接 Redis 的配置
from aap.utils.auth_utils import AuthUtils  # Worker 启动前校验安全密钥
from aap.utils.logging_config import logger  # 结构化日志
from aap.utils.thread_utils import extract_thread_id  # 从 stream chunk 提取子线程 thread_id

LOADING_FLUSH_INTERVAL_MS = 100  # 流式 loading 事件批量 flush 的最小时间间隔
LOADING_FLUSH_MAX_CHARS = 512  # 流式 loading 事件批量 flush 的最大字符数
RUN_CANCEL_POLL_SECONDS = 0.2  # Redis cancel signal 轮询间隔（秒）—— 用于低延迟取消
RUN_DURABLE_CANCEL_POLL_SECONDS = 1.0  # PostgreSQL cancel_requested 状态轮询间隔 —— 作为 Redis 的 durable 兜底
RUN_LEASE_SECONDS = 120  # Run lease 时长（秒）—— Worker 需在租期内续租，否则会被其他 Worker 抢占
RUN_HEARTBEAT_SECONDS = 30  # 心跳续租间隔（秒）—— 必须 < RUN_LEASE_SECONDS
SUPPORTED_RUN_TYPES = {"chat", "resume", "subagent"}  # process_agent_run 支持的 run_type
WORKER_ID = f"worker-{uuid.uuid4().hex}"  # 进程级别稳定的 Worker 身份标识（进程生命周期内不变）
_RECONCILIATION_TASK_KEY = "agent_run_reconciliation_task"  # ARQ ctx 中用于存放后台 reconciliation asyncio.Task 的 key


class RetryableRunError(RetryJob):
    """RetryJob 子类：抛出后 ARQ 会对当前 job 进行重试。

    用途：worker 内部判断异常可恢复（DB 瞬断、网络超时等）时抛出，
    让 ARQ 调度下一次 attempt（受 WorkerSettings.max_tries 限制）。
    定义位置：run_worker.py:95
    调用位置：process_agent_run 尾部可重试异常分支（run_worker.py:1335）
    """


class RuntimeCleanupPendingError(RetryJob):
    """RetryJob 子类：表示根 Run 已终态但 sandbox runtime 尚未完成持久清理。

    用途：_require_runtime_cleanup() 在 runtime 清理失败或仍被其他 Run 占有时抛出，
    让 ARQ 稍后重试（预期由 reconcile_pending_runtime_cleanups 接管完成清理后再重试）。
    定义位置：run_worker.py:99
    调用位置：_require_runtime_cleanup（run_worker.py:341）
    """


class NonRetryableRunError(Exception):
    """普通 Exception：表示 Run 的输入/上下文已非法，重试无意义。

    用途：校验 Run 的 Conversation、runtime_scope、subagent 创建者关系失败时抛出。
    此类异常不会被 ARQ 重试——直接将 Run 标记为 failed。
    定义位置：run_worker.py:103
    调用位置：_validate_run_workdir_binding 内多处 raise
    """


async def _validate_run_workdir_binding(run: AgentRun) -> AuthorizedWorkdir:
    """在执行器边界验证持久 Run 的 Conversation、执行树与 Workdir 归属。

    这是 Worker 开始执行 LangGraph 前的最后一道安全闸门，防止：
      1. Run.conversation_id 与实际 thread_id 查到的 Conversation 不一致
      2. chat/resume Run 误用了非自己 thread_id 的 runtime_scope
      3. subagent Run 脱离了创建者（父 Run）的执行树范围
      4. sandbox workdir 授权不匹配（跨 project 访问）

    Args:
        run: 待执行的 AgentRun ORM 实例（必须已持久化）

    Returns:
        AuthorizedWorkdir: resolve_authorized_workdir 解析出的工作目录授权绑定

    Raises:
        NonRetryableRunError: 任何归属校验失败时抛出（不可重试，Run 直接 failed）

    调用位置：process_agent_run 内（run_worker.py:937）
    下游调用：workdir_service.resolve_authorized_workdir（按 thread_id+uid 查 project）
              AgentRunRepository.get_subagent_run_with_creator（subagent 父子关系）
    """
    async with pg_manager.get_async_session_context() as db:  # 开启独立 DB 事务做归属查询
        binding = await resolve_authorized_workdir(  # 根据 thread_id + uid 解析 project 与 workdir 路径
            thread_id=str(run.conversation_thread_id),
            uid=str(run.uid),
            db=db,
        )
        if int(binding.conversation_id) != int(run.conversation_id):  # Run.conversation_id 与 thread_id 查到的不一致 → 数据错乱
            raise NonRetryableRunError("AgentRun 的 Conversation 身份不一致")

        persisted_scope = str(run.runtime_scope_id or "").strip()  # runtime_scope_id 是 sandbox runtime 的隔离键
        if not persisted_scope:  # runtime_scope 为空 → 上游创建 Run 时漏填
            raise NonRetryableRunError("AgentRun 缺少 runtime scope")
        if run.run_type in {"chat", "resume"} and persisted_scope != str(run.conversation_thread_id):  # chat/resume 必须使用自己的 thread_id 作 scope
            raise NonRetryableRunError(f"{str(run.run_type).capitalize()} AgentRun 的 runtime scope 非法")

        if run.run_type == "subagent":  # subagent 的 scope 必须落在父 Run 的执行树里
            creator_id = str(run.created_by_run_id or "").strip()  # created_by_run_id 指向创建这个 subagent 的父 Run
            if not creator_id:  # subagent 没有父 Run → 非法
                raise NonRetryableRunError("SubAgent Run 缺少创建者")
            repo = AgentRunRepository(db)  # 查询父子关系
            execution_pair = await repo.get_subagent_run_with_creator(  # 原子查询：父 Run + 当前 Run，带执行树范围约束
                uid=str(run.uid),
                created_by_run_id=creator_id,
                run_id=str(run.id),
            )
            if execution_pair is None:  # 查不到 → subagent 父子关系在 DB 中不存在
                raise NonRetryableRunError("SubAgent Run 的线程关系非法")
            creator_run, _persisted_run = execution_pair  # 解包：父 Run 和当前 Run
            if creator_run.run_type not in {"chat", "resume"}:  # 父 Run 必须是 chat/resume（不能是另一个 subagent 的 subagent，执行树只允许两层）
                raise NonRetryableRunError("SubAgent Run 的创建者非法")
            creator_binding = await resolve_authorized_workdir(  # 查父 Run 的 workdir 授权
                thread_id=str(creator_run.conversation_thread_id),
                uid=str(run.uid),
                db=db,
            )
            if (  # 三重校验：scope 相同 + Conversation 匹配 + project 相同
                persisted_scope != str(creator_run.runtime_scope_id)  # subagent 的 scope 必须与父 Run 的 scope 完全相同
                or int(creator_binding.conversation_id) != int(creator_run.conversation_id)  # 父 Run Conversation 一致性
                or creator_binding.project_id != binding.project_id  # 父 Run 与 subagent 必须在同一个 project
            ):
                raise NonRetryableRunError("SubAgent Run 的 runtime scope 不属于创建者执行树")
    return binding  # 校验通过，返回授权绑定给调用方使用


@dataclass(frozen=True)
class TerminalTransition:
    """mark_run_terminal() 的返回值：描述一次 Run 终态转换的结果。

    Attributes:
        status: 终态后的持久化状态字符串（"completed" / "failed" / "cancelled" / "interrupted"），
                若状态未改变（已经是终态）则为当前状态
        changed: 本次调用是否真正改变了 Run 状态。False 表示 Run 已被其他 Worker 先行终止

    使用位置：process_agent_run 的 _finish_run / _finish_user_cancel 返回值，
             以及 finally 块中判断是否需要派发下一个排队请求
    """
    status: str | None  # 终态后的持久化状态
    changed: bool  # 是否真正改变了状态


@dataclass
class RunContext:
    """Run 执行期的运行时上下文：取消信号、心跳续租、执行期追踪。

    RunContext 在 process_agent_run 入口处创建，贯穿整个 LangGraph stream 消费期。
    它同时维护三层取消监控：
      1. _watch_cancel_signal  —— Redis Pub/Sub 低延迟取消（0.2s 轮询）
      2. _watch_durable_cancel —— PostgreSQL cancel_requested 状态兜底（1.0s 轮询）
      3. _heartbeat_lease      —— 30s 心跳续租，续租失败 → 设置 lease_lost=True → 自动取消

    所有取消信号最终汇聚到 cancel_event: asyncio.Event，
    _consume_stream_with_cancel() 通过 wait_cancelled() 等待该事件中断 stream。

    Attributes:
        run_id: 被执行的 AgentRun 主键
        worker_id: 本次 attempt 的 owner token（格式："{WORKER_ID}:{uuid4.hex}"）
        cancel_event: asyncio.Event，任意取消源触发后 set()
        _watch_task / _durable_cancel_task / _heartbeat_task: 三个后台协程 task 句柄
        lease_lost: 心跳续租失败时置 True，表示 Run 已被其他 Worker 抢占

    定义位置：run_worker.py:158
    调用位置：process_agent_run 中 `run_ctx = RunContext(...)` → run_ctx.start()
    """
    run_id: str  # 被执行的 AgentRun 主键（字符串形式）
    worker_id: str  # 本次 attempt 的 owner token，格式："{WORKER_ID}:{uuid4.hex}"
    cancel_event: asyncio.Event = field(default_factory=asyncio.Event)  # 汇聚所有取消源的事件
    _watch_task: asyncio.Task | None = None  # Redis 低延迟取消监听协程
    _durable_cancel_task: asyncio.Task | None = None  # PostgreSQL 兜底取消监听协程
    _heartbeat_task: asyncio.Task | None = None  # 心跳续租协程
    lease_lost: bool = False  # 续租失败标记，置 True 后 cancel_event 也会被 set

    async def start(self) -> None:
        """启动三个后台协程。必须在 LangGraph stream 开始消费前调用。"""
        if self._watch_task is None:  # 仅启动一次（幂等）
            self._watch_task = asyncio.create_task(self._watch_cancel_signal())  # Redis 低延迟取消轮询
        if self._durable_cancel_task is None:  # 仅启动一次
            self._durable_cancel_task = asyncio.create_task(self._watch_durable_cancel())  # PG 兜底取消轮询
        if self._heartbeat_task is None:  # 仅启动一次
            self._heartbeat_task = asyncio.create_task(self._heartbeat_lease())  # 30s 续租心跳

    async def close(self) -> None:
        """关闭所有后台协程。在 finally 块中调用，确保不泄漏 task。"""
        tasks = [  # 收集所有非 None 的 task
            task for task in (self._watch_task, self._durable_cancel_task, self._heartbeat_task) if task is not None
        ]
        for task in tasks:  # 逐个发送 cancel 信号
            task.cancel()
        if tasks:  # 等待所有 task 完成（含被 cancel 的）
            await asyncio.gather(*tasks, return_exceptions=True)  # return_exceptions=True 防止 CancelledError 传播
        self._watch_task = None  # 清空句柄，允许再次 start（虽然本进程生命周期内不会重启同一个 Run）
        self._durable_cancel_task = None
        self._heartbeat_task = None

    async def wait_cancelled(self) -> None:
        """阻塞直到 cancel_event 被 set。被 _consume_stream_with_cancel 用来中断 stream。"""
        await self.cancel_event.wait()  # 纯阻塞，直到取消事件触发

    async def is_cancelled(self) -> bool:
        """主动查询当前是否已取消。供 stream 消费循环的边界检查使用。

        优先检查 cancel_event 缓存，然后主动查询 DB 和 Redis（双重确认）。
        """
        if self.cancel_event.is_set():  # 快速路径：已被某个后台协程 set 过
            return True
        if await _is_cancel_requested(self.run_id):  # 主动查 PostgreSQL cancel_requested 状态
            self.cancel_event.set()  # 查到了 → set 事件让其他等待者也能感知
            return True
        if await has_cancel_signal(self.run_id):  # 主动查 Redis cancel signal key 是否存在
            self.cancel_event.set()
            return True
        return False  # 三重检查均未发现取消

    async def _watch_cancel_signal(self) -> None:
        """Redis 低延迟取消轮询协程（RUN_CANCEL_POLL_SECONDS=0.2s 间隔）。

        通过 run_queue_service.wait_for_cancel_signal 轮询 Redis key，
        一旦发现 cancel 信号立即 set cancel_event。
        """
        while not self.cancel_event.is_set():  # 循环直到取消或被 close
            cancelled = await wait_for_cancel_signal(  # 轮询 Redis，timeout 内没等到返回 False
                self.run_id,
                poll_timeout_seconds=RUN_CANCEL_POLL_SECONDS,  # 0.2s 间隔
            )
            if cancelled:  # Redis 中存在 cancel signal
                self.cancel_event.set()  # 触发取消
                return

    async def _watch_durable_cancel(self) -> None:
        """低频轮询 PostgreSQL，确保 Redis 丢信号时取消仍然 fail-closed。

        与 _watch_cancel_signal（0.2s 轮询 Redis）互补，_watch_durable_cancel
        以 1.0s 间隔直接查询 AgentRun.cancel_requested 列。在 Redis 短暂不可用
        或 cancel signal 意外丢失时，这个兜底机制保证 Run 最终仍会被取消。
        DB 查询异常时直接 set cancel_event（fail-closed：宁可停也不要继续跑）。
        """
        while not self.cancel_event.is_set():  # 循环直到取消或被 close
            try:
                cancelled = await _is_cancel_requested(self.run_id)  # 查 PG cancel_requested 状态
            except Exception:  # DB 异常 → fail-closed：假设最坏情况（已被取消）
                logger.error(f"Failed to read durable AgentRun cancellation: run={self.run_id}", exc_info=True)
                self.cancel_event.set()  # 直接触发取消，安全第一
                return
            else:
                if cancelled:  # PG 确认已取消
                    self.cancel_event.set()
                    return
            try:
                await asyncio.wait_for(  # 阻塞 RUN_DURABLE_CANCEL_POLL_SECONDS=1.0s，同时响应 cancel_event
                    self.cancel_event.wait(),
                    timeout=RUN_DURABLE_CANCEL_POLL_SECONDS,
                )
            except TimeoutError:  # 1s 到点 → 再次循环查询
                continue

    async def _heartbeat_lease(self) -> None:
        """30s 心跳续租协程。续租失败 → lease_lost=True + cancel_event.set()。

        作用：
        1. 持续告诉系统"我（这个 worker）还活着，Run 由我持有"
        2. 如果续租失败（lease 已过期被其他 worker 抢走），立即取消自己的执行
        防止僵尸 worker 继续操作一个已经被抢占的 Run。
        """
        while not self.cancel_event.is_set():  # 循环直到取消或被 close
            await asyncio.sleep(RUN_HEARTBEAT_SECONDS)  # 30s 间隔，必须 < RUN_LEASE_SECONDS(120s)
            if self.cancel_event.is_set():  # sleep 期间如果被其他协程取消了，直接退出
                return
            try:
                renewed = await renew_run_lease(self.run_id, self.worker_id)  # 续租，owner token 必须匹配
            except Exception:  # DB 异常 → 保守处理
                logger.error(f"Failed to renew AgentRun lease: run={self.run_id}", exc_info=True)
                renewed = False  # 续租视为失败
            if not renewed:  # 续租失败 → lease 已被其他 worker 抢占或已终态
                self.lease_lost = True  # 标记 lease 丢失，供 CancelledError 处理分支识别
                self.cancel_event.set()  # 触发取消，停止执行
                return


_ALL_THREADS = object()  # ChunkedEventWriter.flush 的哨兵参数，表示刷新所有线程的缓冲区


@dataclass
class _ThreadBuffer:
    """ChunkedEventWriter 内部每个 thread_id 对应的 loading 事件缓冲区。

    Attributes:
        items: 待发布的 loading chunk 列表（累计到阈值后一次性 flush）
        chars: items 中所有 content/reasoning_content 的总字符数，用于阈值判断
        last_flush: 上次 flush 的单调时间戳，用于时间间隔阈值判断
    """
    items: list[dict] = field(default_factory=list)  # 累计的 loading chunks
    chars: int = 0  # chunks 中总字符数
    last_flush: float = field(default_factory=time.monotonic)  # 上次 flush 的时间戳


class ChunkedEventWriter:
    """流式 loading 事件的批量缓冲写入器。

    LangGraph 在推理过程中产生大量短 loading chunk（每 token 一条），
    若每条都单独调 append_run_stream_event 会导致 Redis 带宽和 SSE 推送压力剧增。
    ChunkedEventWriter 以 thread_id 为 key 缓冲这些 chunk，按时间间隔和字符数阈值
    批量 flush 到 Redis，同时保证 tool_call 事件立即 flush（不能丢）。

    设计要点：
    - 多线程隔离：每个 subagent thread 有独立缓冲区
    - 双阈值：时间（100ms）+ 字符数（512 字符），任一达到即 flush
    - 优先级：tool_call 事件立即 flush（flush_loading_chunk_immediately）

    Attributes:
        run_id: 所属 AgentRun 主键
        thread_id: 主对话 thread_id（subagent chunk 会有不同的 thread_id）
        interval_seconds: flush 最小时间间隔（默认 0.1s）
        max_chars: flush 最大累计字符数（默认 512）
        thread_buffers: {thread_id: _ThreadBuffer} 映射

    定义位置：run_worker.py:337
    调用位置：process_agent_run 中创建 → stream 消费循环中 append → finally 中 flush
    """
    def __init__(self, run_id: str, thread_id: str | None, interval_ms: int = 100, max_chars: int = 512):
        self.run_id = run_id  # 所属 Run 主键
        self.thread_id = thread_id  # 主对话 thread_id（subagent chunk 会覆盖）
        self.interval_seconds = interval_ms / 1000  # ms → s，flush 时间间隔
        self.max_chars = max_chars  # flush 字符数阈值
        self.thread_buffers: dict[str | None, _ThreadBuffer] = {}  # 按 thread_id 隔离的缓冲区

    def _target_thread_id(self, thread_id: str | None = None) -> str | None:
        """解析 chunk 应归属的 thread_id：优先用 chunk 自带的，否则用构造函数传入的。"""
        return thread_id or self.thread_id  # chunk 中的 thread_id 优先，fallback 到主 thread_id

    async def append(self, chunk: dict, *, thread_id: str | None = None):
        """添加一个 loading chunk 到对应线程的缓冲区，可能触发立即 flush。

        触发 flush 的条件（满足任一）：
        1. chunk 是 tool_call 事件（立即 flush，不能丢）
        2. 距上次 flush 的时间 ≥ interval_seconds
        3. 累计字符数 ≥ max_chars
        """
        target_thread_id = self._target_thread_id(thread_id or extract_thread_id(chunk))  # 确定归属线程
        buffer = self.thread_buffers.setdefault(target_thread_id, _ThreadBuffer())  # 获取或创建该线程缓冲区
        buffer.items.append(chunk)  # 追加 chunk
        buffer.chars += _loading_chunk_size(chunk)  # 累加字符数（用于阈值判断）

        if _flush_loading_chunk_immediately(chunk):  # tool_call → 立即 flush，用户需要实时看到
            await self.flush(target_thread_id)
            return
        if (time.monotonic() - buffer.last_flush) >= self.interval_seconds or buffer.chars >= self.max_chars:  # 时间或字符数达标
            await self.flush(target_thread_id)

    async def flush(self, thread_id: str | None | object = _ALL_THREADS):
        """将指定线程（或所有线程）缓冲区的 loading 事件批量推送到 Redis。"""
        if thread_id is _ALL_THREADS:  # 哨兵值 → 刷新所有线程缓冲区
            for target_thread_id in list(self.thread_buffers):  # list() 避免迭代时修改
                await self.flush(target_thread_id)
            return

        buffer = self.thread_buffers.get(thread_id)  # 获取指定线程缓冲区
        if not buffer or not buffer.items:  # 空缓冲区 → 跳过
            return
        await _append_run_event_best_effort(  # 批量推送（best-effort，失败不阻断 DB 状态）
            self.run_id,
            "messages",  # 事件类型：messages（loading 流）
            {"items": buffer.items},  # payload：所有累计的 chunks
            thread_id=thread_id,
        )
        buffer.items = []  # 清空缓冲区
        buffer.chars = 0
        buffer.last_flush = time.monotonic()  # 更新 flush 时间戳


async def _release_runtime_if_idle(run: AgentRun) -> bool:
    """在 PostgreSQL cleanup fence 内串行销毁根 execution runtime。

    这是 sandbox runtime 清理的核心函数。它使用两层并发控制：
      1. pg_advisory_xact_lock  —— 同一 (uid, runtime_scope_id) 范围内只有一个事务能进入清理
      2. AgentRun.with_for_update —— 在行级锁内检查 runtime_cleanup_pending 和其他 Run 占用情况

    只有当以下条件同时满足时才真正释放 runtime：
      - Run.runtime_cleanup_pending 为 True（标记需要清理）
      - 同一 runtime_scope_id 下没有其他非终态的 Run（说明 sandbox 真的空闲了）

    Args:
        run: 需要清理 runtime 的 AgentRun（根 Run，不是 subagent）

    Returns:
        True  → runtime 清理成功（或本来就不需要清理）
        False → runtime 暂不能清理（同一 scope 下还有活跃 Run）

    Raises:
        RuntimeError: Run/Conversation 身份不匹配等数据一致性问题（不应发生）

    调用位置：_require_runtime_cleanup（run_worker.py:436）
              reconcile_pending_runtime_cleanups（后台周期性收敛）
    """
    if run.run_type == "subagent":  # subagent 不拥有 sandbox runtime，由根 Run 统一清理
        return False
    runtime_scope_id = str(getattr(run, "runtime_scope_id", None) or run.conversation_thread_id)  # 隔离键：runtime_scope_id 或 fallback 到 conversation_thread_id
    async with pg_manager.get_async_session_context() as db:  # 清理必须在事务内完成
        await db.execute(  # 会话级 advisory lock：同一 (uid, scope) 范围串行化清理
            text("SELECT pg_advisory_xact_lock(hashtext(:lock_key))"),
            {"lock_key": f"aap-runtime-cleanup:{run.uid}:{runtime_scope_id}"},  # lock key 包含 uid 确保跨用户隔离
        )
        current = await db.scalar(select(AgentRun).where(AgentRun.id == run.id).with_for_update())  # 行级锁：独占这个 Run
        if current is None:  # Run 已被删除（极端情况）
            raise RuntimeError(f"Run {run.id} 不存在，不能确认 runtime cleanup Owner")
        if not current.runtime_cleanup_pending:  # 已清理过了 → 直接返回成功
            return True
        result = await db.execute(  # 检查同一 scope 下是否还有其他活跃 Run
            select(AgentRun.id)
            .where(
                AgentRun.runtime_scope_id == runtime_scope_id,  # 同 scope
                AgentRun.id != current.id,  # 排除自己
                AgentRun.status.notin_(TERMINAL_RUN_STATUSES),  # 非终态
            )
            .limit(1)  # 只要找到一个就够了
        )
        if result.scalar_one_or_none() is not None:  # 还有活跃 Run → sandbox 暂不能释放
            return False
        conversation = await db.scalar(select(Conversation).where(Conversation.id == current.conversation_id))  # 查 Conversation 拿 workdir 路径
        if conversation is None or conversation.uid != str(current.uid):  # Conversation 一致性校验
            raise RuntimeError(f"Run {run.id} 的 Conversation 身份不一致")
        workdir_path = await resolve_conversation_workdir_path(  # 解析 Conversation 对应的工作目录路径
            conversation=conversation,
            uid=str(current.uid),
            db=db,
        )
        await asyncio.to_thread(  # sandbox.release 是阻塞 IO（可能涉及 Docker/SSH），放到线程池跑
            get_sandbox_provider().release,  # 释放 sandbox runtime
            runtime_scope_id,
            uid=str(current.uid),
            clear_cache_on_delete_failure=True,  # 删除失败时也要清缓存（幂等）
            workdir_path=workdir_path,
        )
        current.runtime_cleanup_pending = False  # 标记清理完成
        await db.flush()  # flush 事务让状态持久化
    return True  # 清理成功


async def _release_runtime_before_terminal_event(run: AgentRun | None) -> None:
    """在终态事件可见前收敛 runtime，避免客户端撞上随后发生的删除。

    这是一个"终态事件前"的保护函数。客户端在收到 Run 的 end 事件后，
    可能立即尝试使用 sandbox（比如查看执行结果）。如果此时 runtime 还没清理完，
    客户端可能遇到 race condition。此函数确保在发送 end 事件前 runtime 已就绪。

    实现：委托给 _require_runtime_cleanup，失败时抛出 RuntimeCleanupPendingError
    让 ARQ 稍后重试（而不是把未清理的 Run 直接暴露给客户端）。
    """
    if run is None or run.run_type == "subagent":  # subagent 不拥有 runtime，跳过
        return
    await _require_runtime_cleanup(run, f"Run {run.id} 的 execution tree 尚未完成 runtime cleanup")


async def _require_runtime_cleanup(run: AgentRun, message: str) -> None:
    """把 provisioner/并发清理失败统一转成 ARQ 可重试的 durable cleanup。

    这是 runtime 清理的"守门员"函数——所有需要确保 runtime 清理完成的调用点
    都应该调用此函数，而不是直接调 _release_runtime_if_idle。

    两种失败场景统一封装：
    1. 真正的清理异常（sandbox.release 抛错）→ 捕获后包装成 RuntimeCleanupPendingError
    2. 暂时不能清理（同 scope 下还有活跃 Run）→ 返回 False 时也抛 RuntimeCleanupPendingError

    RuntimeCleanupPendingError 是 RetryJob 子类，ARQ 会重试这次 job，
    预期在下一次 attempt 或 reconcile_pending_runtime_cleanups 周期后 runtime 已就绪。
    """
    try:
        cleaned = await _release_runtime_if_idle(run)  # 尝试清理
    except Exception as exc:  # 真正的清理异常
        raise RuntimeCleanupPendingError(message) from exc  # 包装成可重试异常
    if not cleaned:  # 暂时不能清理（同 scope 还有活跃 Run）
        raise RuntimeCleanupPendingError(message)  # 也需要重试


async def _finish_execution_tree_children(run: AgentRun) -> None:
    """收敛 execution tree 后代的数据库终态并通知其停止执行。

    当根 Run 进入终态（completed/failed/cancelled/interrupted）时，
    所有还在执行中的 subagent 后代 Run 也必须被终止。此函数做两件事：
      1. 在 DB 事务内把所有非终态后代 Run 标记为 cancelled（原子操作）
      2. 对每个被标记的后代 Run 发布 Redis cancel signal（通知正在执行它的 worker 停止）

    Args:
        run: 已终态的根 AgentRun

    调用位置：
      - process_agent_run 终态处理分支（run_worker.py:1077、1107）
      - mark_run_terminal 状态转换时（run_worker.py:524）
      - finally 块中（run_worker.py:1420）
    """
    async with pg_manager.get_async_session_context() as db:
        repo = AgentRunRepository(db)
        descendants = await repo.cancel_active_execution_tree_descendants(run)  # 把所有活跃后代标记为 cancelled，返回 (run_id, thread_id) 列表
        await db.commit()  # 先提交 DB 状态，确保后代 Run 的 cancel_requested 对所有 worker 可见
    await _publish_execution_tree_cancel_signals(descendants)  # 再发布 Redis 信号通知 worker 尽快停


async def _get_run(run_id: str):
    """查询单个 AgentRun ORM 实例。简单封装，便于 mock 和复用。"""
    async with pg_manager.get_async_session_context() as db:
        repo = AgentRunRepository(db)
        return await repo.get_run(run_id)  # 返回 AgentRun 或 None


async def append_run_event(run_id: str, event_type: str, payload: dict, *, thread_id: str | None = None):
    """发布 Run 事件到 Redis 事件流。简单代理到 run_queue_service.append_run_stream_event。"""
    await append_run_stream_event(run_id, event_type, payload, thread_id=thread_id)


async def _append_run_event_best_effort(
    run_id: str,
    event_type: str,
    payload: dict,
    *,
    thread_id: str | None = None,
) -> bool:
    """发布短期事件；失败只记录，不能阻断 PostgreSQL 状态收敛。

    设计原则：Run 的状态（PG）是 authoritative source of truth；
    Redis 事件流是 best-effort 的客户端推送通道。如果 Redis 挂了，
    Run 状态不能因此卡住——事件丢了可以重放（客户端可通过 Run 记录重建状态）。

    所有从 worker 发布事件的路径都应该走这个函数（或其变体），
    绝不能让 Redis 异常把 Run 状态更新回滚掉。

    Returns:
        True  → 事件发布成功
        False → 发布失败（已记录 warning），调用方继续执行不要阻断
    """
    try:
        await append_run_event(run_id, event_type, payload, thread_id=thread_id)
    except Exception:  # 吞掉 Redis 异常
        logger.warning(
            f"Failed to publish non-authoritative AgentRun event: run={run_id}, event={event_type}",
            exc_info=True,
        )
        return False
    return True


async def _flush_writer_best_effort(writer: ChunkedEventWriter) -> None:
    """尽力发布缓冲事件，不让 Redis 可用性决定 durable transition。

    这是 ChunkedEventWriter.flush 的 best-effort 包装，语义和
    _append_run_event_best_effort 相同——用于异常处理路径中确保
    已缓冲的 loading 事件能推出去，但 Redis 挂了也不阻断 Run 的终态收敛。
    """

    try:
        await writer.flush()
    except Exception:
        logger.warning(f"Failed to flush non-authoritative AgentRun events: run={writer.run_id}", exc_info=True)


async def _clear_cancel_signal_best_effort(run_id: str) -> None:
    """取消键清理失败不能覆盖已经提交的 Run 终态。

    Run 进入 cancelled 终态后需要清理 Redis cancel signal key。
    但清理失败只打 warning，绝不回滚已经提交到 PG 的终态——
    Redis cancel signal 过期后会自动消失，不影响正确性。
    """
    try:
        await clear_cancel_signal(run_id)  # 删除 Redis cancel signal key
    except Exception:
        logger.warning(f"Failed to clear non-authoritative AgentRun cancel signal: run={run_id}", exc_info=True)


async def _publish_execution_tree_cancel_signals(cancelled: list[tuple[str, str]]) -> None:
    """尽力通知已由 PostgreSQL 收敛的后代 Run 停止执行。

    注意顺序：PostgreSQL 中后代 Run 的 cancel_requested 必须先 commit，
    然后再发 Redis signal。这样即使 Redis 信号丢了，其他 worker 通过 PG 轮询
    也能感知到取消。asyncio.gather + return_exceptions=True 保证单个失败不影响整体。

    Args:
        cancelled: [(run_id, thread_id), ...] 已被 PG 标记为 cancelled 的后代 Run 列表
    """
    if not cancelled:  # 无后代需要取消
        return
    results = await asyncio.gather(  # 并发发布所有取消信号
        *(publish_cancel_signal(run_id) for run_id, _thread_id in cancelled),
        return_exceptions=True,  # 单个失败不影响其他
    )
    for (run_id, _thread_id), result in zip(cancelled, results, strict=True):  # 遍历结果，记录失败
        if isinstance(result, BaseException):
            logger.warning("Failed to publish execution-tree cancel signal: run=%s", run_id, exc_info=result)


async def mark_run_running(run_id: str, worker_id: str) -> bool:
    """尝试把 Run 从 queued → running 并获取 lease。

    这是 Worker 执行 Run 的"入场券"。只有成功抢到 lease 的 Worker 才能继续执行，
    其他 Worker 看到 acquired=False 会直接跳过（说明 Run 已被其他 Worker 抢占或已终态）。

    实现：调用 AgentRunRepository.mark_running，在 PG 行锁内做 CAS 更新
    （queued + owner IS NULL → running + owner=worker_id + lease_expires_at=NOW()+120s）。

    Returns:
        True  → 成功获取 lease，本 Worker 是 Run 的 owner
        False → 被其他 Worker 抢占或 Run 已终态
    """
    async with pg_manager.get_async_session_context() as db:
        repo = AgentRunRepository(db)
        _, acquired = await repo.mark_running(  # CAS：只有 queued 状态能成功
            run_id,
            worker_id=worker_id,  # owner token，格式 "{WORKER_ID}:{uuid4.hex}"
            lease_seconds=RUN_LEASE_SECONDS,  # 120s 租期
        )
        return acquired  # True=抢到了，False=被占了


async def renew_run_lease(run_id: str, worker_id: str) -> bool:
    """在独立事务中续租；owner 或 lease 已失效时返回 False。

    被 RunContext._heartbeat_lease 每 30s 调用一次。只有 owner 匹配且 lease 未过期
    才能成功续租。返回 False 表示 lease 已被其他 Worker 抢占或 Run 已终态。
    """
    async with pg_manager.get_async_session_context() as db:
        return await AgentRunRepository(db).renew_lease(  # CAS：owner 匹配才能更新 lease_expires_at
            run_id,
            worker_id=worker_id,
            lease_seconds=RUN_LEASE_SECONDS,
        )


async def release_run_lease_for_retry(run_id: str, worker_id: str) -> bool:
    """释放当前 attempt 的 lease，允许下一次 ARQ attempt 使用新 token。

    当 Worker 执行可重试异常（DB 瞬断等）时，需要先释放 lease 再让 ARQ 重试。
    如果 lease 还占着，下一次 attempt 的 mark_running 会失败。同时需要把所有活跃
    后代 subagent Run 也标记 cancelled 并发 cancel signal，让它们也能被重试或收敛。
    """
    cancelled_descendants: list[tuple[str, str]] = []
    async with pg_manager.get_async_session_context() as db:
        repo = AgentRunRepository(db)
        released = await repo.release_lease_for_retry(run_id, worker_id=worker_id)  # CAS：owner 匹配才能释放
        if released:  # 释放成功
            run = await repo.get_run(run_id)
            if run is not None:
                cancelled_descendants = await repo.cancel_active_execution_tree_descendants(run)  # 后代 subagent 也要一起取消
    if cancelled_descendants:  # 通知后代 Run 的 Worker 也停
        await asyncio.gather(
            *(publish_cancel_signal(child_id) for child_id, _thread_id in cancelled_descendants),
            return_exceptions=True,
        )
    return released  # True=释放成功可以重试，False=lease 已被别人拿走（不需要重试了）


async def mark_run_terminal(
    run_id: str,
    status: str,
    error_type: str | None = None,
    error_message: str | None = None,
    token_usage: dict | None = None,
    worker_id: str | None = None,
):
    """把 Run 转换到终态（completed / failed / cancelled / interrupted）。

    这是 Run 生命周期中最关键的状态转换函数——所有结束 Run 的路径（正常完成、错误、
    取消、中断）都走这里。它做三件事：
      1. CAS 更新 Run 为终态（只有当前 owner 或无 owner 时才能成功，防止并发 Worker 重复终止）
      2. 若本次转换真正改变了状态 → 自动把所有活跃后代 subagent 标记为 cancelled
      3. 对被取消的后代发布 Redis cancel signal（best-effort）

    Args:
        run_id: AgentRun 主键
        status: 目标终态（"completed" / "failed" / "cancelled" / "interrupted"）
        error_type: 错误分类标识（failed 时必填）
        error_message: 错误详情
        token_usage: 执行 token 用量快照
        worker_id: 调用方的 owner token（CAS 校验用）

    Returns:
        TerminalTransition: 描述本次转换结果（是否真正改变了状态、最终持久化的状态）

    调用位置：_finish_run、_finish_user_cancel、process_agent_run 多处终态分支
    """
    cancelled_descendants: list[tuple[str, str]] = []
    async with pg_manager.get_async_session_context() as db:
        repo = AgentRunRepository(db)
        run, changed = await repo.set_terminal_status(  # CAS：owner 匹配 + 非终态才能转换
            run_id,
            status=status,
            error_type=error_type,
            error_message=error_message,
            token_usage=token_usage,
            worker_id=worker_id,  # 只有 owner 或 owner 为空（cancel_requested 路径）才能改
        )
        if changed and run is not None:  # 真正改变了状态 → 后代也要一起收敛
            cancelled_descendants = await repo.cancel_active_execution_tree_descendants(run)
        persisted_status = run.status if run else None
    await _publish_execution_tree_cancel_signals(cancelled_descendants)  # best-effort 通知后代
    return TerminalTransition(status=persisted_status, changed=changed)


async def reconcile_expired_run_leases(*, now: datetime | None = None) -> list[str]:
    """收敛过期 Run ownership；重复或并发执行只返回本次实际转换的 Run。

    后台 reconciliation 协程（_reconcile_agent_run_leases_forever）定期调用。
    作用：扫描所有 running 但 lease 已过期的 Run，把它们从 running 回退到 queued
    （等待其他 Worker 重新领取）或直接标记 failed（如果过期太久）。
    并发执行安全——AgentRunRepository.reconcile_expired_leases 使用行锁 + CAS。

    Returns:
        本次实际被收敛的 Run id 列表
    """
    async with pg_manager.get_async_session_context() as db:
        runs, cancelled_descendants = await AgentRunRepository(db).reconcile_expired_leases(now=now)  # 原子收敛过期 lease
    if cancelled_descendants:  # 被收敛的根 Run 有后代 → 也要通知
        await asyncio.gather(
            *(publish_cancel_signal(child_id) for child_id, _thread_id in cancelled_descendants),
            return_exceptions=True,
        )
    await reconcile_pending_runtime_cleanups()  # 顺便尝试收敛 pending runtime cleanup
    return [run.id for run in runs]  # 返回本次被收敛的 Run ids


async def reconcile_pending_runtime_cleanups() -> list[str]:
    """重试 PostgreSQL 持久拥有的 runtime cleanup，并在成功后发布终态。

    与 reconcile_expired_run_leases 一起被 _reconcile_agent_run_leases_forever 周期调用。
    处理场景：Worker 在 runtime 清理过程中崩溃了，Run 的 runtime_cleanup_pending 被置为 True
    但没人继续清理。这个函数扫描所有 pending runtime cleanup 的 Run，逐个尝试 _release_runtime_if_idle，
    成功后发布 end 事件并尝试 dispatch 下一个排队请求。
    """
    async with pg_manager.get_async_session_context() as db:
        pending_runs = await AgentRunRepository(db).list_pending_runtime_cleanups()  # 列出所有待清理的 Run
    cleaned: list[str] = []
    for run in pending_runs:  # 逐个尝试清理
        try:
            if not await _release_runtime_if_idle(run):  # 还有活跃 Run 占着 → 跳过等下次
                continue
        except Exception:
            logger.error("Failed to reconcile execution-tree runtime cleanup: run=%s", run.id, exc_info=True)
            continue  # 清理异常 → 跳过，等下次周期再试
        if run.status in TERMINAL_RUN_STATUSES:  # Run 已经是终态
            await _append_end_event(run.id, run.status, thread_id=run.conversation_thread_id)  # 补发 end 事件给客户端
        if run.status in {"pending", "completed"}:  # 根 Run 已完成或被 reconciled 回 pending
            await dispatch_next_request(  # 派发同线程下一个排队请求
                uid=run.uid,
                agent_slug=run.agent_slug,
                thread_id=run.conversation_thread_id,
            )
        cleaned.append(run.id)  # 记录本次清理成功的 Run
    return cleaned


def _require_persisted_manifest_match(persisted_run: AgentRun | None, *, recorded: bool, fingerprint: str) -> None:
    """重试只能复用与 write-once manifest 完全一致的运行资产。

    manifest 是"执行快照"——包含 agent 配置、模型规格、skill 列表等。
    一旦固化（recorded=True），重试时必须复用同一份 manifest。
    如果重试前 manifest 被改过（fingerprint 不匹配），说明运行环境已变化，
    继续用旧 manifest 执行会导致数据不一致，此时直接抛 RuntimeError 让重试失败。

    Args:
        persisted_run: DB 中已持久化的 Run（重试时存在，首次执行时为 None）
        recorded: 本次调用是否是首次固化 manifest（True=首次，False=重试复用）
        fingerprint: 本次计算的 manifest 指纹
    """
    if recorded:  # 首次固化，无需校验
        return
    if persisted_run is None or persisted_run.manifest_fingerprint != fingerprint:  # 重试时指纹不一致
        raise RuntimeError("运行资产已在重试前变化，与已固化 manifest 不一致")  # 失败，不允许重试


async def persist_run_manifest(*, run: AgentRun, user, worker_id: str) -> dict:
    """在执行上下文构造前固化运行清单与指纹；固化失败由调用方显式失败。

    这是"write-once, read-many"模式的核心——每个 Run 第一次执行时固化 manifest，
    后续重试全部复用。manifest 包含：agent 配置、模型规格、skill runtime 快照、
    规范化后的执行上下文。固化的好处：
    1. 重试时运行环境完全可控（不会因为 agent 配置改了导致重试行为不同）
    2. 审计追踪：每个 Run 的执行资产可复现

    Returns:
        dict: {"normalized_context": ..., "skill_runtime_snapshot": ...} —— 构造 LangGraph 执行上下文所需的快照

    调用位置：process_agent_run 中 mark_run_running 成功后、start() 前（run_worker.py:1016）
    """
    async with pg_manager.get_async_session_context() as db:
        result = await build_run_manifest_result(run=run, user=user, db=db)  # 构建 manifest（agent 配置 + skill 快照 + 规范化上下文）
        fingerprint = compute_manifest_fingerprint(result.manifest)  # SHA-256 指纹，用于 write-once 校验
        persisted_run, recorded = await AgentRunRepository(db).record_run_manifest(  # 原子写入（INSERT ... ON CONFLICT DO NOTHING）
            run.id,
            manifest=result.manifest,
            fingerprint=fingerprint,
            worker_id=worker_id,
        )
        _require_persisted_manifest_match(persisted_run, recorded=recorded, fingerprint=fingerprint)  # 重试时校验指纹一致
        return {  # 返回执行快照给 LangGraph 构造上下文
            "normalized_context": result.normalized_context,
            "skill_runtime_snapshot": result.skill_runtime_snapshot,
        }


async def _load_user(uid: str):
    """根据 uid 查询用户（排除已删除用户）。简单封装。"""
    async with pg_manager.get_async_session_context() as db:
        result = await db.execute(select(User).where(User.uid == uid, User.is_deleted == 0))
        return result.scalar_one_or_none()  # User 或 None


async def _is_cancel_requested(run_id: str) -> bool:
    """检查 Run 是否已被用户请求取消（status == 'cancel_requested'）。

    这是查询取消状态的"权威方法"——只看 PostgreSQL。
    Redis cancel signal 是加速通道（让执行中的 Worker 快速感知），
    但 PG cancel_requested 才是持久化的真实状态。
    """
    run = await _get_run(run_id)
    return bool(run and run.status == "cancel_requested")


async def _confirmed_user_cancel(run_id: str) -> bool:
    """只把 PostgreSQL 中的 cancel_requested 视为用户取消事实。

    与 _is_cancel_requested 相同，但用 try/except 包裹 DB 查询异常，
    异常时保守返回 False（不假设已取消）。用于 CancelledError 处理分支中
    区分"用户主动取消"和"基础设施异常导致的中断"。
    """
    try:
        return await _is_cancel_requested(run_id)  # 查 PG
    except Exception:
        logger.error(f"Failed to confirm durable AgentRun cancellation: run={run_id}", exc_info=True)
        return False  # DB 异常时保守：不算用户取消


async def _read_run_token_usage_from_state(*, run_id: str, thread_id: str, current_user) -> dict | None:
    """从当前线程 state 读取属于指定 Run 的用量快照。

    LangGraph 执行过程中，middleware 会把 token 用量实时写入 checkpoint state。
    Run 完成后 mark_run_terminal 需要这些用量数据来持久化到 Run 记录。
    此函数从 checkpoint state 中取出 token_usage.run 子字典，
    并校验 current_run_id 匹配（防止读到其他 Run 的用量）。

    Returns:
        Run 级别的 token 用量 dict，或 None（读不到或不匹配）
    """
    try:
        async with pg_manager.get_async_session_context() as db:
            view = await get_agent_state_view(  # 从 checkpoint 读取 agent state
                thread_id=thread_id,
                current_user=current_user,
                db=db,
                include_relations=False,  # 只要 state，不需要关联数据
            )
    except Exception:
        logger.warning(f"Failed to read token usage from state for run {run_id}", exc_info=True)
        return None

    agent_state = view.get("agent_state") if isinstance(view, dict) else None
    token_usage = agent_state.get("token_usage") if isinstance(agent_state, dict) else None
    if not isinstance(token_usage, dict) or token_usage.get("current_run_id") != run_id:  # 不匹配 → 不是当前 Run 的用量
        return None
    run_usage = token_usage.get("run")
    return dict(run_usage) if isinstance(run_usage, dict) else None  # 返回副本


def _job_try(ctx) -> int:
    """从 ARQ ctx 字典中取当前 job 的 attempt 序号（从 1 开始）。

    ARQ 在每次重试时会把 job_try 递增。WorkerSettings.max_tries=2 时，
    首次执行 job_try=1，重试时 job_try=2。
    """
    if isinstance(ctx, dict):
        try:
            return int(ctx.get("job_try") or 1)  # ctx["job_try"] 是字符串
        except Exception:
            return 1
    return 1


def _is_last_try(ctx) -> bool:
    """判断当前 ARQ attempt 是否是最后一次（max_tries=2 时 job_try=2 是最后一次）。

    最后一次重试失败时不再抛 RetryableRunError，而是直接 mark_run_terminal("failed")
    让 Run 进入终态——不能无限重试。
    """
    return _job_try(ctx) >= max(1, int(getattr(WorkerSettings, "max_tries", 1)))


def _is_retryable_exception(exc: Exception) -> bool:
    """判断异常是否属于"可重试"范畴。

    可重试异常分为三类：
    1. RetryableRunError —— worker 主动标记可重试的错误
    2. RetryJob 子类（RuntimeCleanupPendingError）—— 由 run 内部抛出表示需要延迟重试
    3. 基础设施异常（DB OperationalError、网络 ConnectionError/TimeoutError）

    绝对不可重试：NonRetryableRunError（输入/上下文校验失败，重试无意义）
    """
    if isinstance(exc, NonRetryableRunError):  # 明确不可重试
        return False
    return isinstance(exc, (RetryableRunError, OperationalError, ConnectionError, TimeoutError, asyncio.TimeoutError))


def _worker_identity(ctx) -> str:
    """返回当前 worker 进程在所有 job 中复用的 identity。

    优先从 ARQ ctx 字典取 "worker_id"（_worker_startup 启动时设置），
    fallback 到模块级 WORKER_ID（进程启动时生成的稳定标识）。
    """
    if isinstance(ctx, dict):
        worker_id = ctx.get("worker_id")
        if isinstance(worker_id, str) and worker_id:
            return worker_id
    return WORKER_ID  # fallback 到模块级常量


def _run_owner_token(ctx) -> str:
    """为一次 job attempt 生成带稳定 worker identity 的唯一 owner token。

    格式："{worker_identity}:{uuid4.hex}"，如 "worker-abc123:def456"。
    - worker_identity 在进程生命周期内稳定（同一 worker 处理多个 job 时相同）
    - uuid4.hex 每次 attempt 唯一（同一 job 重试时不同）
    这样 lease 机制能区分"同一 worker 的新 attempt"和"其他 worker 抢占"。
    """
    return f"{_worker_identity(ctx)}:{uuid.uuid4().hex}"  # 每次调用生成新的 token


def _iter_json_chunks(chunk_bytes: bytes) -> list[dict]:
    """把 LangGraph stream 输出的 bytes 按行解析成 JSON dict 列表。

    LangGraph 的 astream_events_as_json 以 NDJSON 格式输出（每行一个 JSON 对象）。
    此函数处理可能的空行和解析错误——单个 chunk 解析失败只 warning，不中断其他 chunk。
    """
    text = chunk_bytes.decode("utf-8")  # bytes → utf-8 字符串
    chunks: list[dict] = []
    for line in text.splitlines():  # 按行拆分 NDJSON
        line = line.strip()  # 去首尾空白
        if not line:  # 跳过空行
            continue
        try:
            chunks.append(json.loads(line))  # 解析 JSON
        except Exception:
            logger.warning(f"Failed to parse run stream chunk: {line[:200]}")  # 解析失败打 warning（截断到 200 字符）
    return chunks


def _loading_chunk_size(chunk: dict) -> int:
    """计算一个 loading chunk 中包含的总字符数（用于 ChunkedEventWriter 的 flush 阈值判断）。

    计入范围：response 字段 + stream_event 中的 content/reasoning_content/additional_reasoning_content/args_delta。
    这些都是用户可见的文本内容或 tool 参数增量。
    """
    response = chunk.get("response")  # 旧格式：纯文本 response
    total = len(response) if isinstance(response, str) else 0
    stream_event = chunk.get("stream_event")  # 新格式：结构化 stream event
    if not isinstance(stream_event, dict):
        return total

    for key in ("content", "reasoning_content", "additional_reasoning_content", "args_delta"):  # 遍历可能包含文本的字段
        value = stream_event.get(key)
        if isinstance(value, str):
            total += len(value)
    return total  # 返回累计字符数


def _flush_loading_chunk_immediately(chunk: dict) -> bool:
    """判断 loading chunk 是否需要立即 flush（不等时间/字符数阈值）。

    规则：tool_call 事件立即推送——tool_call 是用户需要实时看到的关键节点，
    不能等缓冲。其他 chunk（纯文本、reasoning）可以缓冲。
    """
    stream_event = chunk.get("stream_event")
    return isinstance(stream_event, dict) and stream_event.get("type") == "tool_call"  # tool_call → 立即 flush


def _chunk_thread_id(chunk: dict, fallback: str | None) -> str | None:
    """从 chunk 中提取 thread_id（优先），fallback 到主对话 thread_id。

    LangGraph 在 subagent 执行时会在 chunk 中嵌入子线程 thread_id。
    此函数委托给 utils.thread_utils.extract_thread_id 处理。
    """
    return extract_thread_id(chunk, fallback)


def _map_chunk_to_run_event(chunk: dict) -> tuple[str, dict]:
    """把 LangGraph stream chunk 的 status 映射到 Run 事件流的 event_type 和 payload。

    映射规则：
      loading → messages（批量 loading 流，由 ChunkedEventWriter 合并）
      agent_state → custom（调试用的 agent_state 快照）
      ask_user_question_required → interrupt（需要用户回答问题）
      human_approval_required → interrupt（需要用户审批 tool 调用）
      interrupted → interrupt（agent 被中断）
      warning → custom（调试用 warning）
      error → error（agent 内部错误，含 retryable 标记）
      finished → end（正常完成 → completed）
      其他未知 status → custom（兜底，name 为 aap.{status}）

    Returns:
        (event_type, payload) —— 用于 _append_run_event_best_effort 调用
    """
    status = chunk.get("status") or "event"  # 默认 event
    if status == "loading":
        return "messages", {"chunk": chunk}  # loading → messages 事件（ChuckEventWriter 批量发）
    if status == "agent_state":
        return "custom", {"name": "aap.agent_state", "chunk": chunk, "agent_state": chunk.get("agent_state") or {}}
    if status in {"ask_user_question_required", "human_approval_required", "interrupted"}:  # 中断类
        reason = "human_approval" if status == "human_approval_required" else status  # human_approval_required → reason=human_approval
        return "interrupt", {"reason": reason, "chunk": chunk}
    if status == "warning":
        return "custom", {"name": "aap.warning", "chunk": chunk}
    if status == "error":
        return "error", {"chunk": chunk, "retryable": bool(chunk.get("retryable"))}
    if status == "finished":
        return "end", {"status": "completed", "chunk": chunk}  # finished → completed
    return "custom", {"name": f"aap.{status}", "chunk": chunk}  # 兜底：未知 status


async def _append_end_event(run_id: str, status: str, *, thread_id: str | None, payload: dict | None = None):
    """发送 Run 的 end 事件（所有正常结束的 Run 都会发）。"""
    end_payload = {"status": status}  # end 事件至少要包含终态状态
    if payload:
        end_payload.update(payload)  # 合并额外 payload（如最后一个 chunk）
    await _append_run_event_best_effort(run_id, "end", end_payload, thread_id=thread_id)


async def _finish_run(
    run_id: str,
    status: str,
    *,
    thread_id: str | None,
    chunk: dict,
    current_user,
    worker_id: str,
    error_type: str | None = None,
    error_message: str | None = None,
    publish_end: bool = True,
) -> TerminalTransition:
    """通用的 Run 终态收敛函数：从 state 取 token 用量 → CAS 转换终态 → 释放 runtime → 发 end 事件。

    这是 process_agent_run 中所有终态路径（正常完成、错误、中断）的统一收敛点。
    执行顺序很重要：
      1. 从 checkpoint state 读取 token 用量（必须在 mark_run_terminal 之前，
         因为 mark_run_terminal 会结束事务，之后 state 可能已被清理）
      2. CAS 更新 Run 为终态
      3. 释放 runtime（在终态事件可见前）
      4. 发 end 事件（best-effort）

    Args:
        run_id: AgentRun 主键
        status: 目标终态（"completed" / "failed" / "cancelled" / "interrupted"）
        thread_id: 对话 thread_id（用于 runtime 清理和事件路由）
        chunk: 触发终态的那个 stream chunk（用于 end 事件 payload）
        current_user: 当前用户（从 state 读取 token 用量需要）
        worker_id: owner token（CAS 校验）
        error_type / error_message: failed 时的错误信息
        publish_end: 是否发 end 事件（某些路径如并发取消场景可能不需要）

    Returns:
        TerminalTransition: 终态转换结果

    调用位置：process_agent_run 内多处终态分支（正常完成、错误、interrupted、pending_interrupt、兜底完成）
    """
    run = await _get_run(run_id)  # 重新查一次 Run（拿到最新状态做 runtime 清理）
    token_usage = {"available": False}  # 默认：token 用量不可用
    if thread_id:
        state_token_usage = await _read_run_token_usage_from_state(  # 从 checkpoint state 取 token 用量
            run_id=run_id,
            thread_id=thread_id,
            current_user=current_user,
        )
        if state_token_usage is not None:
            token_usage = state_token_usage  # 找到了 → 用实际用量
    transition = await mark_run_terminal(  # CAS 转换终态
        run_id,
        status,
        error_type=error_type,
        error_message=error_message,
        token_usage=token_usage,
        worker_id=worker_id,
    )
    if transition.status in TERMINAL_RUN_STATUSES:  # Run 确实是终态
        committed_run = await _get_run(run_id)  # 再查一次（确保用 commit 后的最新数据）
        await _release_runtime_before_terminal_event(committed_run or run)  # 终态事件可见前清理 runtime
    if publish_end and transition.changed and transition.status:  # 需要发 end + 状态确实改了 + 有状态值
        await _append_end_event(run_id, transition.status, thread_id=thread_id, payload={"chunk": chunk})
    return transition  # 返回转换结果


async def _finish_user_cancel(
    *,
    run_id: str,
    request_id: str,
    thread_id: str,
    current_user,
    worker_id: str,
    writer: ChunkedEventWriter,
    run: AgentRun,
) -> TerminalTransition:
    """在 PostgreSQL 已确认取消后，由当前 owner 写入 cancelled。

    这是 CancelledError 处理分支中"用户主动取消"路径的专用收敛函数。
    与 _finish_run 不同，它专门处理 cancelled 状态的特殊需求：
      1. 先 flush 所有已缓冲的 loading 事件（让用户看到已生成的内容）
      2. cancel_chunk 用固定消息"对话已取消"
      3. 发 interrupt 事件（reason=cancelled）+ end 事件
    """

    await _flush_writer_best_effort(writer)  # 先把已缓冲的 loading 事件推出去（用户可能想看已生成的内容）
    cancel_chunk = {"status": "interrupted", "message": "对话已取消", "request_id": request_id}  # 统一的取消 chunk
    state_token_usage = None
    if current_user is not None:
        state_token_usage = await _read_run_token_usage_from_state(  # 取 token 用量
            run_id=run_id,
            thread_id=thread_id,
            current_user=current_user,
        )
    transition = await mark_run_terminal(  # CAS → cancelled
        run_id,
        "cancelled",
        error_type="cancelled",
        error_message="对话已取消",
        token_usage=state_token_usage or {"available": False},
        worker_id=worker_id,
    )
    if run.run_type != "subagent":  # subagent 不拥有 runtime
        await _release_runtime_before_terminal_event(run)  # 清理 sandbox
    if transition.changed:  # 状态确实改了
        await _append_run_event_best_effort(  # 先发 interrupt 事件
            run_id,
            "interrupt",
            {"reason": "cancelled", "chunk": cancel_chunk},
            thread_id=thread_id,
        )
        await _append_end_event(run_id, "cancelled", thread_id=thread_id, payload={"chunk": cancel_chunk})  # 再发 end
    return transition


async def _consume_stream_with_cancel(agen, run_ctx: RunContext):
    """可取消的 async generator 消费循环。

    这是 LangGraph stream 的"可中断迭代器"。标准 async for 无法中途取消
    （asyncio.CancelledError 只有在 await 边界才能被注入，而 async for 的 await 藏在 __anext__ 内部）。
    此函数用 asyncio.wait({next_task, cancel_task}, FIRST_COMPLETED) 手动实现可取消迭代：
      - cancel_task 先完成 → 说明用户取消了，cancel next_task 并抛 CancelledError
      - next_task 先完成 → yield 结果，继续下一轮

    注意：即使 cancel 了，next_task.cancel() + gather 也必须 await——
    否则 asyncio.CancelledError 会被"吞掉"导致 generator 无法正确清理。

    Args:
        agen: LangGraph astream_events_as_json 返回的 async generator（每次 yield NDJSON bytes）
        run_ctx: RunContext，提供 wait_cancelled() 方法

    Yields:
        bytes: LangGraph stream 的下一个 NDJSON chunk

    Raises:
        asyncio.CancelledError: 用户取消时抛出（被外层 try/except CancelledError 捕获处理）
    """
    while True:  # 循环消费
        next_task = asyncio.create_task(agen.__anext__())  # 等待下一个 chunk（挂起）
        cancel_task = asyncio.create_task(run_ctx.wait_cancelled())  # 等待取消事件
        done, _ = await asyncio.wait({next_task, cancel_task}, return_when=asyncio.FIRST_COMPLETED)  # 谁先来处理谁

        if cancel_task in done:  # 用户先取消了 → 停
            next_task.cancel()  # 取消正在等待的 __anext__()
            await asyncio.gather(next_task, return_exceptions=True)  # 等它被 cancel 完（否则 task 泄漏）
            raise asyncio.CancelledError(f"run {run_ctx.run_id} cancelled")  # 抛出 CancelledError → 外层 catch

        cancel_task.cancel()  # 没取消，取消 cancel_task 释放资源
        await asyncio.gather(cancel_task, return_exceptions=True)
        try:
            yield next_task.result()  # yield 下一个 chunk
        except StopAsyncIteration:  # generator 正常结束
            return  # 干净退出


# =============================================================================
# 链路阶段 3: process_agent_run —— ARQ Worker 消费 Run 的主入口
# -----------------------------------------------------------------------------
# 完整跨文件链路:
#   【阶段 2 结束】agent_run_service.enqueue_agent_run(run_id)
#                     → arq_pool.enqueue_job("process_agent_run", run_id)
#                     → 写入 ARQ Redis 队列
#   【阶段 3 开始】ARQ Worker 收到 job → 回调本函数
#
#   上游调用方:
#     - agent_run_service.enqueue_agent_run()         (finalize_dispatch 投递)
#     - agent_request_queue_service.dispatch_next_request()  (Run 完成后派发下一个)
#
#   下游调用:
#     - chat_service.stream_agent_chat() / stream_agent_resume()  —— LangGraph 流式执行
#     - run_queue_service.append_run_stream_event()               —— Redis Stream 事件流
#     - AgentRunRepository                                        —— Run 状态机持久化
#     - agent_request_queue_service.dispatch_next_request()        —— finally 中派发同线程下一个排队请求 ★
#
# 执行流程 (11 步, 见函数 docstring):
#   Step 1:  加载 Run + 边界检查（已终态/cleanup pending）
#   Step 2:  mark_run_running CAS 抢占 lease（防并发，入场券）
#   Step 3:  校验输入 payload / input_message / run_type / user / workdir 归属
#   Step 4:  persist_run_manifest write-once 固化运行清单
#   Step 5:  RunContext.start() 启动三层取消监控 + 心跳续租协程
#   Step 6:  发 metadata 事件到 Redis Stream
#   Step 7:  根据 run_type 选择 stream_agent_chat / stream_agent_resume 构造 LangGraph stream
#   Step 8:  _consume_stream_with_cancel 消费 stream，逐 chunk 写 Redis Stream
#   Step 9:  终态分支处理（finished → completed / error → failed / interrupted → interrupted/cancelled）
#   Step 10: 异常处理（CancelledError 区分用户取消 vs 基础设施中断 / RuntimeCleanupPendingError 透传 / Exception 分可重试 vs 不可重试）
#   Step 11: finally 清理（run_ctx.close → 收敛后代 Run → 清 cancel signal → dispatch 下一个排队请求）
#
# 核心设计要点:
#   - CAS lease:   mark_run_running 用 PG UPDATE WHERE status='pending' 做乐观锁，
#                  只有一个 Worker 能成功抢占，防止并发重复执行。120s 租期 + 30s 心跳续租
#                  确保僵尸 Worker 会被快速识别并抢占。
#   - 可取消迭代:   _consume_stream_with_cancel 用 asyncio.wait({next_task, cancel_task}, FIRST_COMPLETED)
#                  手动实现可取消的 async for（标准 async for 无法中途注入 CancelledError）。
#   - RuntimeCleanupPendingError: sandbox runtime 仍被上一个 Run 占用时抛 RetryJob 子类，
#                  让 ARQ 延迟重试（预期下次 attempt 或 reconcile_pending_runtime_cleanups 后就绪）。
#   - Write-once Manifest: Run 第一次执行时固化 agent 配置 + 模型规格 + skill runtime 快照，
#                  后续重试复用同一份 manifest，保证运行环境可复现。重试前校验 manifest 指纹一致。
#   - 串行执行模型: 每个 (uid, agent_slug, thread_id) = 一个 FIFO 队列，PG 唯一约束保证同一时刻
#                  只有一个 running Run。本函数 finally 块的 dispatch_next_request 自动派发下一个排队请求。
#   - 事件流 Best-Effort: Run 状态（PG）是 authoritative source of truth，Redis 事件流是 best-effort。
#                  Redis 异常绝不回滚 PG 状态更新——保证终态收敛不因 Redis 故障卡住。
# =============================================================================
async def process_agent_run(ctx, run_id: str):
    """执行队列中的 AgentRun，并只从 run 列和输入消息恢复运行参数。

    【主入口函数】ARQ Worker 的 job handler。每个由
    agent_request_queue_service.dispatch_next_request() 派发到 ARQ 队列的任务，
    最终都会调用此函数来完成 LangGraph 执行。

    执行流程（共 12 步）：
      1. 查询 Run + 边界检查（已终态？runtime cleanup pending？）
      2. mark_run_running 抢占 lease（CAS）
      3. 校验输入 payload / input_message / run_type / user / workdir 归属
      4. persist_run_manifest 固化运行清单（write-once）
      5. RunContext.start() 启动取消监控 + 心跳协程
      6. 构建 meta dict + 发 metadata 事件
      7. 根据 run_type 选择 stream_agent_chat / stream_agent_resume 构造 LangGraph 执行流
      8. 用 _consume_stream_with_cancel 消费 stream，逐 chunk 处理
      9. 终态分支：finished / error / interrupted / pending_interrupt / 兜底 completed
     10. 异常处理：CancelledError（区分用户取消 vs infrastructure 中断）/ RuntimeCleanupPendingError（让 ARQ 重试）/ ExceptionGroup / 可重试 vs 不可重试
     11. finally：run_ctx.close() + 收敛后代 Run + 清 cancel signal + dispatch 下一个排队请求

    Args:
        ctx: ARQ context dict，包含 job_try、worker_id 等元数据
        run_id: AgentRun 主键（字符串形式的 int）

    调用入口：
      - ARQ Worker（WorkerSettings.functions = [process_agent_run]）

    下游调用：
      - chat_service.stream_agent_chat() 或 stream_agent_resume() —— LangGraph 执行（run_worker.py:1092-1111）
      - AgentRunRepository —— Run 状态机（mark_run_running / mark_run_terminal）
      - run_queue_service.append_run_stream_event —— 事件流
      - sandbox.provider.release —— runtime 清理
    """
    run = await _get_run(run_id)  # 步骤 1：加载 Run
    if not run:
        logger.warning(f"Run not found: {run_id}")  # Run 已被删除或不存在
        return

    if run.status in TERMINAL_RUN_STATUSES:  # 已终态（可能是重试时发现上次已完成/已终止）
        await _finish_execution_tree_children(run)  # 收敛所有活跃后代 Run（防止僵尸 subagent）
        cleanup_was_pending = bool(getattr(run, "runtime_cleanup_pending", False))
        if cleanup_was_pending:  # 标记了 cleanup pending
            await _require_runtime_cleanup(run, f"Run {run_id} 的 execution tree 尚未完成 runtime cleanup")  # 让 ARQ 重试以清理 runtime
        if cleanup_was_pending:  # cleanup 完成后再发 end 事件（如果上一个清理循环没发的话）
            await _append_end_event(run_id, run.status, thread_id=run.conversation_thread_id)
        if run.status == "completed":  # completed 时顺带 dispatch 下一个排队请求
            await dispatch_next_request(
                uid=run.uid,
                agent_slug=run.agent_slug,
                thread_id=run.conversation_thread_id,
            )
        logger.info(f"Run already terminal, skip: {run_id}, status={run.status}")  # 跳过
        return

    if bool(getattr(run, "runtime_cleanup_pending", False)):  # 非终态但标记了 cleanup pending → 上一次重试前需要先清理
        await _require_runtime_cleanup(run, f"Run {run_id} 尚未完成 retry runtime cleanup")  # 让 ARQ 重试
        run = await _get_run(run_id)  # cleanup 完成后重新加载 Run
        if run is None:
            raise NonRetryableRunError(f"Run {run_id} 在 runtime cleanup 后不存在")  # Run 被删了 → 不可重试

    worker_id = _run_owner_token(ctx)  # 步骤 2：生成本次 job attempt 的唯一 owner token
    if not await mark_run_running(run_id, worker_id):  # CAS 抢占 lease：只有 RUNNING 状态能成功
        logger.info(f"Run lease is owned elsewhere or expired, skip: {run_id}")  # 被别人抢占或已过期
        return

    run_type = run.run_type  # 步骤 3：提取 Run 基础字段，后面校验和执行要用
    agent_slug = run.agent_slug
    uid = run.uid
    request_id = run.request_id
    thread_id = run.conversation_thread_id
    user = None  # user 稍后加载（校验阶段要用）
    run_ctx = RunContext(run_id=run_id, worker_id=worker_id)  # 创建运行时上下文（取消信号 + 心跳）
    writer = ChunkedEventWriter(  # 创建 loading 事件缓冲器
        run_id=run_id,
        thread_id=thread_id,
        interval_ms=LOADING_FLUSH_INTERVAL_MS,  # 400ms 时间阈值
        max_chars=LOADING_FLUSH_MAX_CHARS,  # 800 字符阈值
    )
    try:
        if await _is_cancel_requested(run_id):  # 执行前先查一次取消信号
            run_ctx.cancel_event.set()  # 在 RunContext 中标记已取消（心跳协程会检测）
            raise asyncio.CancelledError(f"run {run_id} cancelled before execution")  # 直接走取消处理分支

        if not isinstance(run.input_payload, dict):  # 校验 input_payload 必须是 dict
            await mark_run_terminal(
                run_id,
                "failed",
                "invalid_input_payload",
                "run input_payload 必须是对象",
                worker_id=worker_id,
            )
            return
        payload = run.input_payload  # 取出 payload 引用
        runtime = payload.get("runtime") or {}  # runtime 子对象可能为 None
        if not isinstance(runtime, dict):  # runtime 也必须是 dict
            await mark_run_terminal(
                run_id,
                "failed",
                "invalid_runtime_payload",
                "run input_payload.runtime 必须是对象",
                worker_id=worker_id,
            )
            return

        input_message = await _load_input_message(run.input_message_id)  # 加载输入消息（DB 查 AgentMessage）
        if not input_message:  # 消息不存在 → 不可恢复
            await mark_run_terminal(
                run_id,
                "failed",
                "input_message_not_found",
                "运行任务缺少输入消息",
                worker_id=worker_id,
            )
            return
        if not isinstance(input_message.extra_metadata, dict):  # metadata 必须是 dict
            await mark_run_terminal(
                run_id,
                "failed",
                "invalid_input_metadata",
                "输入消息 metadata 必须是对象",
                worker_id=worker_id,
            )
            return

        input_metadata = input_message.extra_metadata  # 缓存引用，后面多处用
        image_content = input_message.image_content  # 图片内容（多模态支持）

        if run_type not in SUPPORTED_RUN_TYPES:  # 支持的 run_type 由 chat_service 定义（chat/resume/subagent）
            await mark_run_terminal(
                run_id,
                "failed",
                "invalid_run_type",
                f"不支持的 run_type: {run_type}",
                worker_id=worker_id,
            )
            return

        user = await _load_user(uid)  # 加载用户（从 auth 模块，需要当前用户身份才能调 chat_service）
        if not user:  # 用户不存在
            await mark_run_terminal(
                run_id,
                "failed",
                "user_not_found",
                f"user {uid} not found",
                worker_id=worker_id,
            )
            return

        try:
            workdir_binding = await _validate_run_workdir_binding(run)  # 校验 runtime/workdir 归属
        except Exception as exc:  # noqa: BLE001 —— 这里想捕获所有异常统一转 failed
            await mark_run_terminal(
                run_id,
                "failed",
                "invalid_runtime_scope",
                str(exc),
                worker_id=worker_id,
            )
            return

        resume_input = None  # resume 模式的恢复输入
        if run_type == "resume":  # resume 模式：从 interrupted 状态恢复执行
            resume_input = input_metadata.get("resume")  # 取恢复输入（人类回答、审批决定等）
            if resume_input is None:
                await mark_run_terminal(
                    run_id,
                    "failed",
                    "resume_input_not_found",
                    "resume run 缺少 resume 输入",
                    worker_id=worker_id,
                )
                return
        else:  # chat / subagent 模式：需要把 input_message 反序列化为 LangGraph 格式
            try:
                normalized_input_message = restore_chat_input_message(  # AgentMessage → ChatInput
                    content=input_message.content,
                    image_content=image_content,
                    metadata=input_metadata,
                )
            except ValueError as exc:  # 输入格式校验失败
                await mark_run_terminal(
                    run_id,
                    "failed",
                    "invalid_input_message",
                    str(exc),
                    worker_id=worker_id,
                )
                return

        # 运行清单必须在真正构造执行上下文前固化；固化失败时执行不得开始。
        try:
            execution_snapshot = await persist_run_manifest(run=run, user=user, worker_id=worker_id)  # 步骤 4：write-once 固化
        except Exception as manifest_error:  # manifest 固化失败 → 永远不能开始执行
            logger.error(f"Failed to persist AgentRun manifest: run={run_id}", exc_info=True)
            await mark_run_terminal(
                run_id,
                "failed",
                error_type="manifest_persist_failed",
                error_message=f"运行清单固化失败，执行未开始：{manifest_error}",
                worker_id=worker_id,
            )
            return

        # 固化期间用户可能已取消；复查一次，把取消竞态窗口恢复到执行开始前的水平。
        if await _is_cancel_requested(run_id):
            raise asyncio.CancelledError(f"run {run_id} cancelled after manifest recorded")

        meta = {  # 步骤 6：构建 meta dict —— 后面传给 chat_service 做 LangGraph 执行参数
            "run_id": run_id,
            "request_id": request_id,
            "agent_slug": agent_slug,
            "thread_id": thread_id,
            "uid": user.uid,
            "has_image": bool(image_content),
            "attachment_file_ids": input_metadata.get("attachment_file_ids") or [],
            "model_spec": payload.get("model_spec"),
            "tool_approval_mode": payload.get("tool_approval_mode"),
            "run_type": run_type,
            "created_by_run_id": run.created_by_run_id,
            "worker_id": worker_id,
            "runtime_scope_id": str(getattr(run, "runtime_scope_id", None) or thread_id),  # scope_id fallback 到 thread_id
            "workdir_relative_path": workdir_binding.workdir_path,
            "workdir_path": runtime_workdir_path(workdir_binding.workdir_path),  # 相对路径 → 沙箱内绝对路径
        }
        if run_type == "subagent":  # subagent 额外带 parent_thread_id（用于识别父子关系）
            meta["parent_thread_id"] = runtime.get("parent_thread_id")
        if input_metadata.get("source"):  # source 字段（前端来源标识，调试用）
            meta["source"] = input_metadata.get("source")
        if isinstance(input_metadata.get("agent_invocation_meta"), dict):  # agent_invocation_meta（subagent 调用链元数据）
            meta["agent_invocation_meta"] = input_metadata.get("agent_invocation_meta") or {}

        await run_ctx.start()  # 步骤 5：启动 RunContext 协程（取消监控 + 心跳续租）
        metadata_event = {  # 构建 metadata 事件（发给事件流，前端用来显示 Run 基本信息）
            "request_id": request_id,
            "agent_slug": agent_slug,
            "uid": uid,
            "source": input_metadata.get("source"),
            "run_type": run_type,
            "created_by_run_id": run.created_by_run_id,
            "subagent_slug": agent_slug if run_type == "subagent" else None,  # subagent 专属字段
        }
        if isinstance(input_metadata.get("agent_invocation_meta"), dict):
            metadata_event["agent_invocation_meta"] = input_metadata.get("agent_invocation_meta") or {}

        await _append_run_event_best_effort(  # 先发 metadata 事件（前端用来展示 Run 基本信息）
            run_id,
            "metadata",
            metadata_event,
            thread_id=thread_id,
        )
        terminal_set = False  # 标记：Run 是否已在 stream 循环内显式转为终态
        pending_interrupt: tuple[dict, str | None] | None = None  # 暂存 subagent 的 interrupt（等 subagent 完成后处理）
        async with pg_manager.get_async_session_context() as db:  # 获取 DB 会话（chat_service 执行期间要用）
            if run_type == "resume":  # 步骤 7a：resume 模式 → 从 interrupted 状态恢复
                stream = stream_agent_resume(
                    thread_id=thread_id,
                    resume_input=resume_input,  # 人类回答/审批决定
                    meta=meta,
                    current_user=user,
                    db=db,
                    execution_snapshot=execution_snapshot,
                )
            elif run_type in {"chat", "subagent"}:  # 步骤 7b：chat / subagent 模式 → 全新执行
                stream = stream_agent_chat(
                    agent_slug=agent_slug,
                    thread_id=thread_id,
                    meta=meta,
                    input_message=normalized_input_message,
                    current_user=user,
                    db=db,
                    save_user_message=False,  # worker 侧不保存用户消息（前端提交时已保存）
                    execution_snapshot=execution_snapshot,
                )
            else:
                raise RuntimeError(f"unsupported run_type after validation: {run_type}")  # 理论上不会到这里

            # 步骤 8：消费 stream —— 逐 chunk 处理
            async for chunk_bytes in _consume_stream_with_cancel(stream, run_ctx):  # 可取消迭代器
                for chunk in _iter_json_chunks(chunk_bytes):  # NDJSON bytes → 多个 dict chunk
                    target_thread_id = _chunk_thread_id(chunk, thread_id)  # chunk 属于哪个 thread（subagent 会不同）
                    if chunk.get("status") == "loading":  # loading 事件 → 缓冲
                        await writer.append(chunk, thread_id=target_thread_id)
                        continue

                    await writer.flush(target_thread_id)  # 非 loading 事件先 flush 缓冲（保证 loading 在它之前到达前端）
                    status = chunk.get("status") or "event"
                    event_type, event_payload = _map_chunk_to_run_event(chunk)  # 映射到事件流类型
                    is_parent_approval = target_thread_id == thread_id and status in {  # 主 Run 的 interrupt（需要暂存）
                        "ask_user_question_required",
                        "human_approval_required",
                    }
                    if is_parent_approval:  # 主 Run 的 interrupt → 暂存，让 stream 循环结束后统一处理
                        pending_interrupt = (chunk, target_thread_id)
                    elif event_type != "end" and not (  # 其他事件正常发（但主 Run 的 error/interrupted 由后面的终态处理单独发）
                        target_thread_id == thread_id and status in {"error", "interrupted"}
                    ):
                        await _append_run_event_best_effort(
                            run_id,
                            event_type,
                            event_payload,
                            thread_id=target_thread_id,
                        )

                    if await run_ctx.is_cancelled():  # 实时检查取消信号（loading 期间用户也可能点取消）
                        raise asyncio.CancelledError(f"run {run_id} cancelled")

                    if target_thread_id != thread_id:  # subagent 的 chunk → 只发事件流，不影响主 Run 状态
                        continue

                    # 主 Run 自身的终态判断：
                    if status == "finished":  # 正常完成
                        if chunk.get("terminal_committed") is True:  # LangGraph 已自行 CAS 了终态（某些路径）
                            committed_run = await _get_run(run_id)
                            if committed_run is not None:
                                await _finish_execution_tree_children(committed_run)  # 收敛后代
                            await _release_runtime_before_terminal_event(committed_run)  # 清理 runtime
                            await _append_end_event(  # 发 end
                                run_id,
                                "completed",
                                thread_id=thread_id,
                                payload={"chunk": chunk},
                            )
                            terminal_set = True  # 标记已终态
                        else:  # 否则自己调用 _finish_run 做终态收敛
                            transition = await _finish_run(
                                run_id,
                                "completed",
                                thread_id=thread_id,
                                chunk=chunk,
                                current_user=user,
                                worker_id=worker_id,
                            )
                            terminal_set = transition.status in TERMINAL_RUN_STATUSES
                    elif status == "error":  # LangGraph 内部报错 → Run failed
                        transition = await _finish_run(
                            run_id,
                            "failed",
                            thread_id=thread_id,
                            chunk=chunk,
                            error_type=chunk.get("error_type") or "stream_error",
                            error_message=chunk.get("error_message") or chunk.get("message"),
                            current_user=user,
                            worker_id=worker_id,
                            publish_end=False,  # 先不发 end（下面要先发 error 事件再发 end）
                        )
                        if transition.changed:  # 状态确实改了
                            await _append_run_event_best_effort(  # 先发 error 事件
                                run_id,
                                event_type,
                                event_payload,
                                thread_id=target_thread_id,
                            )
                            await _append_end_event(  # 再发 end
                                run_id,
                                transition.status or "failed",
                                thread_id=thread_id,
                                payload={"chunk": chunk},
                            )
                        terminal_set = transition.status in TERMINAL_RUN_STATUSES
                    elif status == "interrupted":  # LangGraph 主动中断（非用户取消）
                        status_value = "cancelled" if await _is_cancel_requested(run_id) else "interrupted"  # 区分用户取消 vs agent 自中断
                        transition = await _finish_run(
                            run_id,
                            status_value,  # cancelled 或 interrupted
                            thread_id=thread_id,
                            chunk=chunk,
                            error_type=status_value,
                            error_message=chunk.get("message"),
                            current_user=user,
                            worker_id=worker_id,
                            publish_end=False,
                        )
                        if transition.changed or transition.status == "interrupted":
                            await _append_run_event_best_effort(
                                run_id,
                                event_type,
                                event_payload,
                                thread_id=target_thread_id,
                            )
                            await _append_end_event(
                                run_id,
                                transition.status or status_value,
                                thread_id=thread_id,
                                payload={"chunk": chunk},
                            )
                        terminal_set = transition.status in TERMINAL_RUN_STATUSES

        await writer.flush()  # stream 循环结束后 flush 剩余 loading 缓冲
        if pending_interrupt and not terminal_set:  # 有待处理的主 Run interrupt（人类问题/工具审批）且尚未终态
            interrupt_chunk, interrupt_thread_id = pending_interrupt
            event_type, event_payload = _map_chunk_to_run_event(interrupt_chunk)

            # 提取第一个问题的文本（用于 error_message 显示）
            questions = interrupt_chunk.get("questions")
            first_question = ""
            if isinstance(questions, list) and questions:
                first = questions[0]
                if isinstance(first, dict):
                    first_question = str(first.get("question") or "").strip()

            interrupt_status = interrupt_chunk.get("status")
            transition = await _finish_run(  # 标记 Run 为 interrupted（人类处理后会 resume）
                run_id,
                "interrupted",
                thread_id=thread_id,
                chunk=interrupt_chunk,
                error_type=interrupt_status,
                error_message=(
                    "需要用户审批工具操作"  # human_approval_required → 提示审批
                    if interrupt_status == "human_approval_required"
                    else first_question or "需要用户回答问题"  # ask_user_question_required → 显示问题文本
                ),
                current_user=user,
                worker_id=worker_id,
                publish_end=False,
            )
            if transition.changed or transition.status == "interrupted":
                await _append_run_event_best_effort(
                    run_id,
                    event_type,
                    event_payload,
                    thread_id=interrupt_thread_id,
                )
                await _append_end_event(
                    run_id,
                    transition.status or "interrupted",
                    thread_id=thread_id,
                    payload={"chunk": interrupt_chunk},
                )
            terminal_set = transition.status in TERMINAL_RUN_STATUSES

        if not terminal_set:  # stream 循环正常结束但没显式终态 → 兜底 completed（LangGraph 正常跑完没发 chunk 的 edge case）
            if await run_ctx.is_cancelled():  # 兜底前再查一次取消
                raise asyncio.CancelledError(f"run {run_id} cancelled")
            finished_chunk = {"status": "finished", "request_id": request_id}  # 构造伪 finished chunk
            await _finish_run(
                run_id,
                "completed",
                thread_id=thread_id,
                chunk=finished_chunk,
                current_user=user,
                worker_id=worker_id,
            )

    # ========== 异常处理 ==========
    except asyncio.CancelledError as cancellation:  # 步骤 10a：CancelledError —— 可能是用户主动取消，也可能是基础设施中断
        await _flush_writer_best_effort(writer)  # 先 flush 已缓冲的事件
        if run_ctx.lease_lost:  # 心跳续租失败（lease 被别人抢走了）→ 无法再写终态，直接返回
            logger.warning(f"Run stopped after losing its lease: {run_id}")
            return
        if await _confirmed_user_cancel(run_id):  # PostgreSQL 已确认 cancelled → 用户主动取消路径
            transition = await _finish_user_cancel(
                run_id=run_id,
                request_id=request_id,
                thread_id=thread_id,
                current_user=user,
                worker_id=worker_id,
                writer=writer,
                run=run,
            )
            logger.info(f"Run user cancellation settled: run={run_id}, changed={transition.changed}")
            return

        # 基础设施中断（worker 被 signal 终止、ARQ ctx 超时等）—— 尝试释放 lease 让别的 worker 重试
        try:
            released = await release_run_lease_for_retry(run_id, worker_id)
        except Exception:
            logger.error(f"Infrastructure cancellation could not release AgentRun lease: run={run_id}", exc_info=True)
            raise cancellation  # 释放失败 → 只能再抛 CancelledError 让 ARQ 记录
        if not released and await _confirmed_user_cancel(run_id):  # 释放失败但发现用户已取消 → 并发取消场景
            transition = await _finish_user_cancel(
                run_id=run_id,
                request_id=request_id,
                thread_id=thread_id,
                current_user=user,
                worker_id=worker_id,
                writer=writer,
                run=run,
            )
            logger.info(f"Run concurrent user cancellation settled: run={run_id}, changed={transition.changed}")
            return
        if not released:
            logger.warning(f"Infrastructure cancellation could not release AgentRun lease: run={run_id}")
        raise  # 释放成功 → 抛 CancelledError 让 ARQ 重试（Run 回到 QUEUED 状态）
    except RuntimeCleanupPendingError:  # 步骤 10b：显式透传给 ARQ 重试（等 runtime 清理完再执行）
        raise
    except ExceptionGroup as e:  # 步骤 10c：Python 3.11+ ExceptionGroup（多异常聚合）→ 统一按 worker_error 处理
        await _flush_writer_best_effort(writer)
        message = str(e)
        logger.error(f"Run failed {run_id}: {message}")
        error_chunk = {
            "status": "error",
            "error_type": "worker_error",
            "error_message": message,
            "request_id": request_id,
            "retryable": False,  # ExceptionGroup 不可重试
        }
        transition = await _finish_run(
            run_id,
            "failed",
            thread_id=thread_id,
            chunk=error_chunk,
            error_type="worker_error",
            error_message=message,
            current_user=user,
            worker_id=worker_id,
            publish_end=False,
        )
        if transition.changed:
            await _append_run_event_best_effort(
                run_id,
                "error",
                {"chunk": error_chunk, "retryable": False},
                thread_id=thread_id,
            )
            await _append_end_event(run_id, "failed", thread_id=thread_id, payload={"chunk": error_chunk})
        return
    except Exception as e:  # 步骤 10d：通用 Exception —— 区分可重试 vs 不可重试
        await _flush_writer_best_effort(writer)
        if _is_retryable_exception(e):  # 可重试异常（DB 连接、网络、RetryableRunError 等）
            job_try = _job_try(ctx)
            logger.warning(f"Run retryable failure {run_id} (try={job_try}): {e}")
            retryable_error_chunk = {
                "status": "error",
                "error_type": "retryable_worker_error",
                "error_message": str(e),
                "request_id": request_id,
                "retryable": True,  # 标记可重试
                "job_try": job_try,
            }
            if await _confirmed_user_cancel(run_id):  # 并发取消 → 优先处理
                await _finish_user_cancel(
                    run_id=run_id,
                    request_id=request_id,
                    thread_id=thread_id,
                    current_user=user,
                    worker_id=worker_id,
                    writer=writer,
                    run=run,
                )
                return
            if _is_last_try(ctx):  # 最后一次重试 → 不能再重试，直接 failed
                transition = await _finish_run(
                    run_id,
                    "failed",
                    thread_id=thread_id,
                    chunk=retryable_error_chunk,
                    error_type="retryable_worker_error",
                    error_message=str(e),
                    current_user=user,
                    worker_id=worker_id,
                    publish_end=False,
                )
                if transition.changed:
                    await _append_run_event_best_effort(
                        run_id,
                        "error",
                        {"chunk": retryable_error_chunk, "retryable": True},
                        thread_id=thread_id,
                    )
                    await _append_end_event(
                        run_id,
                        transition.status or "failed",
                        thread_id=thread_id,
                        payload={"chunk": retryable_error_chunk},
                    )
                logger.error(f"Run failed after retries exhausted {run_id}: {e}")
                return

            # 非最后一次重试 → 释放 lease，标记 cleanup pending，抛 RetryableRunError 让 ARQ 重试
            if not await release_run_lease_for_retry(run_id, worker_id):  # lease 已被别人抢占 → 放弃重试
                if await _confirmed_user_cancel(run_id):  # 并发取消
                    await _finish_user_cancel(
                        run_id=run_id,
                        request_id=request_id,
                        thread_id=thread_id,
                        current_user=user,
                        worker_id=worker_id,
                        writer=writer,
                        run=run,
                    )
                    return
                logger.warning(f"Run retry skipped after ownership changed: {run_id}")
                return
            retry_run = await _get_run(run_id)
            if retry_run is not None and retry_run.run_type != "subagent":
                await _require_runtime_cleanup(retry_run, f"Run {run_id} 尚未完成 retry runtime cleanup")  # 让 ARQ 重试清理
            await _append_run_event_best_effort(  # 先发 retryable error 事件（让前端知道重试中）
                run_id,
                "error",
                {"chunk": retryable_error_chunk, "retryable": True},
                thread_id=thread_id,
            )
            if isinstance(e, RetryableRunError):  # 已经是 RetryableRunError → 直接透传
                raise
            raise RetryableRunError(str(e)) from e  # 包装成 RetryableRunError

        # 不可重试异常 → 直接 failed
        logger.error(f"Run failed {run_id}: {e}")
        error_chunk = {
            "status": "error",
            "error_type": "worker_error",
            "error_message": str(e),
            "request_id": request_id,
            "retryable": False,
        }
        transition = await _finish_run(
            run_id,
            "failed",
            thread_id=thread_id,
            chunk=error_chunk,
            error_type="worker_error",
            error_message=str(e),
            current_user=user,
            worker_id=worker_id,
            publish_end=False,
        )
        if transition.changed:
            await _append_run_event_best_effort(
                run_id,
                "error",
                {"chunk": error_chunk, "retryable": False},
                thread_id=thread_id,
            )
            await _append_end_event(run_id, "failed", thread_id=thread_id, payload={"chunk": error_chunk})
        return
    finally:  # 步骤 11：finally 块 —— 无论成功失败都要做的清理
        await run_ctx.close()  # 停止心跳协程 + 清理取消监控
        try:
            final_run = await _get_run(run_id)  # 最终状态查询
        except Exception:
            logger.error(f"Failed to load AgentRun during lifecycle cleanup: run={run_id}", exc_info=True)
            final_run = None
        if final_run and final_run.status in TERMINAL_RUN_STATUSES:
            await _finish_execution_tree_children(final_run)  # 确保后代 subagent 也收敛
        if final_run and final_run.status == "cancelled":
            await _clear_cancel_signal_best_effort(run_id)  # 清理 Redis 取消信号（best-effort，避免残留影响后续重试）
        # completed 后尝试派发线程的下一个排队请求（串行执行模型：一个 user 同一 agent 同一 thread 只能有一个 running 的 Run）
        if final_run and final_run.status == "completed" and not final_run.runtime_cleanup_pending:
            await dispatch_next_request(
                uid=uid,
                agent_slug=agent_slug,
                thread_id=thread_id,
            )


async def _load_input_message(message_id: int | None) -> Message | None:
    """加载 run 绑定的输入消息；worker 从这里恢复 query、resume、图片和请求元数据。"""
    if not message_id:  # 无 message_id → 没有绑定消息
        return None
    async with pg_manager.get_async_session_context() as db:
        result = await db.execute(select(Message).where(Message.id == message_id))  # SQLAlchemy 查询
        return result.scalar_one_or_none()  # 返回 Message 实例或 None


async def _reconcile_agent_run_leases_forever() -> None:
    """周期收敛失去 heartbeat 的 Run（链路阶段 5 —— 后台自治协程）。

    这是整条链路的"自愈保险"——Worker 启动时由 _worker_startup 创建并挂在 ctx 中，
    永不退出（除非 shutdown 时被 cancel）。多个 Worker 并发执行也安全：每轮清理
    都通过 AgentRunRepository 的行锁 + CAS 保证单赢家。

    为什么需要自治协程？
      1. CAS lease 模型下，Worker 崩溃后 lease 会过期，但需要有人把过期的 RUNNING Run
         重新回退到 QUEUED 让别的 Worker 接手——这就是 reconcile_expired_run_leases。
      2. Runtime 清理可能因异常失败，留下 runtime_cleanup_pending 的僵尸 Run——
         reconcile_pending_runtime_cleanups 负责清理它们。
      3. Worker 可能在 finalize_dispatch 的 db.commit() 之后、enqueue_agent_run() 之前
         崩溃——PostgreSQL 里有 status=pending 的 Run 但 ARQ 没收到。
         recover_pending_dispatches 扫描这些 pending Run，再次投递 ARQ。

    每 RUN_RECONCILIATION_SECONDS（默认 30s）执行一轮四步清理：
      Step 1: reconcile_expired_run_leases      —— 把 lease 过期的 RUNNING Run 收回 QUEUED
      Step 2: reconcile_pending_runtime_cleanups —— 清理标记了 cleanup pending 但上一轮失败的 Run
      Step 3: recover_pending_dispatches        —— 恢复 dispatch 时崩溃的 pending 状态 Run
      Step 4: _publish_reconciliation_health    —— Redis 心跳（运维监控 worker 是否在正常自愈）

    调用入口：_worker_startup() 通过 asyncio.create_task() 启动
    关闭钩子：_worker_shutdown() cancel 本协程
    """
    while True:  # 永不停歇
        await asyncio.sleep(RUN_RECONCILIATION_SECONDS)  # 等待下一轮
        try:
            reconciled_ids = await reconcile_expired_run_leases()  # 清理过期 lease
            if reconciled_ids:
                logger.warning(f"Reconciled expired AgentRun leases: count={len(reconciled_ids)}")
            cleaned_ids = await reconcile_pending_runtime_cleanups()  # 清理 pending runtime
            if cleaned_ids:
                logger.warning(f"Reconciled pending runtime cleanups: count={len(cleaned_ids)}")
            await recover_pending_dispatches()  # 恢复 pending dispatch
            await _publish_reconciliation_health()  # 上报健康
        except asyncio.CancelledError:  # shutdown 时被 cancel → 干净退出
            raise
        except Exception:  # 其他异常 → 打日志，继续循环
            logger.error("Failed to reconcile expired AgentRun leases", exc_info=True)


async def _publish_reconciliation_health() -> None:
    """续租 worker 的 AgentRun lease 收敛能力；持续失败后 readiness 自动失效。

    在 Redis 上写一个带 TTL 的 key（WORKER_RECONCILIATION_HEALTH_KEY），
    值为当前 worker_id。外部探针（如 Kubernetes readiness probe）可以用这个 key
    判断 worker 是否在正常做 reconcile——如果 key 过期说明 worker 卡死了。
    """

    redis = await get_redis_client()
    await redis.set(
        WORKER_RECONCILIATION_HEALTH_KEY,
        WORKER_ID,
        ex=WORKER_RECONCILIATION_HEALTH_TTL_SECONDS,  # TTL 默认 90s（reconcile 每 30s 跑一次，留 3 倍余量）
    )


async def _worker_startup(ctx):
    """ARQ Worker 启动钩子（on_startup）。

    初始化顺序很重要（每个步骤依赖上一步的结果）：
      1. 校验 ctx + 安全检查
      2. 设置 ctx['worker_id']（让所有 job 共享同一进程标识）
      3. 初始化 DB 连接池 + 校验 schema
      4. 加载系统选项（system_options）
      5. 初始化内置 MCP servers 和 skills
      6. 启动时做一次 reconcile（收上一轮崩溃残留的 Run）
      7. 启动后台 reconcile 协程（挂在 ctx 里，shutdown 时 cancel）
    """

    if not isinstance(ctx, dict):
        raise TypeError("ARQ worker context 必须是字典")
    AuthUtils.require_security_secrets()  # 确保安全密钥已配置（jwt secret 等）
    ctx["worker_id"] = WORKER_ID  # 写入 ctx，让 _worker_identity() 优先取这里
    pg_manager.initialize()  # 初始化 DB 连接池
    await pg_manager.require_current_schema(include_knowledge=not lite_mode_enabled())  # 校验 DB schema 版本匹配
    async with pg_manager.get_async_session_context() as session:
        from aap.config.options import (  # 延迟 import 避免启动循环依赖
            ensure_options_in_db,
            invalidate_option_cache,
            system_options,
        )

        await ensure_options_in_db(session)  # 确保 system_options 表有默认行
        await session.commit()
    await invalidate_option_cache(system_options.key)  # 让 system_options 重新从 DB 加载
    try:
        await ensure_builtin_mcp_servers_in_db()  # 内置 MCP server 注册（可选，失败不致命）
    except Exception as exc:
        logger.error(
            "Optional worker component failed: component=builtin_mcp_servers, type=%s",
            type(exc).__name__,
        )
    async with pg_manager.get_async_session_context() as session:
        await init_builtin_skills(session)  # 初始化内置 skills
    reconciled_ids = await reconcile_expired_run_leases()  # 启动时立即清理上一轮残留
    if reconciled_ids:
        logger.warning(f"Reconciled expired AgentRun leases at startup: count={len(reconciled_ids)}")
    await reconcile_pending_runtime_cleanups()
    await recover_pending_dispatches()
    await _publish_reconciliation_health()  # 先报一次健康
    ctx[_RECONCILIATION_TASK_KEY] = asyncio.create_task(_reconcile_agent_run_leases_forever())  # 启动后台协程


async def _worker_shutdown(ctx):
    """ARQ Worker 关闭钩子（on_shutdown）。

    1. cancel 后台 reconcile 协程（让它退出循环）
    2. 关闭 Redis queue 客户端（run_queue_service）
    3. 关闭 DB 连接池
    """

    if isinstance(ctx, dict):
        reconciliation_task = ctx.pop(_RECONCILIATION_TASK_KEY, None)  # 取出后台协程引用
        if reconciliation_task is not None:
            reconciliation_task.cancel()  # 发 cancel 信号
            await asyncio.gather(reconciliation_task, return_exceptions=True)  # 等它退出
    from aap.services.run_queue_service import close_queue_clients  # 延迟 import

    await close_queue_clients()  # 关闭 Redis 连接
    await pg_manager.close()  # 关闭 DB 连接池


class WorkerSettings:
    """ARQ Worker 配置类（链路阶段 1 —— Worker 进程生命周期）。

    这是 ARQ 的配置入口——ARQ 在启动时从此类读取所有 worker 配置。
    server/worker_main.py 的 `from aap.services.run_worker import WorkerSettings`
    让 ARQ 框架自动发现并使用此类。

    在整条 ARQ 消费链路中，本类的角色是"装配线"：将业务函数（process_agent_run）、
    生命周期钩子（startup/shutdown）、重试策略、超时策略等全部交给 ARQ 框架托管。

    关键字段：
      functions: [process_agent_run]     —— 唯一的 job handler，所有 enqueue_job("process_agent_run", run_id) 最终回调此函数
      max_tries: 2                        —— 每个 job 最多 2 次尝试（首次 attempt=1 + 重试 attempt=2）
      retry_jobs: True                    —— ARQ 遇到 RetryJob 子类（RetryableRunError / RuntimeCleanupPendingError）时自动重试
      job_timeout: 3600                   —— 单 job 最长执行时间 1 小时（覆盖超长 agent 场景），可通过 AAP_JOB_TIMEOUT_SECONDS 覆盖
      on_startup: _worker_startup         —— 启动钩子：初始化 PG/Redis 连接池 + schema 校验 + 启动时 reconcile + 启动后台协程
      on_shutdown: _worker_shutdown       —— 关闭钩子：cancel 后台 reconcile 协程 + 关闭 Redis/PG 连接池
      redis_settings: get_arq_redis_settings() —— ARQ 连接 Redis 的配置
    """
    functions = [process_agent_run]  # 唯一的 job handler（dispatch_next_request 只 enqueue 这一种）
    max_tries = 2  # ARQ 重试次数（attempt 计入 max_tries，所以 2 = 首次 + 1 次重试）
    retry_jobs = True  # ARQ 遇到 RetryJob 子类时自动重试（配合 RuntimeCleanupPendingError 使用）
    # 单任务最长执行时间（秒），可配置：超长图谱构建/深度检索场景需调大，
    # 避免长任务被 arq 取消并误标为 cancelled。
    job_timeout = int(os.getenv("AAP_JOB_TIMEOUT_SECONDS", "3600"))
    keep_result = 60  # job 结果在 Redis 中保留 60s（process_agent_run 不依赖此值）
    health_check_interval = WORKER_HEALTH_INTERVAL_SECONDS  # ARQ 内部健康检查间隔（与 reconcile 独立）
    health_check_key = WORKER_HEALTH_KEY
    on_startup = _worker_startup
    on_shutdown = _worker_shutdown
    redis_settings = get_arq_redis_settings()