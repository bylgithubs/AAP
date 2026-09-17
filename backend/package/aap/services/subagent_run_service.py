"""Subagent run orchestration service.

【模块职责】管理 **父子 AgentRun 关系**（主 Run → 子 Run）。

当主 Agent 的 tool 执行 `task(subagent_slug, description)` 时，会触发
SubagentRunService.start() 创建一个独立的子 AgentRun。子 Run 有自己的
thread_id（独立对话线程）、独立 conversation、独立 sandbox/workdir，
执行完后结果通过 execution_tree 收敛回主 Run。

【核心概念】
  - SubagentThread：父子线程关系记录（child_thread_id ↔ parent_conversation_id）
  - child_thread_id：子 Run 专用的 thread_id，由 hash(parent_thread_id + subagent_slug + tool_call_id) 确定性生成
  - 子 Run 的 conversation 状态 = "subagent"（与普通对话区分）
  - 子 Run 的 created_by_run_id 指向主 Run（execution_tree 据此收敛后代）

【委托边界】
  本模块**故意**不做这些事（委托给 agent_run_service）：
  - request_id 幂等性检查
  - active-run 冲突检查
  - 输入消息持久化
  - AgentRun 行创建
  - 队列入队
  这些全部走共享的 AgentRun 生命周期边界（agent_run_service），
  本模块只负责"子 Run 特有"的逻辑：父子关系、子线程创建、runtime payload 组装。

调用入口：
  - LangGraph 的 task tool（BaseAgent.tools.task → SubagentRunService.start）
  - run_worker._finish_execution_tree_children 读取子 Run 状态
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

import aap.services.agent_run_service as agent_run_service
from fastapi import HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from aap.agents.tool_approval import DEFAULT_TOOL_APPROVAL_MODE
from aap.repositories.agent_run_repository import AgentRunRepository
from aap.repositories.conversation_repository import ConversationRepository
from aap.repositories.project_repository import ProjectRepository
from aap.repositories.subagent_thread_repository import SubagentThreadRepository
from aap.services.input_message_service import AgentRunInputMessage
from aap.storage.postgres.models_business import Agent, AgentRun, SubagentThread
from aap.utils.datetime_utils import format_utc_datetime
from aap.utils.hash_utils import hash_id, subagent_child_thread_id


# ==================== 数据类 ====================

@dataclass(frozen=True)
class SubagentStartResult:
    """子 Run 启动/继续的返回结果（frozen 不可变，防止被意外修改）。"""
    run: AgentRun         # 子 Run ORM 实例
    created: bool         # True = 新建；False = 幂等命中已有 Run
    continuing: bool      # True = 继续已有子线程（requested_thread_id 非空）；False = 新建子线程
    relation: SubagentThread  # 父子线程关系记录


@dataclass(frozen=True)
class SubagentRunBusy(Exception):
    """子 Run 目标线程上有活跃 Run，无法启动新的（409 Conflict 语义）。

    这不是真的"异常"——正常流程中可能遇到（用户快速连续发两次相同 task），
    主 Agent 拿到后应该 wait 现有子 Run 完成而不是重试。
    """
    thread_id: str
    active_run_id: str | None
    active_run_status: str | None
    message: str | None

    def to_payload(self) -> dict:
        """序列化成主 Agent 能理解的 dict（会被作为 task tool 的返回值）。"""
        return {
            "status": "busy",
            "thread_id": self.thread_id,
            "active_run_id": self.active_run_id,
            "active_run_status": self.active_run_status,
            "message": self.message,
        }


# ==================== 序列化工具 ====================

def subagent_run_urls(run_id: str) -> dict[str, str]:
    """生成子 Run 对外暴露的事件流和结果查询 URL。

    主 Agent 通过 task tool 返回值把这些 URL 告知前端，
    前端可以直接订阅子 Run 的事件流（独立于主 Run 事件流）。
    """
    return {
        "events_url": f"/api/agent/runs/{run_id}/events",
        "result_url": f"/api/agent/runs/{run_id}/result",
    }


def serialize_subagent_run_state(run: AgentRun) -> dict:
    """把子 Run 序列化成父 Agent 状态可用的摘要 dict。

    这个 dict 会作为父 Run 的 tool_call 结果存储，前端面板按 tool_call_id 回填展示。
    注意：任务描述不在此冗余存储——其唯一来源是父对话里 task 工具调用的入参。

    Raises:
        ValueError: subagent run 缺少 input_payload/runtime/tool_call_id（数据完整性检查）
    """
    payload = run.input_payload
    if not isinstance(payload, dict):
        raise ValueError("subagent run 缺少 input_payload")
    runtime = payload.get("runtime")
    if not isinstance(runtime, dict):
        raise ValueError("subagent run 缺少 runtime")
    tool_call_id = str(runtime.get("tool_call_id") or "").strip()
    if not tool_call_id:
        raise ValueError("subagent run 缺少 tool_call_id")

    state = {
        "id": tool_call_id,                            # ← LangGraph tool_call_id（前端用它关联展示）
        "run_id": run.id,
        "subagent_slug": run.agent_slug,
        "subagent_name": runtime.get("subagent_name"),
        "child_thread_id": run.conversation_thread_id,
        "status": run.status,
        "created_at": format_utc_datetime(run.created_at),
        "completed_at": format_utc_datetime(run.finished_at),
        "error": run.error_message,
        **subagent_run_urls(run.id),
    }
    return {key: value for key, value in state.items() if value is not None}


# ==================== 主服务类 ====================

class SubagentRunService:
    """子 Run 编排服务——封装父子 Run 关系管理的全部业务逻辑。

    一个实例绑定一个 AsyncSession（与 repository 模式一致）。
    """

    def __init__(self, db: AsyncSession):
        self.db = db
        self.run_repo = AgentRunRepository(db)
        self.conv_repo = ConversationRepository(db)
        self.project_repo = ProjectRepository(db)
        self.thread_repo = SubagentThreadRepository(db)

    async def start(
        self,
        *,
        uid: str,
        created_by_run_id: str,
        agent_item: Agent,
        input_message: AgentRunInputMessage,
        tool_call_id: str,
        requested_thread_id: str | None = None,
        model_spec: str | None = None,
    ) -> SubagentStartResult:
        """启动或继续一个后台子 AgentRun，并在新建时入队 worker。

        完整流程：
          1. lock_run_for_user —— 锁主 Run 行（防并发创建子 Run）
          2. 校验：主 Run 存在且 running；子 Run 不能再创建子 Run（禁止嵌套）
          3. 生成/接收 child_thread_id（subagent_child_thread_id 确定性 hash）
          4. _ensure_thread_relation —— 确保 SubagentThread 关系存在（必要时创建）
          5. _create_run_record —— 创建 AgentRun 记录（委托 agent_run_service 做幂等检查）
          6. 新建 → commit + enqueue_agent_run；已存在 → 直接返回

        Args:
            uid: 用户 ID（权限校验用）
            created_by_run_id: 父 Run 的 id
            agent_item: 子 Agent 的 Agent 记录（目标 subagent）
            input_message: 子 Run 的输入消息（由 task tool 的 description 构造）
            tool_call_id: LangGraph 分配的 tool_call_id（确定性生成 child_thread_id 的输入之一）
            requested_thread_id: 继续已有子线程时传入（None = 新建）
            model_spec: 子 Run 的模型规格（默认继承主 Run）

        Returns:
            SubagentStartResult: 子 Run + 创建状态 + 线程关系

        Raises:
            SubagentRunBusy: 目标线程上有活跃 Run（409 语义）
            ValueError: 父 Run 状态不合法 / 子线程嵌套 / 关系不匹配

        调用入口：LangGraph BaseAgent.tools.task → SubagentRunService.start()
        """
        # 锁主 Run 行（SELECT FOR UPDATE），防止并发创建子 Run
        creator_run = await self.run_repo.lock_run_for_user(created_by_run_id, uid)
        if not creator_run:
            raise ValueError("父运行任务不存在")
        if getattr(creator_run, "status", "running") != "running":
            raise ValueError("父运行已结束，不能再创建子智能体")
        if getattr(creator_run, "run_type", None) == "subagent":
            raise ValueError("子智能体不能创建子智能体")  # 禁止嵌套（避免无限递归）

        # 确定 child_thread_id：requested_thread_id 非空 → 继续已有；否则 hash 生成
        child_thread_id = str(requested_thread_id or "").strip()
        continuing = bool(child_thread_id)  # continuing=True 表示"继续已有子线程"
        if not child_thread_id:
            child_thread_id = subagent_child_thread_id(
                creator_run.conversation_thread_id,
                agent_item.slug,
                tool_call_id,
            )

        # 确保父子线程关系存在（SubagentThread 记录 + child conversation）
        relation = await self._ensure_thread_relation(
            child_thread_id=child_thread_id,
            uid=uid,
            agent_item=agent_item,
            creator_run=creator_run,
            continuing=continuing,
        )

        # 幂等 request_id：hash 父 Run + child_thread_id + tool_call_id → 同一 tool_call 重入命中
        request_id = hash_id("req:", f"{creator_run.id}:{child_thread_id}:{tool_call_id}")
        try:
            run, created = await self._create_run_record(
                input_message=input_message,
                request_id=request_id,
                current_uid=uid,
                model_spec=model_spec,
                creator_run=creator_run,
                relation=relation,
                tool_call_id=tool_call_id,
            )
        except HTTPException as exc:
            detail = exc.detail
            # 409 run_busy → 转成 SubagentRunBusy（不是错误，是"已有活跃 Run"的信号）
            if exc.status_code == 409 and isinstance(detail, dict) and detail.get("code") == "run_busy":
                raise SubagentRunBusy(
                    thread_id=str(detail.get("thread_id") or child_thread_id),
                    active_run_id=detail.get("active_run_id"),
                    active_run_status=detail.get("active_run_status"),
                    message=detail.get("message"),
                ) from exc
            raise ValueError(detail if isinstance(detail, str) else json.dumps(detail, ensure_ascii=False)) from exc

        # 新建 Run → commit 并派发到 ARQ 队列；已存在 → 跳过（幂等命中）
        if created:
            await self.db.commit()
            await agent_run_service.enqueue_agent_run(run.id)

        return SubagentStartResult(
            run=run,
            created=created,
            continuing=continuing,
            relation=relation,
        )

    async def get_run_for_creator(self, *, uid: str, created_by_run_id: str, run_id: str) -> AgentRun:
        """在父 Run 作用域内读取子 Run（权限边界——防止 tool 访问其它对话的子任务）。

        子 Run 的 run_id 是公开的（前端能看到），但必须同时校验 created_by_run_id
        才能证明"这个子 Run 确实属于当前父 Run"。
        """
        execution_pair = await self.run_repo.get_subagent_run_with_creator(
            uid=uid,
            created_by_run_id=created_by_run_id,
            run_id=run_id,
        )
        if not execution_pair:
            raise ValueError("子智能体运行不存在或不属于当前父运行")
        _creator_run, run = execution_pair
        return run

    async def _create_run_record(
        self,
        *,
        input_message: AgentRunInputMessage,
        request_id: str,
        current_uid: str,
        model_spec: str | None,
        creator_run: AgentRun,
        relation: SubagentThread,
        tool_call_id: str,
    ) -> tuple[Any, bool]:
        """创建后台子 AgentRun 记录（委托 agent_run_service 做幂等/冲突检查）。

        流程：
          1. agent_run_service.prepare_agent_run_creation_scope —— 幂等 + 活跃 Run 检查
          2. 校验 relation 与 scope 匹配（防篡改）
          3. 构造 input_payload（model_spec + tool_approval_mode + runtime 三元组）
          4. agent_run_service.create_agent_run_input_message —— 保存用户消息到 conversation
          5. agent_run_service.persist_agent_run_record —— 写入 AgentRun 行

        Returns:
            tuple[AgentRun, bool]: (Run 实例, True=新建 / False=幂等命中)
        """
        if not input_message.content:
            raise HTTPException(status_code=422, detail="input_message 不能为空")

        # 准备创建 scope（含幂等检查 + active run 冲突检查）
        scope = await agent_run_service.prepare_agent_run_creation_scope(
            agent_slug=relation.subagent_slug,
            conversation_thread_id=relation.child_thread_id,
            request_id=request_id,
            current_uid=current_uid,
            db=self.db,
            run_type="subagent",
            agent_kind="subagent",
            created_by_run_id=creator_run.id,
            subagent_thread_relation_id=relation.id,
        )
        # 一致性校验（SubagentThread.relation.child_conversation_id 必须等于 scope.conversation.id）
        if relation.child_conversation_id != scope.conversation.id:
            raise HTTPException(status_code=409, detail="subagent thread relation 与本次运行不匹配")
        # 幂等命中已有 Run → 直接返回，不重复创建
        if scope.existing_run:
            return scope.existing_run, False

        # 再次校验：主 Run 的 conversation 必须等于 relation.parent_conversation_id
        if creator_run.conversation_id != relation.parent_conversation_id:
            raise HTTPException(status_code=409, detail="subagent thread relation 与本次运行不匹配")

        # 解析 model spec（子 Run 继承主 Run 的 model 配置，除非显式覆盖）
        context = agent_run_service.load_agent_run_context(scope.agent_item, scope.agent_backend)
        resolved_model_spec = await agent_run_service.resolve_agent_run_model_spec(
            model_spec,
            getattr(context, "model", None),
            self.db,
        )
        # runtime payload —— 子 Run 特有的元数据（会写入 input_payload.runtime）
        runtime_payload = {
            "tool_call_id": tool_call_id,
            "subagent_name": scope.agent_item.name,
            "parent_thread_id": creator_run.conversation_thread_id,
        }
        input_payload = {
            "model_spec": resolved_model_spec,
            "tool_approval_mode": creator_run.input_payload.get("tool_approval_mode", DEFAULT_TOOL_APPROVAL_MODE),
            "runtime": {key: value for key, value in runtime_payload.items() if value is not None},
        }
        # 为子 Run 的 input_message 附加 metadata（标记 source="subagent"，便于后续追踪）
        subagent_input_message = input_message.with_metadata(
            {
                "request_id": request_id,
                "source": "subagent",
                "raw_message": input_message.raw_message(),
            }
        )
        persisted_input_message = await agent_run_service.create_agent_run_input_message(
            db=self.db,
            conversation_id=scope.conversation.id,
            request_id=request_id,
            input_message=subagent_input_message,
        )
        return await agent_run_service.persist_agent_run_record(
            agent_slug=relation.subagent_slug,
            conversation_thread_id=relation.child_thread_id,
            runtime_scope_id=getattr(creator_run, "runtime_scope_id", None) or creator_run.conversation_thread_id,
            current_uid=current_uid,
            db=self.db,
            request_id=request_id,
            conversation_id=scope.conversation.id,
            run_type="subagent",
            input_payload=input_payload,
            persisted_input_message=persisted_input_message,
            created_by_run_id=creator_run.id,
            subagent_thread_relation_id=relation.id,
            source="subagent",
            channel="internal",
        )

    async def _ensure_child_conversation(
        self,
        *,
        child_thread_id: str,
        uid: str,
        agent_item: Agent,
        creator_run: AgentRun,
        parent_project_id: str,
    ):
        """确保子线程有对应 conversation；新线程会创建标记为 subagent 的对话。

        子 conversation 的 status = "subagent"（与普通对话区分，前端过滤用），
        metadata 里记录 parent_thread_id / created_by_run_id / subagent_slug 便于追溯。
        """
        conversation = await self.conv_repo.get_conversation_by_thread_id(child_thread_id)
        if conversation:
            # 已存在 → 校验一致性（必须是 subagent 状态、同一用户、同一 agent、同一 project）
            if conversation.uid != str(uid) or conversation.status == "deleted":
                raise ValueError("子智能体线程不存在")
            if conversation.status != "subagent":
                raise ValueError(f"子智能体线程 {child_thread_id} 已被普通对话占用")
            if conversation.agent_id != agent_item.slug:
                raise ValueError(f"子智能体线程 {child_thread_id} 属于智能体 {conversation.agent_id}")
            if conversation.project_id != parent_project_id:
                raise ValueError("子智能体线程与父对话的 Workdir 不一致")
            return conversation

        # 不存在 → 创建新 conversation（status 先留空，flush 后再更新为 "subagent"）
        conversation = await self.conv_repo.add_conversation(
            uid=uid,
            agent_id=agent_item.slug,
            title=f"SubAgent: {agent_item.name}",
            thread_id=child_thread_id,
            metadata={
                "source": "subagent",
                "parent_thread_id": creator_run.conversation_thread_id,
                "created_by_run_id": creator_run.id,
                "parent_conversation_id": creator_run.conversation_id,
                "subagent_slug": agent_item.slug,
            },
            project_id=parent_project_id,
        )
        conversation.status = "subagent"
        await self.db.flush()
        return conversation

    def _validate_thread_relation(
        self,
        relation: SubagentThread,
        *,
        child_thread_id: str,
        agent_item: Agent,
        creator_run: AgentRun,
    ) -> None:
        """校验已有 SubagentThread 关系仍属于当前父对话和子 Agent。

        防止关系被意外篡改：同一个 child_thread_id 不应被不同的父 Run 或不同的 subagent 复用。
        """
        if relation.parent_conversation_id != creator_run.conversation_id:
            raise ValueError(f"子智能体线程 {child_thread_id}：线程不属于当前对话")
        if relation.subagent_slug != agent_item.slug:
            raise ValueError(f"子智能体线程 {child_thread_id} 属于子智能体 {relation.subagent_slug or '未知'}")

    async def _ensure_thread_relation(
        self,
        *,
        child_thread_id: str,
        uid: str,
        agent_item: Agent,
        creator_run: AgentRun,
        continuing: bool,
    ) -> SubagentThread:
        """读取或创建父子线程关系（SubagentThread 记录 + child conversation）。

        流程：
          1. 校验父 conversation 存在 → 锁父 project → 锁父 conversation（行级锁防并发）
          2. 查已有 SubagentThread：
             a. 存在 → _validate_thread_relation 校验一致性 → 校验 child conversation → 返回
             b. 不存在 + continuing=True → 报错（"无法继续：找不到记录"）
             c. 不存在 + continuing=False → _ensure_child_conversation 创建子对话 → thread_repo.create
        """
        if creator_run.conversation_id is None:
            raise ValueError("父运行任务缺少 conversation_id，无法创建子智能体线程关系")
        parent_conversation = await self.conv_repo.get_conversation_by_id(creator_run.conversation_id)
        if parent_conversation is None or parent_conversation.uid != str(uid):
            raise ValueError("父运行任务的 Conversation 不存在")
        parent_project = await self.project_repo.lock_active_for_user(
            parent_conversation.project_id,
            str(uid),
        )
        if parent_project is None:
            raise ValueError("父运行任务的 Project 不存在")
        # 锁父 conversation（SELECT FOR UPDATE）—— 防并发创建子线程
        parent_conversation = await self.conv_repo.lock_conversation_by_thread_id(creator_run.conversation_thread_id)
        if (
            parent_conversation is None
            or parent_conversation.id != creator_run.conversation_id
            or parent_conversation.uid != str(uid)
            or parent_conversation.status == "deleted"
            or parent_conversation.project_id != parent_project.id
        ):
            raise ValueError("父运行任务的 Conversation 不存在")
        parent_project_id = parent_project.id

        existing = await self.thread_repo.get_by_child_thread_for_user(child_thread_id, uid)
        if existing:
            self._validate_thread_relation(
                existing,
                child_thread_id=child_thread_id,
                agent_item=agent_item,
                creator_run=creator_run,
            )
            child_conversation = await self.conv_repo.get_conversation_by_id(existing.child_conversation_id)
            if (
                child_conversation is None
                or child_conversation.uid != str(uid)
                or child_conversation.status == "deleted"
            ):
                raise ValueError("子智能体线程不存在")
            if child_conversation.project_id != parent_project_id:
                raise ValueError("子智能体线程与父对话的 Workdir 不一致")
            return existing
        # 没有已有 relation
        if continuing:
            raise ValueError(f"无法继续子智能体线程 {child_thread_id}：当前对话中没有找到对应的运行记录")
        child_conversation = await self._ensure_child_conversation(
            child_thread_id=child_thread_id,
            uid=uid,
            agent_item=agent_item,
            creator_run=creator_run,
            parent_project_id=parent_project_id,
        )
        return await self.thread_repo.create(
            uid=uid,
            parent_conversation_id=creator_run.conversation_id,
            child_conversation_id=child_conversation.id,
            child_thread_id=child_thread_id,
            subagent_slug=agent_item.slug,
            created_by_run_id=creator_run.id,
        )