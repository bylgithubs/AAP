"""AgentRun 运行清单与执行指纹。

【模块职责】在 run_worker 抢占 Run 执行所有权后、真正构造 LangGraph 执行上下文前，
解析本次运行实际采用的运行资产（agent、model、tools、skills、limits），
生成只含稳定标识与非敏感摘要的 **manifest**，并以规范化 JSON 的 SHA-256 作为 **指纹**。

【为什么需要 manifest？（Write-once 设计）】
  Agent 配置可能随时被修改（prompt 改了、换模型了、加了新 tool）。如果
  Run 重试时直接读取最新配置，会导致"同一个 Run 两次执行行为不同"——
  这在排障、审计、debug 时是灾难。

  manifest 就是在 Run 真正开始执行前 **冻结** 当时的运行资产快照：
  - agent 版本（backend_id）
  - model spec（实际生效的模型配置）
  - tool_approval_mode（人类审批模式）
  - skill 列表（每个 skill 的 version + content_hash）
  - limits（max_execution_steps、model_retry_times 等硬限制）
  - config_digest（完整 context 的 SHA-256 摘要，prompt 内容不直接存，只存摘要）
  - code_revision（部署时的 Git SHA）

  manifest 写入 AgentRun 行后 **永不再改**（write-once），重试时从数据库读 manifest
  恢复执行上下文，保证幂等性。历史 Run 保持 NULL 表示"unknown"（老版本 Run 没有 manifest）。

调用入口：
  - run_worker.process_agent_run (步骤 4) → persist_run_manifest → build_run_manifest_result
  - 重试场景 → 从 AgentRun.manifest_json 读回，直接用，不重新构建
"""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from aap.agents.buildin import agent_manager
from aap.agents.context import normalize_agent_context_config
from aap.agents.skills.runtime import resolve_runtime_skills_for_context
from aap.agents.skills.service import PERSONAL_SKILL_SOURCE_TYPE
from aap.repositories.agent_repository import AgentRepository
from aap.storage.postgres.models_business import AgentRun, Skill, User

# ==================== 常量 ====================

MANIFEST_SCHEMA_VERSION = 1  # manifest 格式版本（后续升级时递增）
# 直接进入 manifest 的关键 limit 字段——这些是"硬限制"，直接影响执行行为
# 未列出的 context 字段（如 prompt、temperature）只以 config_digest 形式存在
MANIFEST_LIMIT_FIELDS = (
    "max_execution_steps",          # 最大执行步数（LangGraph 中断阈值）
    "model_retry_times",            # 模型调用重试次数
    "summary_threshold",             # 触发对话摘要的 token 阈值
    "summary_keep_messages",        # 摘要保留的最近消息数
    "summary_tool_result_token_limit",  # 工具结果写入摘要的 token 上限
    "summary_l2_trigger_ratio",     # L2 摘要触发比例
)


# ==================== 数据类 ====================

@dataclass(frozen=True)
class RunManifestBuildResult:
    """构建 manifest 时同时返回的三项结果（frozen 表示不可变，防止后续被意外篡改）。

    为什么不直接返回 dict 而是 dataclass？
      - run_worker 后续会用到 normalised_context 和 skill_runtime_snapshot
        来构建 LangGraph 执行上下文，如果 manifest 和这两项分开构建，
        要么两次数据库查询，要么内存不一致。所以一次性打包返回。
    """

    manifest: dict  # ← 要写入 AgentRun.manifest_json 的持久化清单（write-once）
    normalized_context: dict  # ← 已规范化的 agent context（build context 时要用）
    skill_runtime_snapshot: dict[str, Any]  # ← skill 运行时快照（含预加载内容、source scope 等）


# ==================== 指纹工具 ====================

def canonical_json(payload: Any) -> str:
    """键排序 + 紧凑分隔符的确定性序列化。

    为什么要 canonical？
      - Python dict 迭代顺序在不同版本/构造方式下可能不同（虽然 3.7+ dict 有序，
        但 manifest 里嵌套 dict 由多处拼接而来，字段插入顺序可能不一致）
      - sha256 要求相同语义内容产生相同哈希 → sort_keys=True + 紧凑分隔符（无多余空格）
    """
    return json.dumps(payload, ensure_ascii=True, sort_keys=True, separators=(",", ":"), default=str)


def compute_manifest_fingerprint(manifest: dict) -> str:
    """计算运行清单的 SHA-256 指纹（用于对外展示/比对/manifest 完整性校验）。"""
    return hashlib.sha256(canonical_json(manifest).encode("utf-8")).hexdigest()


def compute_config_digest(normalized_context: dict) -> str:
    """对完整规范化 context 计算 SHA-256 摘要。

    prompt 等敏感/大体积内容不直接进入 manifest（避免 AgentRun 行太臃肿），
    只存这个摘要值。重试时如果需要恢复 context，会用 normalized_context 本身
    （build_run_manifest_result 已返回），config_digest 主要用于"比对两次运行
    的 prompt 配置是否变化"。
    """
    return hashlib.sha256(canonical_json(normalized_context or {}).encode("utf-8")).hexdigest()


def _resource_keys(value: Any) -> list[str]:
    """从 context 资源字段（tools/mcps/skills）中提取字符串键。

    context 里 tools/mcps/skills 字段可能是 list[dict]（每个元素有 slug 字段）
    或 list[str]（直接是 slug 字符串），这里统一提取出 str 列表。
    非列表或非字符串项忽略——防止不可序列化值进入 manifest。
    """
    if not isinstance(value, list):
        return []
    return [item for item in value if isinstance(item, str)]


# ==================== Manifest 组装 ====================

def build_manifest_payload(
    *,
    run_type: str,
    agent_slug: str,
    backend_id: str | None,
    model_spec: str | None,
    tool_approval_mode: str | None,
    normalized_context: dict,
    skill_entries: list[dict],
    code_revision: str | None,
    limits: dict,
) -> dict:
    """从已解析的执行资产组装 manifest dict（纯函数，无 DB 访问）。

    直接字段仅限稳定标识、摘要与关键 limit——prompt/temperature 等不直接存，
    只通过 config_digest 体现。

    Args:
        run_type: Run 类型（chat/subagent/resume）
        agent_slug: Agent 标识
        backend_id: Agent backend 实现 ID
        model_spec: 模型规格字符串（如 "gpt-4o"）
        tool_approval_mode: 工具审批模式（auto/human/ask_user_question）
        normalized_context: 已规范化的 agent context dict
        skill_entries: 已解析的 skill 列表（每个含 slug/version/content_hash）
        code_revision: 部署时的 Git SHA（None → 显式记为 "unresolved"）
        limits: 实际生效的 limits dict（含 MANIFEST_LIMIT_FIELDS 中的所有字段）

    Returns:
        dict: 可直接写入 AgentRun.manifest_json 的完整 manifest
    """
    return {
        "manifest_version": MANIFEST_SCHEMA_VERSION,
        "run_type": run_type,
        "agent": {
            "slug": agent_slug,
            "backend_id": backend_id,
        },
        "model": {
            "spec": model_spec if isinstance(model_spec, str) and model_spec else None,
        },
        "tool_approval_mode": tool_approval_mode,
        "resources": {
            "tools": _resource_keys(normalized_context.get("tools")),
            "mcps": _resource_keys(normalized_context.get("mcps")),
            "skills": skill_entries,
        },
        "limits": limits,
        "config_digest": compute_config_digest(normalized_context),
        "code_revision": code_revision or "unresolved",
    }


# ==================== Skill 解析 ====================

async def resolve_skill_entries(
    db: AsyncSession,
    skill_slugs: list[str],
    *,
    preload_content_hashes: dict[str, str] | None = None,
    personal_skill_slugs: set[str] | None = None,
) -> list[dict]:
    """按执行时数据库状态读取 Skill 稳定标识（version + content_hash）。

    对每个 skill slug 查 DB 拿 version 和 content_hash。
    **个人 skill（personal_slugs 中的）** 不查 version——因为个人 skill 没有版本管理，
    只可能在 runtime_skill_snapshot 里有 preload_content_hash（预加载时现算的）。

    Args:
        db: 数据库会话
        skill_slugs: skill slug 列表（去重后）
        preload_content_hashes: 预加载 skill 的 content_hash（runtime 时现算的 SHA-256）
        personal_skill_slugs: 属于个人来源的 skill slug 集合

    Returns:
        list[dict]: 每个元素形如 {"slug": "...", "version": "...|None", "content_hash": "...|None", "preload_content_hash": "...|None"}
    """
    preload_hashes = preload_content_hashes or {}
    personal_slugs = personal_skill_slugs or set()
    entries: list[dict] = []
    for slug in skill_slugs:
        row = (await db.execute(select(Skill.version, Skill.content_hash).where(Skill.slug == slug))).first()
        is_personal = slug in personal_slugs
        entry = {
            "slug": slug,
            "version": None if is_personal else (row.version if row else None),
            "content_hash": None if is_personal else (row.content_hash if row else None),
        }
        if slug in preload_hashes:
            entry["preload_content_hash"] = preload_hashes[slug]
        entries.append(entry)
    return entries


def _manifest_skill_scope(normalized_context: dict, runtime_scope: dict) -> tuple[list[str], dict[str, str], set[str]]:
    """合并配置 Skill 与预加载闭包，并标识真实个人来源。

    Agent 配置里声明的 skill 列表（context.skills）和运行时预加载闭包（runtime_scope.preloaded_skills）
    可能不完全一致——后者是前者的超集（因为某些 skill 会递归依赖其他 skill）。
    这里合并并去重，同时标记哪些属于"个人 skill"（没有版本管理，不查 version）。

    Args:
        normalized_context: 已规范化的 agent context
        runtime_scope: resolve_runtime_skills_for_context 返回的 runtime 快照

    Returns:
        tuple[list[str], dict[str, str], set[str]]: (去重 skill slugs, preload content hashes, personal slugs)
    """
    # 合并去重：dict.fromkeys 保持插入顺序同时去重
    slugs = list(
        dict.fromkeys(
            [
                *_resource_keys(normalized_context.get("skills")),          # 配置声明的
                *_resource_keys(runtime_scope.get("preloaded_skills")),    # 运行时预加载的（含传递依赖）
            ]
        )
    )
    contents = runtime_scope.get("preloaded_skill_contents")
    hashes = (
        {
            slug: hashlib.sha256(content.encode("utf-8")).hexdigest()  # 对预加载内容现算 SHA-256
            for slug, content in contents.items()
            if slug in slugs and isinstance(content, str)
        }
        if isinstance(contents, dict)
        else {}
    )
    source_scopes = runtime_scope.get("runtime_skill_source_scopes")
    personal_slugs = (
        {slug for slug in slugs if source_scopes.get(slug) == PERSONAL_SKILL_SOURCE_TYPE}
        if isinstance(source_scopes, dict)
        else set()
    )
    return slugs, hashes, personal_slugs


# ==================== 辅助函数 ====================

def resolve_code_revision() -> str | None:
    """读取部署环境提供的代码 revision（Git SHA）。

    通过环境变量 AAP_CODE_REVISION 注入（Dockerfile / CI 里设置），
    manifest 里存这个值方便后续排查"Run 是在哪个代码版本下执行的"。
    """
    revision = os.getenv("AAP_CODE_REVISION", "").strip()
    return revision or None


def _effective_limits(backend, normalized_context: dict) -> dict:
    """用 schema 实例解析实际生效的 limit 字段。

    Agent 的 context_schema 里定义了每个 limit 字段的默认值——
    不能直接取 normalized_context.get(field)，因为如果用户没配置，
    context 里就没有这个 key，但 schema 默认值仍然生效。

    所以正确做法是：实例化 context_schema → update_from_dict(normalized_context) → getattr 每个字段。
    这样拿到的是"最终生效值"，不管用户有没有显式配置。
    """
    if backend is None:
        return {field: normalized_context.get(field) for field in MANIFEST_LIMIT_FIELDS}
    context_instance = backend.context_schema()  # 实例化 schema（所有字段取默认值）
    context_instance.update_from_dict(dict(normalized_context))  # 用用户配置覆盖默认值
    return {field: getattr(context_instance, field, None) for field in MANIFEST_LIMIT_FIELDS}


# ==================== 主函数 ====================

async def build_run_manifest_result(*, run: AgentRun, user: User, db: AsyncSession) -> RunManifestBuildResult:
    """在 Run 执行边界构建 manifest + normalized_context + skill_runtime_snapshot 三元组。

    这是 run_worker.process_agent_run 步骤 4 调的核心函数，流程：
      1. AgentRepository.get_visible_by_slug —— 加载 Agent 记录（含 config_json）
      2. agent_manager.get_agent —— 拿 backend 实例（含 context_schema）
      3. normalize_agent_context_config —— 把 config_json.context 规范化成完整 context dict
      4. resolve_runtime_skills_for_context —— 构建 skill 运行时快照（预加载内容+source scope）
      5. _manifest_skill_scope —— 合并配置 skill + 预加载闭包，标记 personal skill
      6. resolve_skill_entries —— 查 DB 拿每个 skill 的 version + content_hash
      7. _effective_limits —— 解析实际生效的 limit 字段（用 schema 默认值兜底）
      8. build_manifest_payload —— 组装最终 manifest dict
      9. 返回 RunManifestBuildResult 三元组

    Args:
        run: AgentRun ORM 实例（刚被 mark_run_running 抢占了 lease）
        user: 当前用户（鉴权用）
        db: SQLAlchemy AsyncSession

    Returns:
        RunManifestBuildResult: 三元组（manifest + normalized_context + skill_runtime_snapshot）
            - manifest 写回 AgentRun.manifest_json（write-once）
            - 后两项在 stream_agent_chat / stream_agent_resume 构建 LangGraph 上下文时要用

    调用入口：run_worker.persist_run_manifest → build_run_manifest_result
    """
    agent_item = await AgentRepository(db).get_visible_by_slug(
        slug=run.agent_slug,
        user=user,
        kind="subagent" if run.run_type == "subagent" else "main",
    )
    backend = agent_manager.get_agent(agent_item.backend_id) if agent_item else None
    normalized_context: dict = {}
    if agent_item and backend:
        normalized_context = await normalize_agent_context_config(
            (agent_item.config_json or {}).get("context", {}),
            db=db,
            user=user,
            context_schema=backend.context_schema,
        )

    runtime_skill_snapshot: dict[str, Any] = {}
    skill_slugs = _resource_keys(normalized_context.get("skills"))
    preload_hashes: dict[str, str] = {}
    personal_slugs: set[str] = set()
    if backend:
        context_instance = backend.context_schema()
        context_instance.update_from_dict(dict(normalized_context))
        runtime_skill_snapshot = await resolve_runtime_skills_for_context(context_instance, db=db, user=user)
        skill_slugs, preload_hashes, personal_slugs = _manifest_skill_scope(normalized_context, runtime_skill_snapshot)

    payload = run.input_payload if isinstance(run.input_payload, dict) else {}
    effective_limits = _effective_limits(backend, normalized_context)
    manifest = build_manifest_payload(
        run_type=run.run_type,
        agent_slug=run.agent_slug,
        backend_id=agent_item.backend_id if agent_item else None,
        model_spec=payload.get("model_spec"),
        tool_approval_mode=payload.get("tool_approval_mode"),
        normalized_context=normalized_context,
        limits=effective_limits,
        skill_entries=await resolve_skill_entries(
            db,
            skill_slugs,
            preload_content_hashes=preload_hashes,
            personal_skill_slugs=personal_slugs,
        ),
        code_revision=resolve_code_revision(),
    )
    return RunManifestBuildResult(
        manifest=manifest,
        normalized_context=normalized_context,
        skill_runtime_snapshot=runtime_skill_snapshot,
    )


async def build_run_manifest(*, run: AgentRun, user: User, db: AsyncSession) -> dict:
    """便捷函数——只返回 manifest（忽略 normalized_context 和 skill_runtime_snapshot）。

    当调用方只需要写 manifest 而不需要后续执行上下文时用这个。
    """
    return (await build_run_manifest_result(run=run, user=user, db=db)).manifest