# =============================================================================
# 阶段 1.9: 业务路由注册 (聚合)
# -----------------------------------------------------------------------------
# server/main.py 通过 from server.routers import router 导入这个总路由对象，
# 然后挂载到 app 上 (app.include_router(router, prefix="/api"))。
# 这里做的事情很简单: 把各业务子模块的 router 统一 include 到一个
# 总 APIRouter 中，实现"单入口注册所有 API"。
#
# 设计原则: 路由按业务域拆分到独立文件 (__init__.py 只做 import + 聚合)
# =============================================================================

from fastapi import APIRouter  # FastAPI 的路由器对象，用 .include_router() 可以嵌套组合
from aap.config.runtime import knowledge_capability_enabled  # 判断是否启用知识库能力 (LITE_MODE 时返回 False)

# ===== 导入各业务域的子 router =====
# 基础系统: 健康检查、配置、认证主链路
from server.routers.agent_invocation_call_router import agent_invocation_call_router    # Agent 调用接口 (同步)
from server.routers.agent_invocation_channel_router import agent_invocation_channel_router  # Agent 调用接口 (频道/SSE)
from server.routers.agent_invocation_eval_router import agent_invocation_eval_router   # Agent 调用评估
from server.routers.agent_router import agent_router                                    # 智能体 (Agent) CRUD 与运行态
from server.routers.auth_dept_router import department                                  # 部门与权限相关数据
from server.routers.auth_router import auth                                             # 登录、Token 签发、CLI 授权
from server.routers.chat_router import chat                                             # 对话线程、消息历史、附件上传
from server.routers.dashboard_router import dashboard                                    # 仪表盘聚合统计数据
from server.routers.filesystem_router import filesystem_router                          # 工作台文件系统只读视图
from server.routers.mcp_router import mcp                                                # MCP (Model Context Protocol) 服务管理
from server.routers.mention_router import mention_router                                # 提及 (@mention) 文件搜索
from server.routers.model_provider_router import model_providers                        # 模型供应商配置
from server.routers.project_router import projects                                       # 项目创建与切换
from server.routers.skill_router import skills, user_skills                             # Skills 管理 (系统级 + 用户可用)
from server.routers.system_router import system                                          # 系统状态 (健康检查、discovery)
from server.routers.system_task_router import tasks                                     # 后台任务查询与管理
from server.routers.tool_router import tools                                            # 工具列表与配置
from server.routers.user_router import user_router                                      # 用户级配置与凭据
from server.routers.workspace_router import workspace, workspace_knowledge                # 个人工作区 + 工作区知识视图

# 根据当前运行模式决定知识库/图谱能力是否启用
# LITE_MODE=true 时 knowledge_capability_enabled() 返回 False，
# 此时不会导入 knowledge 相关路由 (避免 Milvus/Neo4j 等重依赖)
_KNOWLEDGE_ENABLED = knowledge_capability_enabled()

# 创建总路由对象 (所有业务子路由都 include 到这里)
router = APIRouter()


# ===== 注册基础路由 (LITE 和 FULL 模式都会注册) =====
# 注释中的路径是挂载到 /api 前缀后的完整路径
router.include_router(system)                              # /api/system/*  系统状态与全局配置
router.include_router(auth)                                # /api/auth/*    登录、用户信息、CLI 浏览器登录
router.include_router(agent_router)                        # /api/agent/*   智能体管理与运行态
router.include_router(agent_invocation_call_router)        # /api/agent-invocation/agent-call/*  Agent 直接调用
router.include_router(agent_invocation_channel_router)     # /api/agent-invocation/channel/*     Agent 频道调用
router.include_router(agent_invocation_eval_router)         # /api/agent-invocation/eval/*        Agent 调用评估
router.include_router(chat)                                # /api/chat/*    对话线程、消息历史、附件
router.include_router(projects)                            # /api/projects* 项目创建与选择

# 管理与工作台类接口
router.include_router(dashboard)                           # /api/dashboard/*    仪表盘聚合数据
router.include_router(department)                          # /api/departments/*  部门与权限
router.include_router(tasks)                               # /api/tasks/*        后台任务查询
router.include_router(mcp)                                 # /api/system/mcp-servers/*
router.include_router(model_providers)                     # /api/system/model-providers/*
router.include_router(skills)                              # /api/system/skills/*  系统级 Skills
router.include_router(user_skills)                         # /api/skills/*         用户可用 Skills
router.include_router(tools)                               # /api/system/tools/*   工具列表
router.include_router(user_router)                         # /api/user/*           用户级配置
router.include_router(filesystem_router)                    # /api/viewer/filesystem/* 工作台文件系统视图
router.include_router(workspace)                           # /api/workspace/*      个人工作区
router.include_router(mention_router)                      # /api/mention/*        提及文件搜索


# ===== 条件注册知识库路由 (仅 FULL 模式) =====
if _KNOWLEDGE_ENABLED:
    # 注意: 这些 import 放在条件分支里，LITE 模式下完全不会执行，
    # 也就不会触发 Milvus/Neo4j 等重量级依赖的 import
    from server.routers.external_kb_router import external_kb            # CLI 和外部 Agent 调用的知识库接口
    from server.routers.graph_router import graph                        # 知识图谱查询与管理
    from server.routers.knowledge_dashboard_router import knowledge_dashboard  # 知识域仪表盘
    from server.routers.knowledge_eval_router import evaluation           # 知识库评估
    from server.routers.knowledge_router import knowledge                 # 知识库 CRUD 与检索

    # 知识库相关路由挂载
    router.include_router(knowledge_dashboard)   # /api/dashboard/stats/knowledge  知识域仪表盘
    router.include_router(external_kb)          # /api/knowledge/databases/external*  CLI / 外部 Agent
    router.include_router(knowledge)              # /api/knowledge/*    知识库管理与检索
    router.include_router(evaluation)            # /api/evaluation/*  知识库评估
    router.include_router(graph)                 # /api/graph/*        图谱查询与管理
    router.include_router(workspace_knowledge)   # /api/workspace/knowledge/*  工作区知识文件只读视图