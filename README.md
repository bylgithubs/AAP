# AAP：可私有部署的多租户知识智能体平台

AAP（AI Agent Platform）是一个可私有部署的多租户知识智能体平台。它把知识库检索（RAG，Retrieval-Augmented Generation，检索增强生成）、知识图谱、LangGraph 多智能体编排、MCP（Model Context Protocol，模型上下文协议）/Skills、沙盒工具和权限管理放进同一个工作区，让智能体从“有来源的回答”一直走到“可预览、可下载的任务产物”。

- 在线文档：<https://bylgithubs.github.io/AAP/>
- 快速开始：<https://bylgithubs.github.io/AAP/intro/quick-start>
- 版本记录：<https://bylgithubs.github.io/AAP/develop-guides/changelog>
- 英文文档：[README.en.md](README.en.md)

## 核心能力

| 模块 | 解决的问题 | 代表能力 |
| --- | --- | --- |
| 统一智能体工作台 | 在一个界面完成提问、执行与交付 | 多轮对话、知识引用、任务状态追踪、人工审批、产物交付 |
| 知识库与可追溯 RAG | 让回答有可核查的知识依据 | 多格式入库、Embedding（嵌入）/Rerank（重排序）、检索测试、RAG 评估 |
| 知识图谱与知识导图 | 发现实体关系并浏览知识库结构 | 图谱构建、子图浏览、节点详情、文件元数据导图 |
| 多智能体与扩展生态 | 把复杂任务拆给不同角色和工具 | SubAgents（子智能体）、Skills、MCP、Tools、Agent 配置 |
| 沙盒工作区与产物 | 把对话结果变成可继续使用的文件 | 隔离文件系统、文件生成、在线预览、下载打包 |
| 团队治理与运行管理 | 在多人环境中管理能力、权限和运行状态 | 多租户、用户与部门权限、模型配置、API Key、Dashboard（仪表盘） |

## 技术栈

| 层 | 技术 |
| --- | --- |
| 前端 | Vue 3 · Vite · Pinia · Ant Design Vue · G6 |
| 后端 | FastAPI · LangGraph · ARQ（异步任务队列） |
| 存储 | PostgreSQL · Redis · MinIO · Milvus · Neo4j |
| 文档处理 | MinerU · PaddleX · RapidOCR |
| 部署 | Docker Compose |

## 快速开始

### 前置条件

- 安装 [Docker Engine](https://docs.docker.com/get-docker/) 和 Docker Compose v2。
- 准备一个可用的大模型 API（默认以 SiliconFlow 为例，也支持 OpenAI 兼容、DeepSeek、通义千问、智谱、MiniMax 等供应商）。

### 1. 获取代码并初始化

```bash
git clone --depth 1 https://gitee.com/bylgitees/AAP.git
cd AAP

# Linux / macOS
./scripts/init.sh

# Windows PowerShell
.\scripts\init.ps1
```

初始化脚本会创建 `.env`，读取模型 API Key，并为 JWT（JSON Web Token，JSON Web 令牌）、API Key 派生和 Sandbox（沙盒）provisioner（供应器）生成相互独立的安全密钥。也可以手动复制 `.env.template` 并填写这些值。

### 2. 启动开发环境

```bash
docker compose up --build -d
```

查看服务状态：

```bash
docker compose ps
curl --fail http://localhost:5050/api/system/ready
```

返回的 `status` 为 `ready` 后，打开 <http://localhost:5173>，按页面提示初始化超级管理员并登录。API 文档位于 <http://localhost:5050/docs>。

不需要知识库、知识图谱和评估时，可以使用轻量模式（LITE，轻量启动模式）：

```bash
make up-lite
```

## 服务拓扑

开发与运行拓扑始终以 `docker-compose.yml` 为准。核心服务如下：

| 服务 | 说明 | 默认端口 |
| --- | --- | --- |
| `web` | Vue 3 / Vite 前端，支持热重载 | 5173 |
| `api` | FastAPI 服务，挂载后端并热重载 | 5050 |
| `worker` | ARQ worker（工作进程），执行已派发的智能体任务 | — |
| `storage-migrator` | 一次性数据库 Schema（模式）迁移进程，成功后退出 | — |
| `sandbox-provisioner` | 为工具执行提供隔离沙盒 | 8002 |
| `postgres` | 业务数据、请求队列、AgentRun 与 LangGraph checkpoint（检查点） | 5432 |
| `redis` | ARQ 投递、运行事件、取消信号与缓存 | 6379 |
| `minio` | 附件、知识库原始文件与对象数据 | 9000 / 9001 |
| `milvus` + `etcd` | 向量检索及其元数据协调 | 19530 |
| `graph` | Neo4j 知识图谱 | 7474 / 7687 |
| `mineru-api` / `paddlex` | 文档解析与 OCR（光学字符识别），通过 `all` profile 按需启动 | 30001 / 8080 |

所有服务端口仅绑定到 `127.0.0.1`，可通过 `.env` 中的 `AAP_*_PORT` 变量覆盖。

## 项目结构

```text
AAP/
├── backend/                # 后端：FastAPI + LangGraph + ARQ
│   ├── server/             # Web 应用入口与 HTTP 路由适配层
│   ├── package/aap/        # 业务与基础设施主体（agents / services / repositories / storage / knowledge / ...）
│   ├── skill-sources/      # 内置 Skill 源码
│   └── test/               # unit / integration / e2e 测试
├── web/                    # 前端：Vue 3 + Vite 应用
├── docs/                   # VitePress 文档站点
├── packages/app-cli/       # 命令行工具（CLI，Command Line Interface）
├── docker/                 # 镜像构建文件与 nginx 配置
├── scripts/                # 初始化、迁移、版本与工程校验脚本
├── docker-compose.yml      # 开发环境拓扑（事实来源）
├── docker-compose.prod.yml # 生产环境拓扑
└── .env.template           # 环境变量模板
```

后端分为两个顶层边界：`backend/server` 是 Web 应用入口与 HTTP 适配层，`backend/package/aap` 是业务和基础设施主体。新增领域逻辑优先放在 `aap` 包中，路由层只处理请求模型、认证上下文和响应装配。更详细的代码地图见 [ARCHITECTURE.md](ARCHITECTURE.md)。

## 智能体运行链路概览

一次普通智能体请求经过以下阶段：

1. 前端收集文本、附件、模型与审批配置，调用 `POST /api/agent/runs`。
2. 服务在同一数据库事务中创建用户消息和 AgentRunRequest（智能体运行请求），按用户、智能体和线程检查活跃 Run 与 FIFO（First In First Out，先进先出）队头。
3. 请求立即派发、进入等待队列或被拒绝；只有数据库提交成功后才向 ARQ 投递 Run。
4. `worker` 取得 AgentRun 的 attempt（尝试）租约后执行，heartbeat（心跳）续租；执行期间 Run 事件写入 Redis Stream，最终状态写回 PostgreSQL。
5. 智能体通过中间件组合当前 Workdir（工作目录）、共享 Skills、MCP、SubAgent、审批、摘要和工具能力。
6. 前端在排队阶段消费 Request SSE（Server-Sent Events，服务器推送事件），派发后切换到 Run SSE，并处理断线恢复与终态补偿。

PostgreSQL 保存业务事实状态；Redis 承担投递、事件、取消和缓存，不作为 AgentRun 最终状态的唯一来源。

## 配置

部署配置来自 Compose 和 `.env`。`.env.template` 列出了全部可配置项，主要包括：

- **模型供应商**：`SILICONFLOW_API_KEY`，以及可选的 `OPENAI_API_KEY`、`DEEPSEEK_API_KEY`、`DASHSCOPE_API_KEY`、`ZHIPUAI_API_KEY`、`MINIMAX_API_KEY` 等。
- **身份安全**：`JWT_SECRET_KEY`、`API_KEY_DERIVATION_SECRET`、`SANDBOX_PROVISIONER_TOKEN`（三者必须分别生成且至少 32 字符）、`AAP_INSTANCE_ID`。
- **生产凭据**：`POSTGRES_PASSWORD`、`MINIO_ACCESS_KEY`、`MINIO_SECRET_KEY`、`NEO4J_PASSWORD`。
- **网页搜索**：`WEB_SEARCH_PROVIDER`（doubao 或 tavily）及对应密钥。
- **沙盒**：供应器地址、镜像、执行超时、Docker / Kubernetes 后端等。

系统配置、用户配置与模型供应商以 PostgreSQL 为持久化 Owner（所有者），Redis 只提供可失效缓存。

## 开发

```bash
make up           # 启动完整开发环境
make up-lite      # 启动 LITE 轻量模式（无知识库 / 图谱 / 评估）
make down         # 停止环境
make logs         # 查看 api 日志
make lint         # 只检查不修改
make format       # 格式化（会修改工作树）
make test         # 后端单元测试
make verify-trust # 工程契约校验
```

更多开发流程见 [CONTRIBUTING.md](CONTRIBUTING.md) 和 [文档站点的开发指南](https://bylgithubs.github.io/AAP/develop-guides/contributing)。

## 文档导航

- [项目介绍](https://bylgithubs.github.io/AAP/intro/project-overview)：能力、概念与系统边界。
- [快速开始](https://bylgithubs.github.io/AAP/intro/quick-start)：从零启动本地环境。
- [模型配置](https://bylgithubs.github.io/AAP/intro/model-config)：接入聊天、嵌入和重排模型。
- [知识库教程](https://bylgithubs.github.io/AAP/intro/knowledge-base)：创建知识库并验证检索。
- [智能体开发](https://bylgithubs.github.io/AAP/agents/agents-config)：配置 Agent、工具和扩展。
- [机制详解](https://bylgithubs.github.io/AAP/mechanisms/)：运行链路、文件与存储边界。
- [生产部署](https://bylgithubs.github.io/AAP/advanced/deployment)：部署、升级、备份和排障。

## 致谢

AAP 的实现和文档参考了以下优秀的开源项目：

- [LightRAG](https://github.com/HKUDS/LightRAG)：早期图谱构建和检索思路。
- [DeepAgents](https://github.com/langchain-ai/deepagents)：深度智能体框架。
- [DeerFlow](https://github.com/bytedance/deer-flow)：沙盒智能体架构思路。
- [RAGFlow](https://github.com/infiniflow/ragflow)：文档分块策略。
- [LangGraph](https://github.com/langchain-ai/langgraph)：智能体编排基础。
- [QwenPaw](https://github.com/agentscope-ai/QwenPaw)：模型配置和个人文件区域设计。

## 许可证

AAP 本体采用 MIT License，详见 [LICENSE](LICENSE)。Docker Compose 引入的第三方组件遵循各自的许可证；再分发和商业部署前，请按实际镜像版本核对上游许可和源码义务。