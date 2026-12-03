# AAP: A Self-hosted, Multi-tenant Knowledge Agent Platform

AAP (AI Agent Platform) is a self-hosted, multi-tenant knowledge agent platform. It brings RAG (Retrieval-Augmented Generation) knowledge retrieval, knowledge graphs, LangGraph multi-agent orchestration, MCP (Model Context Protocol) / Skills, sandboxed tools, and access control into a single workspace, taking agents from cited answers all the way to previewable, downloadable artifacts.

- Documentation: <https://bylgithubs.github.io/AAP/>
- Quick Start: <https://bylgithubs.github.io/AAP/intro/quick-start>
- Changelog: <https://bylgithubs.github.io/AAP/develop-guides/changelog>
- Chinese README: [README.md](README.md)

## Core Capabilities

| Module | Problem it solves | Representative features |
| --- | --- | --- |
| Unified agent workbench | Ask, execute, and deliver in one UI | Multi-turn chat, knowledge citations, task status tracking, human approval, artifact delivery |
| Knowledge base & traceable RAG | Ground answers in verifiable sources | Multi-format ingestion, Embedding / Rerank, retrieval testing, RAG evaluation |
| Knowledge graph & mind map | Discover entity relations and browse structure | Graph construction, subgraph browsing, node details, file metadata maps |
| Multi-agent & extension ecosystem | Decompose complex tasks across roles and tools | SubAgents, Skills, MCP, Tools, Agent configuration |
| Sandbox workspace & artifacts | Turn conversation output into reusable files | Isolated file system, file generation, in-browser preview, packaged download |
| Team governance & operations | Manage capability, permissions, and runtime in a multi-person setting | Multi-tenancy, user/department permissions, model config, API Keys, Dashboard |

## Tech Stack

| Layer | Technologies |
| --- | --- |
| Frontend | Vue 3 · Vite · Pinia · Ant Design Vue · G6 |
| Backend | FastAPI · LangGraph · ARQ (async task queue) |
| Storage | PostgreSQL · Redis · MinIO · Milvus · Neo4j |
| Document parsing | MinerU · PaddleX · RapidOCR |
| Deployment | Docker Compose |

## Quick Start

### Prerequisites

- [Docker Engine](https://docs.docker.com/get-docker/) and Docker Compose v2 installed.
- A working LLM API (SiliconFlow by default; OpenAI-compatible, DeepSeek, Qwen, Zhipu, MiniMax and others are also supported).

### 1. Clone and initialize

```bash
git clone --depth 1 https://gitee.com/bylgitees/AAP.git
cd AAP

# Linux / macOS
./scripts/init.sh

# Windows PowerShell
.\scripts\init.ps1
```

The init script creates `.env`, reads the model API key, and generates three independent secrets for JWT signing, API Key derivation, and the sandbox provisioner. You can also copy `.env.template` manually and fill in these values.

### 2. Start the environment

```bash
docker compose up --build -d
```

Check the service status:

```bash
docker compose ps
curl --fail http://localhost:5050/api/system/ready
```

Once the response `status` is `ready`, open <http://localhost:5173> and follow the first-run page to create the initial superadmin account. The API docs are at <http://localhost:5050/docs>.

When you don't need knowledge bases, graphs, or evaluation, use the lightweight LITE mode:

```bash
make up-lite
```

## Service Topology

The development and runtime topology is always defined by `docker-compose.yml`. Core services:

| Service | Description | Default port |
| --- | --- | --- |
| `web` | Vue 3 / Vite frontend with hot reload | 5173 |
| `api` | FastAPI server mounting the backend, hot reload | 5050 |
| `worker` | ARQ worker executing dispatched agent runs | — |
| `storage-migrator` | One-shot database schema migration; exits on success | — |
| `sandbox-provisioner` | Isolated sandboxes for tool execution | 8002 |
| `postgres` | Business data, request queue, AgentRun and LangGraph checkpoints | 5432 |
| `redis` | ARQ dispatch, run events, cancel signals and cache | 6379 |
| `minio` | Attachments, raw knowledge-base files and object data | 9000 / 9001 |
| `milvus` + `etcd` | Vector retrieval and metadata coordination | 19530 |
| `graph` | Neo4j knowledge graph | 7474 / 7687 |
| `mineru-api` / `paddlex` | Document parsing and OCR, started on demand via the `all` profile | 30001 / 8080 |

All ports bind to `127.0.0.1` only and can be overridden with `AAP_*_PORT` variables in `.env`.

## Project Layout

```text
AAP/
├── backend/                # Backend: FastAPI + LangGraph + ARQ
│   ├── server/             # Web app entry and HTTP routing layer
│   ├── package/aap/        # Business and infrastructure core (agents / services / repositories / storage / knowledge / ...)
│   ├── skill-sources/      # Built-in Skill sources
│   └── test/               # unit / integration / e2e tests
├── web/                    # Frontend: Vue 3 + Vite app
├── docs/                   # VitePress documentation site
├── packages/app-cli/       # Command-line tool (CLI)
├── docker/                 # Image build files and nginx config
├── scripts/                # Init, migration, version and engineering-verification scripts
├── docker-compose.yml      # Dev topology (source of truth)
├── docker-compose.prod.yml # Production topology
└── .env.template           # Environment variable template
```

The backend has two top-level boundaries: `backend/server` is the web entry and HTTP adaptation layer; `backend/package/aap` holds the business and infrastructure core. New domain logic belongs in the `aap` package; the routing layer only handles request models, auth context, and response assembly. See [ARCHITECTURE.md](ARCHITECTURE.md) for the full code map.

## Agent Run Lifecycle

A typical agent request goes through these stages:

1. The frontend collects text, attachments, model and approval settings, then calls `POST /api/agent/runs`.
2. The service creates the user message and AgentRunRequest in one database transaction, checking active runs and the FIFO (First In First Out) queue head per user, agent, and thread.
3. The request is dispatched immediately, queued, or rejected; the run is only delivered to ARQ after the database commit succeeds.
4. The `worker` acquires the AgentRun attempt lease and executes, renewing it via heartbeat; run events go to a Redis Stream and the final state is written back to PostgreSQL.
5. The agent composes the current Workdir, shared Skills, MCP, SubAgents, approval, summarization, and tools through middleware.
6. The frontend consumes Request SSE (Server-Sent Events) while queued, switches to Run SSE after dispatch, and handles reconnect recovery and terminal-state compensation.

PostgreSQL holds the factual business state; Redis handles dispatch, events, cancellation, and caching, and is never the sole source of an AgentRun's final state.

## Configuration

Deployment configuration comes from Compose and `.env`. `.env.template` lists every option; the main groups are:

- **Model providers**: `SILICONFLOW_API_KEY`, plus optional `OPENAI_API_KEY`, `DEEPSEEK_API_KEY`, `DASHSCOPE_API_KEY`, `ZHIPUAI_API_KEY`, `MINIMAX_API_KEY`, etc.
- **Identity & security**: `JWT_SECRET_KEY`, `API_KEY_DERIVATION_SECRET`, `SANDBOX_PROVISIONER_TOKEN` (each generated independently, at least 32 chars), and `AAP_INSTANCE_ID`.
- **Production credentials**: `POSTGRES_PASSWORD`, `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`, `NEO4J_PASSWORD`.
- **Web search**: `WEB_SEARCH_PROVIDER` (doubao or tavily) and the matching key.
- **Sandbox**: provisioner URL, image, execution timeout, and Docker / Kubernetes backend options.

System config, user config, and model providers are persisted in PostgreSQL; Redis only provides a cache that can be invalidated.

## Development

```bash
make up           # Start the full dev environment
make up-lite      # Start LITE mode (no KB / graph / evaluation)
make down         # Stop the environment
make logs         # Tail api logs
make lint         # Check without modifying
make format       # Format (modifies the working tree)
make test         # Backend unit tests
make verify-trust # Engineering contract verification
```

See [CONTRIBUTING.md](CONTRIBUTING.md) and the [contributing guide](https://bylgithubs.github.io/AAP/develop-guides/contributing) for the full workflow.

## Documentation

- [Project Overview](https://bylgithubs.github.io/AAP/intro/project-overview): capabilities, concepts, and system boundaries.
- [Quick Start](https://bylgithubs.github.io/AAP/intro/quick-start): bring up a local environment from scratch.
- [Model Configuration](https://bylgithubs.github.io/AAP/intro/model-config): connect chat, embedding, and rerank models.
- [Knowledge Base](https://bylgithubs.github.io/AAP/intro/knowledge-base): create a knowledge base and verify retrieval.
- [Agent Development](https://bylgithubs.github.io/AAP/agents/agents-config): configure agents, tools, and extensions.
- [Mechanisms](https://bylgithubs.github.io/AAP/mechanisms/): runtime, file, and storage boundaries.
- [Production Deployment](https://bylgithubs.github.io/AAP/advanced/deployment): deployment, upgrade, backup, and troubleshooting.

## Acknowledgements

AAP builds on and references these excellent open-source projects:

- [LightRAG](https://github.com/HKUDS/LightRAG) — early graph construction and retrieval ideas.
- [DeepAgents](https://github.com/langchain-ai/deepagents) — the deep agent framework.
- [DeerFlow](https://github.com/bytedance/deer-flow) — sandbox agent architecture ideas.
- [RAGFlow](https://github.com/infiniflow/ragflow) — document chunking strategies.
- [LangGraph](https://github.com/langchain-ai/langgraph) — the orchestration foundation.
- [QwenPaw](https://github.com/agentscope-ai/QwenPaw) — model configuration and personal file area design.

## License

AAP itself is released under the MIT License — see [LICENSE](LICENSE). Third-party components pulled in by Docker Compose follow their own licenses; before redistributing or deploying commercially, verify upstream obligations against the actual image versions.