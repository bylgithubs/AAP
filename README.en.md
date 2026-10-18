
## Introduction

AAP is a **self-hosted, multi-tenant knowledge agent platform**. Rather than stopping at a chat interface, it brings **RAG retrieval, Milvus-backed knowledge graphs, LangGraph multi-agent orchestration, MCP/Skills, sandbox tools, and access control** into one workspace.

Administrators connect model providers, build knowledge bases, and manage user or department permissions. Users work with agents that can retrieve cited sources, reason over graph context, call tools and sub-agents, and deliver previewable, downloadable artifacts.

Navigation: [Introduction](https://xerrors.github.io/AAP/) ｜ [Quick Start](https://xerrors.github.io/AAP/intro/quick-start) ｜ [Roadmap](https://xerrors.github.io/AAP/develop-guides/roadmap); for the latest updates, see the [changelog](https://xerrors.github.io/AAP/develop-guides/changelog).

## Core Features

- 🤖 **Agent development** — Built on LangGraph, with sub-agents (SubAgents), Skills, MCPs, Tools, and middleware; long-running tasks run asynchronously on a background worker, backed by a sandbox file system for persisting, previewing, and downloading tool artifacts.
- 📚 **Knowledge base (RAG)** — Multi-format document parsing (MinerU / PaddleX / OCR), configurable Embedding and Rerank models, knowledge base evaluation, in-app PDF / image preview, and retrieval sources backfilled as chat citations.
- 🕸️ **Knowledge graph** — Build, visualize, and retrieve entity-relation graphs inside Milvus knowledge bases, then fuse graph hits with chunk retrieval for agent reasoning.
- 🏢 **Multi-tenancy & permissions** — User / department-level access control, unified model provider configuration, and API Key authentication for external system integration.
- ⚙️ **Platform & engineering** — Vue + FastAPI architecture, ready-to-run Docker Compose deployment, dark mode, a lightweight LITE startup mode, and production-grade orchestration.

## When AAP Fits

AAP is a strong fit for teams that need private deployment, organizational access control, multiple knowledge sources, and extensible agents that can execute work. If you only need a minimal single-document chat UI or a fully managed SaaS with no infrastructure to operate, AAP may be more platform than you need.

## Tech Stack

| Layer | Technologies |
| --- | --- |
| Frontend | Vue 3 · Vite · Pinia |
| Backend | FastAPI · LangGraph · ARQ (async worker) |
| Storage | PostgreSQL · Redis · MinIO · Milvus · Neo4j |
| Doc parsing | MinerU · PaddleX · RapidOCR |
| Deployment | Docker Compose |

## Quick Start

**Prerequisites**: [Docker](https://docs.docker.com/get-docker/) and Docker Compose installed, plus at least one OpenAI-compatible LLM API.

**1. Clone and initialize**

```bash
git clone --branch v0.7.2 --depth 1 https://gitee.com/bylgitees/AAP.git
cd AAP

# Linux/macOS
./scripts/init.sh

# Windows PowerShell
.\scripts\init.ps1
```

**2. Start with Docker**

```bash
docker compose up --build
```

Do not run `up` directly when upgrading an existing installation to the v0.7.2
storage layout. The single owning procedure is the
[production deployment guide](docs/advanced/deployment.md).

**3. Open the platform**

Once the services are ready, open `http://localhost:5173` in your browser and follow the first-run page to create the initial superadmin account.

> 💡 If you don't need heavy dependencies like knowledge bases / graphs, run `make up-lite` for a lightweight LITE mode with faster cold starts. See the [docs](https://xerrors.github.io/AAP) for more deployment details.

## Examples and Demo

<table>
  <tr>
    <td align="center">
      <img src="https://xerrors.oss-cn-shanghai.aliyuncs.com/github/image-20260326125852369.png" width="100%" alt="Home"/>
      <br/>
      <strong>Home</strong>
    </td>
    <td align="center">
      <img src="https://github.com/user-attachments/assets/d3e4fe09-fa48-4686-93ea-2c50300ade21" width="100%" alt="Dashboard statistics"/>
      <br/>
      <strong>Dashboard Statistics</strong>
    </td>
  </tr>
  <tr>
    <td align="center">
      <img src="https://xerrors.oss-cn-shanghai.aliyuncs.com/github/image-20260326130528866.png" width="100%" alt="Agent configuration"/>
      <br/>
      <strong>Agent Configuration</strong>
    </td>
    <td align="center">
      <img src="https://github.com/user-attachments/assets/06d56525-69bf-463a-8360-286b2cf8796f" width="100%" alt="Knowledge base invocation"/>
      <br/>
      <strong>Knowledge Base Invocation</strong>
    </td>
  </tr>
  <tr>
    <td align="center">
      <img src="https://github.com/user-attachments/assets/0548d89c-15a3-47cf-ba87-1b544f7dd749" width="100%" alt="Create knowledge base"/>
      <br/>
      <strong>Create Knowledge Base</strong>
    </td>
    <td align="center">
      <img src="https://github.com/user-attachments/assets/21396d04-376b-4e9a-8139-eec8c3cc915a" width="100%" alt="Knowledge base management"/>
      <br/>
      <strong>Knowledge Base Management</strong>
    </td>
  </tr>
  <tr>
    <td align="center">
      <img src="https://github.com/user-attachments/assets/fc46a14b-16fb-47ea-84a0-148a451f3012" width="100%" alt="Knowledge graph"/>
      <br/>
      <strong>Knowledge Graph Visualization</strong>
    </td>
    <td align="center">
      <img src="https://github.com/user-attachments/assets/d8b3de51-2854-455b-956f-2ae2d8d5f677" width="100%" alt="Project docs"/>
      <br/>
      <strong>Project Documentation</strong>
    </td>
  </tr>
  <tr>
    <td align="center">
      <img src="https://xerrors.oss-cn-shanghai.aliyuncs.com/github/image-20260326130404306.png" width="100%" alt="Skills management"/>
      <br/>
      <strong>Extension Management (Skills)</strong>
    </td>
    <td align="center">
      <img src="https://github.com/user-attachments/assets/9305d7a4-663b-4e5d-a252-211d6caa019b" width="100%" alt="MCPs management"/>
      <br/>
      <strong>Extension Management (MCPs)</strong>
    </td>
  </tr>
  <tr>
    <td align="center">
      <img src="https://github.com/user-attachments/assets/13bd22ea-ddde-4262-8c29-69fb948bce44" width="100%" alt="User and department permissions"/>
      <br/>
      <strong>User / Department Permission Management</strong>
    </td>
    <td align="center">
      <img src="https://github.com/user-attachments/assets/cc886b04-719e-4abd-807d-e9955080003d" width="100%" alt="Model provider configuration"/>
      <br/>
      <strong>Model Provider Configuration</strong>
    </td>
  </tr>
</table>

## Acknowledgements

AAP references and builds on the following excellent open-source projects:

- [LightRAG](https://github.com/HKUDS/LightRAG) - Inspired parts of the early graph construction and retrieval design. AAP now uses its own Milvus-backed knowledge-base and graph pipeline.
- [DeepAgents](https://github.com/langchain-ai/deepagents) - Used as the deep agent framework.
- [DeerFlow](https://github.com/bytedance/deer-flow) - Referenced for Sandbox agent architecture ideas.
- [RAGFlow](https://github.com/infiniflow/ragflow) - Referenced for document text chunking strategies.
- [LangGraph](https://github.com/langchain-ai/langgraph) - Multi-agent orchestration framework and the core architectural foundation of this project.
- [QwenPaw](https://github.com/agentscope-ai/QwenPaw) - Referenced for model configuration and personal file area design.
