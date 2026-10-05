# 前端用户消息 → 后端数据流转原理（从数据存取/流转角度）

## 一、涉及的数据源总览

| 数据源 | 类型 | 用途 |
|--------|------|------|
| **PostgreSQL** | 关系型数据库 | 业务主存储（对话、消息、Run、Agent、Project） |
| **Redis (ARQ)** | 内存队列 | 异步任务投递（AgentRun 执行任务） |
| **Redis Stream** | 内存事件流 | 前端 SSE 事件推送 |
| **Redis Pub/Sub** | 内存消息总线 | 运行取消信号 |
| **MinIO** | 对象存储 | 附件/图片存储 |

---

## 二、数据流转完整树形图

```
前端用户输入（文本 + 可选图片 + 可选附件）
│
│  ── HTTP POST /api/agent/runs  ──▶
│
▼
┌─────────────────────────────────────────────────────────────────────────┐
│  ① API 层  FastAPI Middleware 链（server/main.py）                        │
│                                                                         │
│  CORSMiddleware               ← 最外层，跨域放行                          │
│  AccessLogMiddleware          ← 中间层，记录请求耗时                      │
│  LoginRateLimitMiddleware     ← 最内层，登录限流保护（本请求不触发）       │
│                                                                         │
│  Depends(get_required_user)  ──▶ 查 PostgreSQL: users 表 (SELECT)       │
│  Depends(get_db)              ──▶ SQLAlchemy AsyncSession              │
└─────────────────────────────────────────────────────────────────────────┘
          │
          ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  ② Router 入口  agent_router.create_agent_run()                          │
│     (server/routers/agent_router.py:286)                                │
│                                                                         │
│  ┌─ 分叉判断 payload.resume 不为 NULL？                                   │
│  │  ├─ YES → resume 路径（跳过队列，恢复 LangGraph checkpoint）           │
│  │  └─ NO  → Chat 主链路 ← 本场景                                        │
│  │                                                                      │
│  │  构造 request_id (uuid) + input_message (文本+图片)                    │
│  │                                                                      │
│  └─ 调用 submit_run_command(command=RunSubmissionCommand)               │
└─────────────────────────────────────────────────────────────────────────┘
          │
          ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  ③ 服务入口  submit_run_command()                                       │
│     (package/aap/services/run_submission_service.py:97)                  │
│                                                                         │
│  Step 1  校验 RunOrigin.source/channel（非空、长度≤32）                   │
│  Step 2  AgentRepository.get_visible_by_slug()                          │
│          ──▶ PostgreSQL: agents 表 (SELECT WHERE slug=?)                 │
│  Step 3  幂等检查                                                         │
│          AgentRunRequestRepository.get_by_request_id()                   │
│          ──▶ PostgreSQL: agent_run_requests 表 (SELECT)                 │
│          AgentRunRepository.get_run_by_request_id()                     │
│          ──▶ PostgreSQL: agent_runs 表 (SELECT)                          │
│          已有相同 request_id → 直接返回（不重复创建）                      │
│  Step 4  agent_manager.get_agent() 获取 Agent 后端实例                    │
│  Step 5  ConversationRepository.get_conversation_by_thread_id()         │
│          ──▶ PostgreSQL: conversations 表 (SELECT WHERE thread_id=?)     │
│          不存在？→ 创建 Project + Conversation                            │
│            ──▶ PostgreSQL: projects 表 (INSERT)                         │
│            ──▶ PostgreSQL: conversations 表 (INSERT)                    │
│  Step 6  构建 request_metadata                                           │
│  Step 7  ★ intake_request() —— 入队决策（核心）                           │
│  Step 8  resolve_conversation_workdir_binding()                          │
│  Step 9  ★ finalize_intake() —— 提交事务 + 投递 ARQ                     │
│  Step 10 返回 {run_id, stream_url, status}                              │
└─────────────────────────────────────────────────────────────────────────┘
          │
          ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  ④ 入队决策  intake_request()                                           │
│     (package/aap/services/agent_request_queue_service.py)               │
│                                                                         │
│  ┌─ PostgreSQL 事务（flush 但不 commit）                                  │
│  │  │                                                                   │
│  │  ├─ 创建 AgentRunRequest（排队请求记录）                               │
│  │  │  ──▶ PostgreSQL: agent_run_requests 表 (INSERT)                    │
│  │  │                                                                   │
│  │  ├─ 创建 Message（用户输入消息）                                       │
│  │  │  ──▶ PostgreSQL: messages 表 (INSERT, role="user")                │
│  │  │                                                                   │
│  │  ├─ 查询活跃 Run（判断是 dispatched / queued / rejected）              │
│  │  │  ──▶ PostgreSQL: agent_runs 表 (SELECT WHERE status NOT IN ...)   │
│  │  │                                                                   │
│  │  └─ 队头派发（如果队列空且无活跃 Run）                                  │
│  │     ──▶ 创建 AgentRun（执行记录）                                      │
│  │         PostgreSQL: agent_runs 表 (INSERT, status="pending")          │
│  │         PostgreSQL: agent_run_attempts 表 (INSERT, attempt_no=1)    │
│  │                                                                      │
│  └─ 返回 IntakeResult {status: dispatched|queued|rejected, run_id, ...} │
└─────────────────────────────────────────────────────────────────────────┘
          │
          ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  ⑤ finalize_intake() —— 提交事务 + 投递 ARQ                              │
│     (package/aap/services/agent_request_queue_service.py)               │
│                                                                         │
│  if intake.status == "dispatched":                                      │
│    ├─ finalize_dispatch()                                               │
│    │  ├─ PostgreSQL 事务 COMMIT ← 所有 ORM 记录落盘                     │
│    │  ├─ ensure_bound_user_workdir() ← 创建沙盒工作目录（文件系统）       │
│    │  └─ enqueue_agent_run(run_id) ──▶ Redis ARQ 队列 (LPUSH)           │
│    └─ 返回 {stream_url: /api/agent/runs/{run_id}/events}               │
│                                                                         │
│  if intake.status == "queued":                                          │
│    └─ PostgreSQL 事务 COMMIT ← 只落 Request + Message                   │
│                                                                         │
│  if intake.status == "rejected":                                        │
│    └─ PostgreSQL 事务 COMMIT ← 只落 Request + Message                  │
└─────────────────────────────────────────────────────────────────────────┘
          │
          ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  ⑥ ARQ Worker 消费（异步，与 Web API 解耦）                              │
│     run_worker.process_agent_run(run_id)                                │
│     (package/aap/services/run_worker.py:1314)                            │
│                                                                         │
│  ┌─ PostgreSQL: agent_runs 表 (SELECT WHERE id=run_id)                  │
│  │  加载 Run 记录 → 检查是否已终态 → 已终态直接跳过                       │
│  │                                                                      │
│  ├─ ★ mark_run_running() CAS 抢占执行权                                  │
│  │  ──▶ PostgreSQL: agent_runs 表 (UPDATE status="running", lease=...) │
│  │                                                                      │
│  ├─ 启动心跳协程（每 30s 续租）                                          │
│  │  ──▶ PostgreSQL: agent_runs 表 (UPDATE lease_expires_at=NOW+120)     │
│  │                                                                      │
│  ├─ 启动取消监控协程（监听 Redis Pub/Sub + PostgreSQL cancel_requested） │
│  │  ──▶ Redis: subscribe cancel_signal:{run_id}                        │
│  │  ──▶ PostgreSQL: agent_runs 表 (SELECT WHERE cancel_requested)       │
│  │                                                                      │
│  ├─ 恢复输入消息（从 input_payload / messages 表）                       │
│  │  ──▶ PostgreSQL: messages 表 (SELECT WHERE run_id=run_id)            │
│  │                                                                      │
│  └─ 根据 run_type 选择执行路径：                                         │
│     ├─ "chat"    → stream_agent_chat()    ← 主执行路径                   │
│     ├─ "resume"  → stream_agent_resume()  ← checkpoint 恢复              │
│     └─ "subagent"→ stream_agent_chat()    ← 子 Agent                     │
└─────────────────────────────────────────────────────────────────────────┘
          │
          ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  ⑦ LangGraph 执行  stream_agent_chat()                                   │
│     (package/aap/services/chat_service.py:938)                          │
│                                                                         │
│  1. 内容安全检查（敏感词过滤）                                            │
│  2. _resolve_agent_runtime 加载 Agent 实例 + Conversation                │
│     ──▶ PostgreSQL: agents 表 (SELECT)                                  │
│     ──▶ PostgreSQL: conversations 表 (SELECT)                           │
│  3. 解析附件（MinIO → 本地临时文件）                                      │
│  4. 保存用户消息（save_user_message=True 时）                             │
│     ──▶ PostgreSQL: messages 表 (INSERT, role="user")                  │
│  5. db.commit() ← 归还连接给连接池                                       │
│  6. _ensure_persistent_sandbox ← 确保沙盒 runtime 存在                    │
│  7. ★ agent.graph.astream_events_as_json() ← LangGraph 核心执行           │
│     └─ 逐 NDJSON chunk 输出：loading / tool_call / ai_message / ...     │
│  8. 每个 chunk → append_run_stream_event()                              │
│     ──▶ Redis Stream: XADD agent_run:{run_id} (前端 EventSource 拉取)    │
│  9. 检查取消信号（RunContext 协程）                                       │
│                                                                         │
│  ┌─ 终态分支 ──────────────────────────────────────────────────────┐    │
│  │                                                                  │    │
│  │  finished:                                                       │    │
│  │    save_messages_from_langgraph_state()                           │    │
│  │      ──▶ PostgreSQL: messages 表 (INSERT, role="assistant")      │    │
│  │      ──▶ PostgreSQL: tool_calls 表 (INSERT, role="tool")          │    │
│  │    mark_run_terminal("completed")                                │    │
│  │      ──▶ PostgreSQL: agent_runs 表 (UPDATE status="completed")   │    │
│  │                                                                  │    │
│  │  error:                                                           │    │
│  │    mark_run_terminal("failed", error_type, error_message)         │    │
│  │      ──▶ PostgreSQL: agent_runs 表 (UPDATE status="failed")      │    │
│  │                                                                  │    │
│  │  interrupted:                                                     │    │
│  │    保存 LangGraph checkpoint（内存 / Redis checkpoint store）      │    │
│  │    mark_run_terminal("interrupted")                               │    │
│  │      ──▶ PostgreSQL: agent_runs 表 (UPDATE status="interrupted")  │    │
│  │                                                                  │    │
│  └──────────────────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────────────────┘
          │
          ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  ⑧ finally 块 —— 闭环收尾                                                │
│     (run_worker.process_agent_run finally)                               │
│                                                                         │
│  ├─ run_ctx.close() ← 停止心跳/取消协程，释放 Redis 订阅                 │
│  ├─ 收敛活跃后代 Run（subagent 场景）                                     │
│  ├─ 发布 end 事件到 Redis Stream                                         │
│  │  ──▶ Redis Stream: XADD agent_run:{run_id} (status="end")           │
│  ├─ Runtime 清理（sandbox release）                                      │
│  └─ ★ dispatch_next_request() ← 派发同线程下一个排队请求，形成 FIFO 闭环  │
│     ──▶ PostgreSQL: SELECT FOR UPDATE conversations (锁行)              │
│     ──▶ PostgreSQL: SELECT agent_run_requests WHERE status="queued"     │
│     ──▶ PostgreSQL: INSERT agent_runs (新队头 Run)                      │
│     ──▶ PostgreSQL: INSERT agent_run_attempts                           │
│     ──▶ PostgreSQL: agent_run_requests 表 (UPDATE status="dispatched") │
│     ──▶ enqueue_agent_run() → Redis ARQ 队列 → 回到 ⑥                   │
└─────────────────────────────────────────────────────────────────────────┘
```

---

## 三、核心表的 CRUD 时序（按发生顺序）

| 时序 | 表 | 操作 | 说明 |
|------|-----|------|------|
| 1 | `users` | **R** | `get_required_user` 鉴权 |
| 2 | `agents` | **R** | `get_visible_by_slug` 查找目标 Agent |
| 3 | `agent_run_requests` | **R** | `get_by_request_id` 幂等检查 |
| 4 | `agent_runs` | **R** | `get_run_by_request_id` 幂等检查 |
| 5 | `conversations` | **R** | `get_conversation_by_thread_id` 获取对话 |
| 6 | `conversations` | **C** | 不存在时自动创建（外部入口） |
| 7 | `agent_run_requests` | **C** | 创建排队请求记录 |
| 8 | `messages` | **C** | 创建用户消息（role="user"） |
| 9 | `agent_runs` | **C** | 创建执行记录（status="pending"） |
| 10 | `agent_run_attempts` | **C** | 创建首次执行尝试记录 |
| 11 | `agent_runs` | **U** | CAS 抢占 lease → status="running" |
| 12 | `agent_runs` | **U** | 心跳续租（每 30s） |
| 13 | `messages` | **C** | 保存 AI 回复（role="assistant"） |
| 14 | `tool_calls` | **C** | 保存工具调用记录 |
| 15 | `agent_runs` | **U** | 终态转换 status="completed"/"failed"/"interrupted" |
| 16 | `agent_run_attempts` | **U** | 写入执行结果 outcome + finished_at |
| 17 | `agent_run_requests` | **U** | 队头派发时 status="dispatched"，取消时 "cancelled" |

---

## 四、跨数据源的数据流关系图

```
                    ┌──────────────┐
                    │   MinIO      │
                    │ (附件/图片)   │
                    └──────┬───────┘
                           │ 上传 / 下载
                    ┌──────▼───────┐
┌─────────┐ HTTP    │   FastAPI     │
│         │────────▶│   Router      │
│  前端    │         └──────┬───────┘
│         │                │ submit_run_command()
└─────────┘                ▼
                    ┌──────────────┐      ┌──────────────┐
                    │ PostgreSQL   │◀─────│  ARQ Redis    │
                    │ (业务主库)    │      │  (任务队列)    │
                    └──────┬───────┘      └──────┬───────┘
                           │                      │
                           │  Worker 消费         │ 投递 Run 任务
                           ▼                      ▼
                    ┌──────────────────────────────┐
                    │     run_worker               │
                    │   LangGraph 执行引擎           │
                    └──────────────┬───────────────┘
                                   │
                      ┌────────────┼────────────┐
                      ▼            ▼            ▼
               ┌──────────┐ ┌──────────┐ ┌──────────────┐
               │ PostgreSQL│ │ Redis     │ │ Sandbox      │
               │ (落库消息) │ │ Stream   │ │ (沙盒执行)    │
               └──────────┘ │ (事件流)  │ └──────────────┘
                            └────┬─────┘
                                 │ EventSource
                                 ▼
                            ┌──────────┐
                            │   前端    │
                            │  流式渲染  │
                            └──────────┘
```

---

## 五、关键设计亮点（从数据视角）

1. **幂等三重保障**：`request_id` 同时查 `agent_run_requests` + `agent_runs`，防止重复提交。

2. **FIFO 队列模型**：每个 `(uid, agent_slug, conversation_thread_id)` 三元组 = 一个独立队列，PostgreSQL 唯一索引 `uq_agent_runs_one_active_per_thread` 强制保证"同线程只有一个 Run 在跑"。

3. **CAS 抢占执行权**：`mark_run_running` 用条件更新（`UPDATE agent_runs SET status='running' WHERE id=? AND status='pending'`），只有一个 Worker 能成功，防止并发执行。

4. **Lease + Heartbeat 自愈**：Worker 每 30s 续租，Lease 120s。Worker 崩溃后其他 Worker 扫到过期 Lease 的 Run，可以回收重试。

5. **Run 完成自动派发下一个**：Worker `finally` 块里调 `dispatch_next_request()`，FIFO 队列自行滚动，完全闭环。

6. **异步解耦**：Web API 只负责"写入 DB + 投 ARQ"就返回，LangGraph 执行在独立 Worker 进程中，不阻塞 HTTP 响应。