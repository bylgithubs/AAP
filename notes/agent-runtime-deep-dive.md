# AAP Agent Runtime 深度解析

> 基于源码阅读，系统梳理 AAP Agent Runtime 的执行流程、装载链路、Steer 机制、Worker 架构。

---

## 第一部分：执行流程例子

### 例子 1：纯单 Agent —— "查知识库定价内容做表格"

**用户问题**："帮我查一下我知识库里所有关于 AAP 定价的内容，整理成一个 Markdown 表格"

**为什么是单 Agent**：Agent 配置里 `subagents = None`，运行时查用户可见子智能体 → 空 → SubAgentMiddleware 不挂载 → 模型看不到 task/subagent_start 工具 → 必然单 Agent。

**执行流程**：
1. 请求入库 → 排队 → Run 创建 → Worker 拿到
2. prepare_agent_runtime_context：Agent 配了 `preload_skills=["knowledge-base"]`，所以 query_kb/list_kbs 等工具从首轮就对模型可见；配了 knowledges=["kb-aap-docs","kb-pricing"]，权限过滤后这两个 KB 可用
3. 中间件链：Steer → Filesystem → Skills → Summary → TodoList → Approval（SubAgent 跳过）
4. 第 1 轮：模型读到 knowledge-base SKILL.md 全文，直接调 query_kb 查两个 KB 的定价内容
5. 后续轮次：多轮 query_kb 检索 → Summary L1 压缩（如果结果太长）→ write_file 写表格
6. 结束：模型返回纯文本 → LangGraph 退出 → _finish_run("completed") → dispatch_next_request

**关键洞察**：单 Agent 不是模型选择的，是能力边界锁死的。用户配没配子智能体，直接决定了模型"有没有得选"。

---

### 例子 2：多 Agent —— "AI Coding 行业深度研究报告"

**用户问题**："帮我调研一下 AI Coding 领域 2026 年的主要产品，各自的定价模式、技术架构差异、最新融资情况，做成行业分析报告"

**为什么变成多 Agent**：
1. Agent 配了 `subagents = None` → normalize 后等于"用用户全部可见子智能体" → 运行时查到 research-explorer、fact-verifier → SubAgentMiddleware 挂载 → 模型有能力调子智能体
2. Agent 配了 `skills = ["deep-research"]`（不是 preload）→ SkillsMiddleware 首轮只给摘要 → 模型调 read_file 读 deep-research SKILL.md → SkillsMiddleware 自动激活 → 完整方法论文本注入 system prompt → 模型看到"复杂研究要并行派子智能体"
3. 模型主动决定用多 Agent 编排

**执行流程**：
1. 请求入库 → 排队 → Run 创建 → Worker 拿到
2. 中间件链比例子 1 多了 SubAgentMiddleware（注入 TASK_SYSTEM_PROMPT + 5 个子智能体工具）
3. 第 1 轮：模型读到 deep-research 摘要 → 调 read_file 读完整 SKILL.md → SkillsMiddleware 检测路径匹配自动激活 → 重新构建下一轮的 system prompt 和工具列表
4. 第 2 轮：模型读到完整方法论 → 调 write_todos 拆 4 个子任务 → 调 subagent_start **并行派发** 4 个 research-explorer
5. 4 个 research-explorer 各自创建独立 child thread + 独立 Run → 在 Worker 集群上各自跑自己的 LangGraph Graph（独立 checkpoint，共享 Sandbox runtime）
6. 第 N 轮：主 Agent 调 subagent_await 等待所有子 Run 完成 → 拿到结果 → 对关键论断派 fact-verifier 核验（同步 task）→ 综合成稿 → write_file 写报告 → present_artifacts 展示产物
7. 结束

**关键洞察**：deep-research Skill 自己不声明 tools/mcps，它的全部能力就是一段方法论文本。"激活 Skill" = "让模型读到完整方法论"。真正的执行能力（subagent_start 等）来自 SubAgentMiddleware，和 Skill 是两层解耦。

---

### 例子 3：Steer 接力 —— "正在生成报告时用户中途改主意"

**场景**：主 Agent 已经派发了 4 个 research-explorer，T1 完成了，T2 刚完成一半。用户发新消息："等一下，T3 融资数据那块不用做了，而且我想把 AAP 单独拿出来做重点案例"。

**执行流程**：
1. 用户发新消息 → 前端用 `queue_policy="steer"` 发 POST /api/chat/intake
2. intake_request：检查 active_run 存在且 steerable（running + chat + source=chat/channel）、没有其他 pending_steer → 创建 AgentRunRequest（queue_policy="steer", status="queued"）→ commit
3. active Run 在下一次 LangGraph 循环的 SteerMiddleware.abefore_model 检查 → should_end_run_for_steer 查询到有 pending steer → 返回 `jump_to: "end"`
4. LangGraph 安全退出（不中断正在执行的工具，等下一个安全边界才跳）
5. run_worker.py 正常走完 stream → _finish_run("completed") → mark_run_terminal（给子 Run 发 cancel signal）→ dispatch_next_request
6. dispatch_next_request 走 FIFO 队头派发（不看 queue_policy）→ 创建新 AgentRun → 投 ARQ
7. 新 Run 从同一个 thread_id 的最后 checkpoint 恢复 state → 追加用户新消息 → 继续执行
8. 新 Run 里的模型看到：历史对话 + T1 完成结果 + 用户新需求 → 取消 T3/T4（subagent_cancel）→ 等 T2 完成 → 新增 AAP 深度案例子任务 → 综合成稿

**关键洞察**：接力不是同一个 Run 在继续，是新 Run 用同一个 thread_id 恢复 checkpoint + 加新消息。Steer 只解决"当前 Run 什么时候停"，不解决"停了之后谁接棒"——接棒是 FIFO 的事。

---

### 例子 4：中断恢复 —— "审批、失败恢复、长任务"

**场景**：主 Agent 派 pdf-ocr-worker 解析 5 份 PDF，worker 需要安装一个自定义 Skill 被 ToolApproval middleware 拦截 → Run 状态 interrupted → SSE 推送审批弹窗 → 用户在前端点"允许" → 前端 POST /api/run/resume → 创建新 Run（继承原 Run checkpoint）→ 继续执行

**恢复流程**：
- resume 绕过请求队列（特例），直接从 checkpoint 创建新 Run
- 新 Run 的 request_id 指向上次 interrupted 的那条 Request，但 checkpoint 继承上次 Run
- 如果 graph-builder 子 Run 因 lease 过期失败 → 主 Agent 自己记得 OCR 已经完成（Todo 列表 + 对话上下文）→ 重新派发时跳过已完成步骤 → 这是 LLM 自主推理，不是硬编码 if-else

---

## 第二部分：核心装载链路全景

### 从 Agent 配置到模型看到什么

```
【起点】数据库里存着一个 Agent 记录
  config_json.context:
    system_prompt: "你是行业研究员..."
    model: ""                    → 空 → 用系统默认
    tools: null                  → null → 用户全部内置工具
    knowledges: ["kb-a", "kb-b"] → 显式 → 只这两个
    mcps: null                   → null → 用户全部已启用 MCP
    skills: null                 → null → 用户全部可用 Skill
    preload_skills: ["knowledge-base"] → 预加载 KB Skill
    subagents: null              → null → 用户全部可见子智能体
       │
       ▼
【第 1 步】prepare_agent_runtime_context(context)
  → 规范化 resource 字段（null→全部可见、空列表→无）
  → 过滤用户权限（kb-a 有权限？kb-b 有权限？...）
  → Lite 模式检查（如果 Lite，knowledges 清空）
  → _effective_skill_slugs = 过滤后对用户可见的全部 Skill slug
  → _runtime_skills = 每个 Skill 的完整元数据（tools/mcps/subagents 依赖、SKILL.md 路径）
  → _preloaded_skills = preload_skills 中仍对用户可见的子集
  → _preloaded_skill_contents = 预加载 Skill 的完整 SKILL.md 文本
  → _visible_knowledge_bases = 对用户可见的 KB 元数据
  → model 补默认值
       │
       ▼
【第 2 步】sync_agent_context_skills(context)
  → 额外检查 Skill 依赖一致性（A Skill 依赖 B Skill，确保 B 也在）
       │
       ▼
【第 3 步】create_agent_composite_backend(context)
  → 创建 Sandbox provider（惰性创建，首次调用才拉起容器）
  → 准备 Workspace / MinIO / Neo4j / Milvus 的后端访问
       │
       ▼
【第 4 步】resolve_configured_runtime_tools(context)
  → 把三类工具注册到 ToolNode（可执行状态）：
     · Agent 配置的全部内置工具
     · 预加载 Skill 声明的 tools 依赖
     · MCP 服务器提供的工具
  → 注意：lazy Skill 声明的 tools 此时也注册了（可执行），但对模型不可见（由 SkillsMiddleware 门控）
       │
       ▼
【第 5 步】create_agent → 组装 LangGraph Graph
  middleware 按顺序挂：
    1. SteerMiddleware              ← 每轮 before_model / after_model 检查 steer
    2. FilesystemMiddleware         ← 挂载 Sandbox 文件后端 + 大工具结果卸载
    3. SkillsMiddleware             ← 每轮控制 Skill 激活状态 + 工具/MCP 门控
    4. create_memory_middleware     ← 可选，MEMORY.md 启用才挂
    5. create_subagent_task_middleware ← 可选，有子智能体才挂
    6. SummaryMiddleware            ← Token 统计 + L1/L2 压缩
    7. TodoListMiddleware           ← write_todos/read_todos + TODO_MID_PROMPT
    8. PatchToolCallsMiddleware     ← 修正部分模型的 tool_call 格式
    9. ModelRetryMiddleware         ← 模型调用失败重试
    10. ImageInputCompatibilityMiddleware ← 图片读写桥接
    11. TokenUsageMiddleware        ← 记录 token 用量
    12. ToolApprovalMiddleware      ← 写文件/edit/shell 的审批拦截
  checkpointer = PostgreSQL（不是 Redis、不是内存）
```

---

## 第三部分：三个核心决策点

| 决策点 | 谁决定 | 什么时候决定 | 怎么决定 |
|---|---|---|---|
| **用单还是多 Agent** | 用户配置 + 模型 | Run 创建时由 `subagents` 字段决定能力边界；每轮模型调用时由模型决定要不要真用 | 没有子智能体 → 只能单 Agent；有子智能体 → 模型基于 deep-research 方法论 + 任务复杂度自己判断 |
| **装载什么 Skill/Tool/MCP** | prepare_agent_runtime_context + SkillsMiddleware | Run 创建时过滤出初始集；每轮模型调用时根据 Skill 激活状态动态门控 | preload Skill 首轮全开依赖 → lazy Skill 模型先读 SKILL.md 才开依赖 → 依赖关系自动展开 |
| **任务规划怎么生成** | TodoListMiddleware + 模型 | 模型每轮调用时自主判断要不要用 write_todos | System prompt 里有 TODO_MID_PROMPT + deep-research 方法论里也强调了 write_todos → 模型自己根据任务复杂度决定用不用 |

---

## 第四部分：Skill 激活的完整门控链路

### 路径 A：预加载（preload）—— 从首轮就全开

```
Agent 配置 preload_skills = ["knowledge-base"]
  ↓
prepare_agent_runtime_context → context.preload_skills = ["knowledge-base"]
  ↓
context._preloaded_skills = ["knowledge-base"]
context._preloaded_skill_contents = {"knowledge-base": "完整 SKILL.md 文本..."}
  ↓
SkillsMiddleware 每轮模型调用时：
  _build_preloaded_skills_section 把完整 SKILL.md 塞进 system prompt
  ↓
build_dependency_bundle(activated = preloaded_skills + 动态激活的)
  → 展开 knowledge-base 声明的 tools = [list_kbs, query_kb, ...]
  → 展开 knowledge-base 声明的 mcps = []（假设没有 MCP 依赖）
  ↓
这些 tools 对模型可见 ✅
```

### 路径 B：惰性激活（lazy）—— 模型读 SKILL.md 后才开

```
Agent 配置 skills = ["deep-research"] 但 preload_skills 里没它
  ↓
prepare_agent_runtime_context → context._runtime_skills["deep-research"] = {
    "slug": "deep-research",
    "tools": [],
    "mcps": [],
    "subagents": ["research-explorer", "fact-verifier"]
}
  ↓
SkillsMiddleware 第 1 轮：
  system prompt 只注入 deep-research 的摘要（不是完整内容）
  tools 列表里，deep-research 声明的工具不可见（因为还没激活）
  ↓
模型决定激活 deep-research → 调 read_file("/home/gem/skills/deep-research/SKILL.md")
  ↓
SkillsMiddleware._process_tool_call_result：
  _extract_skill_slug_from_skill_md_path 从路径提取 slug → "deep-research"
  _merge_activated_skill_update → state.activated_skills += ["deep-research"]
  ↓
SkillsMiddleware 第 2 轮：
  activated_skills = ["deep-research"]
  build_dependency_bundle(["deep-research"]):
    → 展开 subagents 依赖（但 subagent 是 SubAgent middleware 层的事）
    → 展开 tools 依赖（deep-research 自己不声明新工具）
  → system prompt 里注入 deep-research 完整 SKILL.md ✅
  → 模型读到完整方法论，开始用 subagent_start 派发子智能体
```

### 关键洞察

deep-research Skill 不声明新 tools/mcps，它的"激活" = "让模型读到完整方法论文本"。真正的执行能力（task/subagent_start 等）来自 SubAgentMiddleware，和 Skill 是两层解耦。这就是"Skill 是方法论层，middleware 是能力层"的设计。

---

## 第五部分：Steer 机制详解

### Steer 请求落库和 FIFO 的关系

**`agent_run_requests` 表本身就是队列**，没有独立的"FIFO 队列表"或内存队列。所谓"FIFO 队头"就是：

```sql
SELECT * FROM agent_run_requests
WHERE uid=? AND agent_slug=? AND conversation_thread_id=? AND status='queued'
ORDER BY created_at ASC
LIMIT 1
```

Steer 请求和普通 enqueue 请求落库时**唯一的区别就是 `queue_policy` 字段值不同**（"steer" vs "enqueue"）。Steer 请求在 FIFO 里的位置完全由 `created_at` 决定。

### Steer 触发 Run 结束的时机

SteerMiddleware 在 LangGraph 循环的两个安全边界检查：

| 时机 | 做什么 |
|---|---|
| **abefore_model**（主检查点） | 每次 LangGraph 要调 LLM 之前，先查有没有 pending steer 请求。有 → 返回 `jump_to: "end"` → LangGraph 安全退出 |
| **aafter_model**（兜底检查） | 只在模型返回纯文本（无 tool_calls）时生效。原因：如果模型最后一轮已经决定返回纯文本，LangGraph 即将正常结束，此时刚好有 steer 请求的话可以安全接力 |

**不做什么**：
- 不修改 AgentRunRequest 表
- 不强制中断正在执行的工具（等下一个安全边界才跳）
- 不投 ARQ（jump_to end 是 LangGraph 内部行为）
- 不跳过 checkpoint（恢复靠的是 jump_to 之前的最后一次正常 checkpoint）

### jump_to: "end" 后发生了什么

```
SteerMiddleware 返回 {"jump_to": "end"}
  → LangGraph 框架收到 jump_to: "end"
  → 跳过所有后续 middleware（Skills/Summary/TokenUsage/...）
  → 不再调模型、不再执行 ToolNode
  → 把 state.messages 里已有的内容作为最终输出
  → 正常触发 StopAsyncIteration → stream 结束
  → run_worker.py 的 async for 循环正常结束
  → 不会抛 CancelledError、不会进异常处理
  → _finish_run("completed")  ← 强制标记 completed
  → mark_run_terminal：
      · cancel_active_execution_tree_descendants → 给所有子 Run 写 cancel_requested + 发 Redis cancel signal
      · _release_runtime_before_terminal_event → 如果是根 Run 且无其他 Run 用同一个 runtime → 释放 Sandbox
      · _append_end_event → 往 Redis Stream 写 end event（FastAPI SSE handler 读到推给前端）
  → dispatch_next_request
```

### 为什么 Steer 触发了还要走 FIFO 队头派发

Steer 只解决了**两个独立问题**：
1. "怎么优雅地让当前 Run 停"
2. "什么时候停"

但它**不解决**"停了之后谁接棒"。接棒的事就是 FIFO 队列的事，任何策略（enqueue / steer）都一样。

`dispatch_next_request` → `_dispatch_ready_head` → `repo.get_queue_head()` 全程**不看 queue_policy**，队头是谁就是谁。Steer 的"快捷"只体现在**触发层**（不看队头就触发当前 Run 结束），**派发层完全复用 FIFO 逻辑**。

### Steer 完整生命周期（纯文本树）

```
用户意图：让正在跑的 Agent 停下来、用新指令重跑
  │
  ├─ 进入 Steer 的两条路径
  │  │
  │  ├─ 路径 A：用户直接用 steer 策略发新消息
  │  │  前端 POST /api/chat/intake
  │  │    queue_policy = "steer"
  │  │    content = "等一下，不用做 T3 融资了..."
  │  │    ↓
  │  │  intake_request() DB 事务：
  │  │    ① 加 Conversation 行锁（SELECT ... FOR UPDATE）
  │  │    ② 查 active_run → 存在且 steerable（running + chat + source=chat/channel）→ ✓
  │  │    ③ 查 get_pending_steer → 没有防重入 → ✓
  │  │    ④ 查 latest_run → 不是 interrupted → ✓
  │  │    ⑤ 创建 AgentRunRequest（queue_policy="steer", status="queued", created_at=now()）
  │  │    ⑥ 创建 Message 记录
  │  │    ⑦ _dispatch_ready_head → active_run 存在 → 不派发
  │  │    ⑧ commit → 返回 IntakeResult(status="queued")
  │  │    ⑨ 不投 ARQ！因为 active_run 还在跑
  │  │
  │  └─ 路径 B：把已有 enqueue 请求升级为 steer
  │     前端 POST /api/chat/requests/{request_id}/steer
  │       ↓
  │     steer_queued_request() DB 事务：
  │       ① Conversation 行锁
  │       ② 查 request → queued + enqueue + source=chat → ✓
  │       ③ 没有其他 pending_steer → ✓
  │       ④ active_run 存在且 steerable → ✓
  │       ⑤ UPDATE request SET queue_policy = "steer" → commit
  │
  │  两条路径共同产出：DB 里多了一条 queue_policy="steer" 的 queued AgentRunRequest
  │  除此之外没有任何变化。
  │
  ▼
被接替的 active Run 正在 Worker 里跑
  │
  ├─ LangGraph 循环（第 N 轮）
  │  │
  │  ├─ SteerMiddleware.abefore_model 执行
  │  │    should_end_run_for_steer(run_id):
  │  │      ① 查 run → 存在 + steerable → ✓
  │  │      ② get_pending_steer(uid, agent_slug, thread_id)
  │  │        → SELECT ... WHERE status='queued' AND queue_policy='steer' LIMIT 1
  │  │        → 找到了！→ return True
  │  │    返回 {"jump_to": "end"}
  │  │
  │  ├─ LangGraph 安全退出
  │  │    跳过所有后续 middleware、不再调模型、不再执行 ToolNode
  │  │    把 state.messages 已有内容作为最终输出
  │  │    正常 StopAsyncIteration → stream 结束
  │  │    ⚠️ 不强制中断正在执行的工具！等下一个安全边界才跳
  │  │
  │  ├─ run_worker.py 正常处理 stream 结束
  │  │    async for 循环正常退出 → _finish_run("completed")
  │  │
  │  ├─ _finish_run → mark_run_terminal("completed")
  │  │    AgentRunRepository.set_terminal_status → status='completed'
  │  │    cancel_active_execution_tree_descendants → 给子 Run 写 cancel_requested + Redis cancel signal
  │  │    _release_runtime_before_terminal_event → 根 Run + 无其他 Run 用 → 释放 Sandbox
  │  │    _append_end_event → Redis Stream 写 end event → SSE 推给前端
  │  │
  │  └─ run_worker.py finally 块
  │     final_run.status == "completed" → dispatch_next_request()
  │
  ▼
dispatch_next_request：FIFO 派发（steer 没有优先级特权）
  │
  ├─ ① Conversation 行锁（防并发派发）
  ├─ ② 查 active_run → 刚才的 Run 已 completed → 没有 → ✓
  ├─ ③ repo.get_queue_head()
  │     SELECT ... WHERE status='queued' ORDER BY created_at ASC LIMIT 1
  │     ⚠️ 完全不看 queue_policy！队头是谁就是谁
  ├─ ④ _get_queue_state → 没有 active_run → "ready" → ✓
  ├─ ⑤ _dispatch_locked_head：
  │     创建 AgentRun（status="pending", run_type="chat"）
  │     关联 input_message
  │     repo.mark_dispatched → request status='dispatched'
  ├─ ⑥ finalize_dispatch → commit
  └─ ⑦ enqueue_agent_run(run_id) → 投到 Redis ARQ 队列 → 返回 run_id
  │
  ▼
新 Run 被 ARQ Worker 捞到，开始执行
  │
  ├─ 完全独立的 process_agent_run 协程、独立 checkpoint
  ├─ 从同一个 thread_id 的最后 checkpoint 恢复 state.messages
  ├─ 把用户的新消息（steer request 绑定的 Message）追加到 messages 末尾
  ├─ 模型收到：system_prompt + 历史 messages（被接替 Run 留下的最后 checkpoint）
  │            + 用户新消息
  └─ 这就是为什么"接力"看起来像"同一个对话在继续"——
     不是同一个 Run 在继续，是新 Run 用同一个 thread_id 恢复 checkpoint + 加新消息。
```

---

## 第六部分：Worker 架构详解

### Worker 是什么

| 维度 | 是什么 |
|---|---|
| **进程级** | 一个独立的 Python 进程（ARQ worker） |
| **并发模型** | asyncio event loop 上的多个协程并发 |
| **消费模式** | 从 Redis（ARQ 队列）捞 job 来跑 |
| **所有权** | PostgreSQL lease 机制（120 秒租约，30 秒续） |
| **多节点** | 可以多台机器各起一个 Worker 进程，共同消费同一个 Redis 队列 |
| **和 Run 的关系** | 1 个 Run = 1 次 `process_agent_run` 协程调用 |

### Run 的执行隔离

```
同一个 Worker 进程上可以同时跑多个 Run 协程：
  ✅ 协程隔离：每个 Run 一个 process_agent_run 协程
  ✅ 数据库隔离：每个 Run 有独立的 PostgreSQL 行
  ✅ Checkpoint 隔离：每个 Run 写自己的 thread_id 的 checkpoint
  ⚠️ Sandbox 可能共享：
      同一个 runtime_scope_id（根 Conversation 的 thread_id）的 Run
      会复用同一个 Sandbox 容器（keepalive 机制）
      → 主 Run 和它派的子 Run 共享文件系统
      → 但 checkpoint 不共享
```

### 并行模型

```
层级 1：不同 thread 的 Run → 完全并行
  Thread A 的 Run（AI Coding 调研）
  Thread B 的 Run（翻译文本）
  Thread C 的 Run（写周报）
  → 三个 Run 在 ARQ 队列里都是平等的 job
  → 不同 Worker 进程可以同时捞到、同时执行
  → 同一 Worker 进程里也可以作为 asyncio 协程并发跑

层级 2：同一 thread 的 Run → FIFO 串行
  Thread A 的 enqueue #1 → 派发 → Run #1（completed）
  Thread A 的 steer  #2 → 派发 → Run #2（resume 风格）
  Thread A 的 enqueue #3 → 派发 → Run #3
  → _dispatch_ready_head 只在 active_run 为空时才派发
  → 所以同一个 thread 同时最多有 1 个 chat Run 在跑
  → 子智能体例外：共享 thread_id 但在 Worker 集群上是独立 job，可以并行跑
```

### ARQ Worker 和 FastAPI Server 的关系

```
用户点"发送"
  → FastAPI 进程（server/）写数据库 Request + Run
  → 投 ARQ job 到 Redis
  → 返回 IntakeResult（含 run_id）
  → 前端立刻发起 SSE 连接到 /api/agent/runs/{run_id}/events

ARQ Worker 进程（run_worker.py）捞到 job
  → 跑 LangGraph，产出 chunks
  → chunks → ChunkedEventWriter → Redis Stream（append_run_stream_event）

FastAPI 进程（server/）的 SSE handler
  → 订阅同一个 Redis Stream
  → 把事件推给前端

关键洞察：FastAPI server 进程和 ARQ worker 进程是两个独立进程！
Run 的执行在 Worker 进程里，SSE 的推送在 FastAPI 进程里。
两者通过 Redis Stream 解耦——Worker 写 Stream，FastAPI 读 Stream。
```

---

## 第七部分：run_worker.py 的 cancel 机制

### 双通道取消信号

| 通道 | 检查频率 | 持久化 | 用途 |
|---|---|---|---|
| **Redis cancel signal**（主） | 200ms | 内存（Redis pub/sub） | 快速取消，正常路径 |
| **PostgreSQL cancel_requested**（兜底） | 1s | 持久化列 | Redis 丢信号时兜底 |

### _consume_stream_with_cancel 的实现

```python
async def _consume_stream_with_cancel(stream, run_ctx):
    async def _cancel_waiter():
        await run_ctx.cancel_event.wait()
        yield {"__canceled__": True}
    
    # 用 asyncio.wait(FIRST_COMPLETED) 同时等：
    #   · LangGraph stream 的下一个 chunk
    #   · cancel_event（用户取消 / lease 过期 / steer 接力）
    for coro in as_completed([stream.__anext__(), _cancel_waiter()]):
        if cancel_event 先触发 → raise CancelledError → 优雅退出
        elif stream 正常产出 chunk → yield 给外层处理
```

### Run 所有权的 lease 机制

```
mark_run_running(run_id, worker_id):
  → PostgreSQL AgentRun 行写 worker_id=xxx:uuid、lease_seconds=120

RunContext._heartbeat_lease（30 秒一次）:
  → renew_run_lease(run_id)

reconcile_expired_run_leases（Worker 启动时 + 定时）:
  → 扫描所有 lease 过期的 running/cancel_requested Run
  → 收敛成 failed，原因 = worker_lease_expired
  → 这样不会有永远 running 的孤儿 Run
```

---

## 第八部分：为什么不用独立 Planner Agent 做任务规划

AAP 选择让 TodoListMiddleware 以 write_todos/read_todos 工具链的方式让**同一个 Agent 在自己的上下文中规划**，规划结果存在自己的 state 里。好处：
- 不引入额外的进程/Run 开销
- 规划和执行之间的信息不需要跨 Run 传递
- deep-research SKILL.md 里明确强调了 write_todos → 模型自然会用

对比独立 Planner Agent：多一个 Run、多一次 checkpoint、多一次 SSE 事件——对于"规划几行 Todo"这种操作过于重量级。

---

## 第九部分：核心设计哲学总结

1. **一切持久化先落 PostgreSQL** —— Request、Run、checkpoint、token 用量，都是事实优先
2. **LangGraph 是执行引擎** —— 中间件链是扩展点，ToolNode 是工具入口，state 是共享内存，checkpoint 是恢复锚点
3. **子智能体是"特殊 Agent"** —— 不是独立进程/容器/数据库，只是同一 Worker 集群上跑自己的 Graph + 独立 checkpoint + 共享 Sandbox runtime
4. **审批/恢复/失败都是 Run 的状态转换** —— interrupted → resume → 新 Run 是正常路径，不是 hack
5. **上下文压缩两级** —— L1 临时瘦身保流畅（只写文件不调模型），L2 写文件生成摘要保记忆完整性（调摘要模型）
6. **文件路径全是虚拟路径** —— fd-relative no-follow 原语，路径安全性在工具执行层兜底
7. **"组合而非编程"** —— 大部分行为不是硬编码的分支，而是通过"把对的能力、对的提示、在对的时间暴露给模型"来实现
8. **Steer 只管触发不管派发** —— 触发层绕过 FIFO 检查，派发层完全复用 FIFO 逻辑，不搞两套
9. **Run 和 Thread 分离** —— Run 是"一次执行"，Thread 是"一段持久化的对话状态空间"。Steer 接力、resume 恢复、失败重试都是"新 Run + 同一个 Thread + 从最后 checkpoint 恢复"这个模式