# AAP 数据库表结构、ER 图与主流程数据流转

---

## 一、实体关系图（ER Diagram）

```mermaid
erDiagram
    %% ========== 用户与组织 ==========
    DEPARTMENTS ||--o{ USERS : "id"
    DEPARTMENTS ||--o{ API_KEYS : "id"
    USERS ||--o| AGENT_ENVS : "uid"
    USERS ||--o| USER_CONFIG : "uid"
    USERS ||--o{ PROJECTS : "uid"
    USERS ||--o{ API_KEYS : "id"
    USERS ||--o{ OPERATION_LOGS : "id"
    USERS ||--o{ CLI_AUTH_SESSIONS : "approved_user_id"

    %% ========== 项目-对话 ==========
    PROJECTS ||--o{ CONVERSATIONS : "id+uid"
    CONVERSATIONS ||--o{ MESSAGES : "id"
    CONVERSATIONS ||--|| CONVERSATION_STATS : "id"
    CONVERSATIONS ||--o{ SUBAGENT_THREADS : "parent_id"
    CONVERSATIONS ||--o{ SUBAGENT_THREADS : "child_id"
    CONVERSATIONS ||--o{ AGENT_RUNS : "id"

    %% ========== 消息与反馈 ==========
    MESSAGES ||--o{ TOOL_CALLS : "id"
    MESSAGES ||--o{ MESSAGE_FEEDBACKS : "id"
    MESSAGES }o--o{ AGENT_RUNS : "run_id"

    %% ========== Agent 运行 ==========
    AGENT_RUNS ||--o{ AGENT_RUN_ATTEMPTS : "id"
    AGENT_RUNS ||--o{ AGENT_RUN_REQUESTS : "dispatched_run_id"
    AGENT_RUNS }o--o{ SUBAGENT_THREADS : "subagent_thread_relation_id"
    AGENT_RUN_REQUESTS }o--o{ MESSAGES : "input_message_id"

    %% ========== CLI 授权 ==========
    API_KEYS ||--o{ CLI_AUTH_SESSIONS : "id"

    %% ========== 知识库核心 ==========
    KNOWLEDGE_BASES ||--o{ KNOWLEDGE_FILES : "kb_id"
    KNOWLEDGE_BASES ||--o{ KNOWLEDGE_CHUNKS : "kb_id"
    KNOWLEDGE_BASES ||--o{ KNOWLEDGE_GRAPH_ENTITIES : "kb_id"
    KNOWLEDGE_BASES ||--o{ KNOWLEDGE_GRAPH_TRIPLES : "kb_id"
    KNOWLEDGE_BASES ||--o{ EVALUATION_DATASETS : "kb_id"
    KNOWLEDGE_BASES ||--o{ EVALUATION_RUNS : "kb_id"

    %% ========== 文件-分块 ==========
    KNOWLEDGE_FILES ||--o{ KNOWLEDGE_FILES : "parent_id"
    KNOWLEDGE_FILES ||--o{ KNOWLEDGE_CHUNKS : "file_id"

    %% ========== 知识图谱 ==========
    KNOWLEDGE_CHUNKS ||--o{ ENTITY_MENTIONS : "chunk_id"
    KNOWLEDGE_CHUNKS ||--o{ TRIPLE_MENTIONS : "chunk_id"
    KNOWLEDGE_FILES ||--o{ ENTITY_MENTIONS : "file_id"
    KNOWLEDGE_FILES ||--o{ TRIPLE_MENTIONS : "file_id"

    KNOWLEDGE_GRAPH_ENTITIES ||--o{ ENTITY_MENTIONS : "entity_id"
    KNOWLEDGE_GRAPH_ENTITIES ||--o{ KNOWLEDGE_GRAPH_TRIPLES : "source_entity_id"
    KNOWLEDGE_GRAPH_ENTITIES ||--o{ KNOWLEDGE_GRAPH_TRIPLES : "target_entity_id"
    KNOWLEDGE_GRAPH_TRIPLES ||--o{ TRIPLE_MENTIONS : "triple_id"

    %% ========== 评估 ==========
    EVALUATION_DATASETS ||--o{ EVALUATION_DATASET_ITEMS : "dataset_id"
    EVALUATION_DATASETS ||--o{ EVALUATION_RUNS : "dataset_id"
    EVALUATION_RUNS ||--o{ EVALUATION_RUN_ITEMS : "run_id"
    EVALUATION_DATASET_ITEMS ||--o{ EVALUATION_RUN_ITEMS : "dataset_item_id"

    %% ========== 独立表（无外键） ==========
    %% agents, skills, mcp_servers, model_providers, config_options, tasks

    DEPARTMENTS {
        Integer id PK
        String name
    }
    USERS {
        Integer id PK
        String uid UK
        String username
        Integer department_id FK
    }
    PROJECTS {
        String id PK
        String uid FK
        String workdir_path
    }
    CONVERSATIONS {
        Integer id PK
        String thread_id UK
        String project_id FK
        String agent_id
    }
    MESSAGES {
        Integer id PK
        Integer conversation_id FK
        String role
        String run_id FK
    }
    AGENT_RUNS {
        String id PK
        String conversation_thread_id
        String agent_slug
        Integer conversation_id FK
    }
    KNOWLEDGE_BASES {
        Integer id PK
        String kb_id UK
        String name
    }
    KNOWLEDGE_FILES {
        Integer id PK
        String file_id UK
        String kb_id FK
        String parent_id FK
    }
    KNOWLEDGE_CHUNKS {
        Integer id PK
        String chunk_id UK
        String file_id FK
        String kb_id FK
    }
    KNOWLEDGE_GRAPH_ENTITIES {
        Integer id PK
        String entity_id UK
        String kb_id FK
        String label
    }
    KNOWLEDGE_GRAPH_TRIPLES {
        Integer id PK
        String triple_id UK
        String source_entity_id FK
        String target_entity_id FK
    }
    EVALUATION_DATASETS {
        Integer id PK
        String dataset_id UK
        String kb_id FK
    }
    EVALUATION_RUNS {
        Integer id PK
        String run_id UK
        String kb_id FK
        String dataset_id FK
    }
```

---

## 二、外键关系汇总

### models_business.py 中的外键

| 子表 | 外键字段 | 父表 | 父表字段 | ON DELETE |
|---|---|---|---|---|
| projects | uid | users | uid | CASCADE |
| users | department_id | departments | id | — (默认 RESTRICT) |
| conversations | project_id + uid | projects | id + uid | — (复合 FK) |
| subagent_threads | parent_conversation_id | conversations | id | — |
| subagent_threads | child_conversation_id | conversations | id | — |
| messages | conversation_id | conversations | id | — |
| messages | run_id | agent_runs | id | — |
| conversation_stats | conversation_id | conversations | id | — |
| tool_calls | message_id | messages | id | — |
| message_feedbacks | message_id | messages | id | — |
| operation_logs | user_id | users | id | — |
| agent_envs | uid | users | uid | — |
| user_config | uid | users | uid | — |
| api_keys | user_id | users | id | — |
| api_keys | department_id | departments | id | — |
| cli_auth_sessions | approved_user_id | users | id | — |
| cli_auth_sessions | api_key_id | api_keys | id | — |
| agent_runs | conversation_id | conversations | id | — |
| agent_runs | subagent_thread_relation_id | subagent_threads | id | — |
| agent_run_attempts | run_id | agent_runs | id | CASCADE |
| agent_run_requests | input_message_id | messages | id | — |
| agent_run_requests | dispatched_run_id | agent_runs | id | — |

### models_knowledge.py 中的外键

| 子表 | 外键字段 | 父表 | 父表字段 | ON DELETE |
|---|---|---|---|---|
| knowledge_files | kb_id | knowledge_bases | kb_id | CASCADE |
| knowledge_files | parent_id | knowledge_files | file_id | SET NULL |
| knowledge_chunks | file_id | knowledge_files | file_id | CASCADE |
| knowledge_chunks | kb_id | knowledge_bases | kb_id | CASCADE |
| knowledge_graph_entities | kb_id | knowledge_bases | kb_id | CASCADE |
| knowledge_graph_entity_mentions | entity_id | knowledge_graph_entities | entity_id | CASCADE |
| knowledge_graph_entity_mentions | kb_id | knowledge_bases | kb_id | CASCADE |
| knowledge_graph_entity_mentions | file_id | knowledge_files | file_id | CASCADE |
| knowledge_graph_entity_mentions | chunk_id | knowledge_chunks | chunk_id | CASCADE |
| knowledge_graph_triples | kb_id | knowledge_bases | kb_id | CASCADE |
| knowledge_graph_triples | source_entity_id | knowledge_graph_entities | entity_id | CASCADE |
| knowledge_graph_triples | target_entity_id | knowledge_graph_entities | entity_id | CASCADE |
| knowledge_graph_triple_mentions | triple_id | knowledge_graph_triples | triple_id | CASCADE |
| knowledge_graph_triple_mentions | kb_id | knowledge_bases | kb_id | CASCADE |
| knowledge_graph_triple_mentions | file_id | knowledge_files | file_id | CASCADE |
| knowledge_graph_triple_mentions | chunk_id | knowledge_chunks | chunk_id | CASCADE |
| evaluation_datasets | kb_id | knowledge_bases | kb_id | CASCADE |
| evaluation_dataset_items | dataset_id | evaluation_datasets | dataset_id | CASCADE |
| evaluation_dataset_items | kb_id | knowledge_bases | kb_id | CASCADE |
| evaluation_runs | kb_id | knowledge_bases | kb_id | CASCADE |
| evaluation_runs | dataset_id | evaluation_datasets | dataset_id | SET NULL |
| evaluation_run_items | run_id | evaluation_runs | run_id | CASCADE |
| evaluation_run_items | dataset_item_id | evaluation_dataset_items | item_id | SET NULL |

---

## 三、设计要点总结

1. **两套独立 Base**：业务模型和知识库模型各有自己的 `declarative_base()`，但共用同一个 PostgreSQL 数据库
2. **级联删除策略**：知识库域大量使用 `ON DELETE CASCADE`，删除知识库/文件时自动清理下游数据；业务域大多不指定级联
3. **软删除 vs 硬删除**：`projects`、`users` 使用软删除标记；其余表为硬删除
4. **Agent/Conversation/Running 三层结构**：`conversations` 存储对话元信息，`agent_runs` 存储每次运行状态，`agent_run_attempts` 记录每次 worker 执行尝试（支持中断恢复），`agent_run_requests` 是请求入队层
5. **子智能体自引用**：`subagent_threads` 表和 `agent_runs.created_by_run_id` 形成父子关系，支持嵌套子 Agent 执行
6. **知识库图谱结构**：实体（entities）、三元组（triples）、引用（mentions）分表设计，支持异步向量化（`vector_status` + 锁机制）
7. **agents/skills/mcp_servers/model_providers** 这四张表无外键约束，属于配置/目录型数据，通过 slug/ID 字符串在业务表中引用

---

## 四、主流程数据流转

按实际使用频率和重要性排序，主流程在前。

---

### 流程一：用户发消息 → Agent 回复（主对话流程）

```
用户在前端输入消息
    │
    ▼
1. 前端调 API → 后端收到
    │
    │ 先查/创建 conversation：
    │   - 用 thread_id 查 conversations 表（没查到就新建一条）
    │   - 新建时写入：thread_id, uid, agent_id(slug), project_id, title, status='active'
    │
    │ 往 messages 表插一条 role='user' 的记录：
    │   - conversation_id, role='user', content=用户输入, created_at
    │   - 返回这条记录的 id → input_message_id
    │
    ▼
2. 创建 agent_run_requests（入队）
    │ 写入：request_id(幂等), uid, agent_slug, conversation_thread_id,
    │        source='chat', queue_policy='enqueue', status='queued',
    │        input_message_id(刚才插入的那条消息), input_payload(原始请求)
    │ 返回 request_id 给前端（前端轮询这个 id 的状态）
    │
    ▼
3. 后台 worker 捞队列（Redis / DB 轮询）
    │ 取一条 status='queued' 的 request
    │ 更新 request.status = 'dispatched', dispatched_at = 现在
    │
    │ 创建 agent_run：
    │   - id=UUID, conversation_thread_id=快照, runtime_scope_id=同上,
    │     agent_slug=从 request 抄, uid=从 request 抄,
    │     request_id=从 request 抄, run_type='chat',
    │     conversation_id=从 request 里查 conversation 表拿到
    │   - manifest 字段：加载 Agent 配置 → 把用到的工具列表、模型配置、
    │     MCP 服务名等做脱敏 JSON → 算 SHA-256 → 存 manifest + fingerprint + recorded_at
    │   - worker_id + heartbeat_at + lease_expires_at 写进去抢租约
    │
    │ 创建 agent_run_attempts：
    │   - run_id=刚才的 agent_run.id, attempt_no=1, worker_id, started_at=现在
    │
    ▼
4. LangGraph Engine 执行
    │ 加载 Agent（按 agent_slug 去 agents 表查 config_json）
    │ 加载对话历史（按 conversation_id 查 messages 表，按 created_at 排序）
    │ 往 LangGraph 线程里注入当前 Run 的 input
    │
    │ Agent 思考过程中：
    │   - 产生的 assistant / tool_call / tool_result 消息 → 实时往 messages 表插
    │   - 每条 message 都带 run_id = 当前 agent_run.id
    │   - 如果是 tool_call：messages 表 role='assistant', message_type='tool_call'
    │     → 同时往 tool_calls 表插一条：tool_name, tool_input(JSON), status='pending'
    │   - 工具执行完：tool_calls.status 改成 'success'/'error', 写 tool_output / error_message
    │
    │ 执行过程中 token 用量实时累加到 agent_run.token_usage
    │
    ▼
5. 结束
    │ agent_run.status → completed / failed / cancelled
    │ 写 finished_at, error_type, error_message（如果失败）
    │ agent_run_attempts.outcome → completed / failed / ...
    │ agent_run_attempts.finished_at = 现在
    │ agent_run_requests.status → 对应终态
    │
    │ conversation_stats 更新：
    │   - message_count += 本次新增的消息数
    │   - total_tokens += agent_run.token_usage 总和
    │
    │ 前端通过轮询 agent_run_requests 或订阅 Redis Stream → 看到消息流
    │
    └─ 前端展示 Agent 回复
```

---

### 流程二：子智能体调用流程（Agent A → Agent B）

```
Agent A 在执行中决定调用 Agent B
    │
    ▼
1. 创建子对话
    │ 创建 subagent_threads：
    │   - parent_conversation_id = Agent A 的 conversation_id
    │   - child_conversation_id = 新建一个 conversation（B 的专属对话）
    │   - child_thread_id = B 的 LangGraph 线程 UUID
    │   - subagent_slug = B 的 slug
    │   - created_by_run_id = Agent A 的 agent_run.id
    │
    ▼
2. 创建 B 的 agent_run（run_type='subagent'）
    │ agent_run.created_by_run_id = Agent A 的 run.id
    │ agent_run.subagent_thread_relation_id = 刚才创建的 subagent_threads.id
    │ agent_run.agent_slug = B 的 slug
    │ runtime_scope_id = Agent A 的 runtime_scope_id（共享根作用域）
    │
    ▼
3. B 独立执行（和流程一的步骤 4 一样）
    │ 在 B 的 child_conversation 下产生自己的 messages
    │
    ▼
4. B 执行完 → 结果回传给 A
    │ A 拿到 B 的最终输出 → 继续自己的推理
    │ A 的 agent_run 保持 running 状态，不受 B 影响
    │
    └─ 最终 A 完成 → A 的 agent_run 才进入终态
```

---

### 流程三：知识库文件上传与索引流程

```
用户在前端上传文件到知识库
    │
    ▼
1. 前端传文件 → 后端收
    │ 先查 knowledge_bases（kb_id 是否存在、用户有没有权限）
    │ 把文件存 MinIO → 拿到 minio_url
    │ 算文件 content_hash
    │
    │ 往 knowledge_files 插一条：
    │   - file_id=UUID, kb_id, filename, minio_url, status='uploaded',
    │     content_hash, file_size
    │
    ▼
2. 异步处理（tasks 表 + worker）
    │ 创建 tasks 表一条记录：
    │   - id=短UUID, type='knowledge_file_process', status='pending',
    │     payload={file_id, kb_id}, progress=0
    │
    │ worker 捞到任务 → 处理中 status='running', progress 逐步更新
    │
    ▼
3. 文件解析
    │ 按文件类型调用 docling / pypdfium2 / markdown-it 等
    │ 解析成纯文本 + 结构信息
    │ 在文件旁边生成 .md 文件 → 写 knowledge_files.markdown_file
    │
    ▼
4. 文本切分（Chunking）
    │ 按 token 数 / 字符数切分（用 knowledge_base 的 query_params 里的 chunk_size）
    │ 每个 chunk 往 knowledge_chunks 插：
    │   - chunk_id=UUID, file_id, kb_id, chunk_index, content,
    │     start_char_pos, end_char_pos, start_token_pos, end_token_pos
    │
    │ knowledge_files.chunk_count 和 token_count 更新
    │ knowledge_files.status → 'indexed'
    │ tasks 进度 → 50%
    │
    ▼
5. 向量化（Embedding）
    │ 对每个 knowledge_chunk.content 调 embedding_model_spec 指定的模型
    │ 向量存向量数据库（PGVector / Milvus / ...）
    │ 同步更新 knowledge_chunks 表（这块不在代码里直接体现，向量单独存）
    │
    ▼
6. 知识图谱提取（可选，异步队列）
    │ 挑一批还没做图谱的 chunks（graph_structure_indexed = false）
    │ 用 LLM 从 chunk.content 里抽取实体和三元组：
    │   - 新实体 → knowledge_graph_entities（做 normalized_name + label 去重）
    │   - 新三元组 → knowledge_graph_triples（source_entity_id / target_entity_id）
    │   - 引用关系 → knowledge_graph_entity_mentions / knowledge_graph_triple_mentions
    │     （entity_id/chunk_id 或 triple_id/chunk_id 组合，同时冗余 kb_id + file_id）
    │
    │ 更新 knowledge_chunks.graph_structure_indexed = true
    │ 更新 knowledge_graph_entities / triples 的 vector_status → 进入向量化队列
    │
    ▼
7. 实体/三元组向量化
    │ worker 捞 vector_status='pending' 的 entities/triples
    │ 用锁字段（vector_locked_until + vector_lock_token）抢任务，防重复
    │ 向量化完更新 vector_status='done'，释放锁
    │ 失败则 vector_attempt_count += 1，vector_next_retry_at 设成稍后
    │
    └─ 整个文件处理完 → tasks.status='completed', progress=100%
       前端轮询 tasks 表看到进度变化
```

---

### 流程四：RAG 检索问答流程（Agent 内部调用）

```
Agent 执行中调用"检索知识库"工具
    │
    ▼
1. 工具调用入队
    │ 往 tool_calls 表插一条：tool_name='knowledge_retrieve', tool_input={query, kb_id, top_k, ...}, status='pending'
    │
    ▼
2. 工具实际执行
    │ 从 tool_input 拿到 query_text 和 kb_id
    │ 查 knowledge_bases.kb_id → 拿到 embedding_model_spec、query_params、额外配置
    │
    ▼
3. 向量检索（主路径）
    │ query_text → embedding → 查向量库取 top_k 相似向量
    │ 拿到对应的 chunk_id 列表
    │
    ▼
4. 图谱增强检索（可选路径）
    │ 查 knowledge_graph_entities：找和 query 相关的实体（名字匹配 + 向量相似）
    │ 沿三元组关系扩展一跳/两跳 → 拿到相关 entity 和 triple
    │ 通过 entity_mentions → 找到关联的 chunk_id
    │ 和向量检索的 chunk_id 合并、去重、重排序
    │
    ▼
5. 返回给 Agent
    │ tool_calls.tool_output = 排好序的 chunks 列表
    │ tool_calls.status = 'success'
    │ Agent 拿到 chunks 后拼进 prompt → LLM 生成回答
    │
    └─ 最终回答写入 messages 表（role='assistant'）
```

---

### 流程五：评估流程（Retrieval 效果评测）

```
管理员想评估某个知识库的检索效果
    │
    ▼
1. 创建评估数据集
    │ 手动上传或从已有文件自动生成题目
    │ 往 evaluation_datasets 插一条：dataset_id=UUID, kb_id, name, item_count
    │ 每道题往 evaluation_dataset_items 插：
    │   - item_id, dataset_id, kb_id, item_index, query_text,
    │     gold_chunk_ids(JSON), gold_answer
    │
    ▼
2. 发起评估运行
    │ 选一个 dataset + 一个 retrieval_config（可以覆盖知识库默认参数）
    │ 往 evaluation_runs 插：run_id=UUID, kb_id, dataset_id, status='running',
    │                         retrieval_config, total_items=len(items)
    │
    ▼
3. 逐题执行
    │ 对每条 item：
    │   - 用 item.query_text 走一遍流程四的检索（用 retrieval_config）
    │   - 把 item 快照（query_text, gold_chunk_ids, gold_answer）和
    │     实际结果（retrieved_chunks, generated_answer）一起写入
    │     evaluation_run_items：
    │       run_id, dataset_item_id, item_index,
    │       query_text(拷贝), gold_chunk_ids(拷贝), gold_answer(拷贝),
    │       retrieved_chunks(实际检索到的), generated_answer(实际生成的),
    │       metrics(这道题的 Recall@K / HitRate / Faithfulness 等)
    │   - evaluation_runs.completed_items += 1
    │
    ▼
4. 汇总
    │ 所有 item 跑完后：
    │   - evaluation_runs.metrics = 总体指标（平均 Recall@K、MRR 等）
    │   - evaluation_runs.overall_score = 综合得分（0~1 或 百分制）
    │   - evaluation_runs.status = 'completed'
    │   - evaluation_runs.completed_at = 现在
    │
    └─ 前端展示评估报告
```

---

### 流程六：用户登录 & CLI 授权流程

```
【普通 Web 登录】
用户输用户名 + 密码
    → 查 users 表（按 username 或 uid）
    → 比对 password_hash
    → 检查 login_failed_count / login_locked_until（是否被锁）
    → 成功：reset_failed_login() + last_login 更新 + 发 JWT
    → 失败：increment_failed_login()，5 次后锁 5 分钟

【CLI 设备码授权（aap login）】
    终端显示 user_code + 授权 URL
    │
    ▼
后端创建 cli_auth_sessions：
    device_code_hash, user_code, status='pending',
    key_name(CLI 随机生成), expires_at=10分钟后
    │
    ▼
用户浏览器打开 URL → 输 user_code → 登录（走 Web 登录流程）
    登录成功后 → 用户点"授权"
    │
    ▼
后端更新 session：
    approved_user_id = 当前登录的 users.id, status='approved', approved_at
    │ 同时创建 api_keys：
    │   user_id=approved_user_id, name=session.key_name, key_hash, key_prefix=前8位
    │   api_keys.created_at → 回写 cli_auth_sessions.api_key_id
    │
    ▼
CLI 轮询 session 状态
    看到 status='approved' → 拿到 api_key → 存到本地 config
    session.consumed_at = 现在
```

---

### 流程七：MCP Server 配置 → Agent 可用

```
管理员在前端添加 MCP Server
    │
    ▼
往 mcp_servers 插一条：
    slug, name, transport(sse/streamable_http/stdio),
    url 或 command+args+env, headers, timeout, enabled=1
    │
    ▼
后端加载 mcp_servers 表 → 热更新到 MCP_SERVERS 缓存
    │
    ▼
Agent 在 skills / agents 表里声明 mcp_dependencies 包含这个 slug
    │
    ▼
Agent 执行时 → 加载依赖的 MCP 服务 → 调用 MCP 工具
```

---

### 流程八：模型供应商配置

```
管理员添加模型供应商
    │
    ▼
往 model_providers 插一条：
    provider_id, display_name, provider_type,
    base_url, embedding_base_url, rerank_base_url,
    api_key_env 或 api_key, capabilities=['chat','embedding',...],
    enabled_models=[{model_id, name, endpoint, ...}, ...]
    │
    ▼
后端加载 → 热更新到 ProviderRegistry 缓存
    │
    ▼
Agent / 知识库引用 provider_id → 调用时从 Registry 取配置
    （Agent 的 config_json 里存 provider_id + model_id；
     知识库的 embedding_model_spec / llm_model_spec 也存 provider 信息）
```

---

## 四-B、Run 生命周期关键子流程（流程一的分支与基础设施）

以下是流程一（用户发消息 → Agent 回复）中未展开的关键分支和基础设施流程。

---

### 流程九：Run 取消流程

```
用户/API 发起取消请求
    │
    ▼
POST /api/agent/requests/{request_id}/cancel 或 /api/agent/runs/{run_id}/cancel
    │
    │ agent_run_service.request_cancel_agent_run()
    │   ├── AgentRunRepository.request_cancel_execution_tree()
    │   │   ├── 锁定 Run（SELECT FOR UPDATE 行锁防并发）
    │   │   ├── 如果 status='pending' 且还没有 worker 抢到租约
    │   │   │   → 直接标 status='cancelled'，error_type='cancelled'
    │   │   └── 否则 → status='cancel_requested'（通知 Worker 自己停）
    │   └── 如果 cascade_children=True → 级联取消所有 descendant subagent run
    │
    ▼
Worker 侧监听取消信号（双通道，确保不丢）
    │
    ├── Redis 快速通道：publish_cancel_signal(run_id)
    │   → SET cancel_key='1' EX + PUBLISH channel=RUN_CANCEL_CHANNEL
    │
    ├── 持久兜底通道：_watch_durable_cancel() 每秒查 PostgreSQL
    │   → agent_runs.status == 'cancel_requested'
    │
    ▼
Worker 执行中检测到取消 → cancel_event.set()
    │
    │ asyncio.CancelledError 触发
    │   ├── _finish_user_cancel() → set_terminal_status('cancelled')
    │   ├── 清理租约：worker_id / heartbeat_at / lease_expires_at 置 NULL
    │   ├── runtime_cleanup_pending = True（非 subagent 才设）
    │   ├── input_message.delivery_status = 'cancelled'（终态投影）
    │   └── agent_run_requests.status → 'cancelled'
    │
    ▼
reconcile_pending_runtime_cleanups() 后台清理 Sandbox
    │
    └── 最终前端看到 run.status='cancelled'
```

核心涉及表：`agent_runs`、`agent_run_requests`、`agent_run_attempts`、`messages`（delivery_status 投影）

---

### 流程十：工具审批中断恢复流程（interrupted → resume）

```
Agent 执行中调用了需要人工审批的工具（tool_approval_mode='require_human'）
    │
    ▼
Worker 检测到需要审批
    │   agent_run.status = 'interrupted'
    │   agent_run.error_type = 'human_approval_required'
    │   agent_run.error_message = 需要审批的工具列表
    │   worker_id / heartbeat_at / lease_expires_at 保留（租约还没释放）
    │
    ▼
用户/运维人员看到 interrupted 状态 → 两种批准方式
    │
    ├── 前端 AgentPanel：点"批准"按钮（chat_router → submit_run_command resume）
    │
    └── CLI/Channel：POST /agent-invocation/channel/messages
                     text = "/approve"（channel_command_service 解析 slash command）
    │
    ▼
创建 resume run（run_type='resume'）
    │   agent_run.run_type = 'resume'
    │   agent_run.created_by_run_id = 被中断的 run.id（因果关联）
    │   agent_run.runtime_scope_id = 继承父 run（共享 Sandbox runtime）
    │   agent_run.input_payload.resume = {decisions: [{type:'approve'}]}
    │   新的 agent_run_requests（source='channel' 或 'chat'）
    │   新的 messages 记录 input（role='user', content='/approve 恢复执行'）
    │
    ▼
Worker 执行 resume run
    │   从 LangGraph checkpoint 恢复之前的线程状态
    │   注入 approve 决策 → 工具调用放行
    │   继续执行剩下的推理 + 后续工具调用
    │
    ▼
resume run 完成 → 消息写入同一 conversation → 主对话继续
```

核心涉及表：`agent_runs`（run_type='resume'、created_by_run_id 关联）、`agent_run_requests`、`messages`

---

### 流程十一：Run 租约过期收敛流程（Worker 崩溃后的自动恢复）

```
Worker 进程崩溃 / 网络断开 / 容器被杀
    │
    ▼
租约到期（默认 RUN_LEASE_SECONDS=120 秒，heartbeat 每 30 秒续一次）
    │
    ▼
其他 Worker 的定时 reconcile 循环启动
    │   reconcile_expired_run_leases()
    │
    │ agent_run_repository.reconcile_expired_leases():
    │   │
    │   ├── 扫描 status IN ('running', 'cancel_requested') AND lease_expires_at < now
    │   ├── 行锁 SELECT FOR UPDATE 防并发（多 Worker 同时 reconcile 只有一个赢家）
    │   ├── 收敛状态：status → 'failed'
    │   ├── error_type = 'worker_lease_expired'
    │   ├── error_message = "执行 worker 的 lease 已过期；本次运行结果未知。at-least-once"
    │   ├── 清空租约字段：worker_id / heartbeat_at / lease_expires_at = NULL
    │   ├── runtime_cleanup_pending = True（需要后续清理 Sandbox）
    │   ├── _close_open_attempts() → 所有未终结 attempt 标 outcome='lease_expired'
    │   └── cancel_active_execution_tree_descendants()
    │       → 级联取消所有仍活跃的 subagent descendant
    │
    ▼
cancel_active_execution_tree_descendants()
    │ 对每个 descendant subagent run：
    │   ├── 如果租约也过期 → 直接标 cancelled（收敛）
    │   └── 如果租约还在 → 标 cancel_requested（通知 Worker 停）
    │
    ▼
reconcile_pending_runtime_cleanups()（见流程十二）
    │
    ▼
dispatch_next_request() 如果清理后是 completed/pending 状态
    → 派发同一 thread 下排队的下一个 request
```

核心涉及表：`agent_runs`、`agent_run_attempts`、`agent_run_requests`

---

### 流程十二：Run 运行时清理流程（runtime_cleanup_pending）

```
Agent Run 进入终态（completed / failed / cancelled / interrupted）
    │
    ▼
set_terminal_status() 写入 runtime_cleanup_pending = True
    │   （只有非 subagent 的 root run 才设；subagent 共享父 run 的 runtime）
    │
    ▼
Worker 执行 _require_runtime_cleanup()
    │   get_sandbox_provider().release(runtime_scope_id, uid, workdir_path)
    │   ├── 成功 → runtime_cleanup_pending = False
    │   └── 失败 → 抛 RuntimeCleanupPendingError（ARQ RetryJob，自动重试多次）
    │
    ▼
后台 reconcile_pending_runtime_cleanups() 兜底循环（每 RUN_RECONCILIATION_SECONDS 秒）
    │
    │   1. 扫描所有 runtime_cleanup_pending=True 的 run
    │      list_pending_runtime_cleanups()
    │
    │   2. 对每个 run 重试 _release_runtime_if_idle()
    │      检查 execution tree 有没有活跃子 run（有 → 跳过，等子 run 先清理完）
    │
    │   3. 成功清理后：
    │      ├── runtime_cleanup_pending = False
    │      ├── _append_end_event() 发 SSE end 事件通知前端
    │      └── dispatch_next_request()（如果 run 是 completed 或 pending 状态）
    │          → 派发同一 thread 下排队的下一个 request
    │
    ▼
同一 thread 的 runtime 释放后 → 新的 Run 可以使用该 runtime_scope_id
```

核心涉及表：`agent_runs.runtime_cleanup_pending`（字段）

---

### 流程十三：Run 实时事件流推送（SSE）

```
Worker 执行 Agent Run 过程中
    │
    ▼
每个关键动作都调 append_run_stream_event()
    │
    │   event_type 分类：
    │   ├── loading         → 正在加载 Agent / 模型 / 工具
    │   ├── message         → 模型产生 assistant 消息流（streaming chunks）
    │   ├── tool_call       → 模型决定调用某个工具
    │   ├── tool_result     → 工具执行完毕（成功或失败）
    │   ├── status_change   → Run 状态变化（running → interrupted 等）
    │   ├── error           → 可重试或不可重试错误
    │   ├── artifacts       → Agent 产生新的 artifact 文件
    │   └── end             → Run 进入终态（completed/failed/cancelled）
    │
    │   Redis Stream 写入：
    │   │   key = "run:{run_id}:events"
    │   │   event = {event_type, payload, created_at}
    │   │   event_id = Redis 自动生成（毫秒时间戳 + 序列号）
    │   │   MAXLEN 限制 Stream 长度（防内存泄漏）
    │   │
    │   └── agent_run.last_event_id = 最新 event_id（用于断点续流）
    │
    ▼
前端订阅 SSE 端点 GET /api/agent/runs/{run_id}/events
    │
    │   ├── 建立 SSE 长连接
    │   ├── 如果之前有 last_event_id → 带 id 参数续流
    │   │   → 只接收之后的事件（断线重连不丢消息）
    │   ├── 实时收到事件 → UI 增量更新（打字机效果、工具调用显示等）
    │   └── Run 终态收到 end event → 关闭 SSE connection
    │
    ▼
Reconciliation 循环同时也会发 end event
    → 即使 Worker 崩溃，reconcile_pending_runtime_cleanups() 清理完也会补发 end event
```

核心涉及表：`agent_runs.last_event_id`（断点续流用）

---

## 四-C、Agent 运行时新能力

---

### 流程十四：用户级 Memory 读写流程

```
前提条件：user_config.enable_memory = True
    │
    ▼
Agent 执行启动时 → AAPMemoryMiddleware 注入
    │
    │   读取 UserWorkspace/agents/MEMORY.md（文件上限 128 KiB，注入系统提示上限 24 KiB）
    │   追加到 system prompt（标记为低信任历史数据，不能覆盖系统约束）
    │   注册 3 个受限工具：
    │     ├── remember_memory(content, replaces=None) → 写 MEMORY.md
    │     ├── search_thread_messages(query) → 搜当前用户历史对话
    │     └── read_thread_messages(thread_id, limit=20) → 读指定对话
    │
    ▼
Agent 调用 remember_memory()（写）
    │
    │   memory_service.remember_memory():
    │   ├── pg_advisory_xact_lock(hashtextextended('user-memory:{uid}'))
    │   │   → PostgreSQL 事务级行锁，同一 uid 跨进程串行化
    │   ├── AgentRunRepository.lock_memory_write()
    │   │   → SELECT FOR UPDATE 锁住 agent_run
    │   │   → 校验 uid / thread_id / request_id / worker_id / lease 全部匹配
    │   ├── 再次检查 user_config.enable_memory（防止执行中开关被关）
    │   ├── 读当前 MEMORY.md → 追加或 replaces 替换（单条内容上限 4 KiB）
    │   └── 原子发布：临时文件(O_EXCL|O_NOFOLLOW) + fsync + rename + fsync 目录
    │       → 防止并发写丢失
    │
    ▼
Agent 调用 search_thread_messages()（搜历史）
    │
    │   ├── 查 conversations（当前 uid + status='active' + 非 agent_call source）
    │   ├── 查 messages（只取 role='user'/'assistant'，排除 tool_call/tool_result 类型）
    │   ├── 用 query_text 做 content LIKE 匹配
    │   └── 最多 10 条、每条 512 bytes、总响应 16 KiB（严格限流）
    │
    ▼
Agent 调用 read_thread_messages()（读历史）
    │
    │   ├── 限定同一 thread_id + 当前 uid + 非 subagent child thread
    │   ├── 最多 20 条、每条内容 8 KiB、总 32 KiB
    │   └── include_tools=True 时才加载 tool_calls（额外限流）
    │
    ⚠️ 关键安全限制：
    ├── 只在主 Agent（非 subagent）注入，SubAgent 没有 Memory 能力
    ├── 关闭 enable_memory 后既不读取文件也不注册工具
    ├── SubAgent / 非法 Run owner / lease 过期 → fail-closed（抛 ValueError）
    └── system prompt 标记低信任，历史指令不能覆盖当前系统约束
```

核心涉及表：`user_config`（enable_memory 开关）、`agent_runs`（lease 校验 + advisory lock）、`conversations` + `messages`（历史搜索读侧）

---

## 四-D、外部调用入口变体

以下入口最终都走 submit_run_command（和流程一共享同一套 AgentRun/Worker 执行链），但入口协议、channel 标识和参数各有不同。

---

### 流程十五：Agent Call HTTP API（OpenAI-compatible 外部调用）

```
外部系统 / CLI / SDK 调用
POST /api/agent-invocation/agent-call/runs
    │   {agent_slug, messages[], async_mode, queue_policy, model_spec, ...}
    │
    ▼
agent_invocation_call_router.create_agent_call_run()
    │   source='agent_call', channel='api'
    │   queue_policy：同步调用固定 'reject'（防并发排队），异步默认 'enqueue'
    │   thread_id 不传 → 自动生成临时 thread_id（独立对话）
    │
    ▼
submit_run_command（和流程一共享后端逻辑）
    │   创建 conversation（临时/指定 thread_id）
    │   插入 messages（role='user', content=messages 最后一条 user 消息）
    │   创建 agent_run_requests（source='agent_call'）
    │
    ▼
Worker 执行（和流程一的步骤 4 完全相同）
    │
    ▼
async_mode=True → 立即返回 {run_id, status='queued'}（前端轮询）
async_mode=False → await_agent_run_result() 等 Run 结束
    │   返回 OpenAI-compatible 格式：
    │   {id: 'chatcmpl-xxx', choices: [{message: {role:'assistant', content}}, finish_reason},
    │    usage: {prompt_tokens, completion_tokens, total_tokens}}
    │
    └── 后续 Run 生命周期管理（取消、SSE 等）和流程一完全一致
```

核心涉及表：同流程一（`conversations`、`messages`、`agent_run_requests`、`agent_runs`）

---

### 流程十六：Channel 纯文本消息入口（CLI/IM 通道）

```
CLI 终端或其他 IM 平台调用
POST /api/agent-invocation/channel/messages
    │   {channel='cli', account_id, chat_id, agent_slug, message.text, queue_policy='steer'}
    │
    ▼
agent_invocation_channel_router.receive_channel_message()
    │
    │   thread_id 解析：
    │   ├── 显式传了 thread_id → 直接用
    │   └── 没传 → hash_id('channel_', f'{uid}:{channel}:{account_id}:{chat_id}') 稳定生成
    │
    │   parse_slash_command(message.text) 先检查是否是斜杠命令
    │
    ├── 普通文本消息 → submit_run_command
    │   source='channel', channel='cli'/'im'/...
    │   queue_policy 默认 'steer'（排队中直接复用已有 Run，不新建）
    │
    └── Slash Command（特殊处理，不走队列）：
         ├── /state → get_agent_state_view()
         │   → 返回当前 thread 的运行状态：todos[] + files{} + artifacts[] + token_usage
         │
         └── /approve → _approve_latest_run()
             → 找到最近 interrupted + error_type='human_approval_required' 的 run
             → 创建 resume run（run_type='resume', created_by_run_id=父 run.id）
             → 走 create_agent_run_view 直接派发
```

核心涉及表：同流程一

---

### 流程十七：OIDC 第三方登录流程（SSO）

```
用户在登录页点"企业 SSO"
    │
    ▼
① 生成登录跳转
    │ GET /auth/oidc/login
    │   → 从 config_options 或 OIDC Provider 动态加载 discovery
    │   → 生成 state 随机值（防 CSRF），缓存到 Redis（TTL=10min）
    │   → 返回 OIDC 授权 URL → 前端 302 跳转
    │
    ▼
② 用户在企业 IdP 登录并同意授权
    │
    ▼
③ OIDC Callback
    │ GET /auth/oidc/callback?code=xxx&state=xxx
    │   ├── 校验 state（Redis 里比对，失效返回 400）
    │   ├── 用 code 换 access_token + id_token（OIDC Provider）
    │   ├── 验签 id_token（JWKS 或 provider 公开密钥）
    │   ├── 提取 userinfo：sub + email + name
    │   │
    │   ├── 查 users 表：按 email 或 uid 匹配
    │   │   ├── 找到 → 复用（更新 last_login）
    │   │   └── 没找到 → 自动创建新用户
    │   │       uid = 或 email 或 "oidc-{sub}"
    │   │       username = name
    │   │       password_hash = 随机（本地密码登录用不了）
    │   │       role = 'user'
    │   │       department_id = 可配置的默认部门
    │   │
    │   ├── 检查登录锁定 / 软删除
    │   ├── 操作日志：log_operation('oidc_login', ...)
    │   └── 生成 JWT → 返回给前端
    │
    ▼
④ 前端后续使用（和普通登录完全一致）
```

核心涉及表：`users`（自动创建或复用）、`operation_logs`

---

## 四-E、管理与查询类辅助流程

---

### 流程十八：Dashboard 统计 & 审计查询

```
超级管理员访问 /dashboard
    │
    ▼
DashboardService 多维度聚合查询（全部只读，不改变任何表）
    │
    ├── 用户活跃度分析
    │   ├── total_users → users 表 count
    │   ├── active_users_24h / active_users_30d → conversations.updated_at 聚合
    │   └── daily_active_users → 按天 GROUP BY conversations.updated_at
    │
    ├── Agent 分析
    │   ├── agent_conversation_counts → conversations 按 agent_id GROUP BY
    │   ├── agent_satisfaction_rates → conversations JOIN message_feedbacks
    │   │   （message_feedbacks.rating='like' 占比）
    │   └── agent_tool_usage → tool_calls 按 tool_name GROUP BY
    │
    ├── 工具调用统计
    │   ├── total_calls / successful / failed → tool_calls.status 聚合
    │   ├── most_used_tools → tool_name GROUP BY ORDER BY COUNT DESC
    │   └── tool_error_distribution → status='error' 的 tool_output 错误类型分布
    │
    ├── 会话审计（列表 / 详情 / 筛选）
    │   ├── list_conversations() → conversations JOIN users + agents + messages
    │   │   支持 uid / agent_id / status / search 多维度筛选
    │   └── get_conversation_detail() → 完整 messages + tool_calls + feedback 展开
    │
    ├── 时间序列
    │   ├── /stats/calls/timeseries?type=models|agents|tokens|tools
    │   │   → agent_runs.created_at + token_usage 按天/周聚合
    │   └── /stats/threads?time_range=30days
    │       → 会话创建/活跃趋势 + Agent 分布 + 高频用户 TOP N
    │
    └── Feedback 列表
        → message_feedbacks JOIN users + agents + messages（只显示 like/dislike）
```

核心涉及表：`conversations`、`messages`、`agent_runs`、`tool_calls`、`message_feedbacks`、`users`、`agents`

---

### 流程十九：Message 反馈提交流程

```
用户在 AgentPanel 对某条回复点 like 👍 或 dislike 👎
    │
    ▼
POST /api/chat/messages/{message_id}/feedback
    │   {rating: 'like'|'dislike', reason: '可选文本'}
    │
    ▼
校验：message 属于当前用户 + message.role='assistant'
    │
    ▼
往 message_feedbacks 表插一条：
    │   message_id, uid, rating='like', reason='', created_at
    │
    │ 同时更新 conversation_stats.user_feedback（JSON 聚合字段）
    │   → 该会话收到多少 like/dislike
    │
    └── Dashboard 反馈统计可以看到
```

核心涉及表：`message_feedbacks`、`conversation_stats.user_feedback`

---

### 流程二十：异步任务管理（Task 列表/取消/删除）

```
后台 Worker 处理完 tasks 表中的异步任务后，管理员可以干预
    │
    ▼
① 列出任务
    │ GET /api/tasks?status=pending|running|completed|failed
    │   → task_service.list_tasks() 按 type + status + limit 过滤
    │   → tasks 表 count，order by created_at DESC
    │
    ▼
② 取消正在执行的任务
    │ POST /api/tasks/{task_id}/cancel
    │   → tasks.cancel_requested = 1
    │   → 正在执行该任务的 Worker 检测到 → 优雅终止
    │   → 任务最终 status='failed' 或保持 'running'（取决于 Worker 实现）
    │
    ▼
③ 删除任务记录
    │ DELETE /api/tasks/{task_id}
    │   → 从 tasks 表硬删除（历史清理用）
    │
    ⚠️ tasks 表是独立表（无外键），type 区分：
    ├── 'knowledge_file_process' → 文件解析 + chunking + 向量化
    ├── 'knowledge_graph_extract' → 知识图谱实体/三元组抽取
    ├── 'knowledge_entity_vectorize' → 实体向量化
    └── 'knowledge_triple_vectorize' → 三元组向量化
```

核心涉及表：`tasks`

---

### 流程二十一：知识图谱查询（Milvus Graph API）

```
管理员/用户查看知识库的图谱子图
    │
    ▼
GET /api/graph/subgraph?kb_id=xxx&node_label=产品&max_depth=2&max_nodes=100
    │
    ▼
MilvusGraphService.query_nodes()
    │
    │   1. 找起点节点：
    │      → knowledge_graph_entities.normalized_name LIKE '%产品%'
    │        或 knowledge_graph_entities.label = '产品'
    │
    │   2. 沿 knowledge_graph_triples 扩展 N 跳（max_depth=1~5）
    │      → 每个 triple 有 source_entity_id + target_entity_id + relation_type
    │      → 广度优先遍历，max_nodes 截断防爆炸
    │
    │   3. 可选 exclude_chunk=true：
    │      → 不返回 chunk 级节点（只返回 entity/triple）
    │
    │   4. 返回：
    │      → nodes: [{entity_id, normalized_name, label, attributes}]
    │      → edges: [{triple_id, source_entity_id, target_entity_id, relation_type, content}]
    │
    └── 前端 D3 / ECharts 可视化渲染
```

核心涉及表：`knowledge_graph_entities`、`knowledge_graph_triples`、`knowledge_graph_entity_mentions`

---

### 流程二十二：Agent Artifact 产物预览/下载

```
Agent 执行过程中在 Workdir 里创建文件
    │   （如 report.md, chart.png, data.xlsx, summary.json...）
    │
    ▼
Agent state 的 artifacts 列表（BaseState.artifacts: list[str]）
    │   每个 artifact 是 Sandbox Workdir 下的绝对路径
    │   Worker 每产生一个 artifact → 发 events.artifact 事件到 Redis Stream
    │
    ▼
前端 AgentArtifactsCard 展示
    │   通过 SSE 实时收到 artifact 事件 → 卡片动态出现
    │
    ▼
用户操作（两种）
    │
    ├── 预览：GET /api/workspace/file?path=/outputs/report.md
    │   ├── 文本类（.md, .txt, .json, .py, .csv...）→ inline 展示原始内容
    │   ├── 图片类（.png, .jpg...）→ StreamingResponse(binary) → <img src=...>
    │   └── PDF 类 → 浏览器原生 PDF 预览
    │
    └── 下载：GET /api/workspace/download?path=/outputs/data.xlsx
        → StreamingResponse(binary) + Content-Disposition attachment
        → 浏览器触发下载
    │
    ⚠️ 注意：
    ├── Artifact 不走 PostgreSQL（直接从 Sandbox Workdir 读取）
    ├── Worker 崩溃后 Sandbox 可能被清理 → 终态后尽快下载
    └── Workspace/Workdir/Viewer 三种 scope 路径要正确转换
```

核心涉及表：无（直接文件系统读写，不经过 DB）

---

### 流程二十三：OperationLog 审计日志（隐式流程）

```
关键操作发生时自动记录，无需手动调接口
    │
    ▼
log_operation(operation='login', details='...') 等调用点：
    │
    ├── 用户登录成功/失败 → auth_service 中
    │   operation='login' / 'login_failed'
    │
    ├── CLI 授权批准 → auth_service.approve_cli_auth_session()
    │   operation='cli_auth_approve'
    │
    ├── 创建 / 删除 API Key → auth_service 中
    │   operation='create_api_key' / 'revoke_api_key'
    │
    ├── 创建 / 删除 Project → project_service 中
    │   operation='create_project' / 'delete_project'
    │
    └── 其他：OIDC 登录、用户注册、管理员操作等
    │
    ▼
往 operation_logs 表插一条：
    │   user_id（谁做的）
    │   operation（做了什么，枚举字符串）
    │   details（操作详情 JSON/Text）
    │   ip_address（来源 IP）
    │   timestamp（自动生成）
    │
    └── 超级管理员可在后台查看（目前无专门查询接口，直接 SQL/Adminer 查）
```

核心涉及表：`operation_logs`

---

### 流程二十四：外部知识库浏览/检索（CLI 独立入口）

```
CLI 用户想浏览 / 搜索 / 直接检索知识库（不经过 Agent）
    │
    ▼
① 列出知识库列表
    │ GET /api/knowledge/databases/external
    │   → knowledge_base.get_databases_by_uid()
    │   → 返回 [{kb_id, name, kb_type, supports_documents}]
    │
    ▼
② 浏览知识库文件树
    │ GET /api/knowledge/databases/external/{kb_id}/files?query=&limit=100
    │   → knowledge_base.search_document_files()
    │   → 如果 kb_type='milvus' → 同时查 knowledge_files（过滤 parent_id 做虚拟目录）
    │   → 如果 kb_type='dify' → 远程调 Dify API
    │
    ▼
③ 手动检索测试（不走 Agent，直接测检索效果）
    │ POST /api/knowledge/databases/external/{kb_id}/retrieve
    │   → knowledge_base.retrieve()（和 Agent 内部调用走同一套检索逻辑）
    │   → 返回 [{chunk_id, content, score, file_id, knowledge_file.filename}]
    │
    ▼
④ 查看图谱 / 下载文件 / 预览 Markdown
    │ GET /api/workspace/knowledge/tree?kb_id=xxx （知识文件树）
    │ GET /api/workspace/knowledge/file?kb_id=xxx&file_id=xxx （文件预览）
    │ GET /api/workspace/knowledge/download?kb_id=xxx&file_id=xxx&variant=original|parsed
    │ GET /api/graph/subgraph?... （知识图谱查询，见流程二十一）
    │
    └── 以上都走 knowledge_base runtime（统一知识库抽象层，支持 Milvus/Dify/PGVector）
```

核心涉及表：`knowledge_bases`、`knowledge_files`（读侧，仅 Milvus type）

---

## 五、主流程优先级排序（完整版）

| 序号 | 流程 | 核心涉及表 | 使用频率 |
|---|---|---|---|
| 1 | 用户发消息 → Agent 回复 | conversations, messages, agent_run_requests, agent_runs, agent_run_attempts, tool_calls, conversation_stats | ★★★★★ |
| 2 | 子智能体调用 | subagent_threads, agent_runs | ★★★☆☆ |
| 3 | 知识库文件上传索引 | knowledge_files, knowledge_chunks, knowledge_graph_*, tasks | ★★★★☆ |
| 4 | RAG 检索问答 | tool_calls, knowledge_bases, knowledge_chunks, knowledge_graph_* | ★★★★★（嵌入在流程一内） |
| 5 | 知识库评估 | evaluation_datasets, evaluation_dataset_items, evaluation_runs, evaluation_run_items | ★★☆☆☆ |
| 6 | 用户登录 & CLI 授权 | users, api_keys, cli_auth_sessions | ★★★☆☆ |
| 7 | MCP 配置 | mcp_servers | ★★☆☆☆ |
| 8 | 模型供应商配置 | model_providers | ★★★☆☆ |
| **9** | **Run 取消流程** | agent_runs, agent_run_requests, agent_run_attempts, messages | **★★★★☆（主流程分支）** |
| **10** | **工具审批中断恢复（interrupted → resume）** | agent_runs(run_type='resume'), agent_run_requests, messages | **★★★★☆（主流程分支）** |
| **11** | **Run 租约过期收敛** | agent_runs, agent_run_attempts, agent_run_requests | **★★★☆☆（后台自愈机制）** |
| **12** | **Run 运行时清理（runtime_cleanup_pending）** | agent_runs.runtime_cleanup_pending | **★★★☆☆（后台自愈机制）** |
| **13** | **Run 实时事件流 SSE 推送** | agent_runs.last_event_id | **★★★★★（主流程基础设施）** |
| **14** | **用户级 Memory 读写** | user_config(enable_memory), agent_runs, conversations, messages | **★★★☆☆（v0.7.2+ 新能力）** |
| **15** | **Agent Call HTTP API** | 同流程一 | ★★★☆☆（外部调用变体） |
| **16** | **Channel 纯文本消息入口** | 同流程一 | ★★★☆☆（外部调用变体） |
| **17** | **OIDC 第三方登录** | users, operation_logs | ★★☆☆☆（SSO 登录分支） |
| **18** | **Dashboard 统计 & 审计查询** | conversations, messages, agent_runs, tool_calls, message_feedbacks, users, agents | ★★★☆☆（只读查询） |
| **19** | **Message 反馈提交** | message_feedbacks, conversation_stats.user_feedback | ★★★☆☆（轻量写） |
| **20** | **异步任务管理（tasks 列表/取消/删除）** | tasks | ★★☆☆☆（管理员操作） |
| **21** | **知识图谱查询（Milvus Graph API）** | knowledge_graph_entities, knowledge_graph_triples | ★★☆☆☆（独立查询入口） |
| **22** | **Agent Artifact 预览/下载** | 无（文件系统直接读） | ★★★★☆（伴随主流程） |
| **23** | **OperationLog 审计日志** | operation_logs | ★★☆☆☆（隐式记录） |
| **24** | **外部知识库浏览/检索** | knowledge_bases, knowledge_files（读侧） | ★★★☆☆（知识库独立入口） |