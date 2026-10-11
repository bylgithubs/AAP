# 前端创建 KB → 上传文件 → 后端处理 → 用户查询

## 全局角色分工（先记住这个图）

```
┌──────────┐     HTTP/JSON      ┌──────────────────────────────────────────┐
│  前端    │ ────────────────→ │  knowledge_router.py   （FastAPI 路由层）│
│  React   │                    │   权限校验 + 参数接收 + 任务调度         │
└──────────┘                    └──────────────┬───────────────────────────┘
                                               │ 调用
                                      ┌────────▼────────┐
                                      │  Manager        │  （knowledge/manager.py）
                                      │  中枢大脑        │   Redis 缓存 + 权限校验 + 统一入口
                                      └────────┬────────┘
                                               │ Factory 分发
                                      ┌────────▼────────┐
                                      │  MilvusKB      │  （knowledge/implementations/milvus.py）
                                      │  executor 执行器 │   状态机 + 四步流水线
                                      └────────┬────────┘
                                               │
                    ┌──────────────────────────┼──────────────────────────┐
                    │                          │                          │
             ┌──────▼──────┐           ┌──────▼──────┐           ┌──────▼──────┐
             │ PostgreSQL   │           │   MinIO      │           │   Milvus    │
             │ 权威事实源    │           │ 大文件仓库    │           │ 向量索引     │
             └──────────────┘           └──────────────┘           └─────────────┘
```

---

## 第一步：前端创建知识库

### 原理直白版

用户点"新建知识库"，填名字、描述、选 embedding 模型。后端做五件事：

1. **校验**：名字不能重，embedding 模型必须真的是 embedding 模型
2. **生成 ID**：随机 `kb_` + 10 位字母数字，重复就重抽
3. **写 PG**：一条 `INSERT INTO knowledge_bases`——这是整个 KB 的"出生证明"
4. **建工作目录**：`work_dir/kb_xxx/`
5. **不建 Milvus Collection**！留到第一个文件索引时才懒加载

**为什么不立即建 Milvus Collection？** 因为用户可能建了 KB 但从不上传文件。空 Collection 浪费资源。而且 embedding 模型可能换，换了必须 drop 重建——懒加载让这件事自然发生。

### 源码对照

**路由层入口** — `knowledge_router.py:249-293`

```python
@knowledge.post("/databases")
async def create_database(
    database_name: str = Body(...),           # 前端传的知识库名
    description: str = Body(...),              # 描述
    embedding_model_spec: str | None = Body(None),  # embedding 模型标识，如 "bge-large-zh"
    kb_type: str = Body("milvus"),             # 类型，默认 milvus
    additional_params: dict | None = Body(None),      # 其他参数
    share_config: dict | None = Body(None),          # 权限配置
    current_user: User = Depends(get_admin_user),     # 当前用户（必须管理员）
):
    database_info = await knowledge_base.create_database(   # ★ 调 Manager
        database_name, description,
        kb_type=kb_type,
        embedding_model_spec=embedding_model_spec,
        share_config=share_config,
        created_by=current_user.uid,
        created_by_department_id=current_user.department_id,
        **(additional_params or {}),
    )
    await agent_manager.reload_all()   # 因为 Agent 工具列表里会引用 KB，新 KB 要刷新
    return serialize_knowledge_base(database_info)  # 序列化返回给前端
```

**Manager 核心逻辑** — `manager.py:475-568`

```python
async def create_database(self, database_name, description, kb_type="milvus",
                          embedding_model_spec=None, share_config=None, ...) -> KnowledgeBaseDetail:

    # ① 校验类型合法
    if not KnowledgeBaseFactory.is_type_supported(kb_type):   # 查工厂注册表
        raise ValueError(f"Unsupported type: {kb_type}")

    # ② 名字不能重复（PG 全表扫）
    if await self.database_name_exists(database_name):         # PG SELECT COUNT(*) FROM knowledge_bases WHERE name=?
        raise KBNameConflictError("知识库名称已存在")

    # ③ 规范化权限配置（必须 version=2）
    share_config = self._normalize_share_config(share_config, ...)

    # ④ 拿 executor 实例（Factory 按 kb_type 创建）
    kb_instance = self._get_or_create_kb_instance(kb_type)     # → MilvusKB 实例

    # ⑤ Milvus 必须要 embedding 模型（只读连接器不需要）
    if kb_instance.requires_embedding_model:
        info = model_cache.get_model_info(embedding_model_spec)  # 校验模型真的是 embedding 类型
        # info = ModelInfo{dimension=1024, model_id="bge-large-zh", model_type="embedding"}

    # ⑥ 生成随机 kb_id，循环直到不冲突
    while True:
        kb_id = "kb_" + "".join(secrets.choice(alphabet) for _ in range(10))
        if await kb_repo.get_by_kb_id(kb_id) is None:          # PG SELECT WHERE kb_id=?
            break

    # ⑦ ★ 先写 PG（权威事实！）
    await kb_repo.create({                                      # PG INSERT INTO knowledge_bases
        "kb_id": kb_id,
        "name": database_name,
        "kb_type": kb_type,
        "embedding_model_spec": embedding_model_spec,
        "query_params": query_params,                          # executor 给的默认查询参数
        "additional_params": {**additional_params, "stats": {...}},   # 含空统计
        "share_config": share_config,
        "created_by": created_by,
    })

    # ⑧ 建工作目录
    os.makedirs(os.path.join(kb_instance.work_dir, kb_id), exist_ok=True)

    # ⑨ 返回完整 KB 详情（PG 回读）
    return await self.get_database_info(kb_id)
```

**关键设计点**：Milvus Collection 不存在！只有 PG knowledge_bases 表里多了一行。

---

## 第二步：前端上传文件（add_documents 路由）

### 原理直白版

用户拖 PDF 进来。这条路由同时串联**上传 → 解析 → 可选自动入库**三个阶段，但被包在一个**后台 Tasker 任务**里跑。路由返回任务 ID，前端轮询进度。

三个阶段之间用 **PostgreSQL 状态机** 衔接：
```
uploaded  →  parsing  →  parsed  →  indexing  →  indexed
              ↑ error_parsing    ↑ error_indexing
```

每个阶段开始前，都会先用 `UPDATE ... WHERE status = 预期状态 AND status IN (允许集合)` **原子抢锁**——只有成功改成"处理中"的进程能继续，保证并发安全。

### 源码对照

**路由入口** — `knowledge_router.py:750-913`

```python
@knowledge.post("/databases/{kb_id}/documents")
async def add_documents(
    kb_id: str,
    items: list[str] = Body(...),         # 前端传的文件路径 / 对象 ID 列表（通常已经先 PUT 到 MinIO）
    params: dict = Body(...),             # {auto_index: true/false, chunk_preset_id: ...}
    current_user: User = Depends(require_knowledge_base_manage),  # 必须有 manage 权限
):
    auto_index = params.get("auto_index", False)   # 是否上传完立即入库？

    async def run_ingest(context: TaskContext):     # ★ 这是 Tasker 后台任务体
        # ======== 第一阶段：添加文件记录 ========
        for idx, item in enumerate(items):
            file_meta = await knowledge_base.add_file_record(   # Manager → executor.add_file_record
                kb_id, item, params=..., operator_id=...
            )   # → 返回 file_meta = {file_id, path, status: "uploaded", ...}

        # ======== 第二阶段：解析 ========
        for idx, record in enumerate(added_files):
            file_meta = await knowledge_base.parse_file(        # Manager → executor.parse_file
                kb_id, record["file_id"], operator_id=...
            )   # 成功 → status: "parsed"
                # 失败 → status: "error_parsing"

        # ======== 第三阶段：自动入库（可选）=======
        if auto_index:
            for idx, record in enumerate(parsed_files):
                await knowledge_base.index_file(                # Manager → MilvusKB.index_file
                    kb_id, record["file_id"], params=...
                )   # 成功 → status: "indexed"
                    # 失败 → status: "error_indexing"

    task = await tasker.enqueue(              # 丢后台，立即返回 task_id
        name=f"知识库文档处理 ({database.name})",
        task_type="knowledge_ingest",
        payload={...}
    )
    return {"task_id": task.id}               # 前端轮询这个 task 的进度
```

---

## 第三步：上传阶段 `add_file_record`

### 原理直白版

纯档案登记。干了四件小事：
1. 从 `item`（MinIO 路径或文件 URL）生成 **file_id**（uuid4）、**hash**（sha256）、**size**、**MinIO 存储路径**
2. 状态设为 `uploaded`
3. 一条 `INSERT INTO knowledge_files`
4. 刷新 KB 统计（文件数 +1）

这个方法**完全不碰解析、不碰 Milvus、不碰 embedding**。上传只是"登记入册"。

### 源码对照

**Manager 转发** — `manager.py:583-600`

```python
async def add_file_record(self, kb_id, item, params=None, operator_id=None):
    config = await self.get_kb_config(kb_id)   # 从 Redis 缓存 / PG 回源拿 KB 配置
    executor = self._get_or_create_kb_instance(config.kb_type)  # 拿 MilvusKB 实例
    # ★ 包在 _run_with_stats_refresh 里——操作成功或失败都刷统计
    return await self._run_with_stats_refresh(
        kb_id,
        executor.add_file_record(
            kb_id, item, params=params, operator_id=operator_id,
            additional_params=config.additional_params
        )
    )
```

**基类实现（所有 executor 共用）** — `base.py:223-282`

```python
async def add_file_record(self, kb_id, item, params=None, operator_id=None, *, additional_params):

    # ① 生成元数据：file_id (uuid4)、hash、size、MinIO 路径
    metadata = await prepare_item_metadata(item, content_type, kb_id, params=params)
    # metadata = {file_id: "abc-1234-def", path: "minio://raw/kb_xxx/original.pdf", hash: "sha256:xxx", size: 1024000, ...}

    # ② 初始状态
    metadata["status"] = FileStatus.UPLOADED    # "uploaded"
    metadata["created_by"] = operator_id

    # ③ ★ 写 PostgreSQL 文件档案
    await self._persist_file_meta(file_id, metadata)
    # → PG INSERT INTO knowledge_files (file_id, kb_id, filename, path, hash, size, status, processing_params, created_by)
    #   ON CONFLICT (file_id) DO UPDATE ...   （upsert，重复传同一文件会更新）

    return metadata   # 返回完整文件元数据
```

**只读连接器分支**（`read_only_connectors.py`）：
```python
async def add_file_record(...):
    raise ValueError("只读知识库不支持本地文档上传")   # Dify/Notion 这里直接抛错
```

---

## 第四步：解析阶段 `parse_file`

### 原理直白版

从 `uploaded` → `parsed`。核心是**抢锁**和**OCR**。

抢锁逻辑：`UPDATE knowledge_files SET status='parsing' WHERE status IN ('uploaded', 'error_parsing', 'failed')`。只有更新了至少一行才算抢到——并发请求时，没抢到的直接报错返回。

抢到锁之后：
1. 从 MinIO 下载原件
2. 按文件类型分发 OCR 策略（PDF → MinerU，Word → python-docx，图片 → PaddleOCR）
3. 生成 Markdown 文本
4. Markdown 存 MinIO（`parsed` bucket）
5. PG 更新：status → `parsed`，写入 `markdown_file` 路径
6. 任何异常 → status → `error_parsing`

### 源码对照

**基类实现** — `base.py:284-399`

```python
async def parse_file(self, kb_id, file_id, operator_id=None, *, additional_params):
    file_repo = KnowledgeFileRepository()

    # ① ★ 抢锁（原子条件更新！）
    allowed_statuses = {FileStatus.UPLOADED, FileStatus.ERROR_PARSING, "failed"}
    claimed_record = await file_repo.update_fields_if_status(
        kb_id=kb_id, file_id=file_id,
        allowed_statuses=allowed_statuses,
        data={"status": FileStatus.PARSING, "error_message": None},
    )
    # 底层 SQL: UPDATE knowledge_files SET status='parsing', error_message=NULL
    #           WHERE kb_id=? AND file_id=? AND status IN ('uploaded','error_parsing','failed')
    #           RETURNING *
    # → 成功返回 ORM 对象；更新 0 行返回 None
    if claimed_record is None:
        raise ValueError(f"Cannot parse — current status is not in {allowed_statuses}")

    file_meta = self._file_record_to_meta(claimed_record)
    file_path = file_meta["path"]   # MinIO 原件路径

    try:
        # ② OCR / 文档解析（核心耗时操作）
        markdown_content = await parse_document(source=file_path, params=params)
        # → 返回 Markdown 纯文本 str（可能几千字）
        #   内部：PDF 用 MinerU，DOCX 用 python-docx，图片用 PaddleOCR，Markdown 直接返回

        # ③ Markdown 存 MinIO
        markdown_file_path = await self._save_markdown_to_minio(kb_id, file_id, markdown_content)
        # → MinIO PUT bucket="parsed", key="kb_xxx/abc123.md"
        #   返回 "minio://parsed/kb_xxx/abc123.md"

        # ④ ★ PG 写回状态 parsed
        await file_repo.update_fields(file_id=file_id, kb_id=kb_id, data={
            "status": FileStatus.PARSED,          # "parsed"
            "markdown_file": markdown_file_path,   # 新 Markdown 的 MinIO 路径
            "error_message": None,
        })

        return file_meta   # status 已变成 "parsed"

    except (Exception, asyncio.CancelledError) as e:
        # ⑤ 失败回写 error_parsing
        # 被取消时先 uncancel 恢复协程 → 保证状态回写完成
        if isinstance(e, asyncio.CancelledError):
            asyncio.current_task().uncancel()

        await file_repo.update_fields(file_id=file_id, kb_id=kb_id, data={
            "status": FileStatus.ERROR_PARSING,    # "error_parsing"
            "error_message": str(e),
        })
        raise
```

**抢锁的并发安全原理**：PostgreSQL 的 `UPDATE ... WHERE ...` 是原子的。两个进程同时尝试抢，只会有一个更新成功（影响 1 行），另一个更新 0 行（`RETURNING *` 返回空），自然就"让"出去了。

---

## 第五步：索引阶段 `index_file`（Milvus 核心）

### 原理直白版

从 `parsed` → `indexed`。这是整个链路最复杂的一步——**embedding 编码 + PG + Milvus 双写**。

完整 8 步流水线：

```
① 懒加载 Milvus Collection（首次才创建 Schema + 建索引）
② 抢锁（parsed / error_indexing / indexed → indexing）
③ 从 MinIO 读 Markdown
④ RAGFlow 风格分块器 → 切成几十个 chunks
⑤ 删旧 chunks（PG DELETE + Milvus DELETE）← 支持重新索引
⑥ embedding 批量编码 + 双写（PG knowledge_chunks + Milvus）← return_exceptions 并行
⑦ PG 文件记录写回 status=indexed + chunk_count + token_count
⑧ 任何失败 → error_indexing
```

**双写是关键设计**：PG 和 Milvus 同时写，`asyncio.gather(..., return_exceptions=True)` 让两边都跑完。如果 Milvus 写失败但 PG 写成功，立刻两边都回滚，保证"要么两边都有，要么两边都没有"。

### 源码对照

**Manager 转发** — `manager.py:619-637`

```python
async def index_file(self, kb_id, file_id, operator_id=None, params=None):
    config = await self.get_kb_config(kb_id)
    executor = self._get_or_create_kb_instance(config.kb_type)
    return await self._run_with_stats_refresh(
        kb_id,
        executor.index_file(
            kb_id, file_id, operator_id=operator_id, params=params,
            embedding_model_spec=config.embedding_model_spec,    # ★ 把 embedding 模型传进去
            additional_params=config.additional_params
        )
    )
```

**MilvusKB.index_file** — `milvus.py:714-800`（摘要，只保留关键段）

```python
async def index_file(self, kb_id, file_id, operator_id=None, params=None,
                     *, embedding_model_spec, additional_params):

    # ① ★ 懒加载 Milvus Collection
    collection = await self._get_or_create_milvus_collection(kb_id, embedding_model_spec)
    # 首次调用 → _create_kb_instance → _create_new_collection
    #   → Milvus utility.has_collection(kb_id) → False
    #   → Milvus CollectionSchema 定义：
    #       id(VARCHAR PK) | content(VARCHAR + BM25 analyzer) | content_sparse(SPARSE_FLOAT_VECTOR)
    #       embedding(FLOAT_VECTOR, dim=1024) | chunk_id | file_id | chunk_index
    #   → Milvus collection.create_index("embedding", IVF_FLAT, metric_type="L2")
    #   → Milvus collection.create_index("content_sparse", SPARSE_INVERTED_INDEX, metric_type="BM25")
    #   → 缓存到 self.collections[kb_id]
    # 后续调用 → 命中缓存直接返回

    embedding_function = self._get_embedding_function(embedding_model_spec)
    # → 返回一个函数 texts → list[float_vector]，底层调 embedding 模型 abatch_encode

    # ② ★ 抢锁
    allowed_statuses = {FileStatus.PARSED, FileStatus.ERROR_INDEXING,
                        FileStatus.INDEXED, "done"}   # indexed 也允许——支持"重新索引"
    claimed_record = await KnowledgeFileRepository().update_fields_if_status(
        kb_id=kb_id, file_id=file_id,
        allowed_statuses=allowed_statuses,
        data={"status": FileStatus.INDEXING, "processing_params": params},
    )
    # → PG UPDATE knowledge_files SET status='indexing', processing_params=?, error_message=NULL
    #   WHERE kb_id=? AND file_id=? AND status IN ('parsed','error_indexing','indexed','done')
    if claimed_record is None:
        raise ValueError("Cannot index — wrong status")

    try:
        # ③ 从 MinIO 读 Markdown
        markdown_content = await self._read_markdown_from_minio(file_meta["markdown_file"])
        # → MinIO GET bucket="parsed", key="kb_xxx/abc123.md" → Markdown 纯文本

        # ④ 分块
        chunks = self._split_text_into_chunks(markdown_content, file_id, filename, params)
        # → list[chunk dict]，每个: {chunk_id: "c001", content: "第1段文字...", chunk_index: 0, start_char_pos: 0, end_char_pos: 512}

        # ⑤ 删旧 chunks（PG + Milvus 双删）
        await self.delete_file_chunks_only(kb_id, file_id)
        #   → KnowledgeChunkRepository.delete_by_file_id(file_id)
        #       PG DELETE FROM knowledge_chunks WHERE file_id=?  → 返回 int（删除行数）
        #   → self._delete_file_chunks_from_milvus(collection, file_id)
        #       Milvus collection.query('file_id == "xxx"') → 确认存在
        #       Milvus collection.delete(expr)  → asyncio.to_thread 丢线程池

        # ⑥ ★ embedding 批量编码 + 双写
        if chunks:
            await self._embed_and_store_chunks(kb_id, file_id, collection, chunks, embedding_function)
            # └→ 内部见下方 _embed_and_store_chunks + _insert_chunks_to_stores

        # ⑦ ★ PG 写回最终状态
        await KnowledgeFileRepository().update_fields(
            file_id=file_id, kb_id=kb_id,
            data={"status": FileStatus.INDEXED,         # "indexed"
                  "chunk_count": len(chunks),            # 多少段
                  "token_count": total_tokens,           # 总共多少 token
                  "error_message": None}
        )

        return {...}  # 含完整文件元数据 + chunk_count

    except Exception as e:
        # ⑧ 失败回写
        await KnowledgeFileRepository().update_fields(
            file_id=file_id, kb_id=kb_id,
            data={"status": FileStatus.ERROR_INDEXING, "error_message": str(e)}
        )
        raise
```

**双写核心** — `milvus.py:600-668`

```python
# ── 外层：分批编码 ──
async def _embed_and_store_chunks(self, kb_id, file_id, collection, chunks, embedding_function,
                                   *, chunk_batch_size=MILVUS_CHUNK_EMBED_BATCH_SIZE):
    for start in range(0, len(chunks), chunk_batch_size):   # 比如每次 32 个
        batch_chunks = chunks[start : start + chunk_batch_size]

        # embedding 编码（纯网络 IO，异步）
        texts = [chunk["content"] for chunk in batch_chunks]
        embeddings = await embedding_function(texts)         # → list[float_vector]，每个 1024 维

        # ★ 双写！
        await self._insert_chunks_to_stores(kb_id, file_id, collection, batch_chunks, embeddings)


# ── 内层：真正的双写 ──
async def _insert_chunks_to_stores(self, kb_id, file_id, collection, batch_chunks, embeddings):
    records = [...]   # 准备 PG knowledge_chunks 表的 INSERT 数据
    entities = [...]  # 准备 Milvus collection.insert 的数据

    # ★ 并行双写，return_exceptions=True 让两边都跑完，不抛第一个异常
    results = await asyncio.gather(
        # 写 PostgreSQL
        KnowledgeChunkRepository().batch_upsert(records),
        #   → PG INSERT INTO knowledge_chunks (chunk_id, file_id, kb_id, chunk_index, content, ...)
        #     ON CONFLICT (chunk_id) DO UPDATE SET ...
        #     返回 list[KnowledgeChunk ORM 对象]

        # 写 Milvus（同步 IO 丢线程池）
        asyncio.to_thread(collection.insert, entities),
        #   → entities = [chunk_ids, contents, chunk_ids, file_ids, chunk_indices, embeddings]
        #   → Milvus 会自动触发 BM25 function：content → content_sparse
        #   → 返回 Milvus 写入结果
        return_exceptions=True,
    )

    # 检查是否有异常 → 有则两边都回滚
    if any(isinstance(r, Exception) for r in results):
        await KnowledgeChunkRepository().delete_by_file_id(file_id)    # 回滚 PG
        await self._delete_file_chunks_from_milvus(collection, file_id)  # 回滚 Milvus
        raise next(r for r in results if isinstance(r, Exception))
```

**双写的失败场景分析**：
| 场景 | 发生什么 | 补救 |
|---|---|---|
| PG 成功，Milvus 失败 | 有 chunks 没向量 | 立刻 PG DELETE + Milvus DELETE 回滚 |
| PG 失败，Milvus 成功 | 有向量没 chunks | `asyncio.gather` 捕获 Milvus 的成功 + PG 的失败 → Milvus DELETE 回滚 |
| 两边都成功 | 完美 ✓ | 无需补救 |

---

## 第六步：用户查询 `aquery`

### 原理直白版

用户在前端输入问题 → 后端做四件事：

1. **拿到查询向量**：用和文档相同的 embedding 模型，把用户问题也编码成向量
2. **三种检索模式选一种**：
   - **vector**（默认）：向量 ANN 搜索 → 找语义最接近的 chunks
   - **keyword**：Milvus 内置 BM25 → 找关键词最匹配的 chunks
   - **hybrid**：两路并行 → WeightedRanker 加权融合
3. **相似度阈值过滤**：cosine 距离太近说明不相关，丢掉
4. **填充来源文件名**：Milvus 只存了 file_id，从 PG 查回 filename，给前端显示

最终返回 `list[chunk dict]`，每个 chunk 有 `content`（原文片段）+ `metadata`（来源文件、分数、位置）。前端再把这些片段喂给 LLM 做 RAG 生成回答。

### 源码对照

**路由层** — `knowledge_router.py:1749-1762`

```python
@knowledge.post("/databases/{kb_id}/query")
async def query_knowledge_base(
    kb_id: str,
    query: str = Body(...),              # 用户问题文本
    meta: dict = Body(...),              # 查询参数 {search_mode, final_top_k, similarity_threshold, ...}
    current_user: User = Depends(require_knowledge_base_read),  # 必须有读权限
):
    result = await knowledge_base.aquery(query, kb_id=kb_id, **meta)
    return {"result": result, "status": "success"}
```

**Manager 转发** — `manager.py:653-680`

```python
async def aquery(self, query_text, kb_id, **kwargs):
    config = await self.get_kb_config(kb_id)
    # 先权限校验（share_config 交集）
    await self._check_kb_access_permission(kb_id, required_role="read")
    executor = self._get_or_create_kb_instance(config.kb_type)
    return await executor.aquery(query_text, kb_id, config=config, **kwargs)
```

**MilvusKB.aquery 主逻辑** — `milvus.py:984-1200`（摘要）

```python
async def aquery(self, query_text, kb_id, *, config, agent_call=False, **kwargs) -> list[dict]:

    # ① 懒加载 Collection（首次查询也会触发创建）
    collection = await self._get_or_create_milvus_collection(kb_id, config.embedding_model_spec)

    # ② 合并参数：config.query_options（持久化） + kwargs（临时覆盖）
    merged_kwargs = {**config.query_options, **kwargs}
    final_top_k = int(merged_kwargs.get("final_top_k", 10))         # 最终返回几条
    similarity_threshold = float(merged_kwargs.get("similarity_threshold", 0.2))  # 相似度下限
    search_mode = str(merged_kwargs.get("search_mode", "vector"))   # vector / keyword / hybrid
    use_reranker = bool(merged_kwargs.get("use_reranker", False))
    use_graph_retrieval = bool(merged_kwargs.get("use_graph_retrieval", False))
    # 有 reranker/图谱 → 先拉 recall_top_k=50 再精排截断到 final_top_k
    recall_top_k = max(int(merged_kwargs.get("recall_top_k", 50)), final_top_k) if (use_reranker or use_graph_retrieval) else final_top_k

    # ③ 可选：file_name 过滤（按文件名后缀匹配）
    file_expr = await self._build_file_name_expr(kb_id, merged_kwargs.get("file_name"))
    # → KnowledgeFileRepository.list_file_ids_by_filename_contains
    #     PG SELECT file_id FROM knowledge_files WHERE kb_id=? AND filename ILIKE ?
    #   → 构造 Milvus expr: 'file_id in ["abc123", "def456"]'
    #   → 只在这些文件中搜索

    retrieved_chunks = []

    # ═══ 模式 1：向量检索（默认）═══
    if search_mode == "vector":
        embedding_function = self._get_embedding_function(config.embedding_model_spec, sync=True)
        query_embedding = await _run_milvus_query_io(embedding_function, [query_text])
        # → 对用户问题跑 embedding encode → list[float_vector]（1024 维）
        #   _run_milvus_query_io 是 Milvus IO 包装：
        #     asyncio.Semaphore(8) 限流 + asyncio.to_thread 丢线程池 + asyncio.shield 防取消

        results = await _run_milvus_query_io(
            collection.search,                   # Milvus 同步方法，丢线程池
            data=query_embedding,                 # 用户问题的向量
            anns_field="embedding",               # 在 Milvus Collection 的 embedding 字段上搜
            param={"metric_type": "L2", "params": {"nprobe": 10}},
            limit=recall_top_k,
            expr=file_expr,                       # 可选文件过滤
            output_fields=["content", "chunk_id", "file_id", "chunk_index"],
        )
        # → Milvus IVF_FLAT ANN 搜索 → list[list[Hit对象]]
        #   每个 Hit: .id = chunk_id, .distance = 余弦距离（越小越相似）, .entity = {content, ...}

        # 相似度过滤 + 构造返回 chunk dict
        for hit in results[0]:
            similarity = 1 - hit.distance    # 余弦距离 1 - distance = 相似度 [0,1]
            if similarity < similarity_threshold:
                continue                     # 太不相似，丢掉
            retrieved_chunks.append(self._build_chunk_from_hit(hit, similarity))

    # ═══ 模式 2：关键词检索（BM25）═══
    elif search_mode == "keyword":
        # Milvus BM25——写入时 BM25 function 已根据 content 自动生成 sparse 向量
        results = await _run_milvus_query_io(
            collection.search,
            data=[query_text],                       # 直接传原始 query 文本
            anns_field="content_sparse",             # 在 sparse BM25 字段上搜
            param={"metric_type": "BM25"},
            limit=bm25_top_k, expr=file_expr, ...
        )
        # → 返回 BM25 分数（.distance 就是 BM25 score）

    # ═══ 模式 3：混合检索（hybrid）═══
    else:
        # 并行跑 vector + BM25 → WeightedRanker 加权融合
        vector_request = AnnSearchRequest(embedding, "embedding", limit=recall_top_k)
        bm25_request   = AnnSearchRequest([query_text], "content_sparse", limit=bm25_top_k)
        results = await _run_milvus_query_io(
            collection.hybrid_search(
                reqs=[vector_request, bm25_request],
                rerank=WeightedRanker(vector_weight=0.7, bm25_weight=0.3),
                # vector_weight=0.7（语义相关性 70%）+ bm25_weight=0.3（关键词匹配 30%）
                limit=recall_top_k
            )
        )
        # → 每个 Hit 的 .distance = 融合后的加权分数

    # ═══ 后处理 ═══

    # 可选 reranker：加载外部重排模型对 recall_top_k 精排 → 截断到 final_top_k
    if use_reranker:
        retrieved_chunks = await self._rerank_chunks(query_text, retrieved_chunks, final_top_k)

    # 可选图谱召回：Neo4j 图查询补充语义相关但向量没召回的 chunks
    if use_graph_retrieval:
        graph_chunks = await self._retrieve_graph_chunks(kb_id, query_text, config)
        # ... 合并到 retrieved_chunks

    # ★ 填充来源文件名（Milvus 只存了 file_id）
    await self._hydrate_chunk_sources(kb_id, retrieved_chunks)
    # → KnowledgeFileRepository.get_filenames_by_file_ids
    #     PG SELECT file_id, filename FROM knowledge_files WHERE kb_id=? AND file_id IN (...)
    #   → 给每个 chunk.metadata["source"] = filename

    # 截断到 final_top_k
    return retrieved_chunks[:final_top_k]
    # → list[chunk dict]
    #   每个 chunk: {content: "原文片段...", score: 0.85,
    #               metadata: {file_id: "abc123", source: "产品手册.pdf", chunk_index: 3, ...}}
```

---

## 状态机全貌（一图总结）

```
uploaded ──parse_file──→ parsing ──成功──→ parsed ──index_file──→ indexing ──成功──→ indexed
     │                     │                    │                    │
     └── 异常 ──→ error_parsing                └── 异常 ──→ error_indexing
                         │                                        │
                         └── 可重进 parse_file ──→ 回到 parsing    └── 可重进 index_file ──→ 回到 indexing
                                                                   │
                                                                   └── indexed ──也可重进──→ indexing（重新索引）
```

**抢占锁状态集合互斥**：`parse_file` 只抢 `uploaded/error_parsing`，`index_file` 只抢 `parsed/error_indexing/indexed`。两个阶段不会同时对同一文件执行——保证并发安全。

---

## 涉及的存储操作汇总

| 阶段 | PG 表 | MinIO | Milvus |
|---|---|---|---|
| 创建 KB | `knowledge_bases` INSERT | 无 | 无（懒加载） |
| 上传文件 | `knowledge_files` INSERT | 确保原件存在 | 无 |
| 解析文件 | `knowledge_files` UPDATE (status) | 下载原件 → 上传 Markdown | 无 |
| 索引文件 | `knowledge_chunks` UPSERT + DELETE + `knowledge_files` UPDATE | 下载 Markdown | 创建 Collection + INSERT + DELETE |
| 查询 | `knowledge_files` SELECT（file_id → filename 映射） | 无 | ANN search / BM25 search / hybrid_search |