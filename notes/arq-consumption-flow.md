# AAP 后端消费 ARQ 消息完整执行链路图

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        ARQ 消费 ARQ 消息完整链路                              │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  【阶段 0 & 1】Worker 进程启动                                               │
│  ┌──────────────────────────────────────┐                                  │
│  │ python server/worker_main.py         │                                  │
│  │   → import WorkerSettings            │                                  │
│  │   → ARQ 框架启动 Worker              │                                  │
│  │   → _worker_startup(ctx)             │                                  │
│  │       • 初始化 PG/Redis 连接池       │                                  │
│  │       • 清理上一轮崩溃残留 Run       │                                  │
│  │       • 启动后台 reconcile 协程      │                                  │
│  └──────────────────────────────────────┘                                  │
│                                                                             │
│  【阶段 2】请求入队 → ARQ 投递（Web API 侧）                                │
│  ┌────────────────────────────────────────────────────────────┐              │
│  │ 前端发送 Chat 消息                                          │              │
│  │   → submit_run_command()                                  │              │
│  │       → intake_request()  [只 flush 不 commit]            │              │
│  │           • 三次幂等检查                                  │              │
│  │           • SELECT FOR UPDATE 锁 Conversation             │              │
│  │           • 根据 queue_policy 决策 queued/dispatched/...  │              │
│  │       → finalize_intake()                                 │              │
│  │           → finalize_dispatch()                           │              │
│  │               • db.commit()  ← Run 先持久化                │              │
│  │               • enqueue_agent_run(run_id)                 │              │
│  │                   → arq_pool.enqueue_job(                 │              │
│  │                       "process_agent_run", run_id        │              │
│  │                   )  ← 写入 Redis 队列                   │              │
│  └────────────────────────────────────────────────────────────┘              │
│                                                                             │
│  【阶段 3】ARQ Worker 消费 Job                                               │
│  ┌────────────────────────────────────────────────────────────┐              │
│  │ ARQ Worker 收到 job → 回调 process_agent_run(ctx, run_id) │              │
│  │                                                            │              │
│  │ Step 1:  _get_run(run_id) 加载 Run → 边界检查             │              │
│  │ Step 2:  mark_run_running() CAS 抢占 lease                │              │
│  │ Step 3:  校验 input_payload / input_message / run_type    │              │
│  │ Step 4:  persist_run_manifest() write-once 固化运行清单    │              │
│  │ Step 5:  RunContext.start() 启动取消监控 + 心跳协程       │              │
│  │ Step 6:  发 metadata 事件到 Redis Stream                  │              │
│  │ Step 7:  构造 LangGraph stream (chat / resume)           │              │
│  │ Step 8:  _consume_stream_with_cancel 消费 stream          │              │
│  │          └→ 逐 chunk 写入 Redis Stream (XADD)             │              │
│  │ Step 9:  终态分支处理 (finished/error/interrupted)        │              │
│  │ Step 10: 异常处理 (CancelledError/可重试/不可重试)        │              │
│  │ Step 11: finally 清理                                    │              │
│  │          ├→ run_ctx.close() 停协程                        │              │
│  │          ├→ _finish_execution_tree_children() 收敛后代    │              │
│  │          └→ dispatch_next_request() ★ 派发下一个排队请求  │              │
│  └────────────────────────────────────────────────────────────┘              │
│                                                                             │
│  【阶段 4】Run 完成后自动派发下一个                                          │
│  ┌────────────────────────────────────────────────────────────┐              │
│  │ dispatch_next_request(uid, agent_slug, thread_id)         │              │
│  │   → SELECT FOR UPDATE 锁 Conversation                      │              │
│  │   → _dispatch_ready_head() 队头派发 → 创建新 AgentRun     │              │
│  │   → db.commit() + enqueue_agent_run()                     │              │
│  │   → ★ 回到【阶段 3】的 process_agent_run                   │              │
│  └────────────────────────────────────────────────────────────┘              │
│                                                                             │
│  【阶段 5】后台自治协程（永不停歇）                                          │
│  ┌────────────────────────────────────────────────────────────┐              │
│  │ _reconcile_agent_run_leases_forever()                      │              │
│  │   每 30s 一轮:                                            │              │
│  │   ① reconcile_expired_run_leases    收回过期 lease         │              │
│  │   ② reconcile_pending_runtime_cleanups 清理 runtime       │              │
│  │   ③ recover_pending_dispatches      恢复 pending Run      │              │
│  │   ④ _publish_reconciliation_health  健康心跳             │              │
│  └────────────────────────────────────────────────────────────┘              │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```