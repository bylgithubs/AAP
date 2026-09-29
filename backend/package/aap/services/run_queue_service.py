# =============================================================================
# 链路 Step 6: run_queue_service —— Redis 基础设施层
# -----------------------------------------------------------------------------
# 本模块是整个消息投递流程的 **最后一公里**，负责：
#   写入端 (Worker): append_run_stream_event → Redis Stream (XADD)
#   读取端 (SSE):     list_run_stream_events ← Redis Stream (XRANGE after_seq cursor)
#   取消信号:         publish_cancel_signal → Redis key + Pub/Sub 双机制
#   ARQ 连接池:       get_arq_pool → ARQ enqueue_job 用
#
# 为什么用 Redis Stream 而不是 Pub/Sub?
#   - Pub/Sub 即发即弃, 前端断线重连会丢消息
#   - Redis Stream 支持 XADD + XRANGE + after_seq 游标, 前端断线重连后
#     从上次 seq 继续读, 保证消息不丢
#
# Redis Stream 存储格式:
#   Key: run:events:{run_id}
#   Value (每条事件): event_id + {event_type, payload(JSON envelope), ts(ms)}
#   TTL: 每次写入后刷新 7200s, 活跃 Stream 不过期, 空闲 2h 后自动清理
#   MAXLEN: 可选裁剪, 只保留最近 N 条事件 (节省内存)
#
# 上游写入: run_worker.process_agent_run (每个 LangGraph chunk)
# 下游读取: stream_agent_run_events → SSE → 前端
# =============================================================================

"""Run queue/redis helpers.

【模块职责】AgentRun 的 **Redis 事件流** 和 **取消信号** 基础设施层。

本模块不包含 Run 状态机逻辑（那是 agent_run_repository/run_worker 的事），
只负责三件事：
  1. 取消信号（两阶段）—— Redis key + Pub/Sub 双保险，让 run_worker 的 RunContext 能实时检测
  2. 事件流（Redis Stream）—— run_worker 把每个中间事件（loading/interrupt/error/finished 等）
     通过 XADD 写入 Redis Stream，agent_router 的 SSE endpoint 通过 XREAD 持续读取推给前端
  3. ARQ Redis 连接池——为 agent_request_queue_service.dispatch_next_request() 的 enqueue_job 提供连接

【关键设计】
  取消信号为什么要用 key + Pub/Sub 双机制？
    - Redis key (SET NX EX) 是"持久化"的——即使 worker 重启后重新读 key 也能发现取消
    - Pub/Sub 是"实时"的——worker 不用轮询 key，而是 subscribe channel 等推送
    - 两者结合是 run_ctx.wait_cancelled() 的实现基础（先读 key，再订阅 channel，交叉验证）

  事件流为什么用 Redis Stream 而不是 Pub/Sub？
    - Pub/Sub 消息即发即弃——前端断线重连就丢了
    - Redis Stream 用 XADD + XREAD/XREVRANGE + after_seq cursor，前端可以断线重连后
      从上次 seq 继续读（"游标"模式），保证消息不丢

  事件 envelope schema_version=1 是什么？
    - 每条事件的 payload 外面再包一层 envelope，schema_version=1 用于后续格式升级时做兼容

调用入口：
  - run_worker.process_agent_run → append_run_stream_event / publish_cancel_signal / wait_for_cancel_signal / clear_cancel_signal
  - agent_request_queue_service → get_arq_pool (ARQ enqueue_job 要用)
  - agent_router (SSE endpoint) → list_run_stream_events (after_seq cursor 拉取)
  - run_submission_service → publish_cancel_signal (用户主动取消 API)
"""

from __future__ import annotations

import asyncio
import json
import os
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime

from aap.storage.redis import close_async_redis_client, create_arq_redis_pool, get_async_redis_client
from aap.utils.logging_config import logger

# ==================== 配置常量 ====================

# 取消信号 Redis key 的 TTL —— 1800s = 30 分钟，足够覆盖最长的 Run 执行时间
RUN_CANCEL_KEY_TTL_SECONDS = int(os.getenv("RUN_CANCEL_KEY_TTL_SECONDS", "1800"))
# 事件流 Redis Stream 的 TTL —— 7200s = 2 小时（Run 完成后前端还可能查历史）
RUN_EVENTS_STREAM_TTL_SECONDS = int(os.getenv("RUN_EVENTS_STREAM_TTL_SECONDS", "7200"))
# 事件流最大长度 —— 0 表示不限制（可以设成 10000 防止极端 Run 撑爆 Redis）
RUN_EVENTS_STREAM_MAXLEN = int(os.getenv("RUN_EVENTS_STREAM_MAXLEN", "0"))
# Pub/Sub 取消信号的 channel —— 所有 worker 都订阅这个 channel
RUN_CANCEL_CHANNEL = os.getenv("RUN_CANCEL_CHANNEL", "run:cancel:ch")

# Worker 健康检查
WORKER_HEALTH_CONTRACT = "agent-run-v1"  # 合约版本（后续改格式时升级版本号）
WORKER_HEALTH_KEY = f"aap:worker:health:{WORKER_HEALTH_CONTRACT}"  # Worker 健康心跳 key
WORKER_HEALTH_INTERVAL_SECONDS = float(os.getenv("WORKER_HEALTH_INTERVAL_SECONDS", "5"))  # ARQ 内部健康检查间隔
if not 0 < WORKER_HEALTH_INTERVAL_SECONDS <= 10:
    raise ValueError("WORKER_HEALTH_INTERVAL_SECONDS 必须大于 0 且不超过 10")
WORKER_HEALTH_MAX_TTL_MS = int((WORKER_HEALTH_INTERVAL_SECONDS + 1) * 1000)

# Worker reconcile 周期
RUN_RECONCILIATION_SECONDS = 30  # 后台协程 reconcile_expired_run_leases 的周期
WORKER_RECONCILIATION_HEALTH_KEY = f"{WORKER_HEALTH_KEY}:lease-reconciliation"  # reconcile 健康心跳 key
WORKER_RECONCILIATION_HEALTH_TTL_SECONDS = RUN_RECONCILIATION_SECONDS * 2 + 5  # 留 2 倍余量 + 5s 缓冲

_arq_pool = None  # ARQ Redis 连接池（全局单例，worker 生命周期内只创建一次）


# ==================== Key 构造 ====================

def _cancel_key(run_id: str) -> str:
    """构造取消信号 Redis key：run:cancel:{run_id}

    写入时 SET key=1 EX=RUN_CANCEL_KEY_TTL_SECONDS。
    存在 = 已取消；不存在 = 正常。
    """
    return f"run:cancel:{run_id}"


def _event_stream_key(run_id: str) -> str:
    """构造事件流 Redis Stream key：run:events:{run_id}

    每个 Run 有独立的 Stream，worker 执行期间通过 XADD 往这里写事件。
    """
    return f"run:events:{run_id}"


# ==================== Stream Seq 工具 ====================

def _is_valid_stream_seq(value: str) -> bool:
    """检查 Redis Stream ID 格式是否合法（必须是 {timestamp_ms}-{counter}）。

    Redis Stream 生成的 ID 形如 '1712345678901-0'，
    timestamp_ms 是毫秒级时间戳，counter 是同一毫秒内的递增序号。
    """
    major, sep, minor = value.partition("-")
    if sep != "-":
        return False
    return major.isdigit() and minor.isdigit()


def normalize_after_seq(after_seq: str | None) -> str:
    """把前端传来的 after_seq cursor 规范化为 Redis Stream ID 格式。

    前端可能传 None/空字符串/非法值 → 全部归一成 "0-0"（从头开始读）。
    只有格式正确的才原样返回。
    """
    if after_seq is None:
        return "0-0"

    text = str(after_seq).strip()
    if not text:
        return "0-0"

    if _is_valid_stream_seq(text):
        return text
    return "0-0"


# ==================== Event Envelope ====================

def build_run_event_envelope(
    *,
    run_id: str,
    event_type: str,
    payload: dict | None = None,
    thread_id: str | None = None,
    created_at: str | None = None,
) -> dict:
    """构造 Run 事件流的 envelope 包装。

    每条 Redis Stream 里存的 payload 外面再包一层 envelope，
    schema_version=1 用于后续格式升级。结构：
    {
      "schema_version": 1,           # 格式版本
      "run_id": "...",               # 所属 Run
      "thread_id": "...",            # 所属对话线程（subagent 执行时与主 Run 不同）
      "event": "messages",           # 事件类型（messages/interrupt/error/end/metadata/custom）
      "payload": {...},              # 实际事件数据（由 run_worker._map_chunk_to_run_event 生成）
      "created_at": "2026-01-01T00:00:00+00:00",  # ISO 时间戳
    }
    """
    return {
        "schema_version": 1,
        "run_id": run_id,
        "thread_id": thread_id,
        "event": event_type,
        "payload": payload or {},
        "created_at": created_at or datetime.now(tz=UTC).isoformat(),
    }


def _payload_thread_id(payload: dict | None) -> str | None:
    """从事件 payload 里的 chunk 字段提取 thread_id。

    run_worker 写入事件时，payload 里可能带了 chunk（LangGraph 原始事件），
    chunk 里又可能带了 thread_id（subagent 执行时由 LangGraph 自动嵌入）。
    这个函数是 append_run_stream_event 自动填充 thread_id 的兜底。
    """
    chunk = payload.get("chunk") if isinstance(payload, dict) else None
    if not isinstance(chunk, dict):
        return None
    thread_id = chunk.get("thread_id")
    return thread_id.strip() if isinstance(thread_id, str) and thread_id.strip() else None


# ==================== Redis 连接 ====================

async def get_redis_client():
    """获取异步 Redis 客户端（底层单例，worker 进程共用一个连接池）。"""
    return await get_async_redis_client()


async def get_arq_pool():
    """获取 ARQ 专用 Redis 连接池（全局单例，lazy 初始化）。

    与 get_redis_client() 用的是同一个 Redis 实例，但 ARQ 有独立的连接池配置
    （enqueue_job 需要高吞吐，用专门的连接池可以避免阻塞事件流读取）。
    """
    global _arq_pool
    if _arq_pool is not None:
        return _arq_pool

    _arq_pool = await create_arq_redis_pool()
    return _arq_pool


@asynccontextmanager
async def redis_pubsub(channel: str):
    """Redis Pub/Sub 上下文管理器——订阅指定 channel，退出时自动取消订阅并关闭连接。

    wait_for_cancel_signal 用它来订阅 RUN_CANCEL_CHANNEL，
    这样 worker 不用轮询 cancel key，而是等推送。
    """
    redis = await get_redis_client()
    pubsub = redis.pubsub()
    try:
        await pubsub.subscribe(channel)
        try:
            yield pubsub
        finally:
            with suppress(Exception):
                await pubsub.unsubscribe(channel)
    finally:
        with suppress(Exception):
            await pubsub.close()


# ==================== 取消信号（两阶段机制） ====================

async def publish_cancel_signal(run_id: str) -> None:
    """发布 Run 取消信号（两阶段：先写 Redis key，再 Pub/Sub 推送）。

    调用入口：
      - 用户点"停止" → agent_router.cancel_agent_run → publish_cancel_signal
      - run_worker 内部检测到并发取消时也会调（但一般是前端触发）

    Args:
        run_id: 要取消的 AgentRun 主键
    """
    try:
        redis = await get_redis_client()
        key = _cancel_key(run_id)
        await redis.set(key, "1", ex=RUN_CANCEL_KEY_TTL_SECONDS)  # 阶段1：SET key（持久化，带 TTL）
        await redis.publish(RUN_CANCEL_CHANNEL, run_id)  # 阶段2：PUBLISH（实时推送，让所有 worker 收到）
    except Exception as e:
        logger.warning(f"Failed to publish cancel signal for run {run_id}: {e}")


async def _read_cancel_signal(run_id: str) -> bool:
    """读取消信号 Redis key（内部函数，被 wait_for_cancel_signal 调用）。"""
    redis = await get_redis_client()
    return bool(await redis.get(_cancel_key(run_id)))  # key 存在即已取消


async def has_cancel_signal(run_id: str) -> bool:
    """同步查询取消信号（非阻塞，只查 key，不等 Pub/Sub）。

    调用入口：run_worker._is_cancel_requested —— 在 stream 消费循环中高频调用
    （每次 chunk 处理完都查一次），所以用 key 查询而不是等 Pub/Sub。
    """
    try:
        return await _read_cancel_signal(run_id)
    except Exception as e:
        logger.warning(f"Failed to read cancel signal for run {run_id}: {e}")
        return False


async def wait_for_cancel_signal(run_id: str, poll_timeout_seconds: float = 1.0) -> bool:
    """等待取消信号——key 查询 + Pub/Sub 订阅交叉验证的阻塞循环。

    这是 RunContext.wait_cancelled() 的底层实现。算法：
      1. 先查 Redis key（可能 key 已经存在，Pub/Sub 已经过去了）
      2. 订阅 RUN_CANCEL_CHANNEL 等推送
      3. 收到推送后再查一次 key（双重验证，防止丢消息）
      4. 如果 Pub/Sub 超时没消息，回到步骤 1 重新查 key
      5. 外层还有一个更大的循环，Pub/Sub 订阅失败时也不退出，继续重试

    为什么这么复杂？
      - Pub/Sub 消息可能丢失（网络抖动、Redis 重启）
      - key 查询可能失败（Redis 短暂不可用）
      - 两者交叉验证 + 外层循环 → 高可靠性

    Args:
        run_id: AgentRun 主键
        poll_timeout_seconds: 每次 Pub/Sub 等待的超时（默认 1.0s）

    Returns:
        True: 取消信号已到达

    调用入口：run_worker.RunContext.wait_cancelled() —— _consume_stream_with_cancel 里 create_task 等待
    """
    poll_timeout_seconds = max(0.0, float(poll_timeout_seconds))
    loop = asyncio.get_running_loop()
    key_failure_logged = False  # 防止高频打印 warning（每轮最多打一次）
    pubsub_failure_logged = False

    while True:  # 外层循环：Pub/Sub 整体挂了也重连
        attempt_started_at = loop.time()
        try:
            try:
                if await _read_cancel_signal(run_id):  # 先查 key
                    return True
            except asyncio.CancelledError:
                raise
            except Exception as e:
                if not key_failure_logged:
                    logger.warning(f"Failed to read cancel signal for run {run_id}: {e}")
                    key_failure_logged = True
            else:
                key_failure_logged = False

            # 订阅 Pub/Sub 等推送
            async with redis_pubsub(RUN_CANCEL_CHANNEL) as pubsub:
                while True:  # 内层循环：单次 Pub/Sub 订阅期间反复查 key
                    poll_started_at = loop.time()
                    msg = await pubsub.get_message(
                        ignore_subscribe_messages=True,  # 忽略 subscribe confirm
                        timeout=poll_timeout_seconds,
                    )
                    pubsub_failure_logged = False
                    if msg and str(msg.get("data")) == run_id:  # 收到本 run 的取消推送
                        return True
                    try:
                        if await _read_cancel_signal(run_id):  # 收到推送后再查一次 key 验证
                            return True
                    except asyncio.CancelledError:
                        raise
                    except Exception as e:
                        if not key_failure_logged:
                            logger.warning(f"Failed to read cancel signal for run {run_id}: {e}")
                            key_failure_logged = True
                    else:
                        key_failure_logged = False
                    # 还有剩余时间 → sleep 到 poll_timeout_seconds 再循环
                    remaining = poll_timeout_seconds - (loop.time() - poll_started_at)
                    if remaining > 0:
                        await asyncio.sleep(remaining)
        except asyncio.CancelledError:
            raise  # 整个 wait 被 cancel → 直接抛出
        except Exception as e:
            if not pubsub_failure_logged:
                logger.warning(f"Failed to wait cancel signal for run {run_id}: {e}")
                pubsub_failure_logged = True
            remaining = poll_timeout_seconds - (loop.time() - attempt_started_at)
            if remaining > 0:
                await asyncio.sleep(remaining)


async def clear_cancel_signal(run_id: str) -> None:
    """清理取消信号（Run 正常结束或被收敛后调用）。

    如果不清，Redis key 会在 TTL 过期前一直存在，虽然不会影响功能（正常 Run 不会再检测取消），
    但清理一下保持 Redis 整洁。

    调用入口：run_worker.finally 块 —— final_run.status == "cancelled" 时清
    """
    try:
        redis = await get_redis_client()
        key = _cancel_key(run_id)
        await redis.delete(key)
    except Exception as e:
        logger.warning(f"Failed to clear cancel signal for run {run_id}: {e}")


# ==================== 事件流 ====================

# =============================================================================
# 链路 Step 6-1: append_run_stream_event —— Worker 写入 Redis Stream
# -----------------------------------------------------------------------------
# 上游: run_worker.process_agent_run 执行 LangGraph 时, 每个 chunk 都调本函数
# 下游: Redis Stream (XADD) → list_run_stream_events (SSE 拉取)
#
# Redis Stream 格式:
#   Key:   run:events:{run_id}
#   Value: event_id + {event_type, payload=JSON(envelope), ts}
#   TTL:   每次写入后 7200s
#   MAXLEN: 可选裁剪 (RUN_EVENTS_STREAM_MAXLEN)
# =============================================================================
async def append_run_stream_event(run_id: str, event_type: str, payload: dict, *, thread_id: str | None = None) -> str:
    """向 Run 的 Redis Stream 追加一条事件（XADD），返回生成的 event_id。

    这是 Run 事件流的唯一写入入口——run_worker 中所有 append_run_event_best_effort 最终调这里。

    存储格式：
      - Redis key: run:events:{run_id}（Stream 类型）
      - Field: event_type="messages", payload=JSON(envelope), ts="毫秒时间戳"
      - 每次写入后 EXPIRE 设置 TTL（7200s）

    Args:
        run_id: AgentRun 主键
        event_type: 事件类型（messages/interrupt/error/end/metadata/custom）
        payload: 事件数据 dict（由 run_worker._map_chunk_to_run_event 生成的内容）
        thread_id: 对话线程 ID；为 None 时从 payload 里的 chunk 字段自动提取

    Returns:
        str: Redis Stream 生成的 event_id（形如 '1712345678901-0'），可作为前端 after_seq cursor

    调用入口：
      - run_worker.ChunkedEventWriter.flush() —— loading 事件批量写入
      - run_worker._append_run_event_best_effort() —— 所有其他事件类型
    """
    redis = await get_redis_client()                                    # 获取 Redis 异步客户端 (单例)
    key = _event_stream_key(run_id)                                     # 构造 Stream key: run:events:{run_id}
    now = datetime.now(tz=UTC)                                          # 当前 UTC 时间
    now_ms = int(now.timestamp() * 1000)                                # 毫秒时间戳 (Redis Stream event_id 的高位用)
    event_thread_id = thread_id or _payload_thread_id(payload)          # thread_id: 参数优先, 否则从 payload.chunk 自动提取
    envelope = build_run_event_envelope(                                # 构造事件 envelope (统一外壳, schema_version=1)
        run_id=run_id,
        event_type=event_type,
        payload=payload or {},                                          # envelope.payload 就是 Worker 传来的原始 payload
        thread_id=event_thread_id,
        created_at=now.isoformat(),                                     # ISO 8601 时间字符串
    )
    fields = {                                                          # 要写入 Redis Stream 的字段 dict
        "event_type": event_type,                                       # 事件类型 (messages/tool_call/metadata/end/error...)
        "payload": json.dumps(envelope, ensure_ascii=False),            # envelope 整体 JSON 序列化 (中文不转义)
        "ts": str(now_ms),                                              # 毫秒时间戳字符串
    }

    kwargs = {}
    if RUN_EVENTS_STREAM_MAXLEN > 0:                                    # 配置了 MAXLEN 裁剪
        kwargs["maxlen"] = RUN_EVENTS_STREAM_MAXLEN                     # 只保留最近 N 条 (节省内存)
        kwargs["approximate"] = True                                    # 近似裁剪 (更快, Redis 不保证精确 N 条)

    event_id = await redis.xadd(key, fields, **kwargs)                  # XADD: 追加事件到 Stream, 返回 event_id
    await redis.expire(key, RUN_EVENTS_STREAM_TTL_SECONDS)              # 每次写入后刷新 TTL (7200s), 保证活跃 Stream 不过期
    return str(event_id)                                                # 返回 event_id (如 "1712345678901-0"), 前端用它做断线重连游标


# =============================================================================
# 链路 Step 6-2: list_run_stream_events —— SSE 从 Redis Stream 拉取事件
# -----------------------------------------------------------------------------
# 上游: stream_agent_run_events (agent_run_service.py) 每轮循环调一次
# 下游: Redis Stream (XRANGE) → 返回事件列表 → 格式化为 SSE → 前端
#
# 核心机制: 游标模式 (after_seq cursor)
#   - 前端首次连接: after_seq="0-0" → XRANGE key "-" "+" (从头读所有事件)
#   - 前端断线重连: after_seq=上次最后一条 event_id → XRANGE key "({last_seq}" "+" (只读增量)
#   - 这保证了前端断线重连后消息不丢
#
# Redis XRANGE 说明:
#   XRANGE key min max COUNT N
#   - min="-" 表示 Stream 最老的元素
#   - max="+" 表示 Stream 最新的元素
#   - min="({after_seq" 表示严格大于 after_seq 的元素 (不包含 after_seq 本身)
# =============================================================================
async def list_run_stream_events(
    run_id: str,                                                        # AgentRun 主键
    *,
    after_seq: str = "0-0",                                             # 前端游标: "0-0" 从头读, 或上次 event_id (如 "1712345678901-0")
    limit: int = 200,                                                   # 最多返回条数 (防止一次性返回过多)
) -> list[dict]:
    """从 Redis Stream 正向读取 Run 事件（XRANGE 游标模式）。

    这是前端 SSE endpoint 用的——前端把上次收到的最后一条事件的 seq 作为 after_seq 传过来，
    后端从 after_seq 之后继续读。这保证了断线重连后消息不丢。

    Args:
        run_id: AgentRun 主键
        after_seq: 游标（Redis Stream ID）；"0-0" 表示从头读
        limit: 最多返回条数（默认 200）

    Returns:
        list[dict]: 事件列表，每个元素形如
          {"seq": "1712345678901-0", "event_type": "messages", "payload": {...envelope...}, "ts": 1712345678901}

    调用入口：agent_run_service.stream_agent_run_events —— SSE 拉取端点
    """
    redis = await get_redis_client()                                    # 获取 Redis 异步客户端 (单例)
    key = _event_stream_key(run_id)                                     # 构造 Stream key: run:events:{run_id}
    # XRANGE 参数 min:
    #   after_seq="0-0" / "" → min="-"  (从头读, Redis "-" 是 Stream 最老元素)
    #   其他 → min="({after_seq}"       (从 after_seq 之后开始, 括号表示不包含 after_seq 本身)
    start = "-" if after_seq in {"0-0", ""} else f"({after_seq}"
    rows = await redis.xrange(key, min=start, max="+", count=limit)      # XRANGE: 正向遍历, min=起始, max="+" 到最新, COUNT=最多条数
    events = []                                                          # 返回结果列表

    for event_id, fields in rows:                                        # 遍历 XRANGE 返回的 (event_id, fields_dict) 对
        payload_raw = fields.get("payload") or "{}"                      # 取出 Worker 写入的 payload 字段 (JSON 字符串)
        try:
            payload = json.loads(payload_raw)                            # 反序列化为 envelope dict
        except Exception:
            payload = {}                                                 # JSON 解析失败 → 兜底空 dict

        event_type = fields.get("event_type") or "message"              # 事件类型 (messages/tool_call/metadata/end/error...)
        # 兼容旧数据: 如果 envelope schema_version != 1 (老版本 Worker 写的), 兜底构造新版 envelope
        if not isinstance(payload, dict) or payload.get("schema_version") != 1:
            payload = {
                "schema_version": 1,
                "run_id": run_id,
                "thread_id": None,
                "event": event_type,
                "payload": payload if isinstance(payload, dict) else {},
                "created_at": None,
            }

        ts_value = fields.get("ts")                                     # 毫秒时间戳字符串
        events.append(                                                   # 组装成 SSE 层需要的 dict 格式
            {
                "seq": str(event_id),                                    # event_id (如 "1712345678901-0"), 前端下次当 after_seq 传回来
                "event_type": event_type,                                # 事件类型
                "payload": payload,                                      # envelope dict (含 schema_version=1)
                "ts": int(ts_value) if ts_value else None,               # 毫秒时间戳 (int)
            }
        )
    return events


async def list_recent_run_stream_events(run_id: str, *, limit: int = 100) -> list[dict]:
    """从 Redis Stream 反向读取最近的 run events，返回顺序为新到旧。

    调用入口：agent_router.get_agent_run_progress —— 查询 Run 已生成的所有事件历史
    """
    redis = await get_redis_client()
    key = _event_stream_key(run_id)
    rows = await redis.xrevrange(key, max="+", min="-", count=limit)  # XREVRANGE：反向遍历
    events = []

    for event_id, fields in rows:
        payload_raw = fields.get("payload") or "{}"
        try:
            payload = json.loads(payload_raw)
        except Exception:
            payload = {}

        event_type = fields.get("event_type") or "message"
        if not isinstance(payload, dict) or payload.get("schema_version") != 1:
            payload = {
                "schema_version": 1,
                "run_id": run_id,
                "thread_id": None,
                "event": event_type,
                "payload": payload if isinstance(payload, dict) else {},
                "created_at": None,
            }

        ts_value = fields.get("ts")
        events.append(
            {
                "seq": str(event_id),
                "event_type": event_type,
                "payload": payload,
                "ts": int(ts_value) if ts_value else None,
            }
        )
    return events


async def get_last_run_stream_seq(run_id: str) -> str:
    """返回 Run 事件流中最后一条事件的 seq（event_id）。

    用于前端查询时判断"有没有新事件"——如果前端已有 seq == get_last_run_stream_seq，
    说明没新事件，可以 sleep 一会再查。
    """
    redis = await get_redis_client()
    key = _event_stream_key(run_id)
    rows = await redis.xrevrange(key, max="+", min="-", count=1)  # 只读最新 1 条
    if not rows:
        return "0-0"  # 没有任何事件 → 返回起始值
    event_id, _ = rows[0]
    return str(event_id)


# ==================== 清理 ====================

async def close_queue_clients() -> None:
    """关闭所有 Redis 连接池（Worker shutdown 时调用）。

    调用入口：_worker_shutdown → run_queue_service.close_queue_clients()
    """
    global _arq_pool
    if _arq_pool is not None:
        try:
            await _arq_pool.close()
        except Exception:
            pass
        _arq_pool = None
    await close_async_redis_client()