from __future__ import annotations

import logging
import os
import socket
import time
from dataclasses import dataclass
from urllib.parse import urlparse

import httpx

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# 跨平台 TCP keepalive 常量解析
# Linux 上叫 TCP_KEEPIDLE，macOS 上叫 TCP_KEEPALIVE，Windows 不支持细粒度
# keepalive 参数（只有 SO_KEEPALIVE）。用 getattr 做兼容，缺失则跳过。
# ---------------------------------------------------------------------------
_TCP_KEEPIDLE = getattr(socket, "TCP_KEEPIDLE", getattr(socket, "TCP_KEEPALIVE", None))
_TCP_KEEPINTVL = getattr(socket, "TCP_KEEPINTVL", None)
_TCP_KEEPCNT = getattr(socket, "TCP_KEEPCNT", None)

# 开发环境专用的 socket 选项：在 Worker → Docker provisioner 的 TCP 连接上
# 启用 keepalive。macOS Docker Desktop 的 gvisor/vpnkit 端口转发对 idle 连接
# 有 ~30s 超时，provisioner 创建 sandbox 时同步等待健康检查（15-30s）期间
# 只有 ACK 没有 payload，会被误断。keepalive 让内核每 10s 发探测包续命。
# 生产环境走 Docker 内部 DNS，不走端口转发，不需要也不应该启用这些选项。
_DEV_KEEPALIVE_SOCKET_OPTIONS: list[tuple[int, int, int]] = [
    (socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1),           # 全局开启 keepalive
]
if _TCP_KEEPIDLE is not None:
    _DEV_KEEPALIVE_SOCKET_OPTIONS.append((socket.IPPROTO_TCP, _TCP_KEEPIDLE, 10))    # 空闲 10s 后开始探测
if _TCP_KEEPINTVL is not None:
    _DEV_KEEPALIVE_SOCKET_OPTIONS.append((socket.IPPROTO_TCP, _TCP_KEEPINTVL, 5))    # 探测间隔 5s
if _TCP_KEEPCNT is not None:
    _DEV_KEEPALIVE_SOCKET_OPTIONS.append((socket.IPPROTO_TCP, _TCP_KEEPCNT, 3))       # 探测 3 次无响应则断


@dataclass(slots=True)
class SandboxRecord:
    sandbox_id: str
    sandbox_url: str
    status: str | None = None
    generation: str | None = None
    workdir_path: str | None = None


def _is_localhost_url(base_url: str) -> bool:
    """判断 base_url 是否指向本机回环地址。

    只有 localhost / 127.0.0.1 / ::1 才会经过 Docker Desktop 的端口转发层，
    才需要 TCP keepalive 来对抗 idle timeout。Docker 内部 DNS（如
    sandbox-provisioner）不经过端口转发，返回 False。
    """
    host = urlparse(base_url).hostname or ""
    return host in {"localhost", "127.0.0.1", "::1"}


class ProvisionerClient:
    _DEBUG = os.getenv("SANDBOX_PROVISIONER_DEBUG", "").strip().lower() in {"1", "true", "yes", "on"}

    def __init__(
        self,
        base_url: str,
        *,
        token: str,
        timeout_seconds: int = 20,
    ):
        self._base_url = base_url.rstrip("/")
        self._timeout = httpx.Timeout(timeout_seconds)
        self._create_timeout = httpx.Timeout(timeout_seconds, read=None)
        self._headers = {"Authorization": f"Bearer {token}"}
        # 开发环境 Worker 裸跑时，通过 localhost 端口转发访问 Docker 里的
        # provisioner。macOS Docker Desktop 的 gvisor/vpnkit 对 idle TCP
        # 连接有超时断开（~30s），而 provisioner 创建 sandbox 时要同步
        # 等待健康检查（15-30s），期间只有 ACK 没有 payload，会被误断。
        # 启用 TCP keepalive 让内核定期发探测包，中间转发层不会断连。
        # 生产环境走 Docker 内部 DNS，不走端口转发，不需要 keepalive。
        socket_options = _DEV_KEEPALIVE_SOCKET_OPTIONS if _is_localhost_url(base_url) else None
        # 开发环境 localhost 场景下禁用 httpx 连接池复用：Docker Desktop 的
        # gvisor/vpnkit 端口转发对复用的连接会残留"半死"状态——对端已经断开
        # 但 httpx 连接池不知道，下次复用就会卡在等响应头直到超时或被断连。
        # 每次请求用新 socket 虽然多了 ~1ms 握手，但彻底避开半死连接问题。
        # 生产环境走 Docker 内部 DNS，不存在端口转发层，复用连接能提升性能。
        pool_limits = httpx.Limits(keepalive_expiry=0.0) if _is_localhost_url(base_url) else httpx.Limits()
        self._client = httpx.Client(
            transport=httpx.HTTPTransport(socket_options=socket_options),
            limits=pool_limits,
        )

    def _request(self, method: str, path: str, *, timeout: httpx.Timeout | None = None, **kwargs) -> httpx.Response:
        return self._client.request(
            method=method,
            url=f"{self._base_url}{path}",
            timeout=timeout or self._timeout,
            headers=self._headers,
            **kwargs,
        )

    def close(self) -> None:
        """关闭底层 httpx.Client，释放连接池。"""
        self._client.close()

    def __enter__(self) -> "ProvisionerClient":
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()

    def health(self) -> bool:
        response = self._request("GET", "/health")
        return response.status_code == 200

    _CREATE_MAX_RETRIES = 3
    _CREATE_RETRY_BACKOFFS = (0.5, 1.5, 3.0)

    def create(
        self,
        sandbox_id: str,
        thread_id: str,
        uid: str,
        env: dict[str, str] | None = None,
        *,
        workdir_path: str | None = None,
        inherit_env: bool = True,
    ) -> SandboxRecord:
        payload = {
            "sandbox_id": sandbox_id,
            "thread_id": thread_id,
            "workdir_path": workdir_path,
            "uid": uid,
            "env": env or {},
            "inherit_env": inherit_env,
        }
        last_exc: Exception | None = None
        for attempt in range(self._CREATE_MAX_RETRIES):
            try:
                response = self._request(
                    "POST",
                    "/api/sandboxes",
                    timeout=self._create_timeout,
                    json=payload,
                )
                if response.status_code >= 400:
                    raise RuntimeError(
                        f"failed to create sandbox {sandbox_id}: "
                        f"{response.status_code} {response.text}"
                    )
                return self._record_from_payload(response.json())
            except (httpx.RemoteProtocolError, httpx.ConnectError, httpx.ConnectTimeout, httpx.ReadTimeout) as exc:
                # 开发环境 localhost 场景下，Docker Desktop gvisor/vpnkit 端口转发
                # 在 provisioner 首次创建 Docker bridge 网络时会出现 race condition：
                # provisioner 已成功创建容器并返回 200 OK，但响应包在端口转发层被
                # 丢弃，客户端等 ~15s 后被 RemoteProtocolError 断连。
                # 后续请求网络已存在就不会再碰到。重试即可恢复，且 provisioner
                # 对同名 sandbox 做了幂等处理，重试不会重复创建。
                last_exc = exc
                if attempt < self._CREATE_MAX_RETRIES - 1:
                    backoff = self._CREATE_RETRY_BACKOFFS[attempt]
                    logger.warning(
                        "ProvisionerClient.create attempt %d/%d failed for %s: %s. "
                        "Retrying in %.1fs...",
                        attempt + 1, self._CREATE_MAX_RETRIES, sandbox_id, exc, backoff,
                    )
                    time.sleep(backoff)
                else:
                    logger.error(
                        "ProvisionerClient.create failed after %d attempts for %s: %s",
                        self._CREATE_MAX_RETRIES, sandbox_id, exc,
                    )
        assert last_exc is not None
        raise last_exc

    def discover(self, sandbox_id: str) -> SandboxRecord | None:
        response = self._request("GET", f"/api/sandboxes/{sandbox_id}")
        if response.status_code == 404:
            return None
        if response.status_code >= 400:
            raise RuntimeError(f"failed to discover sandbox {sandbox_id}: {response.status_code} {response.text}")
        return self._record_from_payload(response.json())

    @staticmethod
    def _record_from_payload(payload: dict) -> SandboxRecord:
        """把 provisioner wire payload 转为内部 Sandbox 记录。"""
        return SandboxRecord(
            sandbox_id=payload["sandbox_id"],
            sandbox_url=payload["sandbox_url"],
            status=payload.get("status"),
            generation=payload.get("generation"),
            workdir_path=payload.get("workdir_path"),
        )

    def touch(self, sandbox_id: str) -> bool:
        response = self._request("POST", f"/api/sandboxes/{sandbox_id}/touch")
        if response.status_code == 404:
            return False
        if response.status_code >= 400:
            raise RuntimeError(f"failed to touch sandbox {sandbox_id}: {response.status_code} {response.text}")
        return True

    def delete(self, sandbox_id: str, *, expected_generation: str | None = None) -> None:
        params = {"expected_generation": expected_generation} if expected_generation else None
        response = self._request("DELETE", f"/api/sandboxes/{sandbox_id}", params=params)
        if response.status_code in {200, 404}:
            return
        raise RuntimeError(f"failed to delete sandbox {sandbox_id}: {response.status_code} {response.text}")