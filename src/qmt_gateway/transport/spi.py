"""Async Transport Layer SPI for Gateway (§3.2)."""

from __future__ import annotations

import abc
import re
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from enum import IntEnum
from typing import Any, Protocol
from urllib.parse import urlparse

from qmt_gateway.constants import NPIPE_NAME_PATTERN

_NPIPE_NAME_RE = re.compile(NPIPE_NAME_PATTERN)
_NPIPE_FORBIDDEN_CHARS = frozenset("%?#;@\\")
NPIPE_PREFIX = "\\\\.\\pipe\\"


class Prio(IntEnum):
    HI = 0  # Reliable FIFO: rpc_req/rpc_resp/register_ack/ev_ack/hb/reliable events
    LO = 1  # Coalescable: quote, account_update, position_update (must carry coalesce_key)


def parse_npipe_name(url: str) -> str:
    """Validate canonical ``npipe://./pipe/<name>`` and return ``<name>`` (mirrors qmt_agent.compat)."""
    for ch in url:
        if ord(ch) <= 0x20 or ord(ch) >= 0x7F or ch in _NPIPE_FORBIDDEN_CHARS:
            raise ValueError(f"invalid character in npipe url {url!r} (canonical form: npipe://./pipe/<name>)")
    parsed = urlparse(url)
    if parsed.scheme.lower() != "npipe":
        raise ValueError(f"not an npipe url: {url!r}")
    if parsed.netloc != ".":
        if not parsed.netloc:
            raise ValueError(f"npipe url requires the local host '.': use npipe://./pipe/<name> (got {url!r})")
        raise ValueError(f"npipe url host must be '.' (remote pipes are forbidden): {url!r}")
    if parsed.params or parsed.query or parsed.fragment:
        raise ValueError(f"npipe url must not carry params/query/fragment: {url!r}")
    path = parsed.path or ""
    if not path.startswith("/pipe/"):
        raise ValueError(f"npipe url path must be /pipe/<name>: {url!r}")
    name = path[len("/pipe/") :]
    if not _NPIPE_NAME_RE.fullmatch(name):
        raise ValueError(f"invalid npipe name {name!r} (allowed: {NPIPE_NAME_PATTERN}): {url!r}")
    return name


@dataclass(frozen=True, slots=True)
class Endpoint:
    raw: str
    scheme: str
    host: str
    port: int
    path: str = ""  # npipe: pipe name without the \\.\pipe\ prefix

    @property
    def pipe_path(self) -> str:
        return NPIPE_PREFIX + self.path

    @classmethod
    def parse(cls, url: str) -> Endpoint:
        parsed = urlparse(url)
        scheme = parsed.scheme.lower()
        if not scheme:
            raise ValueError(f"missing scheme in endpoint URL: {url!r}")
        if scheme == "tcp":
            host = parsed.hostname
            port = parsed.port
            if not host or port is None or port < 0 or port > 65535:
                raise ValueError(f"invalid host/port in endpoint URL: {url!r}")
            return cls(raw=url, scheme=scheme, host=host, port=port)
        if scheme == "npipe":
            return cls(raw=url, scheme="npipe", host=".", port=0, path=parse_npipe_name(url))
        if scheme.startswith("zmq"):
            raise ValueError(f"zmq transport was removed; use tcp:// or npipe:// ({url!r})")
        raise ValueError(f"unsupported endpoint scheme {scheme!r}: {url!r}")


@dataclass(frozen=True, slots=True)
class SessionStats:
    peer_id: str
    remote_ip: str
    transport_name: str
    hi_backlog_bytes: int
    lo_keys: int
    coalesced_total: int
    lo_evicted_total: int
    frames_in: int
    frames_out: int
    bytes_in: int
    bytes_out: int


@dataclass(frozen=True, slots=True)
class TransportOptions:
    max_frame_bytes: int = 32 << 20
    preauth_max_frame_bytes: int = 64 << 10
    hi_queue_max_bytes: int = 64 << 20
    lo_max_keys: int = 10_000
    lo_write_watermark: int = 64 << 10
    hi_write_watermark: int = 1 << 20
    sndbuf: int | None = 256 << 10
    keepalive_idle_s: int = 10
    keepalive_intvl_s: int = 3
    keepalive_cnt: int = 3
    tcp_user_timeout_ms: int = 15_000
    max_total_connections: int = 256
    max_preauth_connections: int = 32
    max_connections_per_ip: int = 16
    auth_fail_ban_max_failures: int = 5
    auth_fail_ban_window_s: float = 60.0
    auth_fail_ban_s: float = 300.0
    npipe_backlog: int = 4
    npipe_buffer_bytes: int = 64 << 10
    npipe_sddl: str = ""
    npipe_close_linger_s: float = 2.0


class PeerSession(abc.ABC):
    """Single logical connection (TCP connection or named-pipe instance). Loop thread only."""

    peer_id: str
    remote_ip: str
    transport_name: str

    @abc.abstractmethod
    def send(
        self,
        frame: bytes,
        prio: Prio = Prio.HI,
        coalesce_key: str | None = None,
    ) -> None:
        """Non-blocking enqueue (frame excludes 4B length header)."""

    @abc.abstractmethod
    def drop_lo(self, keys: Iterable[str]) -> int:
        """Drop pending coalesced LO frames for the given keys."""

    @abc.abstractmethod
    def pause_reading(self) -> None:
        """Apply inbound backpressure."""

    @abc.abstractmethod
    def resume_reading(self) -> None:
        """Release inbound backpressure."""

    @abc.abstractmethod
    def set_max_frame_bytes(self, n: int) -> None:
        """Update max frame size limit (e.g. after authentication)."""

    @abc.abstractmethod
    def close(self, reason: str) -> None:
        """Idempotently close session; triggers handler.on_disconnect exactly once."""

    @property
    @abc.abstractmethod
    def closed(self) -> bool: ...

    @abc.abstractmethod
    def hi_backlog_bytes(self) -> int: ...

    @abc.abstractmethod
    async def wait_hi_below(self, nbytes: int) -> None:
        """Wait until HI backlog drops below nbytes; raises SessionClosed if closed."""

    @abc.abstractmethod
    def stats(self) -> SessionStats: ...

    def mark_authenticated(self) -> None:
        """Notify transport connection limiter that this session left PREAUTH."""


class ServerHandler(Protocol):
    def on_connect(self, s: PeerSession) -> None: ...
    def on_frame(self, s: PeerSession, frame: bytes) -> None: ...
    def on_disconnect(self, s: PeerSession, reason: str) -> None: ...


class ClientHandler(Protocol):
    def on_frame(self, frame: bytes) -> None: ...
    def on_disconnect(self, reason: str) -> None: ...


class ServerTransport(abc.ABC):
    def __init__(self, ep: Endpoint, opts: TransportOptions, handler: ServerHandler) -> None:
        self.ep = ep
        self.opts = opts
        self.handler = handler
        # Structured transport alerts (code, level, msg, data) for the gateway AlertSink, wired by GatewayApp.
        self.alert_fn: Callable[[str, str, str, dict[str, Any]], None] | None = None

    @abc.abstractmethod
    async def start(self) -> None: ...

    @abc.abstractmethod
    async def stop(self, grace_s: float = 1.0) -> None: ...

    @property
    @abc.abstractmethod
    def bound_address(self) -> str: ...


class ClientTransport(abc.ABC):
    """Phase 1 client transport for tests and tools."""

    @abc.abstractmethod
    async def connect(self, timeout_s: float) -> None: ...

    @abc.abstractmethod
    def send(
        self,
        frame: bytes,
        prio: Prio = Prio.HI,
        coalesce_key: str | None = None,
    ) -> None: ...

    @abc.abstractmethod
    def close(self, reason: str) -> None: ...

    @property
    @abc.abstractmethod
    def closed(self) -> bool: ...
