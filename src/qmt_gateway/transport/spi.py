"""Async Transport Layer SPI for Gateway (§3.2)."""

from __future__ import annotations

import abc
from collections.abc import Iterable
from dataclasses import dataclass
from enum import IntEnum
from typing import Protocol
from urllib.parse import urlparse


class Prio(IntEnum):
    HI = 0  # Reliable FIFO: rpc_req/rpc_resp/register_ack/ev_ack/hb/reliable events
    LO = 1  # Coalescable: quote, account_update, position_update (must carry coalesce_key)


@dataclass(frozen=True, slots=True)
class Endpoint:
    raw: str
    scheme: str
    host: str
    port: int

    @classmethod
    def parse(cls, url: str) -> Endpoint:
        parsed = urlparse(url)
        scheme = parsed.scheme.lower()
        if not scheme:
            raise ValueError(f"missing scheme in endpoint URL: {url!r}")
        if scheme in ("tcp", "zmq+tcp"):
            host = parsed.hostname
            port = parsed.port
            if not host or port is None or port < 0 or port > 65535:
                raise ValueError(f"invalid host/port in endpoint URL: {url!r}")
            return cls(raw=url, scheme=scheme, host=host, port=port)
        raise ValueError(f"unsupported Phase 1 endpoint scheme {scheme!r}: {url!r}")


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
    zmq_allow_ips: tuple[str, ...] = ()


class PeerSession(abc.ABC):
    """Single logical connection (TCP connection or ZMQ per-connection identity). Loop thread only."""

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
