"""Async Transport Layer SPI for Gateway (§3.2)."""

from __future__ import annotations

import abc
import ipaddress
import os
import re
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from enum import IntEnum
from typing import TYPE_CHECKING, Any, Protocol
from urllib.parse import ParseResult, urlparse

from qmt_gateway.constants import NPIPE_NAME_PATTERN

if TYPE_CHECKING:
    from qmt_gateway.transport.proxy import ProxySettings
    from qmt_gateway.transport.tls import TlsClientSettings, TlsServerSettings
    from qmt_gateway.transport.unix import UnixSettings
    from qmt_gateway.transport.ws import WsSettings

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


_HOST_SCHEMES = frozenset({"tcp", "tls", "ws", "wss", "zmq+tcp", "zmqpub+tcp"})
_WS_SCHEMES = frozenset({"ws", "wss"})
_WS_PATH_RE = re.compile(r"^/[A-Za-z0-9._~/-]{0,127}$")
_HOST_LABEL_RE = re.compile(r"^[A-Za-z0-9_](?:[A-Za-z0-9_-]{0,61}[A-Za-z0-9_])?$")
UNIX_URL_MAX_PATH_BYTES = 100


def _reject_url_chars(url: str) -> None:
    for ch in url:
        if ord(ch) <= 0x20 or ord(ch) == 0x7F:
            raise ValueError(f"invalid character in endpoint URL: {url!r}")


def _parse_host_port(url: str, netloc: str) -> tuple[str, int]:
    """Split ``host:port`` / ``[v6]:port``; rejects userinfo, zones and non-canonical IP literals."""
    if "@" in netloc:
        raise ValueError(f"userinfo is not allowed in endpoint URL: {url!r}")
    if netloc.startswith("["):
        end = netloc.find("]")
        if end < 0:
            raise ValueError(f"unterminated IPv6 literal in endpoint URL: {url!r}")
        host_raw = netloc[1:end]
        rest = netloc[end + 1 :]
        if "%" in host_raw:
            raise ValueError(f"IPv6 zone identifiers are not allowed: {url!r}")
        try:
            addr = ipaddress.IPv6Address(host_raw)
        except ValueError as exc:
            raise ValueError(f"invalid IPv6 literal in endpoint URL: {url!r}") from exc
        if str(addr) != host_raw:
            raise ValueError(f"non-canonical IPv6 literal in endpoint URL: {url!r}")
        host = host_raw
        if not rest.startswith(":"):
            raise ValueError(f"missing port in endpoint URL: {url!r}")
        port_s = rest[1:]
    else:
        host_raw, sep, port_s = netloc.rpartition(":")
        if not sep or not host_raw:
            raise ValueError(f"invalid host/port in endpoint URL: {url!r}")
        if "%" in host_raw or ":" in host_raw or "[" in host_raw or "]" in host_raw:
            raise ValueError(f"invalid host in endpoint URL: {url!r}")
        labels = host_raw.split(".")
        if all(lbl.isdigit() for lbl in labels):
            try:
                v4 = ipaddress.IPv4Address(host_raw)
            except ValueError as exc:
                raise ValueError(f"non-canonical IPv4 literal in endpoint URL: {url!r}") from exc
            if str(v4) != host_raw:
                raise ValueError(f"non-canonical IPv4 literal in endpoint URL: {url!r}")
        elif len(host_raw) > 253 or not all(_HOST_LABEL_RE.fullmatch(lbl) for lbl in labels):
            raise ValueError(f"invalid host name in endpoint URL: {url!r}")
        host = host_raw.lower()
    if not port_s or len(port_s) > 5 or not all("0" <= c <= "9" for c in port_s):
        raise ValueError(f"invalid host/port in endpoint URL: {url!r}")
    port = int(port_s)
    if port > 65535:
        raise ValueError(f"invalid host/port in endpoint URL: {url!r}")
    return host, port


def _parse_unix_path(url: str, parsed: ParseResult) -> str:
    if parsed.netloc:
        raise ValueError(f"unix endpoint must be unix:///<absolute path>: {url!r}")
    path = parsed.path
    if not path.startswith("/") or path.startswith("//"):
        raise ValueError(f"unix socket path must be absolute: {url!r}")
    if "%" in path or "\\" in path:
        raise ValueError(f"invalid character in unix socket path: {url!r}")
    if path.endswith("/") or "//" in path:
        raise ValueError(f"empty path segment in unix socket path: {url!r}")
    if any(seg in (".", "..") for seg in path.split("/")[1:]):
        raise ValueError(f"dot segments are not allowed in unix socket path: {url!r}")
    if len(os.fsencode(path)) > UNIX_URL_MAX_PATH_BYTES:
        raise ValueError(f"unix socket path exceeds {UNIX_URL_MAX_PATH_BYTES} bytes: {url!r}")
    return path


def _parse_ws_path(url: str, path: str) -> str:
    if not _WS_PATH_RE.fullmatch(path):
        raise ValueError(f"invalid WebSocket path (allowed ^/[A-Za-z0-9._~/-]{{0,127}}$): {url!r}")
    if "//" in path or any(seg in (".", "..") for seg in path.split("/")[1:]):
        raise ValueError(f"dot or empty segments are not allowed in WebSocket path: {url!r}")
    return path


@dataclass(frozen=True, slots=True)
class Endpoint:
    raw: str
    scheme: str
    host: str
    port: int
    path: str = ""  # npipe: pipe name; unix: absolute socket path; ws/wss: request path

    @property
    def pipe_path(self) -> str:
        return NPIPE_PREFIX + self.path

    @property
    def url_host(self) -> str:
        """Host as written inside a URL authority (IPv6 literals bracketed)."""
        return f"[{self.host}]" if ":" in self.host else self.host

    @classmethod
    def parse(cls, url: str) -> Endpoint:
        _reject_url_chars(url)
        parsed = urlparse(url)
        scheme = parsed.scheme.lower()
        if not scheme:
            raise ValueError(f"missing scheme in endpoint URL: {url!r}")
        if scheme == "npipe":
            return cls(raw=url, scheme="npipe", host=".", port=0, path=parse_npipe_name(url))
        if scheme.startswith("zmq") and scheme not in {"zmq+tcp", "zmqpub+tcp"}:
            raise ValueError(f"unsupported zmq endpoint scheme {scheme!r}: {url!r}")
        if scheme not in _HOST_SCHEMES and scheme != "unix":
            raise ValueError(f"unsupported endpoint scheme {scheme!r}: {url!r}")
        if parsed.query or parsed.fragment or parsed.params or "?" in url or "#" in url:
            raise ValueError(f"query/fragment/params are not allowed in endpoint URL: {url!r}")
        if scheme == "unix":
            return cls(raw=url, scheme="unix", host="", port=0, path=_parse_unix_path(url, parsed))
        host, port = _parse_host_port(url, parsed.netloc)
        if scheme in _WS_SCHEMES:
            return cls(raw=url, scheme=scheme, host=host, port=port, path=_parse_ws_path(url, parsed.path))
        if scheme in {"tls", "zmq+tcp", "zmqpub+tcp"} and parsed.path:
            raise ValueError(f"{scheme} endpoint must not carry a path: {url!r}")
        return cls(raw=url, scheme=scheme, host=host, port=port)


def normalize_ip(ip: str) -> str:
    """Canonical runtime form of a peer IP: IPv4-mapped IPv6 -> IPv4, IPv6 -> compressed lowercase.

    Non-IP strings (e.g. ``npipe:pid=1``) are returned unchanged."""
    try:
        addr = ipaddress.ip_address(ip)
    except ValueError:
        return ip
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        return str(addr.ipv4_mapped)
    return str(addr)


def is_loopback_ip(ip: str | None) -> bool:
    if not ip:
        return False
    try:
        return ipaddress.ip_address(normalize_ip(ip)).is_loopback
    except ValueError:
        return False


def is_canonical_loopback_literal(host: str) -> bool:
    """Plaintext northbound clients may only dial canonical ``127.0.0.0/8`` / ``::1`` literals."""
    try:
        addr = ipaddress.ip_address(host)
    except ValueError:
        return False
    if str(addr) != host:
        return False
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        return False
    return addr.is_loopback


class TlsGenSource(Protocol):
    """Per-listener TLS context generation fence (implemented by ``transport.tls.TlsContextHolder``)."""

    @property
    def tls_gen(self) -> int: ...

    @property
    def min_admissible_tls_gen(self) -> int: ...


@dataclass(frozen=True, slots=True)
class SessionSecurity:
    """Read-only per-session security context handed to the northbound protocol layer.

    ``limiter_key`` (admission bucket) and ``effective_ip`` (client address for ``allowed_ips``) are deliberately
    independent: IPC sessions have no effective IP, IPv6 remote keys are /64 buckets, proxied keys are rebound."""

    transport: str
    encrypted: bool = False
    local_ipc: bool = False
    loopback: bool = False
    effective_ip: str | None = None
    proxied: bool = False
    tls_version: str | None = None
    alpn: str | None = None
    cb_type: str = "none"
    cb_candidates: tuple[bytes, ...] = ()
    client_cert_sha256: str | None = None
    unix_uid: int | None = None
    peer_pid: int | None = None
    limiter_key: str | None = None
    curve_client_key: str | None = None
    curve_strategy_id: str | None = None
    tls_gen: int | None = None
    tls_holder: TlsGenSource | None = field(default=None, compare=False, repr=False)


@dataclass(frozen=True, slots=True)
class ZmqServerSettings:
    """Server settings for ``zmq+tcp://`` northbound listeners (pure stdlib; no ``zmq`` import)."""

    public_key_file: str | None = None
    secret_key_file: str | None = None
    sndhwm: int = 1000
    rcvhwm: int = 1000
    heartbeat_ivl_ms: int = 1000
    hb_timeout_ms: int = 10000
    client_curve_keys: tuple[tuple[str, str], ...] = ()  # ((z85_pubkey, strategy_id), ...)
    listener_id: str = "zmq-nb"
    pool: str = "local"


@dataclass(frozen=True, slots=True)
class ZmqClientSettings:
    """Client settings for ``zmq+tcp://`` or CURVE ``split`` quote channel (pure stdlib)."""

    server_public_key: str | None = None
    quote_server_public_key: str | None = None
    public_key_file: str | None = None
    secret_key_file: str | None = None
    public_key: str | None = None
    secret_key: str | None = None
    sndhwm: int = 1000
    rcvhwm: int = 1000
    heartbeat_ivl_ms: int = 1000
    hb_timeout_ms: int = 10000


@dataclass(frozen=True, slots=True)
class ZmqQuotePublisherSettings:
    """Settings for ``zmqpub+tcp://`` split quote channel XPUB publisher (pure stdlib)."""

    public_key_file: str | None = None
    secret_key_file: str | None = None
    sndhwm: int = 10000
    hb_interval_ms: int = 1000
    max_subscribers: int = 256
    client_curve_keys: tuple[tuple[str, str], ...] = ()
    listener_id: str = "nb-qch"
    pool: str = "local"


class QuotePublisher(abc.ABC):
    """Abstract XPUB publisher SPI used by ``northbound/quote_channel.py`` (zero ``zmq`` import above transport)."""

    @property
    @abc.abstractmethod
    def bound_address(self) -> str: ...

    @property
    @abc.abstractmethod
    def server_public_key(self) -> str | None: ...

    @abc.abstractmethod
    async def start(self) -> None: ...

    @abc.abstractmethod
    async def stop(self, grace_s: float = 1.0) -> None: ...

    @abc.abstractmethod
    def publish(self, topic: bytes, payload: bytes) -> bool: ...

    @abc.abstractmethod
    def publish_many(self, topics: Iterable[bytes], payload: bytes) -> int: ...

    def register_token(self, token: str, *, strategy_id: str | None = None) -> None:
        return None

    def unregister_token(self, token: str) -> None:
        return None

    def metrics_snapshot(self) -> dict[str, int | float]:
        return {}


class QuoteSubscriber(abc.ABC):
    """Abstract SUB client SPI for SDK split quote channel (zero ``zmq`` import in ``sdk/``)."""

    @abc.abstractmethod
    async def connect(self, url: str, *, server_public_key: str | None = None) -> None: ...

    @abc.abstractmethod
    def set_topics(self, topics: Iterable[bytes]) -> None: ...

    @abc.abstractmethod
    async def close(self) -> None: ...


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
    # ---- northbound additions (all default to "off" so the Agent link keeps its Phase 1 behaviour) ----
    # Unified pre-ACTIVE deadline from accept (TLS handshake + WS upgrade + hello); None = Agent link (no tick()).
    auth_timeout_ms: int | None = None
    # Per-session inbound work budget per event-loop turn (D16); None = dispatch every decoded frame immediately.
    inbound_frames_per_turn: int | None = None
    inbound_bytes_per_turn: int | None = None
    # Ordered graceful close (terminal frame flushed before transport close, D4); bounded by this timeout.
    close_flush_timeout_ms: int = 1000
    # TLS gate: max decrypted bytes buffered before hand-off (None = min(preauth_max_frame_bytes, ws handshake)).
    early_data_cap: int | None = None
    exposure: str = "local"  # local | lan | wan (declared by operators, D6)
    tls: TlsServerSettings | None = None
    tls_client: TlsClientSettings | None = None
    ws: WsSettings | None = None
    proxy: ProxySettings | None = None
    unix: UnixSettings | None = None
    zmq: ZmqServerSettings | None = None
    zmq_client: ZmqClientSettings | None = None


class PeerSession(abc.ABC):
    """Single logical connection (TCP connection or named-pipe instance). Loop thread only."""

    peer_id: str
    remote_ip: str
    transport_name: str
    local_ip: str | None = None
    # Monotonic accept time (unified pre-ACTIVE deadline origin, D8); 0.0 for transports without the notion.
    accepted_mono: float = 0.0

    @abc.abstractmethod
    def send(
        self,
        frame: bytes,
        prio: Prio = Prio.HI,
        coalesce_key: str | None = None,
    ) -> bool:
        """Non-blocking enqueue (frame excludes 4B length header).

        Returns True when the frame was queued; False when the session is closed/closing or this HI enqueue
        overflowed ``hi_queue_max_bytes`` and closed the session (existing callers may ignore the result)."""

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
    def close(self, reason: str, terminal: bytes | None = None) -> None:
        """Idempotently close session; triggers handler.on_disconnect exactly once.

        ``terminal`` (``auth_fail``/``bye``) is queued as the last HI frame and flushed before the transport closes
        (ordered graceful close, bounded by ``close_flush_timeout_ms``)."""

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

    def record_auth_failure(self, kind: str) -> bool:
        """Record an authentication failure against this peer's admission bucket (default: no-op)."""
        return False

    @property
    def limiter_key(self) -> str:
        """Admission bucket key (counted per-source/ban key); defaults to the peer address."""
        return self.remote_ip

    def security(self) -> SessionSecurity:
        """Read-only security context (non-abstract default for transports without TLS/IPC metadata)."""
        ip = normalize_ip(self.remote_ip)
        return SessionSecurity(
            transport=self.transport_name,
            loopback=is_loopback_ip(ip),
            effective_ip=ip,
            limiter_key=self.limiter_key,
        )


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

    def tick(self, now_mono: float) -> None:
        """Close not-yet-handed-over connections past their unified deadline (default: nothing to do)."""
        return None

    def metrics_snapshot(self) -> dict[str, int | float]:
        """Transport-level counters merged into ``NorthboundHub.metrics_snapshot()`` (default: empty)."""
        return {}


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
    ) -> bool:
        """Queue ``frame`` for sending. ``True`` once it is in the local send queue; ``False`` when it was not
        queued (transport closed or never connected, or the HI queue overflowed and the transport closes as
        ``slow_consumer``) -- such a frame is never written to the wire."""

    @abc.abstractmethod
    def close(self, reason: str) -> None: ...

    @property
    @abc.abstractmethod
    def closed(self) -> bool: ...

    def security(self) -> SessionSecurity:
        """Security context of the established connection (default: unknown plaintext)."""
        return SessionSecurity(transport="unknown")

    def pause_reading(self) -> None:
        """Stop delivering inbound frames until :meth:`resume_reading` (default: no-op)."""
        return None

    def resume_reading(self) -> None:
        """Resume inbound delivery after :meth:`pause_reading` (default: no-op)."""
        return None
