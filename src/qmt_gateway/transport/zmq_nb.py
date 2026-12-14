"""Northbound ZeroMQ ROUTER/DEALER async transport & shared ZAP hub (design Z2–Z7).

Imports ``zmq`` exclusively inside ``transport/zmq_nb.py`` and ``transport/zmq_pubsub.py`` (T-NB-ZMQ-02).
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict, deque
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
import hashlib
import hmac
import ipaddress
import json
import logging
import math
import os
from pathlib import Path
import re
import secrets
import socket
import stat
import sys
from typing import Any
import uuid
from weakref import WeakKeyDictionary

import zmq
import zmq.asyncio
import zmq.utils.z85
from zmq.utils.monitor import parse_monitor_message

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.errors import ConfigError, SessionClosed
from qmt_gateway.transport.backoff import Backoff
from qmt_gateway.transport.limits import AdmissionTicket, ConnectionLimiter
from qmt_gateway.transport.sched import DualPriorityScheduler
from qmt_gateway.transport.spi import (
    ClientHandler,
    ClientTransport,
    Endpoint,
    PeerSession,
    Prio,
    ServerHandler,
    ServerTransport,
    SessionSecurity,
    SessionStats,
    TransportOptions,
    ZmqClientSettings,
    ZmqServerSettings,
    is_loopback_ip,
    normalize_ip,
)

log = logging.getLogger("qmt_gateway.transport.zmq_nb")

_Z85_RE = re.compile(r"^[0-9A-Za-z.\-:+=^!/*?&<>()\[\]{}@%$#]{40}$")
_CERT_PUB_RE = re.compile(r'^\s*public-key\s*=\s*"([^"]+)"\s*$', re.MULTILINE)
_CERT_SEC_RE = re.compile(r'^\s*secret-key\s*=\s*"([^"]+)"\s*$', re.MULTILINE)
_ABORT_REASONS = frozenset({"slow_consumer", "flood", "eof", "peer_disconnected"})
_ZAP_ENDPOINT = "inproc://zeromq.zap.01"
_ZMQ_OPEN_FRAME = b"\x00qgw-zmq-open/1"
ZMQ_SERVER_MONITOR_MASK = (
    zmq.EVENT_ACCEPTED
    | zmq.EVENT_HANDSHAKE_SUCCEEDED
    | zmq.EVENT_HANDSHAKE_FAILED_NO_DETAIL
    | zmq.EVENT_HANDSHAKE_FAILED_PROTOCOL
    | zmq.EVENT_HANDSHAKE_FAILED_AUTH
    | zmq.EVENT_DISCONNECTED
)
_ZMQ_HS_FAILED_EVENTS = frozenset(
    {
        zmq.EVENT_HANDSHAKE_FAILED_NO_DETAIL,
        zmq.EVENT_HANDSHAKE_FAILED_PROTOCOL,
        zmq.EVENT_HANDSHAKE_FAILED_AUTH,
    }
)


def ensure_zmq_loop_supported(loop: asyncio.AbstractEventLoop) -> None:
    """Fail fast with ``ConfigError`` on Windows ``ProactorEventLoop`` (design Z11)."""
    proactor = getattr(asyncio, "ProactorEventLoop", None)
    if proactor is not None and isinstance(loop, proactor):
        raise ConfigError(
            "ZMQ transport requires WindowsSelectorEventLoopPolicy on Windows (ProactorEventLoop is unsupported)"
        )


def is_proactor_loop_error(exc: BaseException) -> bool:
    if isinstance(exc, NotImplementedError):
        return True
    return isinstance(exc, RuntimeError) and "proactor" in str(exc).lower()


def safe_close_socket(sock: zmq.Socket[Any] | None) -> None:
    """Close a ``zmq.asyncio.Socket`` even if ``remove_reader`` fails (e.g. simulated Proactor)."""
    if sock is None:
        return
    try:
        sock.close(linger=0)
    except Exception:
        try:
            zmq.Socket.close(sock, linger=0)
        except Exception:
            pass


def safe_destroy_context(ctx: zmq.Context[Any] | None) -> None:
    """Terminate a ZMQ context without hanging on any leaked socket."""
    if ctx is None:
        return
    try:
        ctx.destroy(linger=0)
    except Exception:
        try:
            ctx.term()
        except Exception:
            pass


def sync_recv_monitor(mon: zmq.asyncio.Socket) -> Mapping[str, Any] | None:
    """Non-blocking read of one monitor event from a ``zmq.asyncio.Socket``."""
    try:
        f1 = zmq.Socket.recv(mon, flags=zmq.NOBLOCK)
        f2 = zmq.Socket.recv(mon, flags=zmq.NOBLOCK)
    except zmq.Again:
        return None
    except zmq.ZMQError:
        return None
    return parse_monitor_message([f1, f2])


def safe_srcfd(frame: zmq.Frame) -> int | None:
    try:
        return int(frame.get(zmq.SRCFD))
    except Exception:
        return None


def peer_ip_for_fd(src_fd: int, bind_host: str) -> str | None:
    """Return canonical peer IP of an accepted TCP fd via ``getpeername()`` when ``socket.fromfd`` is available."""
    if not hasattr(socket, "fromfd"):
        return None
    family = socket.AF_INET6 if ":" in bind_host else socket.AF_INET
    dup: socket.socket | None = None
    try:
        dup = socket.fromfd(src_fd, family, socket.SOCK_STREAM)
        pn = dup.getpeername()
        if isinstance(pn, tuple) and pn and isinstance(pn[0], str):
            return normalize_ip(pn[0])
    except OSError:
        return None
    finally:
        if dup is not None:
            try:
                dup.close()
            except OSError:
                pass
    return None


async def _recv_bounded_multipart(sock: zmq.asyncio.Socket, *, max_parts: int) -> tuple[list[zmq.Frame], bool]:
    """Read up to ``max_parts`` frames and drain any excess RCVMORE parts in O(1) memory."""
    first = await sock.recv(copy=False)
    parts = [first]
    excess = False
    while sock.getsockopt(zmq.RCVMORE):
        part = zmq.Socket.recv(sock, flags=zmq.NOBLOCK, copy=False)
        if len(parts) < max_parts:
            parts.append(part)
        else:
            excess = True
    return parts, excess


def _local_ip_for_fd(src_fd: int | None, bind_host: str) -> str | None:
    try:
        addr = ipaddress.ip_address(bind_host)
    except ValueError:
        addr = None
    if addr is not None and not addr.is_unspecified:
        return normalize_ip(bind_host)
    if src_fd is not None and hasattr(socket, "fromfd"):
        family = socket.AF_INET6 if ":" in bind_host else socket.AF_INET
        dup: socket.socket | None = None
        try:
            dup = socket.fromfd(src_fd, family, socket.SOCK_STREAM)
            sn = dup.getsockname()
            if isinstance(sn, tuple) and sn and isinstance(sn[0], str):
                return normalize_ip(sn[0])
        except OSError:
            pass
        finally:
            if dup is not None:
                try:
                    dup.close()
                except OSError:
                    pass
    return None


def _encode_zap_meta(props: dict[str, str]) -> bytes:
    parts: list[bytes] = []
    for k, v in props.items():
        kb = k.encode("ascii")
        vb = v.encode("utf-8")
        if len(kb) > 255:
            raise ValueError(f"ZAP metadata key too long: {k!r}")
        parts.append(bytes([len(kb)]) + kb + len(vb).to_bytes(4, "big") + vb)
    return b"".join(parts)


def _decode_z85_32(key_text: str, *, label: str) -> tuple[str, bytes]:
    if not _Z85_RE.fullmatch(key_text):
        raise ConfigError(f"{label}: invalid 40-character Z85 CURVE key")
    try:
        raw = zmq.utils.z85.decode(key_text.encode("ascii"))
    except Exception as exc:
        raise ConfigError(f"{label}: invalid Z85 CURVE key") from exc
    if len(raw) != 32:
        raise ConfigError(f"{label}: CURVE key must decode to 32 bytes")
    return key_text, raw


def _parse_curve_key_text(text: str, *, is_secret: bool, label: str) -> tuple[str, bytes]:
    stripped = text.strip()
    if _Z85_RE.fullmatch(stripped):
        return _decode_z85_32(stripped, label=label)
    pat = _CERT_SEC_RE if is_secret else _CERT_PUB_RE
    m = pat.search(text)
    if m is not None:
        return _decode_z85_32(m.group(1), label=label)
    raise ConfigError(f"{label}: expected 40-character Z85 key or ZMQ certificate section")


def load_curve_key(path: str, *, is_secret: bool, label: str = "curve_key") -> tuple[str, bytes]:
    """Load a Z85 CURVE key (plain Z85 file or ZMQ certificate) and enforce POSIX <=0600 & current UID on secrets."""
    p = Path(path)
    if not p.is_file():
        raise ConfigError(f"{label}: key file does not exist")
    if is_secret and sys.platform != "win32":
        st = os.stat(p)
        if not stat.S_ISREG(st.st_mode):
            raise ConfigError(f"{label}: secret key must be a regular file")
        if st.st_uid != os.geteuid():
            raise ConfigError(f"{label}: secret key must be owned by current user")
        if stat.S_IMODE(st.st_mode) & 0o177:
            raise ConfigError(f"{label}: secret key permissions must be at most 0600")
    try:
        content = p.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise ConfigError(f"{label}: unreadable key file") from exc
    return _parse_curve_key_text(content, is_secret=is_secret, label=label)


def _z85_from_raw(raw: bytes) -> str:
    return zmq.utils.z85.encode(raw).decode("ascii")


@dataclass(slots=True)
class ZapDomainPolicy:
    """Per-listener / per-publisher ZAP domain registration."""

    domain: str
    admit_fn: Callable[[str, str | None, str | None], tuple[bool, str, str, dict[str, str]]]
    # admit_fn(peer_ip, mechanism, client_pub_z85_or_None) -> (allowed, status_text, user_id, metadata)


class _LoopZmqHub:
    """Single shared ``zmq.asyncio.Context`` and ``inproc://zeromq.zap.01`` handler for one event loop."""

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop
        self.ctx = zmq.asyncio.Context()
        self.refcount: int = 0
        self._domains: dict[str, ZapDomainPolicy] = {}
        self._zap_sock: zmq.asyncio.Socket | None = None
        self._zap_task: asyncio.Task[None] | None = None
        self._released = False

    def acquire(self) -> None:
        self.refcount += 1
        if self._zap_sock is None:
            sock = self.ctx.socket(zmq.REP)
            sock.setsockopt(zmq.LINGER, 0)
            sock.bind(_ZAP_ENDPOINT)
            self._zap_sock = sock
            self._zap_task = self.loop.create_task(self._zap_loop(), name="nb-zmq-zap")

    def register_domain(self, policy: ZapDomainPolicy) -> None:
        self._domains[policy.domain] = policy

    def unregister_domain(self, domain: str) -> None:
        self._domains.pop(domain, None)

    async def release(self) -> None:
        self.refcount = max(0, self.refcount - 1)
        if self.refcount > 0 or self._released:
            return
        self._released = True
        # Detach from the per-loop registry synchronously BEFORE any await so concurrent acquire() gets a fresh hub.
        if _HUBS_BY_LOOP.get(self.loop) is self:
            _HUBS_BY_LOOP.pop(self.loop, None)
        task = self._zap_task
        self._zap_task = None
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        sock = self._zap_sock
        self._zap_sock = None
        safe_close_socket(sock)
        safe_destroy_context(self.ctx)

    async def _zap_loop(self) -> None:
        sock = self._zap_sock
        if sock is None:
            return
        try:
            while True:
                req = await sock.recv_multipart()
                if len(req) < 6:
                    ver = req[0] if len(req) > 0 else b"1.0"
                    req_id = req[1] if len(req) > 1 else b""
                    await sock.send_multipart([ver, req_id, b"500", b"malformed_zap_request", b"", b""])
                    continue
                ver, req_id, domain_b, addr_b, _ident_b, mech_b = req[:6]
                creds = req[6:]
                try:
                    domain = domain_b.decode("utf-8", "replace")
                    peer_ip = normalize_ip(addr_b.decode("utf-8", "replace"))
                    mech = mech_b.decode("ascii", "replace")
                    policy = self._domains.get(domain)
                    if policy is None:
                        await sock.send_multipart([ver, req_id, b"400", b"unknown_domain", b"", b""])
                        continue
                    cli_pub_z85: str | None = None
                    if mech == "CURVE":
                        if not creds or len(creds[0]) != 32:
                            await sock.send_multipart([ver, req_id, b"400", b"invalid_curve_key", b"", b""])
                            continue
                        cli_pub_z85 = _z85_from_raw(creds[0])
                    allowed, status_text, user_id, meta = policy.admit_fn(peer_ip, mech, cli_pub_z85)
                    if allowed:
                        await sock.send_multipart(
                            [
                                ver,
                                req_id,
                                b"200",
                                status_text.encode("utf-8"),
                                user_id.encode("utf-8"),
                                _encode_zap_meta(meta),
                            ]
                        )
                    else:
                        await sock.send_multipart([ver, req_id, b"400", status_text.encode("utf-8"), b"", b""])
                except (asyncio.CancelledError, zmq.ZMQError):
                    raise
                except Exception:
                    log.exception("ZAP request handling error")
                    await sock.send_multipart([ver, req_id, b"500", b"internal_error", b"", b""])
        except asyncio.CancelledError:
            pass
        except zmq.ZMQError as exc:
            if exc.errno != zmq.ETERM:
                log.exception("ZAP loop ZMQ error")
        except Exception as exc:
            if is_proactor_loop_error(exc):
                log.error("ZAP loop failed on unsupported event loop: %s", exc)
            else:
                log.exception("ZAP loop unexpected error")


_HUBS_BY_LOOP: WeakKeyDictionary[asyncio.AbstractEventLoop, _LoopZmqHub] = WeakKeyDictionary()


def acquire_zmq_hub(loop: asyncio.AbstractEventLoop | None = None) -> _LoopZmqHub:
    target = loop or asyncio.get_running_loop()
    hub = _HUBS_BY_LOOP.get(target)
    if hub is None:
        hub = _LoopZmqHub(target)
        _HUBS_BY_LOOP[target] = hub
    hub.acquire()
    return hub


async def release_zmq_hub(loop: asyncio.AbstractEventLoop | None = None) -> None:
    target = loop or asyncio.get_running_loop()
    hub = _HUBS_BY_LOOP.get(target)
    if hub is not None:
        await hub.release()


def _configure_zmtp_heartbeat(sock: zmq.asyncio.Socket, heartbeat_ivl_ms: int, hb_timeout_ms: int) -> None:
    """Keep ZMTP heartbeat timeout <= 2 * hb_timeout_ms so dead peers disconnect within bounded time (Z3/Z5)."""
    budget_ms = max(200, int(hb_timeout_ms * 1.5))
    ivl = max(50, min(heartbeat_ivl_ms, max(50, budget_ms // 3)))
    to = max(100, min(budget_ms - ivl, max(100, ivl * 2)))
    ttl = max(to, min(budget_ms, ivl * 3))
    sock.setsockopt(zmq.HEARTBEAT_IVL, ivl)
    sock.setsockopt(zmq.HEARTBEAT_TIMEOUT, to)
    sock.setsockopt(zmq.HEARTBEAT_TTL, ttl)


@dataclass(slots=True)
class _PendingTicket:
    ticket_id: str
    peer_ip: str
    strategy_id: str | None
    curve_client_key: str | None
    accepted_mono: float
    deadline: float


@dataclass(slots=True)
class _UnboundSlot:
    ticket: AdmissionTicket
    accepted_mono: float
    deadline: float
    expired: bool = False


@dataclass(slots=True)
class _TombstoneEntry:
    ident: bytes
    ticket_id: str
    ticket: AdmissionTicket
    fd: int | None


class ZmqPeerSession(PeerSession):
    """Logical per-connection ZMQ session keyed by ROUTER ``routing_id``."""

    def __init__(
        self,
        ident: bytes,
        server: ZmqSessionServerTransport,
        opts: TransportOptions,
        limiter: ConnectionLimiter,
        ticket: AdmissionTicket,
        security: SessionSecurity,
        accepted_mono: float,
        *,
        ticket_id: str = "",
        src_fd: int | None = None,
        local_ip: str | None = None,
        conn_gen: int = 0,
    ) -> None:
        self.ident = ident
        self._server = server
        self._opts = opts
        self._limiter = limiter
        self._ticket: AdmissionTicket | None = ticket
        self._ticket_id: str = ticket_id
        self._src_fd: int | None = src_fd
        self._conn_gen: int = conn_gen
        self._security = security
        self.accepted_mono = accepted_mono
        self.peer_id = f"zmq-{ident.hex()[:16]}"
        self.remote_ip = security.effective_ip or "0.0.0.0"
        self.local_ip = local_ip
        self.transport_name = "zmq+tcp"

        self.max_frame_bytes = opts.preauth_max_frame_bytes
        self._sched = DualPriorityScheduler(
            hi_max_bytes=opts.hi_queue_max_bytes,
            lo_max_keys=opts.lo_max_keys,
            wake=lambda: self._server._mark_ready(self),
        )
        self.staged: bytes | None = None
        self.backoff = Backoff(base=0.0005, cap=0.005, floor=0.0005)
        self.blocked_until: float = 0.0
        self.lo_cooldown_until: float = 0.0

        self._closed = False
        self._draining = False
        self._authenticated = False
        self._paused = False
        self._close_reason = ""
        self._inbox: deque[bytes] = deque()
        self._dispatch_scheduled = False
        self._frames_budget = opts.inbound_frames_per_turn
        self._bytes_budget = opts.inbound_bytes_per_turn
        self._flush_timer: asyncio.TimerHandle | None = None
        self._hi_waiters: list[tuple[int, asyncio.Future[None]]] = []
        self._disconnect_fired = False
        self._physically_disconnected = False

        self.frames_in = 0
        self.frames_out = 0
        self.bytes_in = 0
        self.bytes_out = 0

    def security(self) -> SessionSecurity:
        return self._security

    @property
    def limiter_key(self) -> str:
        return self._security.limiter_key or self.remote_ip

    @property
    def closed(self) -> bool:
        return self._closed

    def send(
        self,
        frame: bytes,
        prio: Prio = Prio.HI,
        coalesce_key: str | None = None,
    ) -> bool:
        if self._closed:
            return False
        if prio is Prio.HI:
            ok = self._sched.push_hi(frame)
            if not ok:
                self.close("slow_consumer")
                return False
            return True
        if coalesce_key is None:
            raise ValueError("LO frame requires coalesce_key")
        self._sched.push_lo(coalesce_key, frame)
        return True

    def drop_lo(self, keys: Iterable[str]) -> int:
        return self._sched.drop_lo(keys)

    def pause_reading(self) -> None:
        if not self._closed:
            self._paused = True

    def resume_reading(self) -> None:
        if not self._closed and self._paused:
            self._paused = False
            if self._inbox and not self._dispatch_scheduled:
                self._dispatch_scheduled = True
                asyncio.get_running_loop().call_soon(self._drain_inbox)

    def set_max_frame_bytes(self, n: int) -> None:
        self.max_frame_bytes = n

    def mark_authenticated(self) -> None:
        if not self._authenticated:
            self._authenticated = True
            if self._ticket is not None:
                self._limiter.mark_authenticated(self._ticket)

    def record_auth_failure(self, kind: str) -> bool:
        t = self._ticket
        if t is None or t.counted_key is None:
            return False
        return self._limiter.record_auth_failure(t.counted_key)

    def hi_backlog_bytes(self) -> int:
        return self._sched.hi_bytes + (len(self.staged) if self.staged is not None else 0)

    async def wait_hi_below(self, nbytes: int) -> None:
        if self._closed:
            raise SessionClosed(self._close_reason or "closed")
        await asyncio.sleep(0)
        if self._closed:
            raise SessionClosed(self._close_reason or "closed")
        if self.hi_backlog_bytes() < nbytes:
            return
        fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._hi_waiters.append((nbytes, fut))
        await fut

    def _notify_hi_waiters(self) -> None:
        if not self._hi_waiters:
            return
        backlog = self.hi_backlog_bytes()
        keep: list[tuple[int, asyncio.Future[None]]] = []
        for threshold, fut in self._hi_waiters:
            if fut.done():
                continue
            if backlog < threshold:
                fut.set_result(None)
            else:
                keep.append((threshold, fut))
        self._hi_waiters = keep

    def _fail_hi_waiters(self) -> None:
        exc = SessionClosed(self._close_reason or "closed")
        for _threshold, fut in self._hi_waiters:
            if not fut.done():
                fut.set_exception(exc)
        self._hi_waiters.clear()

    def stats(self) -> SessionStats:
        return SessionStats(
            peer_id=self.peer_id,
            remote_ip=self.remote_ip,
            transport_name=self.transport_name,
            hi_backlog_bytes=self.hi_backlog_bytes(),
            lo_keys=len(self._sched.lo),
            coalesced_total=self._sched.coalesced,
            lo_evicted_total=self._sched.lo_evicted,
            frames_in=self.frames_in,
            frames_out=self.frames_out,
            bytes_in=self.bytes_in,
            bytes_out=self.bytes_out,
        )

    # ---- inbound delivery with per-turn budget

    def enqueue_inbound(self, frame: bytes) -> None:
        if self._closed:
            return
        self.frames_in += 1
        self.bytes_in += len(frame)
        if self._frames_budget is None and self._bytes_budget is None and not self._inbox and not self._paused:
            self._server.handler.on_frame(self, frame)
            return
        self._inbox.append(frame)
        if not self._paused and not self._dispatch_scheduled:
            self._dispatch_scheduled = True
            asyncio.get_running_loop().call_soon(self._drain_inbox)

    def _drain_inbox(self) -> None:
        self._dispatch_scheduled = False
        if self._closed or self._paused:
            return
        f_budget = self._frames_budget
        b_budget = self._bytes_budget
        frames_done = 0
        bytes_done = 0
        while self._inbox and not self._closed and not self._paused:
            frame = self._inbox[0]
            if frames_done > 0:
                if f_budget is not None and frames_done >= f_budget:
                    break
                if b_budget is not None and bytes_done + len(frame) > b_budget:
                    break
            self._inbox.popleft()
            frames_done += 1
            bytes_done += len(frame)
            self._server.handler.on_frame(self, frame)
        if self._inbox and not self._closed and not self._paused and not self._dispatch_scheduled:
            self._dispatch_scheduled = True
            asyncio.get_running_loop().call_soon(self._drain_inbox)

    # ---- ordered close + tombstone handoff

    def close(self, reason: str, terminal: bytes | None = None) -> None:
        if self._closed:
            return
        self._closed = True
        self._close_reason = reason
        self._inbox.clear()
        self._fail_hi_waiters()
        if reason == "auth_timeout" and not self._authenticated:
            self._server._count("nb_preauth_timeout_total{transport=zmq+tcp}")
        if terminal is not None and reason not in _ABORT_REASONS and self._server._router is not None:
            self._sched.hi.append(terminal)
            self._sched.hi_bytes += len(terminal)
            self._sched.clear_lo()
            self._draining = True
            loop = asyncio.get_running_loop()
            self._flush_timer = loop.call_later(
                max(0.0, self._opts.close_flush_timeout_ms / 1000.0),
                self._finish_close,
            )
            self._server._mark_ready(self)
            return
        self._finish_close()

    def _finish_close(self) -> None:
        if self._flush_timer is not None:
            self._flush_timer.cancel()
            self._flush_timer = None
        self._draining = False
        self._sched.hi.clear()
        self._sched.hi_bytes = 0
        self._sched.clear_lo()
        self.staged = None
        self._server._finalize_session(self, self._close_reason)

    def _write_frame(self, frame: bytes) -> None:
        sock = self._server._router
        assert sock is not None
        zmq.Socket.send(sock, self.ident, flags=zmq.NOBLOCK | zmq.SNDMORE)
        zmq.Socket.send(sock, frame, flags=zmq.NOBLOCK)

    def _fire_disconnect(self, reason: str) -> None:
        if not self._disconnect_fired:
            self._disconnect_fired = True
            self._server.handler.on_disconnect(self, reason)


class ZmqSessionServerTransport(ServerTransport):
    """Northbound ``zmq+tcp://`` ROUTER server transport."""

    def __init__(
        self,
        ep: Endpoint,
        opts: TransportOptions,
        handler: ServerHandler,
        *,
        limiter: ConnectionLimiter | None = None,
        clock: Clock | None = None,
    ) -> None:
        super().__init__(ep, opts, handler)
        self._clock = clock or SystemClock()
        self.limiter = limiter or ConnectionLimiter(
            max_total=opts.max_total_connections,
            max_preauth=opts.max_preauth_connections,
            max_per_ip=opts.max_connections_per_ip,
            ban_max_failures=opts.auth_fail_ban_max_failures,
            ban_window_s=opts.auth_fail_ban_window_s,
            ban_duration_s=opts.auth_fail_ban_s,
            clock=self._clock,
        )
        self.zmq_opts = opts.zmq or ZmqServerSettings()
        self._hub: _LoopZmqHub | None = None
        self._router: zmq.asyncio.Socket | None = None
        self._mon: zmq.asyncio.Socket | None = None
        self._bound_address: str = ep.raw
        self._domain = f"{self.zmq_opts.listener_id}-{uuid.uuid4().hex[:8]}"
        self._curve_enabled = bool(self.zmq_opts.public_key_file and self.zmq_opts.secret_key_file)
        self._server_pub_raw: bytes = b""
        self._client_keys: dict[str, str] = dict(self.zmq_opts.client_curve_keys)

        self._ticket_mac_key: bytes = secrets.token_bytes(32)
        self._unbound_slots: dict[str, deque[_UnboundSlot]] = {}
        self._active_ticket_ids: set[str] = set()
        self._sessions: dict[bytes, ZmqPeerSession] = {}
        self._tombstones: OrderedDict[bytes, _TombstoneEntry] = OrderedDict()
        self._fd_to_ident: dict[int, bytes] = {}
        self._ident_to_fd: dict[bytes, int] = {}
        self._open_fds: dict[int, tuple[str | None, float]] = {}
        self._retired_fds: set[int] = set()
        self._hs_failed_pending: int = 0
        self._draining_mon: bool = False
        self._conn_gen: int = 0
        self._ident_gen: dict[bytes, int] = {}
        self._last_tick_mono: float = float("-inf")
        self._mon_fd: int | None = None
        self._mon_loop: asyncio.AbstractEventLoop | None = None

        self._ready_peers: deque[ZmqPeerSession] = deque()
        self._ready_set: set[ZmqPeerSession] = set()
        self._staged_peers: set[ZmqPeerSession] = set()
        self._writer_wake = asyncio.Event()
        self._recv_task: asyncio.Task[None] | None = None
        self._writer_task: asyncio.Task[None] | None = None
        self.metrics: dict[str, int | float] = {}
        self._stopping = False
        self._stopped = False
        self._last_terminal_flushed_t: float = 0.0

    @property
    def bound_address(self) -> str:
        return self._bound_address

    def _count(self, key: str, n: int = 1) -> None:
        self.metrics[key] = int(self.metrics.get(key, 0)) + n

    def metrics_snapshot(self) -> dict[str, int | float]:
        snap = dict(self.metrics)
        snap["nb_zmq_staged_hi"] = len(self._staged_peers)
        return snap

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        ensure_zmq_loop_supported(loop)
        hub = acquire_zmq_hub(loop)
        self._hub = hub
        sock: zmq.asyncio.Socket | None = None
        mon: zmq.asyncio.Socket | None = None
        mon_fd: int | None = None
        try:
            sock = hub.ctx.socket(zmq.ROUTER)
            sock.setsockopt(zmq.LINGER, 0)
            sock.setsockopt(zmq.ROUTER_MANDATORY, 1)
            sock.setsockopt(zmq.MAXMSGSIZE, self.opts.max_frame_bytes)
            sock.setsockopt(zmq.HANDSHAKE_IVL, self.opts.auth_timeout_ms or 5000)
            sock.setsockopt(zmq.SNDHWM, self.zmq_opts.sndhwm)
            sock.setsockopt(zmq.RCVHWM, self.zmq_opts.rcvhwm)
            _configure_zmtp_heartbeat(sock, self.zmq_opts.heartbeat_ivl_ms, self.zmq_opts.hb_timeout_ms)
            sock.setsockopt(zmq.ZAP_DOMAIN, self._domain.encode("utf-8"))

            if self._curve_enabled:
                if not zmq.has("curve"):
                    raise ConfigError("libzmq was built without CURVE support")
                assert self.zmq_opts.public_key_file and self.zmq_opts.secret_key_file
                pub_z85, pub_raw = load_curve_key(
                    self.zmq_opts.public_key_file, is_secret=False, label="zmq.curve.public_key_file"
                )
                sec_z85, _sec_raw = load_curve_key(
                    self.zmq_opts.secret_key_file, is_secret=True, label="zmq.curve.secret_key_file"
                )
                self._server_pub_raw = pub_raw
                sock.setsockopt(zmq.CURVE_SERVER, 1)
                sock.setsockopt(zmq.CURVE_PUBLICKEY, pub_z85.encode("ascii"))
                sock.setsockopt(zmq.CURVE_SECRETKEY, sec_z85.encode("ascii"))

            if ":" in self.ep.host:
                sock.setsockopt(zmq.IPV6, 1)

            hub.register_domain(ZapDomainPolicy(domain=self._domain, admit_fn=self._zap_admit))
            bind_host = self.ep.url_host
            if self.ep.port == 0:
                port = sock.bind_to_random_port(f"tcp://{bind_host}")
            else:
                sock.bind(f"tcp://{bind_host}:{self.ep.port}")
                port = self.ep.port
            self._bound_address = f"zmq+tcp://{bind_host}:{port}"

            mon = sock.get_monitor_socket(ZMQ_SERVER_MONITOR_MASK)
            mon_fd = int(mon.getsockopt(zmq.FD))
            self._router = sock
            self._mon = mon
            self._mon_fd = mon_fd
            self._mon_loop = loop
            loop.add_reader(mon_fd, self._drain_monitor_now)
            self._drain_monitor_now()
            self._recv_task = loop.create_task(self._recv_loop(), name=f"nb-zmq-recv-{self._domain}")
            self._writer_task = loop.create_task(self._writer_loop(), name=f"nb-zmq-writer-{self._domain}")
        except BaseException as exc:
            if mon_fd is not None:
                try:
                    loop.remove_reader(mon_fd)
                except Exception:
                    pass
            self._mon_fd = None
            self._mon_loop = None
            self._mon = None
            self._router = None
            hub.unregister_domain(self._domain)
            safe_close_socket(mon)
            safe_close_socket(sock)
            await hub.release()
            self._hub = None
            if is_proactor_loop_error(exc):
                raise ConfigError(
                    "ZMQ transport requires a Selector-compatible event loop (ProactorEventLoop is unsupported)"
                ) from None
            raise

    def _sign_ticket_token(self, meta: _PendingTicket) -> str:
        dl_val: float | None = None if math.isinf(meta.deadline) else meta.deadline
        body = json.dumps(
            [
                meta.ticket_id,
                meta.peer_ip,
                meta.strategy_id,
                meta.curve_client_key,
                meta.accepted_mono,
                dl_val,
            ],
            separators=(",", ":"),
        )
        sig = hmac.new(self._ticket_mac_key, body.encode("utf-8"), hashlib.sha256).hexdigest()[:32]
        return f"{sig}.{body}"

    def _verify_ticket_token(self, raw: str | None) -> _PendingTicket | None:
        if not raw or len(raw) < 34 or raw[32] != ".":
            return None
        sig = raw[:32]
        body = raw[33:]
        expected = hmac.new(self._ticket_mac_key, body.encode("utf-8"), hashlib.sha256).hexdigest()[:32]
        if not hmac.compare_digest(sig, expected):
            return None
        try:
            arr = json.loads(body)
        except ValueError:
            return None
        if not isinstance(arr, list) or len(arr) != 6:
            return None
        tid, peer_ip, sid, cli_key, acc, dl = arr
        if not isinstance(tid, str) or not isinstance(peer_ip, str):
            return None
        if sid is not None and not isinstance(sid, str):
            return None
        if cli_key is not None and not isinstance(cli_key, str):
            return None
        if not isinstance(acc, (int, float)):
            return None
        if dl is not None and not isinstance(dl, (int, float)):
            return None
        return _PendingTicket(
            ticket_id=tid,
            peer_ip=peer_ip,
            strategy_id=sid,
            curve_client_key=cli_key,
            accepted_mono=float(acc),
            deadline=float("inf") if dl is None else float(dl),
        )

    def _zap_admit(
        self, peer_ip: str, mech: str | None, cli_pub_z85: str | None
    ) -> tuple[bool, str, str, dict[str, str]]:
        self._drain_monitor_now()
        if self._stopping or self._stopped:
            return False, "server_stop", "", {}
        if mech == "NULL":
            if self._curve_enabled:
                self._count("nb_zmq_zap_denied_total{reason=curve_required}")
                return False, "curve_required", "", {}
            if not is_loopback_ip(peer_ip):
                self._count("nb_zmq_zap_denied_total{reason=non_loopback_null}")
                return False, "non_loopback_null", "", {}
            res = self.limiter.admit(peer_ip, listener=self._domain)
            if isinstance(res, str):
                return False, res, "", {}
            now = self._clock.mono()
            deadline = self._deadline_for(now)
            meta = _PendingTicket(
                ticket_id=uuid.uuid4().hex,
                peer_ip=peer_ip,
                strategy_id=None,
                curve_client_key=None,
                accepted_mono=now,
                deadline=deadline,
            )
            self._unbound_slots.setdefault(peer_ip, deque()).append(
                _UnboundSlot(ticket=res, accepted_mono=now, deadline=deadline)
            )
            return True, "OK", "", {"X-Qgw-Ticket": self._sign_ticket_token(meta)}

        if mech == "CURVE":
            res = self.limiter.admit(peer_ip, listener=self._domain)
            if isinstance(res, str):
                return False, res, "", {}
            sid = self._client_keys.get(cli_pub_z85 or "")
            if sid is None:
                self.limiter.release(res)
                self._count("nb_zmq_zap_denied_total{reason=unknown_key}")
                return False, "unknown_key", "", {}
            now = self._clock.mono()
            deadline = self._deadline_for(now)
            meta = _PendingTicket(
                ticket_id=uuid.uuid4().hex,
                peer_ip=peer_ip,
                strategy_id=sid,
                curve_client_key=cli_pub_z85,
                accepted_mono=now,
                deadline=deadline,
            )
            self._unbound_slots.setdefault(peer_ip, deque()).append(
                _UnboundSlot(ticket=res, accepted_mono=now, deadline=deadline)
            )
            return True, "OK", sid, {"X-Qgw-Ticket": self._sign_ticket_token(meta)}

        return False, "unsupported_mechanism", "", {}

    def _deadline_for(self, now: float) -> float:
        ms = self.opts.auth_timeout_ms
        return float("inf") if ms is None else now + ms / 1000.0

    def _mark_ready(self, sess: ZmqPeerSession) -> None:
        if sess not in self._ready_set:
            self._ready_set.add(sess)
            self._ready_peers.append(sess)
            self._writer_wake.set()

    def _add_tombstone(self, ident: bytes, ticket_id: str, ticket: AdmissionTicket, fd: int | None) -> None:
        if ident in self._tombstones:
            self._tombstones.move_to_end(ident)
            return
        cap = getattr(self, "_tombstone_cap", None) or max(1, self.limiter.max_total)
        while len(self._tombstones) >= cap:
            old_ident, old_entry = self._tombstones.popitem(last=False)
            self._count("nb_zmq_tombstone_evicted_total")
            self._active_ticket_ids.discard(old_entry.ticket_id)
            if old_entry.fd is not None and self._fd_to_ident.get(old_entry.fd) == old_ident:
                self._fd_to_ident.pop(old_entry.fd, None)
                if old_entry.fd in self._open_fds:
                    self._retired_fds.add(old_entry.fd)
            if self._ident_to_fd.get(old_ident) == old_entry.fd:
                self._ident_to_fd.pop(old_ident, None)
            self.limiter.release(old_entry.ticket)
        self._active_ticket_ids.add(ticket_id)
        self._tombstones[ident] = _TombstoneEntry(ident=ident, ticket_id=ticket_id, ticket=ticket, fd=fd)

    def _finalize_session(self, sess: ZmqPeerSession, reason: str) -> None:
        ident = sess.ident
        if self._sessions.get(ident) is sess:
            del self._sessions[ident]
        if self._ident_gen.get(ident) == sess._conn_gen:
            self._ident_gen.pop(ident, None)
        self._staged_peers.discard(sess)
        self._ready_set.discard(sess)
        ticket = sess._ticket
        sess._ticket = None
        if not self._stopped:
            self._drain_monitor_now()
        fd = sess._src_fd if sess._src_fd is not None else self._ident_to_fd.get(ident)
        if sess._physically_disconnected or fd is None or fd not in self._open_fds:
            if self._ident_to_fd.get(ident) == fd:
                self._ident_to_fd.pop(ident, None)
            if fd is not None and self._fd_to_ident.get(fd) == ident:
                self._fd_to_ident.pop(fd, None)
            self._active_ticket_ids.discard(sess._ticket_id)
            if ticket is not None:
                self.limiter.release(ticket)
        elif ticket is not None:
            self._add_tombstone(ident, sess._ticket_id, ticket, fd)
        else:
            self._active_ticket_ids.discard(sess._ticket_id)
        sess._fire_disconnect(reason)

    def _total_unbound_slots(self) -> int:
        return sum(len(q) for q in self._unbound_slots.values())

    def _unbound_open_fds(self) -> int:
        return sum(1 for fd in self._open_fds if fd not in self._fd_to_ident and fd not in self._retired_fds)

    def _pop_slot_for_ip(
        self,
        ip: str,
        *,
        hint_acc: float | None = None,
        prefer_expired: bool | None = None,
    ) -> _UnboundSlot | None:
        q = self._unbound_slots.get(ip)
        if not q:
            return None
        if len(q) == 1:
            slot = q.popleft()
        else:
            best_idx = len(q) - 1
            best_key: tuple[int, float] | None = None
            for idx, s in enumerate(q):
                exp_mismatch = 0 if (prefer_expired is None or s.expired == prefer_expired) else 1
                dist = abs(s.accepted_mono - hint_acc) if hint_acc is not None else float(len(q) - 1 - idx)
                key = (exp_mismatch, dist)
                if best_key is None or key < best_key:
                    best_key = key
                    best_idx = idx
            slot = q[best_idx]
            del q[best_idx]
        if not q:
            self._unbound_slots.pop(ip, None)
        return slot

    def _reconcile_unbound(self, *, hint_ip: str | None = None, hint_acc: float | None = None) -> None:
        unbound_open = self._unbound_open_fds()
        if unbound_open == 0:
            for ip in list(self._unbound_slots.keys()):
                q = self._unbound_slots.pop(ip, None)
                if q:
                    while q:
                        self.limiter.release(q.popleft().ticket)
            return
        while self._total_unbound_slots() > unbound_open:
            if hint_ip is not None and self._unbound_slots.get(hint_ip):
                slot = self._pop_slot_for_ip(hint_ip, hint_acc=hint_acc)
                if slot is not None:
                    self.limiter.release(slot.ticket)
                continue
            non_empty = [ip for ip, q in self._unbound_slots.items() if q]
            if len(non_empty) == 1:
                slot = self._pop_slot_for_ip(non_empty[0], hint_acc=hint_acc)
                if slot is not None:
                    self.limiter.release(slot.ticket)
                continue
            # Multiple distinct source IPs hold unbound slots while unknown-IP fds stay open:
            # never fall back to stealing another live source's slot.
            break

    def _is_fresh_pending_ticket(self, parsed: _PendingTicket | None, frame_fd: int | None) -> bool:
        if parsed is None or parsed.ticket_id in self._active_ticket_ids:
            return False
        if frame_fd is not None and (
            frame_fd not in self._open_fds or frame_fd in self._fd_to_ident or frame_fd in self._retired_fds
        ):
            return False
        if max(self._clock.mono(), self._last_tick_mono) >= parsed.deadline:
            return False
        return bool(self._unbound_slots.get(parsed.peer_ip))

    def _handle_monitor_event(self, ev: Mapping[str, Any]) -> None:
        etype = ev["event"]
        val = int(ev["value"])
        if etype == zmq.EVENT_ACCEPTED:
            self._open_fds[val] = (peer_ip_for_fd(val, self.ep.host), self._clock.mono())
            self._retired_fds.discard(val)
        elif etype in _ZMQ_HS_FAILED_EVENTS:
            self._hs_failed_pending += 1
        elif etype == zmq.EVENT_DISCONNECTED:
            self._handle_fd_disconnected(val)

    def _drain_monitor_now(self) -> None:
        mon = self._mon
        if mon is None or self._draining_mon:
            return
        self._draining_mon = True
        try:
            while True:
                ev = sync_recv_monitor(mon)
                if ev is None:
                    break
                self._handle_monitor_event(ev)
        finally:
            self._draining_mon = False

    def _handle_fd_disconnected(self, fd: int) -> None:
        entry = self._open_fds.pop(fd, None)
        if fd in self._retired_fds:
            self._retired_fds.discard(fd)
            return
        ident = self._fd_to_ident.pop(fd, None)
        if ident is not None:
            if self._ident_to_fd.get(ident) == fd:
                self._ident_to_fd.pop(ident, None)
            sess = self._sessions.get(ident)
            if sess is not None and (sess._src_fd is None or sess._src_fd == fd):
                sess._physically_disconnected = True
                sess.close("eof")
                self._reconcile_unbound()
                return
            tomb = self._tombstones.get(ident)
            if tomb is not None and (tomb.fd is None or tomb.fd == fd):
                self._tombstones.pop(ident, None)
                self._active_ticket_ids.discard(tomb.ticket_id)
                self.limiter.release(tomb.ticket)
                self._reconcile_unbound()
                return
            self._reconcile_unbound()
            return
        if entry is None:
            # Ignore stray disconnect for an fd we never accepted.
            return
        peer_ip, fd_acc = entry
        if self._hs_failed_pending > 0:
            self._hs_failed_pending -= 1
            self._reconcile_unbound(hint_ip=peer_ip, hint_acc=fd_acc)
            return
        # Completed ZMTP/ZAP handshake disconnect on an fd that never sent a frame.
        if peer_ip is not None:
            slot = self._pop_slot_for_ip(peer_ip, hint_acc=fd_acc)
            if slot is not None:
                self.limiter.release(slot.ticket)
            self._reconcile_unbound(hint_ip=peer_ip, hint_acc=fd_acc)
        else:
            # When peer_ip_for_fd is unavailable, only reconcile unambiguous cases (0 open
            # unbound fds or a single source IP); never pop another live source's slot.
            self._reconcile_unbound(hint_acc=fd_acc)

    def _retire_replaced_ident(self, ident: bytes) -> None:
        """Retire a prior session or tombstone when libzmq delivers a new ZAP-admitted peer reusing ``ident``."""
        sess = self._sessions.get(ident)
        if sess is not None:
            old_fd = sess._src_fd if sess._src_fd is not None else self._ident_to_fd.get(ident)
            if old_fd is not None and self._fd_to_ident.get(old_fd) == ident:
                self._fd_to_ident.pop(old_fd, None)
                if old_fd in self._open_fds:
                    self._retired_fds.add(old_fd)
            if self._ident_to_fd.get(ident) == old_fd:
                self._ident_to_fd.pop(ident, None)
            sess._physically_disconnected = True
            sess.close("eof")
            return
        tomb = self._tombstones.pop(ident, None)
        if tomb is not None:
            self._active_ticket_ids.discard(tomb.ticket_id)
            if tomb.fd is not None and self._fd_to_ident.get(tomb.fd) == ident:
                self._fd_to_ident.pop(tomb.fd, None)
                if tomb.fd in self._open_fds:
                    self._retired_fds.add(tomb.fd)
            if self._ident_to_fd.get(ident) == tomb.fd:
                self._ident_to_fd.pop(ident, None)
            self.limiter.release(tomb.ticket)

    async def _recv_loop(self) -> None:
        sock = self._router
        if sock is None:
            return
        try:
            while not self._stopped and not self._stopping:
                frames, excess = await _recv_bounded_multipart(sock, max_parts=2)
                if not frames or self._stopping:
                    continue
                self._drain_monitor_now()
                ident = frames[0].bytes
                meta_frame = frames[1] if len(frames) >= 2 else frames[0]
                frame_fd = safe_srcfd(meta_frame)
                if frame_fd is not None and frame_fd in self._retired_fds:
                    self._count("nb_zmq_tombstone_dropped_total")
                    continue
                parsed_ticket = self._verify_ticket_token(_safe_prop(meta_frame, "X-Qgw-Ticket"))
                frame_ticket_id = parsed_ticket.ticket_id if parsed_ticket is not None else None

                tomb = self._tombstones.get(ident)
                if tomb is not None:
                    if frame_ticket_id == tomb.ticket_id and (
                        tomb.fd is None or frame_fd is None or frame_fd == tomb.fd
                    ):
                        self._count("nb_zmq_tombstone_dropped_total")
                        continue
                    if self._is_fresh_pending_ticket(parsed_ticket, frame_fd):
                        self._retire_replaced_ident(ident)
                    else:
                        self._count("nb_zmq_tombstone_dropped_total")
                        continue

                sess = self._sessions.get(ident)
                if sess is not None and (
                    frame_ticket_id != sess._ticket_id
                    or (sess._src_fd is not None and frame_fd is not None and frame_fd != sess._src_fd)
                ):
                    if self._is_fresh_pending_ticket(parsed_ticket, frame_fd):
                        self._retire_replaced_ident(ident)
                        sess = None
                    else:
                        self._count("nb_zmq_tombstone_dropped_total")
                        continue

                if sess is None:
                    sess = self._accept_first_frame(ident, frames, parsed_ticket, frame_fd)
                    if sess is None:
                        continue
                    if not excess and len(frames) == 2 and frames[1].bytes == _ZMQ_OPEN_FRAME:
                        continue

                if excess or len(frames) != 2:
                    self._handle_bad_frame(sess)
                    continue
                payload_frame = frames[1]
                payload_len = len(payload_frame)
                if payload_len == 0 or payload_len > sess.max_frame_bytes:
                    self._handle_bad_frame(sess)
                    continue

                sess.enqueue_inbound(payload_frame.bytes)
        except asyncio.CancelledError:
            pass
        except zmq.ZMQError as exc:
            if exc.errno != zmq.ETERM and not self._stopped:
                log.exception("zmq_nb recv loop error")
        except Exception as exc:
            if not self._stopped and not is_proactor_loop_error(exc):
                log.exception("zmq_nb recv loop unexpected error")

    def _accept_first_frame(
        self,
        ident: bytes,
        frames: list[zmq.Frame],
        parsed: _PendingTicket | None,
        src_fd: int | None,
    ) -> ZmqPeerSession | None:
        if parsed is None or parsed.ticket_id in self._active_ticket_ids:
            return None
        if src_fd is not None and (
            src_fd not in self._open_fds or src_fd in self._fd_to_ident or src_fd in self._retired_fds
        ):
            return None
        meta_frame = frames[1] if len(frames) >= 2 else frames[0]

        if max(self._clock.mono(), self._last_tick_mono) >= parsed.deadline:
            # Silent peer timed out before sending its first frame; claim its unbound slot and bind
            # its fd into tombstones so the ticket stays occupied until actual TCP disconnect.
            slot = self._pop_slot_for_ip(parsed.peer_ip, hint_acc=parsed.accepted_mono, prefer_expired=True)
            if slot is not None:
                if src_fd is not None and src_fd in self._open_fds:
                    self._fd_to_ident[src_fd] = ident
                    self._ident_to_fd[ident] = src_fd
                    cur_ip, cur_acc = self._open_fds[src_fd]
                    if cur_ip is None:
                        self._open_fds[src_fd] = (parsed.peer_ip, cur_acc)
                    self._add_tombstone(ident, parsed.ticket_id, slot.ticket, src_fd)
                else:
                    self.limiter.release(slot.ticket)
                self._reconcile_unbound()
            self._count("nb_zmq_tombstone_dropped_total")
            return None

        slot = self._pop_slot_for_ip(parsed.peer_ip, hint_acc=parsed.accepted_mono, prefer_expired=False)
        if slot is None:
            return None

        if src_fd is not None:
            self._fd_to_ident[src_fd] = ident
            self._ident_to_fd[ident] = src_fd
            cur_ip, cur_acc = self._open_fds[src_fd]
            if cur_ip is None:
                self._open_fds[src_fd] = (parsed.peer_ip, cur_acc)
        self._active_ticket_ids.add(parsed.ticket_id)
        self._reconcile_unbound()

        peer_addr = _safe_prop(meta_frame, "Peer-Address") or parsed.peer_ip
        peer_ip = normalize_ip(peer_addr)
        user_id = _safe_prop(meta_frame, "User-Id") or parsed.strategy_id

        sec = SessionSecurity(
            transport="zmq+tcp",
            encrypted=self._curve_enabled,
            local_ipc=False,
            loopback=is_loopback_ip(peer_ip),
            effective_ip=peer_ip,
            cb_type="qgw-curve-server-key" if self._curve_enabled else "none",
            cb_candidates=(self._server_pub_raw,) if self._curve_enabled else (),
            limiter_key=peer_ip,
            curve_client_key=parsed.curve_client_key,
            curve_strategy_id=user_id,
        )
        self._conn_gen += 1
        conn_gen = self._conn_gen
        sess = ZmqPeerSession(
            ident=ident,
            server=self,
            opts=self.opts,
            limiter=self.limiter,
            ticket=slot.ticket,
            security=sec,
            accepted_mono=parsed.accepted_mono,
            ticket_id=parsed.ticket_id,
            src_fd=src_fd,
            local_ip=_local_ip_for_fd(src_fd, self.ep.host),
            conn_gen=conn_gen,
        )
        self._sessions[ident] = sess
        self._ident_gen[ident] = conn_gen
        self.handler.on_connect(sess)
        return sess

    def _handle_bad_frame(self, sess: ZmqPeerSession) -> None:
        if not sess._authenticated and hasattr(self.handler, "hub"):
            # Let NorthboundHub._on_preauth_frame emit auth_fail{E_BAD_FRAME}, record once, and close.
            sess.enqueue_inbound(b"")
        else:
            sess.close("bad_frame")

    def _flush_session_once(self, sess: ZmqPeerSession) -> bool:
        """Attempt nonblocking send of staged / queued frames for ``sess``. Returns True if staged blocked."""
        sock = self._router
        if sock is None:
            return False
        self._drain_monitor_now()
        # Outbound routing_id / fd generation fence: never send stale session frames onto a reused routing_id.
        if (
            self._sessions.get(sess.ident) is not sess
            or self._ident_gen.get(sess.ident) != sess._conn_gen
            or sess._physically_disconnected
            or (sess._src_fd is not None and sess._src_fd not in self._open_fds)
        ):
            self._staged_peers.discard(sess)
            if sess._draining:
                sess._finish_close()
            return False
        now = self._clock.mono()

        if sess.staged is not None:
            try:
                sess._write_frame(sess.staged)
                sess.frames_out += 1
                sess.bytes_out += len(sess.staged)
                sess.staged = None
                sess.backoff.reset()
                sess._notify_hi_waiters()
            except zmq.Again:
                sess.blocked_until = now + sess.backoff.next_delay()
                self._staged_peers.add(sess)
                return True
            except zmq.ZMQError:
                sess._physically_disconnected = True
                sess.close("eof")
                return False

        while True:
            frame = sess._sched.pop_hi()
            if frame is None:
                break
            try:
                sess._write_frame(frame)
                sess.frames_out += 1
                sess.bytes_out += len(frame)
                sess._notify_hi_waiters()
            except zmq.Again:
                sess.staged = frame
                sess.blocked_until = now + sess.backoff.next_delay()
                self._staged_peers.add(sess)
                return True
            except zmq.ZMQError:
                sess._physically_disconnected = True
                sess.close("eof")
                return False

        self._staged_peers.discard(sess)
        if sess._draining:
            try:
                self._last_terminal_flushed_t = asyncio.get_running_loop().time()
            except RuntimeError:
                pass
            sess._finish_close()
            return False

        if now >= sess.lo_cooldown_until:
            while sess._sched.lo:
                lo_key, lo_frame = next(iter(sess._sched.lo.items()))
                try:
                    sess._write_frame(lo_frame)
                    sess._sched.lo.pop(lo_key, None)
                    sess.frames_out += 1
                    sess.bytes_out += len(lo_frame)
                except zmq.Again:
                    sess.lo_cooldown_until = now + 0.005
                    self._staged_peers.add(sess)
                    break
                except zmq.ZMQError:
                    sess._physically_disconnected = True
                    sess.close("eof")
                    return False
        elif sess._sched.has_lo():
            self._staged_peers.add(sess)
        return False

    async def _writer_loop(self) -> None:
        try:
            while not self._stopped:
                self._writer_wake.clear()
                progressed = False
                while self._ready_peers:
                    sess = self._ready_peers.popleft()
                    self._ready_set.discard(sess)
                    if sess._closed and not sess._draining:
                        continue
                    blocked = self._flush_session_once(sess)
                    if not blocked:
                        progressed = True

                for sess in list(self._staged_peers):
                    if sess._closed and not sess._draining:
                        self._staged_peers.discard(sess)
                        continue
                    blocked = self._flush_session_once(sess)
                    if not blocked and sess not in self._staged_peers and not sess._sched.has_lo():
                        progressed = True
                    elif not blocked and not sess._sched.has_lo():
                        self._staged_peers.discard(sess)
                        progressed = True

                if self._ready_peers:
                    continue
                if self._staged_peers:
                    now = self._clock.mono()
                    next_due = min(max(0.0005, s.blocked_until - now) for s in self._staged_peers)
                    delay = min(0.005, max(0.0005, next_due if not progressed else 0.0005))
                    try:
                        await asyncio.wait_for(self._writer_wake.wait(), timeout=delay)
                    except asyncio.TimeoutError:
                        pass
                else:
                    await self._writer_wake.wait()
        except asyncio.CancelledError:
            pass
        except Exception:
            if not self._stopped:
                log.exception("zmq_nb writer loop error")

    def tick(self, now_mono: float) -> None:
        self._drain_monitor_now()
        if now_mono > self._last_tick_mono:
            self._last_tick_mono = now_mono
        for q in self._unbound_slots.values():
            for slot in q:
                if not slot.expired and now_mono >= slot.deadline:
                    # Keep the admission ticket held until actual TCP disconnect (spec: 票据恰好一次释放).
                    slot.expired = True
                    self._count("nb_preauth_timeout_total{transport=zmq+tcp}")
        if self._staged_peers or self._ready_peers:
            for sess in list(self._staged_peers):
                self._mark_ready(sess)
            self._writer_wake.set()
        self.limiter.tick()

    async def stop(self, grace_s: float = 1.0) -> None:
        if self._stopped:
            return
        self._stopping = True
        for sess in list(self._sessions.values()):
            if not sess._closed:
                sess.close("server_stop")

        if grace_s > 0.0 and self._router is not None:
            loop = asyncio.get_running_loop()
            deadline = loop.time() + grace_s
            for sess in list(self._sessions.values()):
                if sess._draining:
                    self._mark_ready(sess)
            self._writer_wake.set()
            while any(s._draining for s in self._sessions.values()):
                remaining = deadline - loop.time()
                if remaining <= 0.0:
                    break
                await asyncio.sleep(min(0.005, remaining))
            # Give libzmq's I/O thread a bounded flush window to push flushed bye frames onto TCP.
            self._drain_monitor_now()
            if (
                self._last_terminal_flushed_t > 0.0
                and (loop.time() - self._last_terminal_flushed_t) < 0.5
                and self._open_fds
            ):
                wire_deadline = min(deadline, loop.time() + 0.05)
                while self._open_fds and loop.time() < wire_deadline:
                    await asyncio.sleep(min(0.005, max(0.0, wire_deadline - loop.time())))
                    self._drain_monitor_now()

        self._stopped = True
        self._writer_wake.set()
        for sess in list(self._sessions.values()):
            sess._finish_close()
        tasks = [t for t in (self._recv_task, self._writer_task) if t is not None and not t.done()]
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

        if self._mon_fd is not None and self._mon_loop is not None:
            try:
                self._mon_loop.remove_reader(self._mon_fd)
            except Exception:
                pass
            self._mon_fd = None
            self._mon_loop = None

        for q in self._unbound_slots.values():
            while q:
                self.limiter.release(q.popleft().ticket)
        self._unbound_slots.clear()
        self._active_ticket_ids.clear()
        while self._tombstones:
            _ident, tomb = self._tombstones.popitem(last=False)
            self.limiter.release(tomb.ticket)
        self._fd_to_ident.clear()
        self._ident_to_fd.clear()
        self._ident_gen.clear()
        self._open_fds.clear()
        self._retired_fds.clear()

        mon, self._mon = self._mon, None
        safe_close_socket(mon)
        router, self._router = self._router, None
        safe_close_socket(router)
        if self._hub is not None:
            self._hub.unregister_domain(self._domain)
            await self._hub.release()
            self._hub = None


def _safe_prop(frame: zmq.Frame, key: str) -> str | None:
    try:
        val = frame.get(key)
    except zmq.ZMQError:
        return None
    if isinstance(val, bytes):
        return val.decode("utf-8", "replace")
    return str(val) if val is not None else None


class ZmqClientTransport(ClientTransport):
    """Northbound ``zmq+tcp://`` DEALER client transport."""

    def __init__(
        self,
        ep: Endpoint,
        opts: TransportOptions,
        handler: ClientHandler,
        *,
        clock: Clock | None = None,
    ) -> None:
        self._ep = ep
        self._opts = opts
        self._handler = handler
        self._clock = clock or SystemClock()
        self._zmq_cli = opts.zmq_client or ZmqClientSettings()

        self._ctx: zmq.asyncio.Context | None = None
        self._dealer: zmq.asyncio.Socket | None = None
        self._mon: zmq.asyncio.Socket | None = None
        self._recv_task: asyncio.Task[None] | None = None
        self._writer_task: asyncio.Task[None] | None = None
        self._mon_task: asyncio.Task[None] | None = None

        self._closed = False
        self._connected = False
        self._paused = False
        self._resume_evt = asyncio.Event()
        self._resume_evt.set()
        self._inbox: deque[bytes] = deque()
        self._dispatch_scheduled = False
        self._frames_budget = opts.inbound_frames_per_turn
        self._bytes_budget = opts.inbound_bytes_per_turn
        self._sched = DualPriorityScheduler(
            hi_max_bytes=opts.hi_queue_max_bytes,
            lo_max_keys=opts.lo_max_keys,
            wake=lambda: self._writer_wake.set(),
        )
        self._writer_wake = asyncio.Event()
        self._hi_waiters: list[tuple[int, asyncio.Future[None]]] = []
        self._close_reason = ""
        self._server_pub_raw: bytes = b""
        self._curve_enabled = bool(self._zmq_cli.server_public_key)

    @property
    def closed(self) -> bool:
        return self._closed

    def security(self) -> SessionSecurity:
        ip = normalize_ip(self._ep.host)
        return SessionSecurity(
            transport="zmq+tcp",
            encrypted=self._curve_enabled,
            loopback=is_loopback_ip(ip),
            effective_ip=ip,
            cb_type="qgw-curve-server-key" if self._curve_enabled else "none",
            cb_candidates=(self._server_pub_raw,) if self._curve_enabled else (),
        )

    async def connect(self, timeout_s: float) -> None:
        if self._closed:
            raise SessionClosed(self._close_reason or "closed")
        loop = asyncio.get_running_loop()
        ensure_zmq_loop_supported(loop)
        ctx = zmq.asyncio.Context()
        self._ctx = ctx
        try:
            sock = ctx.socket(zmq.DEALER)
            self._dealer = sock
            sock.setsockopt(zmq.LINGER, 0)
            sock.setsockopt(zmq.RECONNECT_IVL, -1)
            sock.setsockopt(zmq.MAXMSGSIZE, self._opts.max_frame_bytes)
            sock.setsockopt(zmq.SNDHWM, self._zmq_cli.sndhwm)
            sock.setsockopt(zmq.RCVHWM, self._zmq_cli.rcvhwm)
            _configure_zmtp_heartbeat(sock, self._zmq_cli.heartbeat_ivl_ms, self._zmq_cli.hb_timeout_ms)

            if self._curve_enabled:
                if not zmq.has("curve"):
                    raise ConfigError("libzmq was built without CURVE support")
                assert self._zmq_cli.server_public_key is not None
                srv_z85, srv_raw = _decode_z85_32(self._zmq_cli.server_public_key, label="zmq.server_public_key")
                self._server_pub_raw = srv_raw
                if self._zmq_cli.public_key and self._zmq_cli.secret_key:
                    cli_pub_z85, _ = _decode_z85_32(self._zmq_cli.public_key, label="zmq.public_key")
                    cli_sec_z85, _ = _decode_z85_32(self._zmq_cli.secret_key, label="zmq.secret_key")
                elif self._zmq_cli.public_key_file and self._zmq_cli.secret_key_file:
                    cli_pub_z85, _ = load_curve_key(
                        self._zmq_cli.public_key_file, is_secret=False, label="zmq.public_key_file"
                    )
                    cli_sec_z85, _ = load_curve_key(
                        self._zmq_cli.secret_key_file, is_secret=True, label="zmq.secret_key_file"
                    )
                else:
                    pub_b, sec_b = zmq.curve_keypair()
                    cli_pub_z85, cli_sec_z85 = pub_b.decode("ascii"), sec_b.decode("ascii")
                sock.setsockopt(zmq.CURVE_SERVERKEY, srv_z85.encode("ascii"))
                sock.setsockopt(zmq.CURVE_PUBLICKEY, cli_pub_z85.encode("ascii"))
                sock.setsockopt(zmq.CURVE_SECRETKEY, cli_sec_z85.encode("ascii"))

            if ":" in self._ep.host:
                sock.setsockopt(zmq.IPV6, 1)

            mon_mask = (
                zmq.EVENT_HANDSHAKE_SUCCEEDED
                | zmq.EVENT_HANDSHAKE_FAILED_NO_DETAIL
                | zmq.EVENT_HANDSHAKE_FAILED_PROTOCOL
                | zmq.EVENT_HANDSHAKE_FAILED_AUTH
                | zmq.EVENT_DISCONNECTED
                | zmq.EVENT_CLOSED
            )
            mon = sock.get_monitor_socket(mon_mask)
            self._mon = mon
            sock.connect(f"tcp://{self._ep.url_host}:{self._ep.port}")
            deadline = self._clock.mono() + timeout_s
            while True:
                remaining = deadline - self._clock.mono()
                if remaining <= 0:
                    raise TimeoutError("ZMQ connect timed out")
                ev = parse_monitor_message(await asyncio.wait_for(mon.recv_multipart(), timeout=remaining))
                etype = ev["event"]
                if etype == zmq.EVENT_HANDSHAKE_SUCCEEDED:
                    break
                if etype in (
                    zmq.EVENT_HANDSHAKE_FAILED_NO_DETAIL,
                    zmq.EVENT_HANDSHAKE_FAILED_PROTOCOL,
                    zmq.EVENT_HANDSHAKE_FAILED_AUTH,
                    zmq.EVENT_DISCONNECTED,
                    zmq.EVENT_CLOSED,
                ):
                    raise ConnectionError(f"ZMQ handshake failed (event={etype})")
            await sock.send(_ZMQ_OPEN_FRAME)
        except BaseException as exc:
            self._cleanup_sockets()
            if is_proactor_loop_error(exc):
                raise ConfigError(
                    "ZMQ transport requires a Selector-compatible event loop (ProactorEventLoop is unsupported)"
                ) from None
            raise

        self._connected = True
        self._recv_task = loop.create_task(self._recv_loop(), name="nb-zmq-cli-recv")
        self._writer_task = loop.create_task(self._writer_loop(), name="nb-zmq-cli-writer")
        self._mon_task = loop.create_task(self._monitor_loop(), name="nb-zmq-cli-mon")

    def send(
        self,
        frame: bytes,
        prio: Prio = Prio.HI,
        coalesce_key: str | None = None,
    ) -> bool:
        if self._closed or not self._connected:
            return False
        if prio is Prio.HI:
            ok = self._sched.push_hi(frame)
            if not ok:
                self.close("slow_consumer")
                return False
            return True
        if coalesce_key is None:
            raise ValueError("LO frame requires coalesce_key")
        self._sched.push_lo(coalesce_key, frame)
        return True

    def pause_reading(self) -> None:
        if not self._closed:
            self._paused = True
            self._resume_evt.clear()

    def resume_reading(self) -> None:
        if not self._closed and self._paused:
            self._paused = False
            self._resume_evt.set()
            if self._inbox and not self._dispatch_scheduled:
                self._dispatch_scheduled = True
                asyncio.get_running_loop().call_soon(self._drain_inbox)

    def _drain_inbox(self) -> None:
        self._dispatch_scheduled = False
        if self._closed or self._paused:
            return
        f_budget = self._frames_budget
        b_budget = self._bytes_budget
        frames_done = 0
        bytes_done = 0
        while self._inbox and not self._closed and not self._paused:
            frame = self._inbox[0]
            if frames_done > 0:
                if f_budget is not None and frames_done >= f_budget:
                    break
                if b_budget is not None and bytes_done + len(frame) > b_budget:
                    break
            self._inbox.popleft()
            frames_done += 1
            bytes_done += len(frame)
            self._handler.on_frame(frame)
        if self._inbox and not self._closed and not self._paused and not self._dispatch_scheduled:
            self._dispatch_scheduled = True
            asyncio.get_running_loop().call_soon(self._drain_inbox)

    async def _recv_loop(self) -> None:
        sock = self._dealer
        if sock is None:
            return
        try:
            while not self._closed:
                if self._paused:
                    await self._resume_evt.wait()
                    continue
                frames, excess = await _recv_bounded_multipart(sock, max_parts=1)
                if excess or len(frames) != 1 or len(frames[0]) == 0 or len(frames[0]) > self._opts.max_frame_bytes:
                    self.close("bad_frame")
                    return
                payload = frames[0].bytes
                if self._frames_budget is None and self._bytes_budget is None and not self._inbox and not self._paused:
                    self._handler.on_frame(payload)
                else:
                    self._inbox.append(payload)
                    if not self._paused and not self._dispatch_scheduled:
                        self._dispatch_scheduled = True
                        asyncio.get_running_loop().call_soon(self._drain_inbox)
        except asyncio.CancelledError:
            pass
        except zmq.ZMQError as exc:
            if exc.errno != zmq.ETERM and not self._closed:
                self.close("eof")

    async def _writer_loop(self) -> None:
        sock = self._dealer
        if sock is None:
            return
        lo_cooldown_until = 0.0
        try:
            while not self._closed:
                self._writer_wake.clear()
                progressed = False
                while not self._closed:
                    hi = self._sched.pop_hi()
                    if hi is None:
                        break
                    try:
                        zmq.Socket.send(sock, hi, flags=zmq.NOBLOCK)
                    except zmq.Again:
                        await sock.send(hi)
                    self._notify_hi_waiters()
                    progressed = True

                if self._closed:
                    break

                now = self._clock.mono()
                if not self._sched.has_hi() and self._sched.lo and now >= lo_cooldown_until:
                    while self._sched.lo and not self._sched.has_hi() and not self._closed:
                        lo_key, lo_frame = next(iter(self._sched.lo.items()))
                        try:
                            zmq.Socket.send(sock, lo_frame, flags=zmq.NOBLOCK)
                            self._sched.lo.pop(lo_key, None)
                            progressed = True
                        except zmq.Again:
                            lo_cooldown_until = now + 0.005
                            break

                if self._sched.has_hi():
                    continue
                if self._sched.lo:
                    delay = max(0.0005, lo_cooldown_until - self._clock.mono()) if not progressed else 0.0005
                    try:
                        await asyncio.wait_for(self._writer_wake.wait(), timeout=min(0.005, delay))
                    except asyncio.TimeoutError:
                        pass
                else:
                    await self._writer_wake.wait()
        except asyncio.CancelledError:
            pass
        except zmq.ZMQError as exc:
            if exc.errno != zmq.ETERM and not self._closed:
                self.close("eof")

    async def _monitor_loop(self) -> None:
        mon = self._mon
        if mon is None:
            return
        try:
            while not self._closed:
                ev = parse_monitor_message(await mon.recv_multipart())
                if ev["event"] in (zmq.EVENT_DISCONNECTED, zmq.EVENT_CLOSED):
                    self.close("eof")
                    return
        except asyncio.CancelledError:
            pass
        except zmq.ZMQError:
            if not self._closed:
                self.close("eof")

    def hi_backlog_bytes(self) -> int:
        return self._sched.hi_bytes

    async def wait_hi_below(self, nbytes: int) -> None:
        if self._closed:
            raise SessionClosed(self._close_reason or "closed")
        if self._sched.hi_bytes < nbytes:
            return
        fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._hi_waiters.append((nbytes, fut))
        await fut

    def _notify_hi_waiters(self) -> None:
        if not self._hi_waiters:
            return
        keep: list[tuple[int, asyncio.Future[None]]] = []
        for threshold, fut in self._hi_waiters:
            if fut.done():
                continue
            if self._sched.hi_bytes < threshold:
                fut.set_result(None)
            else:
                keep.append((threshold, fut))
        self._hi_waiters = keep

    def _cleanup_sockets(self) -> None:
        for sock_attr in ("_mon", "_dealer"):
            s = getattr(self, sock_attr)
            if s is not None:
                setattr(self, sock_attr, None)
                safe_close_socket(s)
        if self._ctx is not None:
            ctx = self._ctx
            self._ctx = None
            safe_destroy_context(ctx)

    def close(self, reason: str) -> None:
        if self._closed:
            return
        self._closed = True
        self._close_reason = reason
        self._inbox.clear()
        self._resume_evt.set()
        self._writer_wake.set()
        exc = SessionClosed(reason)
        for _th, fut in self._hi_waiters:
            if not fut.done():
                fut.set_exception(exc)
        self._hi_waiters.clear()

        cur = None
        try:
            cur = asyncio.current_task()
        except RuntimeError:
            pass
        tasks = [t for t in (self._recv_task, self._writer_task, self._mon_task) if t is not None and not t.done()]
        for t in tasks:
            if t is not cur:
                t.cancel()
        for sock_attr in ("_mon", "_dealer"):
            s = getattr(self, sock_attr)
            if s is not None:
                setattr(self, sock_attr, None)
                safe_close_socket(s)
        ctx = self._ctx
        self._ctx = None
        if ctx is not None:
            pending = [t for t in tasks if not t.done()]
            if not pending:
                safe_destroy_context(ctx)
            else:
                remaining = len(pending)

                def _on_done(_t: asyncio.Task[None]) -> None:
                    nonlocal remaining
                    remaining -= 1
                    if remaining <= 0:
                        safe_destroy_context(ctx)

                for t in pending:
                    t.add_done_callback(_on_done)
        self._handler.on_disconnect(reason)
