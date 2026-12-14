"""Async TCP-family ServerTransport/ClientTransport with single-wake dual-priority writer (§3.5, §3.9, §3.11).

``TcpPeerSession`` is the shared session engine for ``tcp``/``tls``/``unix``/``npipe`` (length-prefixed frames)
and the base of ``WsPeerSession``: inbound bytes go through ``_on_bytes()``, outbound frames through
``_wire_bytes()``, so HI/LO scheduling, write watermarks, slow-consumer handling, per-turn inbound budgets
(D16) and ordered graceful close (D4) are implemented once.

TLS listeners never hand a business session to ``loop.start_tls()``: ``_TlsAcceptGate`` owns the admission
ticket, buffers early decrypted bytes, checks deadline/ALPN/revocation and only then hands the SSL transport
over to the session and replays the buffered bytes in order (design D5).
"""

from __future__ import annotations

import asyncio
import logging
import socket
import ssl
import struct
import uuid
from collections import deque
from collections.abc import Awaitable, Callable, Iterable
from typing import Any, cast

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.constants import NB_ALPN_TLS
from qmt_gateway.errors import ConfigError, SessionClosed
from qmt_gateway.transport.framing import FrameDecoder, FrameError
from qmt_gateway.transport.limits import AdmissionTicket, ConnectionLimiter
from qmt_gateway.transport.sched import DualPriorityScheduler
from qmt_gateway.transport.sockopts import apply_listen_sockopts, apply_tcp_sockopts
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
    is_loopback_ip,
    normalize_ip,
)
from qmt_gateway.transport.tls import (
    CB_TYPE_CERT_SHA256,
    TlsContextHolder,
    TlsSnapshot,
    build_client_context,
    cert_der_sha256,
    verify_server_peer,
)

log = logging.getLogger("qmt_gateway.transport.tcp")
_LEN = struct.Struct(">I")
# Always aborted (no flush): the peer is not reading / is flooding.
_ABORT_REASONS = frozenset({"slow_consumer", "flood"})
# Phase 1 (Agent link) reasons aborted when no terminal frame is given.
_LEGACY_ABORT_REASONS = frozenset({"slow_consumer", "bad_frame", "auth_timeout"})
_MIN_HANDSHAKE_TIMEOUT_S = 0.05
# A start_tls ConnectionAbortedError raised this close to ssl_handshake_timeout is that timeout firing.
_RT_TIMEOUT_SLACK_S = 0.01
_HTTP11 = "http/1.1"

StartTls = Callable[..., Awaitable[Any]]


def _feed_protocol(proto: Any, data: bytes) -> None:
    """Deliver bytes to a (buffered or plain) protocol exactly as a transport read would."""
    if not hasattr(proto, "get_buffer"):
        proto.data_received(data)
        return
    view = memoryview(data)
    while view:
        buf = proto.get_buffer(len(view))
        n = min(len(buf), len(view))
        if n <= 0:
            raise RuntimeError("protocol returned an empty read buffer")
        buf[:n] = view[:n]
        proto.buffer_updated(n)
        view = view[n:]


def _sock_is_inet(sock: Any) -> bool:
    family = getattr(sock, "family", None)
    return family in (socket.AF_INET, socket.AF_INET6)


def _apply_sockopts(sock: Any, opts: TransportOptions) -> None:
    apply_tcp_sockopts(
        sock,
        sndbuf=opts.sndbuf,
        keepalive_idle_s=opts.keepalive_idle_s,
        keepalive_intvl_s=opts.keepalive_intvl_s,
        keepalive_cnt=opts.keepalive_cnt,
        tcp_user_timeout_ms=opts.tcp_user_timeout_ms,
    )


def _peer_ip(tr: asyncio.BaseTransport) -> str:
    peername = tr.get_extra_info("peername")
    if isinstance(peername, tuple) and len(peername) >= 1:
        return normalize_ip(str(peername[0]))
    return "0.0.0.0"


def _write_buffer_limits(opts: TransportOptions) -> tuple[int, int]:
    """Return (high, low) so asyncio transports (which pause at size > high) pause at >= watermark.

    Aligns TCP flow control with ``_NpipeStreamTransport._maybe_pause_protocol`` (``npipe.py``):
    the writer only drains LO while ``buffered < lo_write_watermark`` (and HI while ``< hi_write_watermark``),
    so filling the buffer to the exact watermark must pause the protocol to guarantee ``resume_writing``.
    """
    if opts.lo_write_watermark <= 0:
        raise ValueError(f"lo_write_watermark must be > 0, got {opts.lo_write_watermark!r}")
    if opts.hi_write_watermark <= 0:
        raise ValueError(f"hi_write_watermark must be > 0, got {opts.hi_write_watermark!r}")
    high = min(opts.lo_write_watermark, opts.hi_write_watermark) - 1
    low = min(high, max(1, opts.lo_write_watermark // 4))
    return high, low


async def _quiesce_accepts(server: asyncio.AbstractServer) -> None:
    """Stop taking connections off the listening sockets, then give accepts already taken one loop turn to attach.

    The selector loops hand every accepted socket to a task whose transport attaches to the server; once
    ``Server.close()`` ran that attach fails and the accepted socket leaks (open, silent) until the GC finds it.
    Connections still in the kernel backlog are reset when ``close()`` closes the listening socket. The reader removal
    is a no-op where the loop does not register its listeners as readers (uvloop)."""
    loop = asyncio.get_running_loop()
    for sock in getattr(server, "sockets", None) or ():
        try:
            loop.remove_reader(sock.fileno())
        except (NotImplementedError, RuntimeError, ValueError, OSError):
            pass
    await asyncio.sleep(0)


async def _wait_server_closed(server: asyncio.AbstractServer) -> None:
    """After ``close()``: wait for the connections still attached to a CPython ``Server`` too (the 3.12.1+ meaning of
    ``wait_closed()``). CPython 3.11's ``wait_closed()`` returns at once once ``close()`` ran, which would skip the
    drain-then-abort step of :meth:`TcpServerTransport.stop`. Servers without that state (uvloop) keep their own."""
    waiters = getattr(server, "_waiters", None)
    if isinstance(waiters, list):
        waiter = asyncio.get_running_loop().create_future()
        waiters.append(waiter)  # resolved by Server._wakeup() once closed and the last connection detached
        await waiter
        return
    await server.wait_closed()


class TcpPeerSession(PeerSession, asyncio.Protocol):
    """Single TCP-family connection managed on the asyncio event loop thread."""

    graceful_on_error = False  # WS: protocol errors still flush and send a Close frame

    def __init__(
        self,
        opts: TransportOptions,
        handler: ServerHandler,
        limiter: ConnectionLimiter,
        on_session_closed: Callable[[TcpPeerSession], None] | None = None,
        *,
        server: TcpServerTransport | None = None,
        on_admitted: Callable[[TcpPeerSession], None] | None = None,
        clock: Clock | None = None,
    ) -> None:
        self._write_limits = _write_buffer_limits(opts)
        self._opts = opts
        self._handler = handler
        self._limiter = limiter
        self._on_session_closed = on_session_closed
        self._server = server
        self._on_admitted_cb = on_admitted
        self._clock = clock or (server._clock if server is not None else SystemClock())

        self.transport_name: str = server.ep.scheme if server is not None else "tcp"
        self.peer_id: str = f"{self.transport_name}-{uuid.uuid4().hex[:12]}"
        self.remote_ip: str = "0.0.0.0"
        self.accepted_mono: float = 0.0
        self.auth_fail_recorded: bool = False

        self._transport: asyncio.Transport | None = None
        self._decoder = FrameDecoder(opts.preauth_max_frame_bytes)
        self._writer_wake = asyncio.Event()
        self._sched = DualPriorityScheduler(
            hi_max_bytes=opts.hi_queue_max_bytes,
            lo_max_keys=opts.lo_max_keys,
            wake=self._writer_wake.set,
        )
        self._writer_task: asyncio.Task[None] | None = None
        self._ticket: AdmissionTicket | None = None
        self._security: SessionSecurity | None = None
        self._preassigned: tuple[AdmissionTicket, float, SessionSecurity, str] | None = None
        self._closed: bool = False
        self._admitted: bool = False
        self._authenticated: bool = False
        self._handler_connected: bool = False
        self._disconnect_fired: bool = False
        self._lost: bool = False
        self._draining: bool = False
        self._flush_timer: asyncio.TimerHandle | None = None
        self._close_reason: str = "eof"
        self._hi_waiters: list[tuple[int, asyncio.Future[None]]] = []

        # Inbound work budget (None = Agent link: dispatch everything immediately).
        self._frames_budget = opts.inbound_frames_per_turn
        self._bytes_budget = opts.inbound_bytes_per_turn
        self._graceful_mode = opts.auth_timeout_ms is not None
        self._inbox: deque[Any] = deque()
        self._dispatch_scheduled = False
        self._user_paused = False
        self._budget_paused = False
        self._close_paused = False
        self._reading_paused = False

        self._frames_in: int = 0
        self._frames_out: int = 0
        self._bytes_in: int = 0
        self._bytes_out: int = 0

    # ------------------------------------------------------------------ admission & lifecycle

    def preassign(self, ticket: AdmissionTicket, accepted_mono: float, security: SessionSecurity, ip: str) -> None:
        """TLS gate hand-off: the session inherits the gate's ticket instead of admitting again."""
        self._preassigned = (ticket, accepted_mono, security, ip)

    def _admission_key(self, tr: asyncio.Transport) -> tuple[str, bool] | None:
        """(limiter key, trusted-proxy exempt) or None to refuse before admission (not counted)."""
        return self.remote_ip, False

    def _build_security(self, tr: asyncio.Transport) -> SessionSecurity:
        return SessionSecurity(
            transport=self.transport_name,
            loopback=is_loopback_ip(self.remote_ip),
            effective_ip=self.remote_ip,
            limiter_key=self.limiter_key,
        )

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        # uvloop.loop.TCPTransport duck-types asyncio.Transport without subclassing it.
        tr = cast(asyncio.Transport, transport)
        self._transport = tr
        sockname = tr.get_extra_info("sockname")
        if isinstance(sockname, tuple) and sockname and isinstance(sockname[0], str):
            self.local_ip = normalize_ip(sockname[0])
        pre = self._preassigned
        if pre is not None:
            self._ticket, self.accepted_mono, self._security, self.remote_ip = pre
            self._preassigned = None
        else:
            self.accepted_mono = self._clock.mono()
            self.remote_ip = _peer_ip(tr)
            key = self._admission_key(tr)
            if key is None:
                self._reject(tr, "refused")
                return
            listener = self._server.listener_id if self._server is not None else None
            res = self._limiter.admit(key[0], exempt=key[1], listener=listener)
            if isinstance(res, str):
                self._reject(tr, res)
                return
            self._ticket = res
            sock = tr.get_extra_info("socket")
            if sock is not None and hasattr(sock, "setsockopt") and _sock_is_inet(sock):
                _apply_sockopts(sock, self._opts)
            self._security = self._build_security(tr)

        self._admitted = True
        high, low = self._write_limits
        tr.set_write_buffer_limits(high=high, low=low)
        loop = asyncio.get_running_loop()
        self._writer_task = loop.create_task(self._writer_loop(), name=f"tcp-wr-{self.peer_id}")
        if self._server is not None:
            self._server._session_admitted(self)
        if self._on_admitted_cb is not None:
            self._on_admitted_cb(self)
        self._on_admitted()

    def _reject(self, tr: asyncio.Transport, reason: str) -> None:
        self._closed = True
        self._close_reason = f"rejected:{reason}"
        tr.close()

    def _on_admitted(self) -> None:
        """Hand the session to the protocol layer (WS overrides: only after the 101 upgrade)."""
        self._connect_handler()

    def _connect_handler(self) -> None:
        self._handler_connected = True
        if self._server is not None:
            self._server._session_handed(self)
        self._handler.on_connect(self)

    @property
    def handler_connected(self) -> bool:
        return self._handler_connected

    @property
    def limiter_key(self) -> str:
        t = self._ticket
        if t is not None and t.counted_key is not None:
            return t.counted_key
        return self.remote_ip

    def security(self) -> SessionSecurity:
        sec = self._security
        if sec is None:
            return super().security()
        return sec

    def record_auth_failure(self, kind: str) -> bool:
        """Transport-level failure accounting (D8 stage table), at most once per connection."""
        if self.auth_fail_recorded:
            return False
        self.auth_fail_recorded = True
        t = self._ticket
        if t is None or t.counted_key is None:
            return False
        if self._server is not None:
            return self._server._record_failure(t.counted_key, kind)
        return self._limiter.record_auth_failure(t.counted_key)

    def tick(self, now_mono: float) -> None:
        """Per-session deadline checks driven by ``ServerTransport.tick`` (TCP: nothing pending)."""
        return None

    def _deadline(self) -> float | None:
        ms = self._opts.auth_timeout_ms
        if ms is None:
            return None
        return self.accepted_mono + ms / 1000.0

    # ------------------------------------------------------------------ inbound

    def data_received(self, data: bytes) -> None:
        if self._closed or not self._admitted:
            return
        self._bytes_in += len(data)
        self._on_bytes(data)

    def _on_bytes(self, data: bytes) -> None:
        try:
            frames = self._decoder.feed(data)
        except FrameError as exc:
            log.warning("peer %s bad frame: %s", self.peer_id, exc)
            self.close("bad_frame")
            return
        if not frames:
            return
        if self._frames_budget is None and self._bytes_budget is None and not self._inbox:
            for i, frame in enumerate(frames):
                if self._closed:
                    break
                if self._user_paused:
                    # pause_reading() from a handler: the rest of this read waits for resume_reading().
                    self._inbox.extend(frames[i:])
                    break
                self._dispatch_item(frame)
            return
        self._inbox.extend(frames)
        if not self._dispatch_scheduled:
            self._drain_inbox()

    def _dispatch_item(self, item: Any) -> int:
        """Deliver one inbound item; returns the payload bytes it accounts for."""
        frame = cast(bytes, item)
        self._frames_in += 1
        try:
            self._handler.on_frame(self, frame)
        except Exception:
            # Per-frame isolation: never let handler exception trigger asyncio fatal transport error (P0-3/P0-1)
            log.exception("%s peer %s on_frame error", self.transport_name, self.peer_id)
        return len(frame)

    def _drain_inbox(self) -> None:
        """Dispatch at least one item, then stop at the per-turn frame/byte budget and continue next turn."""
        self._dispatch_scheduled = False
        if self._closed:
            self._inbox.clear()
            return
        max_frames = self._frames_budget
        max_bytes = self._bytes_budget
        n = 0
        nbytes = 0
        while self._inbox and not self._closed and not self._user_paused:
            nbytes += self._dispatch_item(self._inbox.popleft())
            n += 1
            if (max_frames is not None and n >= max_frames) or (max_bytes is not None and nbytes >= max_bytes):
                break
        if self._closed:
            self._inbox.clear()
            return
        if self._inbox:
            if not self._budget_paused:
                self._budget_paused = True
                self._apply_reading()
            if not self._user_paused:  # paused by the protocol layer: resume_reading() reschedules
                self._dispatch_scheduled = True
                asyncio.get_running_loop().call_soon(self._drain_inbox)
        elif self._budget_paused:
            self._budget_paused = False
            self._apply_reading()

    def _apply_reading(self) -> None:
        tr = self._transport
        if tr is None or self._lost:
            return
        want_paused = self._user_paused or self._budget_paused or self._close_paused
        if want_paused == self._reading_paused:
            return
        self._reading_paused = want_paused
        try:
            if want_paused:
                tr.pause_reading()
            else:
                tr.resume_reading()
        except (RuntimeError, AttributeError, OSError):
            pass

    def pause_writing(self) -> None:
        self._writer_wake.set()

    def resume_writing(self) -> None:
        self._writer_wake.set()

    def eof_received(self) -> bool | None:
        if not self._closed:
            if self._graceful_mode:
                # Peer half-closed: nothing more to read; let the transport close after its buffer drains.
                self._closed = True
                self._close_reason = "eof"
                self._inbox.clear()
                self._writer_wake.set()
                self._fail_hi_waiters()
            else:
                self.close("eof")
        return False

    def connection_lost(self, exc: Exception | None) -> None:
        reason = self._close_reason if self._closed else (f"conn_error:{type(exc).__name__}" if exc else "eof")
        self._closed = True
        self._lost = True
        self._draining = False
        if self._flush_timer is not None:
            self._flush_timer.cancel()
            self._flush_timer = None
        self._inbox.clear()
        self._writer_wake.set()
        if self._writer_task is not None and not self._writer_task.done():
            self._writer_task.cancel()
        self._fail_hi_waiters()
        self._fire_disconnect(reason)

    def _fire_disconnect(self, reason: str) -> None:
        if not self._admitted or self._disconnect_fired:
            return
        self._disconnect_fired = True
        if self._ticket is not None:
            self._limiter.release(self._ticket)
        if self._server is not None:
            self._server._session_closed(self)
        if self._on_session_closed is not None:
            self._on_session_closed(self)
        if self._handler_connected:
            self._handler.on_disconnect(self, reason)

    # ------------------------------------------------------------------ outbound

    def _wire_bytes(self, frame: bytes) -> bytes:
        return _LEN.pack(len(frame)) + frame

    def _next_control(self) -> bytes | None:
        """Pre-framed control bytes to write at the next frame boundary (WS pong)."""
        return None

    def _close_trailer(self) -> bytes | None:
        """Bytes written after the drained HI queue and before closing the transport (WS Close frame)."""
        return None

    def _write_frame(self, frame: bytes) -> None:
        tr = self._transport
        if tr is None:
            return
        wire = self._wire_bytes(frame)
        tr.write(wire)
        self._frames_out += 1
        self._bytes_out += len(wire)

    async def _writer_loop(self) -> None:
        transport = self._transport
        if transport is None:
            return
        hi_wm = self._opts.hi_write_watermark
        try:
            while True:
                if self._lost or (self._closed and not self._draining):
                    return
                ctrl = self._next_control()
                if ctrl is not None:
                    transport.write(ctrl)
                    continue
                buffered = transport.get_write_buffer_size()
                if self._draining:
                    if not self._sched.has_hi():
                        self._finish_drain()
                        return
                    if buffered < hi_wm:
                        f = self._sched.pop_hi()
                        if f is not None:
                            self._write_frame(f)
                        continue
                else:
                    frame = self._next_frame(buffered)
                    if frame is not None:
                        self._write_frame(frame)
                        self._notify_hi_waiters()
                        continue
                self._writer_wake.clear()
                if self._lost or (self._closed and not self._draining):
                    return
                b2 = transport.get_write_buffer_size()
                if self._draining:
                    if not self._sched.has_hi() or b2 < hi_wm:
                        continue
                elif self._next_ready(b2):
                    continue
                await self._writer_wake.wait()
        except asyncio.CancelledError:
            pass
        except Exception:
            log.exception("%s writer loop error on %s", self.transport_name, self.peer_id)
            if self._draining:
                self._abort_transport()
            else:
                self.close("writer_error")

    def _next_ready(self, buffered: int) -> bool:
        if self._sched.has_hi():
            return buffered < self._opts.hi_write_watermark
        if self._sched.has_lo():
            return buffered < self._opts.lo_write_watermark
        return False

    def _next_frame(self, buffered: int) -> bytes | None:
        if self._sched.has_hi():
            return self._sched.pop_hi() if buffered < self._opts.hi_write_watermark else None
        if self._sched.has_lo() and buffered < self._opts.lo_write_watermark:
            return self._sched.pop_lo()
        return None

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
        if self._transport is not None and not self._closed:
            self._user_paused = True
            self._apply_reading()

    def resume_reading(self) -> None:
        if self._transport is not None and not self._closed:
            self._user_paused = False
            self._apply_reading()
            if self._inbox and not self._dispatch_scheduled:
                self._dispatch_scheduled = True
                asyncio.get_running_loop().call_soon(self._drain_inbox)

    def set_max_frame_bytes(self, n: int) -> None:
        self._decoder.set_max_frame_bytes(n)

    def mark_authenticated(self) -> None:
        if self._admitted and not self._authenticated:
            self._authenticated = True
            if self._ticket is not None:
                self._limiter.mark_authenticated(self._ticket)

    # ------------------------------------------------------------------ close

    def close(self, reason: str, terminal: bytes | None = None) -> None:
        if self._closed:
            return
        self._closed = True
        self._close_reason = reason
        self._inbox.clear()
        self._writer_wake.set()
        self._fail_hi_waiters()
        tr = self._transport
        if tr is None:
            self._fire_disconnect(reason)
            return
        if reason in _ABORT_REASONS or (
            terminal is None and not self.graceful_on_error and reason in _LEGACY_ABORT_REASONS
        ):
            self._abort_transport()
            return
        if terminal is not None or self._graceful_mode or self.graceful_on_error:
            self._begin_drain(terminal)
            return
        # Phase 1 (Agent link): flush queued HI control frames (e.g. auth_fail / bye) before closing TCP.
        try:
            while self._sched.has_hi() and tr.get_write_buffer_size() < self._opts.hi_write_watermark:
                f = self._sched.pop_hi()
                if f is None:
                    break
                self._write_frame(f)
        except OSError:
            pass
        try:
            tr.close()
        except OSError:
            pass

    def _begin_drain(self, terminal: bytes | None) -> None:
        """Ordered graceful close: terminal = last HI frame; FIFO flush; then (WS Close +) transport close."""
        sched = self._sched
        if terminal is not None:
            sched.hi.append(terminal)
            sched.hi_bytes += len(terminal)
        sched.clear_lo()
        self._draining = True
        self._close_paused = True
        self._apply_reading()
        loop = asyncio.get_running_loop()
        self._flush_timer = loop.call_later(max(0.0, self._opts.close_flush_timeout_ms / 1000.0), self._flush_timeout)
        if self._writer_task is None or self._writer_task.done():
            self._abort_transport()
            return
        self._writer_wake.set()

    def _finish_drain(self) -> None:
        self._draining = False
        tr = self._transport
        if tr is None or self._lost:
            return
        try:
            trailer = self._close_trailer()
            if trailer:
                tr.write(trailer)
            tr.close()
        except Exception:
            self._abort_transport()

    def _flush_timeout(self) -> None:
        self._flush_timer = None
        if not self._lost:
            log.debug("%s close flush timed out on %s; aborting", self.transport_name, self.peer_id)
            self._draining = False
            self._abort_transport()

    def _abandon(self) -> None:
        """Undo a failed TLS hand-off: the gate keeps (and releases) the ticket; no further callbacks fire."""
        handler_connected = self._handler_connected
        self._closed = True
        self._close_reason = "handoff_error"
        self._admitted = False
        self._disconnect_fired = True
        self._inbox.clear()
        if self._writer_task is not None and not self._writer_task.done():
            self._writer_task.cancel()
        if self._server is not None:
            self._server._session_closed(self)
        if handler_connected:
            try:
                self._handler.on_disconnect(self, "handoff_error")
            except Exception:
                log.exception("on_disconnect failed after aborted hand-off")

    def _abort_transport(self) -> None:
        tr = self._transport
        if tr is None:
            return
        try:
            tr.abort()
        except (OSError, RuntimeError, AttributeError):
            pass

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def draining(self) -> bool:
        return self._draining

    def hi_backlog_bytes(self) -> int:
        return self._sched.hi_bytes

    async def wait_hi_below(self, nbytes: int) -> None:
        if self._closed:
            raise SessionClosed(self._close_reason)
        if self._sched.hi_bytes < nbytes:
            # Always yield once so callers looping on an empty backlog cannot starve the loop (D16).
            await asyncio.sleep(0)
            if self._closed:
                raise SessionClosed(self._close_reason)
            return
        fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._hi_waiters.append((nbytes, fut))
        await fut

    def _notify_hi_waiters(self) -> None:
        if not self._hi_waiters:
            return
        remaining: list[tuple[int, asyncio.Future[None]]] = []
        cur = self._sched.hi_bytes
        for threshold, fut in self._hi_waiters:
            if fut.done():
                continue
            if cur < threshold:
                fut.set_result(None)
            else:
                remaining.append((threshold, fut))
        self._hi_waiters = remaining

    def _fail_hi_waiters(self) -> None:
        waiters = self._hi_waiters
        self._hi_waiters = []
        for _threshold, fut in waiters:
            if not fut.done():
                fut.set_exception(SessionClosed(self._close_reason))

    def stats(self) -> SessionStats:
        return SessionStats(
            peer_id=self.peer_id,
            remote_ip=self.remote_ip,
            transport_name=self.transport_name,
            hi_backlog_bytes=self._sched.hi_bytes,
            lo_keys=len(self._sched.lo),
            coalesced_total=self._sched.coalesced,
            lo_evicted_total=self._sched.lo_evicted,
            frames_in=self._frames_in,
            frames_out=self._frames_out,
            bytes_in=self._bytes_in,
            bytes_out=self._bytes_out,
        )


class _TlsAcceptGate(asyncio.Protocol):
    """Pre-handshake gate for ``tls``/``wss`` (D5): owns the ticket until a successful, checked hand-off.

    It is both the raw TCP protocol (until ``start_tls``) and the TLS application protocol (until hand-off);
    early decrypted bytes are buffered (bounded) and replayed in order to the business session."""

    def __init__(self, server: TcpServerTransport) -> None:
        self._server = server
        self._raw: asyncio.Transport | None = None
        self._ssl: asyncio.Transport | None = None
        self._ticket: AdmissionTicket | None = None
        self._snapshot: TlsSnapshot | None = None
        self.task: asyncio.Task[None] | None = None
        self.accepted_mono: float = 0.0
        self.remote_ip: str = "0.0.0.0"
        self.tls_gen: int = 0
        self.auth_fail_recorded = False
        self.handed_off = False
        self.finalized = False
        self.raw_lost = False
        self._ssl_lost = False
        self._eof = False
        self._over_cap = False
        self._buf: list[bytes] = []
        self._buf_len = 0
        self._pre: list[bytes] = []  # ciphertext read while still the raw protocol (uvloop), fed to start_tls

    # ---- protocol callbacks (raw before start_tls, TLS application protocol afterwards)

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        if self._raw is not None:
            return  # start_tls never calls it (call_connection_made=False); defensive
        srv = self._server
        raw = cast(asyncio.Transport, transport)
        self._raw = raw
        self.accepted_mono = srv._clock.mono()
        self.remote_ip = _peer_ip(raw)
        res = srv.limiter.admit(self.remote_ip, listener=srv.listener_id)
        if isinstance(res, str):
            self.finalized = True
            raw.abort()
            return
        self._ticket = res
        raw.pause_reading()
        sock = raw.get_extra_info("socket")
        if sock is not None and hasattr(sock, "setsockopt") and _sock_is_inet(sock):
            _apply_sockopts(sock, srv.opts)
        holder = srv.tls_holder
        assert holder is not None
        self._snapshot = holder.current()
        self.tls_gen = self._snapshot.tls_gen
        task = asyncio.get_running_loop().create_task(self._run(), name=f"qgw-tls-gate-{srv.listener_id}")
        self.task = task
        srv._inflight[self] = task
        task.add_done_callback(self._on_task_done)
        srv._on_gate_created(self)

    def data_received(self, data: bytes) -> None:
        if self.handed_off or self.finalized:
            return
        raw = self._raw
        if raw is not None and raw.get_protocol() is self:
            # Still the raw TCP protocol: uvloop starts reading right after connection_made() returns, ignoring
            # the pause done inside it. Keep the (ClientHello) ciphertext for the TLS protocol and pause again.
            self._pre.append(bytes(data))
            raw.pause_reading()
            return
        self._buf_len += len(data)
        if self._buf_len > self._server._early_data_cap():
            self._over_cap = True
            self._record_failure("early_data")
            self._cancel()
            return
        self._buf.append(bytes(data))

    def eof_received(self) -> bool | None:
        self._eof = True
        return None

    def connection_lost(self, exc: Exception | None) -> None:
        if self._ssl is None:
            self.raw_lost = True
        else:
            self._ssl_lost = True

    # ---- gate task

    async def _run(self) -> None:
        srv = self._server
        if self.raw_lost or self.finalized or self._eof:
            return  # raw lost / EOF before the first step (uvloop may deliver EOF to the raw protocol)
        raw = self._raw
        snap = self._snapshot
        ticket = self._ticket
        assert raw is not None and snap is not None and ticket is not None
        deadline = srv._deadline_for(self.accepted_mono)
        if deadline is None:
            timeout = 60.0
        else:
            timeout = max(_MIN_HANDSHAKE_TIMEOUT_S, deadline - srv._clock.mono())
        loop = asyncio.get_running_loop()
        start_tls = srv.start_tls_fn or loop.start_tls
        if self._pre:
            # Runs right after start_tls() installed its protocol and before its connection_made/resume_reading.
            loop.call_soon(self._feed_pre)
        started = loop.time()
        try:
            ssl_tr = await start_tls(raw, self, snap.ctx, server_side=True, ssl_handshake_timeout=timeout)
        except asyncio.CancelledError:
            raise
        except (TimeoutError, asyncio.TimeoutError):
            self._record_failure("timeout")
            return
        except (ssl.SSLEOFError, ssl.SSLZeroReturnError):
            srv._count("nb_tls_handshake_eof_total")
            return
        except ssl.SSLError:
            self._record_failure("ssl_error")
            return
        except (ConnectionError, OSError, RuntimeError) as exc:
            if isinstance(exc, ConnectionAbortedError) and loop.time() - started >= timeout - _RT_TIMEOUT_SLACK_S:
                # asyncio's ssl_handshake_timeout fired: the real-time fallback of the unified deadline (D5/D8).
                self._record_failure("timeout")
                return
            srv._count("nb_tls_handshake_eof_total")
            return
        if ssl_tr is None:
            return
        self._ssl = cast(asyncio.Transport, ssl_tr)
        # One turn for the TLS protocol to hand bytes/EOF that came with the client's Finished flight to the gate:
        # CPython delivers them inline at handshake completion, uvloop only after waking the start_tls waiter.
        await asyncio.sleep(0)
        self._handoff(cast(asyncio.Transport, ssl_tr), ticket, snap)

    def _feed_pre(self) -> None:
        """Give ciphertext read before start_tls() to the TLS protocol it installed (still first in order)."""
        raw = self._raw
        if raw is None or self.finalized or not self._pre:
            return
        proto = raw.get_protocol()
        if proto is self:
            return  # start_tls() not installed yet (custom start_tls_fn): the handshake times out instead
        data = b"".join(self._pre)
        self._pre.clear()
        try:
            _feed_protocol(proto, data)
        except Exception:
            log.exception("TLS gate failed to replay pre-handshake bytes on %s", self._server.listener_id)
            self._cancel()

    def _handoff(self, ssl_tr: asyncio.Transport, ticket: AdmissionTicket, snap: TlsSnapshot) -> None:
        srv = self._server
        if self.raw_lost or self._ssl_lost or self._eof or self._over_cap or self.finalized or ticket.released:
            return  # EOF/loss before hand-off: never reaches the business session (health check, not counted)
        deadline = srv._deadline_for(self.accepted_mono)
        if deadline is not None and srv._clock.mono() >= deadline:
            self._record_failure("timeout")
            return
        holder = srv.tls_holder
        assert holder is not None
        if self.tls_gen < holder.min_admissible_tls_gen:
            srv._count("nb_tls_revoked_inflight_total")
            return
        sslobj = ssl_tr.get_extra_info("ssl_object")
        alpn = sslobj.selected_alpn_protocol() if sslobj is not None else None
        if not srv._alpn_ok(alpn):
            srv._count("nb_tls_handshake_fail_total{kind=alpn}")
            return
        der = sslobj.getpeercert(binary_form=True) if sslobj is not None else None
        fp = cert_der_sha256(der).hex() if der else None
        if fp is not None and srv.is_revoked is not None and srv.is_revoked(fp):
            srv._count("nb_tls_revoked_cert_total")
            return
        security = SessionSecurity(
            transport=srv.ep.scheme,
            encrypted=True,
            loopback=is_loopback_ip(self.remote_ip),
            effective_ip=self.remote_ip,
            tls_version=sslobj.version() if sslobj is not None else None,
            alpn=alpn,
            cb_type=CB_TYPE_CERT_SHA256,
            cb_candidates=(snap.cert_sha256,),
            client_cert_sha256=fp,
            limiter_key=ticket.counted_key,
            tls_gen=self.tls_gen,
            tls_holder=holder,
        )
        session = srv._new_session()
        session.preassign(ticket, self.accepted_mono, security, self.remote_ip)
        self.handed_off = True
        try:
            ssl_tr.set_protocol(session)
            session.connection_made(ssl_tr)
        except Exception:
            log.exception("TLS hand-off to session failed on %s", srv.listener_id)
            session._abandon()
            self.handed_off = False
            return
        buffered, self._buf, self._buf_len = self._buf, [], 0
        for chunk in buffered:
            if session.closed:
                break
            session.data_received(chunk)

    def _on_task_done(self, task: asyncio.Task[None]) -> None:
        if not task.cancelled():
            exc = task.exception()
            if exc is not None:
                log.error("TLS gate task failed on %s: %r", self._server.listener_id, exc)
        self.finalize()

    def finalize(self) -> None:
        """Idempotent: unregister; if not handed off, release the ticket exactly once and abort the connection."""
        if self.finalized and self._ticket is None:
            return
        self.finalized = True
        self._server._inflight.pop(self, None)
        if self.handed_off:
            return
        ticket, self._ticket = self._ticket, None
        if ticket is not None:
            self._server.limiter.release(ticket)
        for tr in (self._ssl, self._raw):
            if tr is not None:
                try:
                    tr.abort()
                except (OSError, RuntimeError, AttributeError):
                    pass

    def _cancel(self) -> None:
        task = self.task
        if task is not None and not task.done():
            task.cancel()
        else:
            self.finalize()

    def _record_failure(self, kind: str) -> None:
        if self.auth_fail_recorded:
            return
        self.auth_fail_recorded = True
        srv = self._server
        srv._count(f"nb_tls_handshake_fail_total{{kind={kind}}}")
        t = self._ticket
        if t is not None and t.counted_key is not None:
            srv._record_failure(t.counted_key, f"tls_{kind}")

    def check_deadline(self, now_mono: float) -> None:
        if self.handed_off or self.finalized:
            return
        deadline = self._server._deadline_for(self.accepted_mono)
        if deadline is not None and now_mono >= deadline:
            self._record_failure("timeout")
            self._cancel()

    def revoke(self) -> None:
        """Abort without counting a failure (revocation sweep / shutdown)."""
        if not self.handed_off and not self.finalized:
            self._cancel()


class TcpServerTransport(ServerTransport):
    """Asyncio TCP-family server transport (``tcp``, ``tls``; base of ``ws``/``wss``/``unix``)."""

    def __init__(
        self,
        ep: Endpoint,
        opts: TransportOptions,
        handler: ServerHandler,
        *,
        limiter: ConnectionLimiter | None = None,
        clock: Clock | None = None,
    ) -> None:
        _write_buffer_limits(opts)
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
        self._server: asyncio.AbstractServer | None = None
        self._sessions: set[TcpPeerSession] = set()
        self._pending: set[TcpPeerSession] = set()
        self._inflight: dict[_TlsAcceptGate, asyncio.Task[None]] = {}
        self._bound_address: str = ep.raw
        self.listener_id: str = ep.raw
        self.metrics: dict[str, int] = {}
        self.pool: str = "remote" if ep.scheme in ("tls", "wss") or opts.proxy is not None else "local"
        # Process-wide client-certificate revocation check installed by the northbound hub (D12).
        self.is_revoked: Callable[[str], bool] | None = None
        # Test seam: replacement for loop.start_tls.
        self.start_tls_fn: StartTls | None = None
        self.tls_holder: TlsContextHolder | None = None
        if ep.scheme in ("tls", "wss"):
            if opts.tls is None:
                raise ConfigError(f"{ep.scheme}:// listener requires tls settings")
            alpn = (_HTTP11,) if ep.scheme == "wss" else (NB_ALPN_TLS,)
            self.tls_holder = TlsContextHolder(opts.tls, alpn=alpn, listener=ep.raw, clock=self._clock)

    # ---- hooks used by sessions / gates

    def _new_session(self) -> TcpPeerSession:
        return TcpPeerSession(self.opts, self.handler, self.limiter, server=self)

    def _protocol_factory(self) -> asyncio.Protocol:
        if self.tls_holder is not None:
            return _TlsAcceptGate(self)
        return self._new_session()

    def _session_admitted(self, s: TcpPeerSession) -> None:
        self._sessions.add(s)
        if not s.handler_connected:
            self._pending.add(s)

    def _session_handed(self, s: TcpPeerSession) -> None:
        self._pending.discard(s)

    def _session_closed(self, s: TcpPeerSession) -> None:
        self._sessions.discard(s)
        self._pending.discard(s)

    def _on_gate_created(self, gate: _TlsAcceptGate) -> None:
        """Test seam (no-op)."""
        return None

    def _deadline_for(self, accepted_mono: float) -> float | None:
        ms = self.opts.auth_timeout_ms
        return None if ms is None else accepted_mono + ms / 1000.0

    def _early_data_cap(self) -> int:
        cap = self.opts.early_data_cap
        if cap is not None:
            return cap
        if self.ep.scheme == "wss" and self.opts.ws is not None:
            return min(self.opts.preauth_max_frame_bytes, self.opts.ws.max_handshake_bytes)
        return self.opts.preauth_max_frame_bytes

    def _alpn_ok(self, alpn: str | None) -> bool:
        if self.ep.scheme == "wss":
            return alpn in (_HTTP11, None)
        tls = self.opts.tls
        if tls is not None and not tls.require_alpn:
            return alpn in (NB_ALPN_TLS, None)
        return alpn == NB_ALPN_TLS

    def _count(self, key: str, n: int = 1) -> None:
        self.metrics[key] = self.metrics.get(key, 0) + n

    def metrics_snapshot(self) -> dict[str, int | float]:
        return dict(self.metrics)

    def _record_failure(self, key: str, kind: str) -> bool:
        newly = self.limiter.record_auth_failure(key)
        if newly:
            fn = self.alert_fn
            if fn is not None:
                try:
                    fn(
                        "AUTH_FAIL_BAN",
                        "WARNING",
                        "northbound source banned after repeated authentication failures",
                        {"listener": "northbound", "pool": self.pool, "stage": kind},
                    )
                except Exception:
                    log.exception("AUTH_FAIL_BAN alert failed")
        return newly

    # ---- lifecycle

    def _format_bound(self, host: str, port: int) -> str:
        h = f"[{host}]" if ":" in host else host
        path = self.ep.path if self.ep.scheme in ("ws", "wss") else ""
        return f"{self.ep.scheme}://{h}:{port}{path}"

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        holder = self.tls_holder
        if holder is not None:
            holder.alert_fn = self.alert_fn
            await holder.load_initial()
        family = socket.AF_INET6 if ":" in self.ep.host else socket.AF_INET
        sock = socket.socket(family, socket.SOCK_STREAM)
        try:
            apply_listen_sockopts(sock)
            if family == socket.AF_INET6:
                sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
            sock.bind((self.ep.host, self.ep.port))
            sock.listen(128)
            sock.setblocking(False)
            host, port = sock.getsockname()[:2]
            self._bound_address = self._format_bound(str(host), int(port))
            self._server = await loop.create_server(self._protocol_factory, sock=sock)
        except BaseException:
            sock.close()
            if holder is not None:
                holder.stop()
            raise

    async def stop(self, grace_s: float = 1.0) -> None:
        server = self._server
        if server is not None:
            await _quiesce_accepts(server)
            server.close()
        gate_tasks = list(self._inflight.values())
        for t in gate_tasks:
            t.cancel()
        if gate_tasks:
            await asyncio.gather(*gate_tasks, return_exceptions=True)
        for gate in list(self._inflight):
            gate.finalize()
        sessions = list(self._sessions)
        for session in sessions:
            session.close("server_stop")
        if server is not None:
            try:
                await asyncio.wait_for(_wait_server_closed(server), timeout=max(0.1, grace_s))
            except asyncio.TimeoutError:
                for session in list(self._sessions):
                    session._abort_transport()
            self._server = None
        all_sessions = set(sessions) | set(self._sessions)
        writer_tasks = [
            session._writer_task
            for session in all_sessions
            if session._writer_task is not None and not session._writer_task.done()
        ]
        if writer_tasks:
            for t in writer_tasks:
                t.cancel()
            await asyncio.gather(*writer_tasks, return_exceptions=True)
        if self.tls_holder is not None:
            self.tls_holder.stop()

    def tick(self, now_mono: float) -> None:
        for gate in list(self._inflight):
            gate.check_deadline(now_mono)
        for s in list(self._sessions):
            s.tick(now_mono)

    def sweep_tls_generation(self) -> int:
        """Abort pre-hand-off/pre-upgrade connections of an older TLS generation than this listener admits
        (revocation sweep; never counted as an authentication failure). Returns how many were aborted."""
        holder = self.tls_holder
        if holder is None:
            return 0
        floor = holder.min_admissible_tls_gen
        n = 0
        for gate in list(self._inflight):
            if gate.tls_gen < floor and not gate.handed_off:
                gate.revoke()
                n += 1
        for s in list(self._pending):
            gen = s.security().tls_gen
            if gen is not None and gen < floor:
                s.close("revoked")
                n += 1
        return n

    def sweep_client_cert(self, fingerprint: str) -> int:
        """Abort handed-off connections not yet passed to the handler (``wss`` still upgrading) that presented the
        client certificate ``fingerprint`` (lowercase hex; revocation, never counted as an authentication failure).
        In-flight gates are covered by the ``is_revoked`` check at hand-off."""
        n = 0
        for s in list(self._pending):
            if s.security().client_cert_sha256 == fingerprint:
                s.close("revoked")
                n += 1
        return n

    @property
    def bound_address(self) -> str:
        return self._bound_address

    @property
    def inflight_handshakes(self) -> int:
        return len(self._inflight)

    @property
    def session_count(self) -> int:
        return len(self._sessions)


class _TcpClientProtocol(asyncio.Protocol):
    def __init__(
        self,
        opts: TransportOptions,
        handler: ClientHandler,
    ) -> None:
        self._write_limits = _write_buffer_limits(opts)
        self._opts = opts
        self._handler = handler
        self._transport: asyncio.Transport | None = None
        self._decoder = FrameDecoder(opts.max_frame_bytes)
        self._writer_wake = asyncio.Event()
        self._sched = DualPriorityScheduler(
            hi_max_bytes=opts.hi_queue_max_bytes,
            lo_max_keys=opts.lo_max_keys,
            wake=self._writer_wake.set,
        )
        self._writer_task: asyncio.Task[None] | None = None
        self._closed: bool = False
        self._disconnect_fired: bool = False
        self._close_reason: str = "eof"
        self._paused: bool = False
        self._inbox: deque[bytes] = deque()
        self._drain_scheduled = False

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        tr = cast(asyncio.Transport, transport)
        self._transport = tr
        sock = tr.get_extra_info("socket")
        if sock is not None and hasattr(sock, "setsockopt") and _sock_is_inet(sock):
            _apply_sockopts(sock, self._opts)
        high, low = self._write_limits
        tr.set_write_buffer_limits(high=high, low=low)
        self._writer_task = asyncio.get_running_loop().create_task(self._writer_loop())

    def data_received(self, data: bytes) -> None:
        if self._closed:
            return
        try:
            frames = self._decoder.feed(data)
        except FrameError:
            self.close("bad_frame")
            return
        if self._inbox or self._paused:
            self._inbox.extend(frames)
            return
        for i, frame in enumerate(frames):
            if self._closed:
                break
            if self._paused:
                self._inbox.extend(frames[i:])
                break
            self._deliver(frame)

    def _deliver(self, frame: bytes) -> None:
        try:
            self._handler.on_frame(frame)
        except Exception:
            log.exception("tcp client on_frame error")

    def _drain(self) -> None:
        self._drain_scheduled = False
        while self._inbox and not self._paused and not self._closed:
            self._deliver(self._inbox.popleft())

    def pause_reading(self) -> None:
        if self._closed or self._paused:
            return
        self._paused = True
        if self._transport is not None:
            try:
                self._transport.pause_reading()
            except (RuntimeError, AttributeError, OSError):
                pass

    def resume_reading(self) -> None:
        if self._closed or not self._paused:
            return
        self._paused = False
        if self._transport is not None:
            try:
                self._transport.resume_reading()
            except (RuntimeError, AttributeError, OSError):
                pass
        if self._inbox and not self._drain_scheduled:
            self._drain_scheduled = True
            asyncio.get_running_loop().call_soon(self._drain)

    def pause_writing(self) -> None:
        self._writer_wake.set()

    def resume_writing(self) -> None:
        self._writer_wake.set()

    def connection_lost(self, exc: Exception | None) -> None:
        reason = self._close_reason if self._closed else (f"conn_error:{type(exc).__name__}" if exc else "eof")
        self._closed = True
        self._writer_wake.set()
        if self._writer_task is not None and not self._writer_task.done():
            self._writer_task.cancel()
        if not self._disconnect_fired:
            self._disconnect_fired = True
            # Frames decoded before the close but held back by pause_reading() are handed over first, in order:
            # a trailing bye (replaced / event_too_large) must reach the handler before the disconnect.
            while self._inbox:
                self._deliver(self._inbox.popleft())
            self._handler.on_disconnect(reason)

    def _wire_bytes(self, frame: bytes) -> bytes:
        return _LEN.pack(len(frame)) + frame

    async def _writer_loop(self) -> None:
        transport = self._transport
        if transport is None:
            return
        try:
            while not self._closed:
                buffered = transport.get_write_buffer_size()
                frame: bytes | None = None
                if self._sched.has_hi():
                    if buffered < self._opts.hi_write_watermark:
                        frame = self._sched.pop_hi()
                elif self._sched.has_lo() and buffered < self._opts.lo_write_watermark:
                    frame = self._sched.pop_lo()
                if frame is None:
                    self._writer_wake.clear()
                    b2 = transport.get_write_buffer_size()
                    ready = (self._sched.has_hi() and b2 < self._opts.hi_write_watermark) or (
                        not self._sched.has_hi() and self._sched.has_lo() and b2 < self._opts.lo_write_watermark
                    )
                    if self._closed or ready:
                        continue
                    await self._writer_wake.wait()
                    continue
                transport.write(self._wire_bytes(frame))
        except asyncio.CancelledError:
            pass

    def send(self, frame: bytes, prio: Prio = Prio.HI, coalesce_key: str | None = None) -> bool:
        if self._closed:
            return False
        if prio is Prio.HI:
            if not self._sched.push_hi(frame):
                self.close("slow_consumer")  # the writer stops: the overflowing frame is never written
                return False
        else:
            if coalesce_key is None:
                raise ValueError("LO frame requires coalesce_key")
            self._sched.push_lo(coalesce_key, frame)
        return True

    def close(self, reason: str) -> None:
        if self._closed:
            return
        self._closed = True
        self._close_reason = reason
        self._writer_wake.set()
        if self._writer_task is not None and not self._writer_task.done():
            self._writer_task.cancel()
        if self._transport is not None:
            self._transport.close()

    def abort(self) -> None:
        self._closed = True
        if self._writer_task is not None and not self._writer_task.done():
            self._writer_task.cancel()
        if self._transport is not None:
            self._transport.abort()


class TcpClientTransport(ClientTransport):
    """Async TCP / TLS client transport (Phase 1 tests and tools; northbound ``tls://`` via ``opts.tls_client``)."""

    def __init__(
        self,
        ep: Endpoint,
        opts: TransportOptions,
        handler: ClientHandler,
        *,
        clock: Clock | None = None,
    ) -> None:
        _write_buffer_limits(opts)
        self._ep = ep
        self._opts = opts
        self._handler = handler
        self._clock = clock or SystemClock()
        self._proto: _TcpClientProtocol | None = None
        self._security = SessionSecurity(transport=ep.scheme, loopback=is_loopback_ip(ep.host))
        self._ssl_ctx = None
        if ep.scheme == "tls":
            self._ssl_ctx = build_client_context(opts.tls_client, alpn=(NB_ALPN_TLS,))

    async def connect(self, timeout_s: float) -> None:
        loop = asyncio.get_running_loop()
        kw: dict[str, Any] = {}
        if self._ssl_ctx is not None:
            kw = {"ssl": self._ssl_ctx, "server_hostname": self._ep.host, "ssl_handshake_timeout": timeout_s}
        tr, proto = await asyncio.wait_for(
            loop.create_connection(
                lambda: _TcpClientProtocol(self._opts, self._handler),
                host=self._ep.host,
                port=self._ep.port,
                **kw,
            ),
            timeout=timeout_s,
        )
        assert isinstance(proto, _TcpClientProtocol)
        if self._ssl_ctx is not None:
            settings = self._opts.tls_client
            try:
                fp = verify_server_peer(
                    tr.get_extra_info("ssl_object"),
                    pins=settings.pin_sha256 if settings is not None else (),
                    allowed_alpn=(NB_ALPN_TLS,),
                )
            except ConnectionError:
                proto.abort()
                raise
            sslobj = tr.get_extra_info("ssl_object")
            self._security = SessionSecurity(
                transport="tls",
                encrypted=True,
                loopback=is_loopback_ip(self._ep.host),
                tls_version=sslobj.version(),
                alpn=sslobj.selected_alpn_protocol(),
                cb_type=CB_TYPE_CERT_SHA256,
                cb_candidates=(fp,),
            )
        self._proto = proto

    def send(
        self,
        frame: bytes,
        prio: Prio = Prio.HI,
        coalesce_key: str | None = None,
    ) -> bool:
        if self._proto is None:
            return False
        return self._proto.send(frame, prio=prio, coalesce_key=coalesce_key)

    def close(self, reason: str) -> None:
        if self._proto is not None:
            self._proto.close(reason)

    def pause_reading(self) -> None:
        if self._proto is not None:
            self._proto.pause_reading()

    def resume_reading(self) -> None:
        if self._proto is not None:
            self._proto.resume_reading()

    def security(self) -> SessionSecurity:
        return self._security

    @property
    def closed(self) -> bool:
        return self._proto is None or self._proto._closed
