"""Async TCP ServerTransport and ClientTransport with single-wake dual-priority writer (§3.5, §3.9)."""

from __future__ import annotations

import asyncio
import logging
import socket
import struct
from typing import cast
import uuid
from collections.abc import Callable, Iterable

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.errors import SessionClosed
from qmt_gateway.transport.framing import FrameDecoder, FrameError
from qmt_gateway.transport.limits import ConnectionLimiter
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
    SessionStats,
    TransportOptions,
)

log = logging.getLogger("qmt_gateway.transport.tcp")
_LEN = struct.Struct(">I")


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


class TcpPeerSession(PeerSession, asyncio.Protocol):
    """Single TCP connection managed on the asyncio event loop thread."""

    def __init__(
        self,
        opts: TransportOptions,
        handler: ServerHandler,
        limiter: ConnectionLimiter,
        on_session_closed: Callable[[TcpPeerSession], None] | None = None,
    ) -> None:
        self._write_limits = _write_buffer_limits(opts)
        self._opts = opts
        self._handler = handler
        self._limiter = limiter
        self._on_session_closed = on_session_closed

        self.peer_id: str = f"tcp-{uuid.uuid4().hex[:12]}"
        self.remote_ip: str = "0.0.0.0"
        self.transport_name: str = "tcp"

        self._transport: asyncio.Transport | None = None
        self._decoder = FrameDecoder(opts.preauth_max_frame_bytes)
        self._writer_wake = asyncio.Event()
        self._sched = DualPriorityScheduler(
            hi_max_bytes=opts.hi_queue_max_bytes,
            lo_max_keys=opts.lo_max_keys,
            wake=self._writer_wake.set,
        )
        self._writer_task: asyncio.Task[None] | None = None
        self._closed: bool = False
        self._admitted: bool = False
        self._authenticated: bool = False
        self._disconnect_fired: bool = False
        self._close_reason: str = "eof"
        self._hi_waiters: list[tuple[int, asyncio.Future[None]]] = []

        self._frames_in: int = 0
        self._frames_out: int = 0
        self._bytes_in: int = 0
        self._bytes_out: int = 0

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        # uvloop.loop.TCPTransport duck-types asyncio.Transport without subclassing it.
        tr = cast(asyncio.Transport, transport)
        self._transport = tr
        peername = tr.get_extra_info("peername")
        if isinstance(peername, tuple) and len(peername) >= 1:
            self.remote_ip = str(peername[0])

        allowed, reject_reason = self._limiter.try_accept(self.remote_ip)
        if not allowed:
            self._closed = True
            self._close_reason = f"rejected:{reject_reason}"
            tr.close()
            return

        self._admitted = True
        sock = tr.get_extra_info("socket")
        if sock is not None and hasattr(sock, "setsockopt"):
            apply_tcp_sockopts(
                sock,
                sndbuf=self._opts.sndbuf,
                keepalive_idle_s=self._opts.keepalive_idle_s,
                keepalive_intvl_s=self._opts.keepalive_intvl_s,
                keepalive_cnt=self._opts.keepalive_cnt,
                tcp_user_timeout_ms=self._opts.tcp_user_timeout_ms,
            )

        high, low = self._write_limits
        tr.set_write_buffer_limits(high=high, low=low)
        loop = asyncio.get_running_loop()
        self._writer_task = loop.create_task(self._writer_loop(), name=f"tcp-wr-{self.peer_id}")
        self._handler.on_connect(self)

    def data_received(self, data: bytes) -> None:
        if self._closed or not self._admitted:
            return
        self._bytes_in += len(data)
        try:
            frames = self._decoder.feed(data)
        except FrameError as exc:
            log.warning("peer %s bad frame: %s", self.peer_id, exc)
            self.close("bad_frame")
            return
        for frame in frames:
            if self._closed:
                break
            self._frames_in += 1
            try:
                self._handler.on_frame(self, frame)
            except Exception:
                # Per-frame isolation: never let handler exception trigger asyncio fatal transport error (P0-3/P0-1)
                log.exception("tcp peer %s on_frame error", self.peer_id)

    def pause_writing(self) -> None:
        self._writer_wake.set()

    def resume_writing(self) -> None:
        self._writer_wake.set()

    def eof_received(self) -> bool | None:
        if not self._closed:
            self.close("eof")
        return False

    def connection_lost(self, exc: Exception | None) -> None:
        reason = self._close_reason if self._closed else (f"conn_error:{type(exc).__name__}" if exc else "eof")
        self._closed = True
        self._writer_wake.set()
        if self._writer_task is not None and not self._writer_task.done():
            self._writer_task.cancel()
        self._fail_hi_waiters()
        if self._admitted and not self._disconnect_fired:
            self._disconnect_fired = True
            self._limiter.release(self.remote_ip, was_authenticated=self._authenticated)
            if self._on_session_closed is not None:
                self._on_session_closed(self)
            self._handler.on_disconnect(self, reason)

    async def _writer_loop(self) -> None:
        transport = self._transport
        if transport is None:
            return
        try:
            while not self._closed:
                buffered = transport.get_write_buffer_size()
                frame = self._next_frame(buffered)
                if frame is None:
                    self._writer_wake.clear()
                    if self._closed or self._next_ready(transport.get_write_buffer_size()):
                        continue
                    await self._writer_wake.wait()
                    continue
                transport.write(_LEN.pack(len(frame)) + frame)
                self._frames_out += 1
                self._bytes_out += 4 + len(frame)
                self._notify_hi_waiters()
        except asyncio.CancelledError:
            pass
        except Exception:
            log.exception("tcp writer loop error on %s", self.peer_id)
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
    ) -> None:
        if self._closed:
            return
        if prio is Prio.HI:
            ok = self._sched.push_hi(frame)
            if not ok:
                self.close("slow_consumer")
        else:
            if coalesce_key is None:
                raise ValueError("LO frame requires coalesce_key")
            self._sched.push_lo(coalesce_key, frame)

    def drop_lo(self, keys: Iterable[str]) -> int:
        return self._sched.drop_lo(keys)

    def pause_reading(self) -> None:
        if self._transport is not None and not self._closed:
            self._transport.pause_reading()

    def resume_reading(self) -> None:
        if self._transport is not None and not self._closed:
            self._transport.resume_reading()

    def set_max_frame_bytes(self, n: int) -> None:
        self._decoder.set_max_frame_bytes(n)

    def mark_authenticated(self) -> None:
        if self._admitted and not self._authenticated:
            self._authenticated = True
            self._limiter.mark_authenticated()

    def close(self, reason: str) -> None:
        if self._closed:
            return
        self._closed = True
        self._close_reason = reason
        self._writer_wake.set()
        self._fail_hi_waiters()
        if self._transport is not None:
            if reason in ("slow_consumer", "bad_frame", "auth_timeout"):
                self._transport.abort()
            else:
                # Flush queued HI control frames (e.g. auth_fail / bye) before closing TCP
                try:
                    while (
                        self._sched.has_hi()
                        and self._transport.get_write_buffer_size() < self._opts.hi_write_watermark
                    ):
                        f = self._sched.pop_hi()
                        if f is None:
                            break
                        self._transport.write(_LEN.pack(len(f)) + f)
                        self._frames_out += 1
                        self._bytes_out += 4 + len(f)
                except OSError:
                    pass
                try:
                    self._transport.close()
                except OSError:
                    pass
        if self._admitted and not self._disconnect_fired and self._transport is None:
            self._disconnect_fired = True
            self._limiter.release(self.remote_ip, was_authenticated=self._authenticated)
            if self._on_session_closed is not None:
                self._on_session_closed(self)
            self._handler.on_disconnect(self, reason)

    @property
    def closed(self) -> bool:
        return self._closed

    def hi_backlog_bytes(self) -> int:
        return self._sched.hi_bytes

    async def wait_hi_below(self, nbytes: int) -> None:
        if self._closed:
            raise SessionClosed(self._close_reason)
        if self._sched.hi_bytes < nbytes:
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


class TcpServerTransport(ServerTransport):
    """Asyncio TCP server transport implementing ServerTransport SPI."""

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
        self._bound_address: str = ep.raw

    def _protocol_factory(self) -> TcpPeerSession:
        session = TcpPeerSession(
            self.opts,
            self.handler,
            self.limiter,
            on_session_closed=self._sessions.discard,
        )
        self._sessions.add(session)
        return session

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        apply_listen_sockopts(sock)
        sock.bind((self.ep.host, self.ep.port))
        sock.listen(128)
        sock.setblocking(False)
        host, port = sock.getsockname()[:2]
        self._bound_address = f"tcp://{host}:{port}"
        self._server = await loop.create_server(self._protocol_factory, sock=sock)

    async def stop(self, grace_s: float = 1.0) -> None:
        if self._server is not None:
            self._server.close()
        sessions = list(self._sessions)
        for session in sessions:
            session.close("server_stop")
        if self._server is not None:
            try:
                await asyncio.wait_for(self._server.wait_closed(), timeout=max(0.1, grace_s))
            except asyncio.TimeoutError:
                for session in list(self._sessions):
                    if session._transport is not None:
                        try:
                            session._transport.abort()
                        except OSError:
                            pass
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

    @property
    def bound_address(self) -> str:
        return self._bound_address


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

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        tr = cast(asyncio.Transport, transport)
        self._transport = tr
        sock = tr.get_extra_info("socket")
        if sock is not None and hasattr(sock, "setsockopt"):
            apply_tcp_sockopts(
                sock,
                sndbuf=self._opts.sndbuf,
                keepalive_idle_s=self._opts.keepalive_idle_s,
                keepalive_intvl_s=self._opts.keepalive_intvl_s,
                keepalive_cnt=self._opts.keepalive_cnt,
                tcp_user_timeout_ms=self._opts.tcp_user_timeout_ms,
            )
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
        for frame in frames:
            if self._closed:
                break
            try:
                self._handler.on_frame(frame)
            except Exception:
                log.exception("tcp client on_frame error")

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
            self._handler.on_disconnect(reason)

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
                transport.write(_LEN.pack(len(frame)) + frame)
        except asyncio.CancelledError:
            pass

    def send(self, frame: bytes, prio: Prio = Prio.HI, coalesce_key: str | None = None) -> None:
        if self._closed:
            return
        if prio is Prio.HI:
            if not self._sched.push_hi(frame):
                self.close("slow_consumer")
        else:
            if coalesce_key is None:
                raise ValueError("LO frame requires coalesce_key")
            self._sched.push_lo(coalesce_key, frame)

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


class TcpClientTransport(ClientTransport):
    """Async TCP client transport (Phase 1 tests and tools)."""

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

    async def connect(self, timeout_s: float) -> None:
        loop = asyncio.get_running_loop()
        _, proto = await asyncio.wait_for(
            loop.create_connection(
                lambda: _TcpClientProtocol(self._opts, self._handler),
                host=self._ep.host,
                port=self._ep.port,
            ),
            timeout=timeout_s,
        )
        assert isinstance(proto, _TcpClientProtocol)
        self._proto = proto

    def send(
        self,
        frame: bytes,
        prio: Prio = Prio.HI,
        coalesce_key: str | None = None,
    ) -> None:
        if self._proto is not None:
            self._proto.send(frame, prio=prio, coalesce_key=coalesce_key)

    def close(self, reason: str) -> None:
        if self._proto is not None:
            self._proto.close(reason)

    @property
    def closed(self) -> bool:
        return self._proto is None or self._proto._closed
