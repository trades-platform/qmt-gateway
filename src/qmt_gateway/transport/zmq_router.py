"""Optional ZeroMQ ROUTER/DEALER async transport plugin (§3.8).

Imports `zmq` exclusively inside the transport layer (enforced by import-linter).
"""

from __future__ import annotations

import asyncio
from collections import deque
import logging
import uuid
from collections.abc import Iterable
from typing import Any

import zmq
import zmq.asyncio
from zmq.utils.monitor import parse_monitor_message

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.errors import SessionClosed
from qmt_gateway.transport.backoff import MicroBackoff
from qmt_gateway.transport.limits import ConnectionLimiter
from qmt_gateway.transport.sched import DualPriorityScheduler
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

log = logging.getLogger("qmt_gateway.transport.zmq")
_TOMBSTONE_TTL_S: float = 60.0
_ZMQ_SNDHWM: int = 64
_ZMQ_RCVHWM: int = 256


class ZmqPeerSession(PeerSession):
    """Logical per-connection ZMQ session keyed by unique connection ROUTING_ID (§3.8.2)."""

    def __init__(
        self,
        ident: bytes,
        server: ZmqRouterServerTransport,
        opts: TransportOptions,
        remote_ip: str = "zmq",
    ) -> None:
        self.ident: bytes = ident
        self._server = server
        self._opts = opts
        self.peer_id: str = f"zmq-{ident.decode('utf-8', 'replace')}"
        self.remote_ip: str = remote_ip
        self.transport_name: str = "zmq+tcp"

        self.max_frame_bytes: int = opts.preauth_max_frame_bytes
        self.sched = DualPriorityScheduler(
            hi_max_bytes=opts.hi_queue_max_bytes,
            lo_max_keys=opts.lo_max_keys,
            wake=lambda: self._server._mark_ready(self),
        )
        self.staged: bytes | None = None
        self.backoff = MicroBackoff(base=0.0005, cap=0.010)
        self.blocked_until: float = 0.0
        self.lo_cooldown_until: float = 0.0

        self._closed: bool = False
        self._authenticated: bool = False
        self._reading_paused: bool = False
        self._paused_frames: deque[bytes] = deque()
        self._hi_waiters: list[tuple[int, asyncio.Future[None]]] = []

        self.frames_in: int = 0
        self.frames_out: int = 0
        self.bytes_in: int = 0
        self.bytes_out: int = 0

    def send(
        self,
        frame: bytes,
        prio: Prio = Prio.HI,
        coalesce_key: str | None = None,
    ) -> None:
        if self._closed:
            return
        if prio is Prio.HI:
            ok = self.sched.push_hi(frame)
            if not ok:
                self.close("slow_consumer")
        else:
            if coalesce_key is None:
                raise ValueError("LO frame requires coalesce_key")
            self.sched.push_lo(coalesce_key, frame)

    def drop_lo(self, keys: Iterable[str]) -> int:
        return self.sched.drop_lo(keys)

    def pause_reading(self) -> None:
        self._reading_paused = True

    def resume_reading(self) -> None:
        if self._reading_paused:
            self._reading_paused = False
            if self._paused_frames and not self._closed:
                asyncio.get_running_loop().call_soon(self._server._drain_paused_frames, self)

    def set_max_frame_bytes(self, n: int) -> None:
        self.max_frame_bytes = n

    def mark_authenticated(self) -> None:
        if not self._authenticated:
            self._authenticated = True
            self._server.limiter.mark_authenticated()

    def close(self, reason: str) -> None:
        self._server._close_session(self, reason)

    @property
    def closed(self) -> bool:
        return self._closed

    def hi_backlog_bytes(self) -> int:
        staged_len = len(self.staged) if self.staged is not None else 0
        return self.sched.hi_bytes + staged_len

    async def wait_hi_below(self, nbytes: int) -> None:
        if self._closed:
            raise SessionClosed("session_closed")
        if self.hi_backlog_bytes() < nbytes:
            return
        fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._hi_waiters.append((nbytes, fut))
        await fut

    def _notify_hi_waiters(self) -> None:
        if not self._hi_waiters:
            return
        remaining: list[tuple[int, asyncio.Future[None]]] = []
        cur = self.hi_backlog_bytes()
        for threshold, fut in self._hi_waiters:
            if fut.done():
                continue
            if cur < threshold:
                fut.set_result(None)
            else:
                remaining.append((threshold, fut))
        self._hi_waiters = remaining

    def _fail_hi_waiters(self, reason: str) -> None:
        waiters = self._hi_waiters
        self._hi_waiters = []
        for _threshold, fut in waiters:
            if not fut.done():
                fut.set_exception(SessionClosed(reason))

    def stats(self) -> SessionStats:
        return SessionStats(
            peer_id=self.peer_id,
            remote_ip=self.remote_ip,
            transport_name=self.transport_name,
            hi_backlog_bytes=self.hi_backlog_bytes(),
            lo_keys=len(self.sched.lo),
            coalesced_total=self.sched.coalesced,
            lo_evicted_total=self.sched.lo_evicted,
            frames_in=self.frames_in,
            frames_out=self.frames_out,
            bytes_in=self.bytes_in,
            bytes_out=self.bytes_out,
        )


def _apply_common_zmq_opts(sock: Any, opts: TransportOptions) -> None:
    sock.setsockopt(zmq.MAXMSGSIZE, opts.max_frame_bytes)
    sock.setsockopt(zmq.SNDHWM, _ZMQ_SNDHWM)
    sock.setsockopt(zmq.RCVHWM, _ZMQ_RCVHWM)
    sock.setsockopt(zmq.LINGER, 0)
    for opt_name, val in (
        ("HEARTBEAT_IVL", 1000),
        ("HEARTBEAT_TIMEOUT", 5000),
        ("HEARTBEAT_TTL", 10000),
        ("TCP_KEEPALIVE", 1),
        ("TCP_KEEPALIVE_IDLE", opts.keepalive_idle_s),
        ("TCP_KEEPALIVE_INTVL", opts.keepalive_intvl_s),
        ("TCP_KEEPALIVE_CNT", opts.keepalive_cnt),
    ):
        opt = getattr(zmq, opt_name, None)
        if opt is not None:
            try:
                sock.setsockopt(opt, val)
            except zmq.ZMQError:
                pass


class ZmqRouterServerTransport(ServerTransport):
    """ZMQ ROUTER server transport with staged_frame HI zero-loss writer & ZAP allowlist (§3.8)."""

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
        self._ctx: zmq.asyncio.Context | None = None
        self._sock: zmq.asyncio.Socket | None = None
        self._monitor_sock: zmq.asyncio.Socket | None = None
        self._zap_sock: zmq.asyncio.Socket | None = None
        self._allowed_ips: frozenset[str] = frozenset(opts.zmq_allow_ips)
        self._sessions: dict[bytes, ZmqPeerSession] = {}
        self._tombstones: dict[bytes, float] = {}
        self._ready: set[ZmqPeerSession] = set()
        self._wake = asyncio.Event()
        self._timer_handle: asyncio.TimerHandle | None = None
        self._running: bool = False
        self._reader_task: asyncio.Task[None] | None = None
        self._writer_task: asyncio.Task[None] | None = None
        self._monitor_task: asyncio.Task[None] | None = None
        self._zap_task: asyncio.Task[None] | None = None
        self._bound_address: str = ep.raw
        self._log = log
        self.monitor_accepted_total: int = 0
        self.monitor_disconnected_total: int = 0
        self.monitor_active_conns: int = 0

    async def start(self) -> None:
        ctx = zmq.asyncio.Context()
        ctx.setsockopt(zmq.LINGER, 0)
        self._ctx = ctx
        loop = asyncio.get_running_loop()
        self._running = True

        if self._allowed_ips:
            zap_sock = ctx.socket(zmq.REP)
            zap_sock.setsockopt(zmq.LINGER, 0)
            zap_sock.bind("inproc://zeromq.zap.01")
            self._zap_sock = zap_sock
            self._zap_task = loop.create_task(self._zap_loop(), name="zmq-router-zap")

        sock = ctx.socket(zmq.ROUTER)
        _apply_common_zmq_opts(sock, self.opts)
        sock.setsockopt(zmq.ROUTER_MANDATORY, 1)
        # Note: ROUTER_HANDOVER intentionally NOT set (§3.8.1).
        if self._zap_sock is not None:
            sock.setsockopt(zmq.ZAP_DOMAIN, b"global")

        bind_target = f"tcp://{self.ep.host}:{self.ep.port}"
        if self.ep.port == 0:
            port = sock.bind_to_random_port(f"tcp://{self.ep.host}")
            self._bound_address = f"zmq+tcp://{self.ep.host}:{port}"
        else:
            sock.bind(bind_target)
            self._bound_address = f"zmq+tcp://{self.ep.host}:{self.ep.port}"

        self._sock = sock

        # Socket monitor for underlying TCP connection counts (§3.6, Carbon P1-1)
        ev_acc = getattr(zmq, "EVENT_ACCEPTED", 0)
        ev_disc = getattr(zmq, "EVENT_DISCONNECTED", 0)
        if ev_acc or ev_disc:
            try:
                self._monitor_sock = sock.get_monitor_socket(events=ev_acc | ev_disc)
                self._monitor_task = loop.create_task(self._monitor_loop(), name="zmq-router-mon")
            except zmq.ZMQError:
                self._monitor_sock = None

        self._reader_task = loop.create_task(self._router_reader(), name="zmq-router-rd")
        self._writer_task = loop.create_task(self._router_writer(), name="zmq-router-wr")

    async def _zap_loop(self) -> None:
        zap_sock = self._zap_sock
        if zap_sock is None:
            return
        try:
            while self._running:
                msg = await zap_sock.recv_multipart()
                if len(msg) < 6:
                    if len(msg) >= 2:
                        await zap_sock.send_multipart([b"1.0", msg[1], b"400", b"Not enough frames", b"", b""])
                    continue
                version, req_id, _domain, address_b, _ident, _mech = msg[:6]
                if version != b"1.0":
                    await zap_sock.send_multipart([b"1.0", req_id, b"400", b"Invalid version", b"", b""])
                    continue
                addr = address_b.decode("utf-8", "replace")
                if addr in self._allowed_ips:
                    await zap_sock.send_multipart([b"1.0", req_id, b"200", b"OK", b"anonymous", b""])
                else:
                    await zap_sock.send_multipart([b"1.0", req_id, b"400", b"Address not allowed", b"", b""])
        except asyncio.CancelledError:
            pass
        except zmq.ZMQError:
            pass
        except Exception:
            if self._running:
                self._log.exception("zmq zap loop error")

    async def _monitor_loop(self) -> None:
        msock = self._monitor_sock
        if msock is None:
            return
        ev_acc = getattr(zmq, "EVENT_ACCEPTED", 0)
        ev_disc = getattr(zmq, "EVENT_DISCONNECTED", 0)
        try:
            while self._running:
                parts = await msock.recv_multipart()
                evt = parse_monitor_message(parts)
                code = evt.get("event", 0)
                if code == ev_acc:
                    self.monitor_accepted_total += 1
                    self.monitor_active_conns += 1
                elif code == ev_disc:
                    self.monitor_disconnected_total += 1
                    self.monitor_active_conns = max(0, self.monitor_active_conns - 1)
        except asyncio.CancelledError:
            pass
        except zmq.ZMQError:
            pass
        except Exception:
            if self._running:
                self._log.exception("zmq router monitor error")

    async def stop(self, grace_s: float = 1.0) -> None:
        self._running = False
        for session in list(self._sessions.values()):
            self._close_session(session, "server_stop", send_bye=True)
        self._wake.set()
        if self._timer_handle is not None:
            self._timer_handle.cancel()
            self._timer_handle = None

        tasks = [
            t
            for t in (self._reader_task, self._writer_task, self._monitor_task, self._zap_task)
            if t is not None
        ]
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._reader_task = None
        self._writer_task = None
        self._monitor_task = None
        self._zap_task = None

        if self._sock is not None:
            try:
                self._sock.disable_monitor()
            except Exception:
                pass
        if self._monitor_sock is not None:
            try:
                self._monitor_sock.close(linger=0)
            except Exception:
                pass
            self._monitor_sock = None
        if self._sock is not None:
            try:
                self._sock.close(linger=0)
            except Exception:
                pass
            self._sock = None
        if self._zap_sock is not None:
            try:
                self._zap_sock.close(linger=0)
            except Exception:
                pass
            self._zap_sock = None
        if self._ctx is not None:
            try:
                self._ctx.destroy(linger=0)
            except Exception:
                pass
            self._ctx = None

    @property
    def bound_address(self) -> str:
        return self._bound_address

    def _mark_ready(self, session: ZmqPeerSession) -> None:
        if not session.closed:
            self._ready.add(session)
            self._wake.set()

    def _prune_tombstones(self, now: float) -> None:
        if len(self._tombstones) > 1024:
            expired = [k for k, exp in self._tombstones.items() if now >= exp]
            for k in expired:
                self._tombstones.pop(k, None)

    def _drain_paused_frames(self, session: ZmqPeerSession) -> None:
        while not session.closed and not session._reading_paused and session._paused_frames:
            frame = session._paused_frames.popleft()
            try:
                self.handler.on_frame(session, frame)
            except Exception:
                self._log.exception("zmq peer %s on_frame error (resumed)", session.peer_id)

    def _close_session(
        self,
        session: ZmqPeerSession,
        reason: str,
        *,
        send_bye: bool = True,
    ) -> None:
        if session._closed:
            return
        session._closed = True
        self._ready.discard(session)
        session._paused_frames.clear()
        self._sessions.pop(session.ident, None)
        now = self._clock.mono()
        self._tombstones[session.ident] = now + _TOMBSTONE_TTL_S
        self._prune_tombstones(now)

        # Carbon P0-2: flush staged + queued HI control frames (e.g. auth_fail / bye) via NOBLOCK before closing
        sent_term_ctrl = False
        can_flush = self._sock is not None and reason not in (
            "slow_consumer",
            "bad_frame",
            "auth_timeout",
            "unreachable",
            "zmq_error",
        )
        if can_flush and self._sock is not None:
            to_flush: list[bytes] = []
            if session.staged is not None:
                to_flush.append(session.staged)
            for _ in range(16):
                f = session.sched.pop_hi()
                if f is None:
                    break
                to_flush.append(f)
            for payload in to_flush:
                try:
                    zmq.Socket.send(self._sock, session.ident, flags=zmq.NOBLOCK | zmq.SNDMORE, copy=False)
                    zmq.Socket.send(self._sock, payload, flags=zmq.NOBLOCK, copy=False)
                    session.frames_out += 1
                    session.bytes_out += len(payload)
                    if b"auth_fail" in payload or b"bye" in payload:
                        sent_term_ctrl = True
                except zmq.ZMQError:
                    break
        session.staged = None

        if send_bye and not sent_term_ctrl and can_flush and self._sock is not None:
            bye = f'{{"v":1,"t":"bye","ts_us":{self._clock.now_us()}}}'.encode("utf-8")
            try:
                zmq.Socket.send(self._sock, session.ident, flags=zmq.NOBLOCK | zmq.SNDMORE, copy=False)
                zmq.Socket.send(self._sock, bye, flags=zmq.NOBLOCK, copy=False)
            except zmq.ZMQError:
                pass

        self.limiter.release(session.remote_ip, was_authenticated=session._authenticated)
        session._fail_hi_waiters(reason)
        self.handler.on_disconnect(session, reason)

    async def _router_reader(self) -> None:
        sock = self._sock
        if sock is None:
            return
        try:
            while self._running:
                try:
                    parts = await sock.recv_multipart(copy=False)
                except asyncio.CancelledError:
                    raise
                except zmq.ZMQError as exc:
                    if not self._running:
                        break
                    self._log.exception("router reader ZMQError: %s", exc)
                    continue

                # Per-frame isolation (Opus P0-3, Carbon P0-1) + real Peer-Address extraction (Carbon P1-1)
                ident: bytes | None = None
                session: ZmqPeerSession | None = None
                try:
                    if len(parts) < 2:
                        del parts
                        continue
                    ident = bytes(parts[0].bytes)
                    frame_obj = parts[-1]
                    frame = bytes(frame_obj.bytes)
                    peer_ip = ""
                    try:
                        raw_peer = frame_obj.get("Peer-Address")
                        if isinstance(raw_peer, str) and raw_peer:
                            peer_ip = raw_peer
                        elif isinstance(raw_peer, bytes) and raw_peer:
                            peer_ip = raw_peer.decode("ascii", "replace")
                    except Exception:
                        peer_ip = ""
                    finally:
                        del frame_obj
                        del parts
                    remote_ip = peer_ip or "zmq"
                    now = self._clock.mono()

                    exp = self._tombstones.get(ident)
                    if exp is not None:
                        if now < exp:
                            continue
                        self._tombstones.pop(ident, None)

                    session = self._sessions.get(ident)
                    if session is None:
                        allowed, _reason = self.limiter.try_accept(remote_ip)
                        if not allowed:
                            # Short tombstone + best-effort bye to avoid repeated try_accept spam (Carbon P1-1)
                            self._tombstones[ident] = now + 5.0
                            self._prune_tombstones(now)
                            bye = f'{{"v":1,"t":"bye","ts_us":{self._clock.now_us()}}}'.encode("utf-8")
                            try:
                                zmq.Socket.send(sock, ident, flags=zmq.NOBLOCK | zmq.SNDMORE, copy=False)
                                zmq.Socket.send(sock, bye, flags=zmq.NOBLOCK, copy=False)
                            except zmq.ZMQError:
                                pass
                            continue
                        session = ZmqPeerSession(ident=ident, server=self, opts=self.opts, remote_ip=remote_ip)
                        self._sessions[ident] = session
                        self.handler.on_connect(session)
                        if session.closed:
                            continue

                    if len(frame) == 0 or len(frame) > session.max_frame_bytes:
                        self._close_session(session, "bad_frame")
                        continue

                    session.frames_in += 1
                    session.bytes_in += len(frame)
                    if session._reading_paused:
                        if len(session._paused_frames) >= 4096:
                            self._close_session(session, "slow_consumer")
                        else:
                            session._paused_frames.append(frame)
                        continue
                    self.handler.on_frame(session, frame)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    self._log.exception(
                        "router reader per-frame error (peer=%s)",
                        session.peer_id if session is not None else repr(ident),
                    )
        except asyncio.CancelledError:
            pass

    async def _router_writer(self) -> None:
        sock = self._sock
        if sock is None:
            return
        try:
            while self._running:
                progressed = False
                now = self._clock.mono()
                for s in list(self._ready):
                    if s.closed:
                        self._ready.discard(s)
                        continue
                    if s.blocked_until > now:
                        continue
                    f = s.staged
                    if f is None:
                        allow_lo = now >= s.lo_cooldown_until
                        f = s.sched.pop_hi() or (s.sched.pop_lo() if allow_lo else None)
                        if f is None:
                            self._ready.discard(s)
                            continue
                    try:
                        await sock.send_multipart((s.ident, f), flags=zmq.NOBLOCK, copy=False)
                        s.staged = None
                        s.backoff.reset()
                        s.frames_out += 1
                        s.bytes_out += len(f)
                        s._notify_hi_waiters()
                        progressed = True
                    except zmq.Again:
                        s.staged = f
                        s.blocked_until = now + s.backoff.next()
                        s.lo_cooldown_until = s.blocked_until + 0.005
                    except zmq.ZMQError as e:
                        if e.errno == zmq.EHOSTUNREACH:
                            s.staged = None
                            self._close_session(s, "unreachable", send_bye=False)
                        else:
                            self._log.exception("router send failed: %s", e)
                            s.staged = None
                            self._close_session(s, "zmq_error", send_bye=False)

                if not progressed:
                    await self._wake_or_sleep(self._earliest_blocked(now))
        except asyncio.CancelledError:
            pass

    def _earliest_blocked(self, now: float) -> float | None:
        earliest: float | None = None
        for s in self._ready:
            if s.closed:
                continue
            t = s.blocked_until
            if s.staged is None and not s.sched.has_hi() and s.sched.has_lo():
                t = max(t, s.lo_cooldown_until)
            if t > now and (earliest is None or t < earliest):
                earliest = t
        return earliest

    async def _wake_or_sleep(self, earliest_blocked: float | None) -> None:
        self._wake.clear()
        if not self._running:
            return
        now = self._clock.mono()
        # Re-check immediately runnable sessions after clearing event
        for s in self._ready:
            if s.closed:
                continue
            if s.blocked_until <= now and (
                s.staged is not None
                or s.sched.has_hi()
                or (s.sched.has_lo() and now >= s.lo_cooldown_until)
            ):
                return
        if self._timer_handle is not None:
            self._timer_handle.cancel()
            self._timer_handle = None
        if earliest_blocked is not None:
            delay = max(0.0005, earliest_blocked - now)
            self._timer_handle = asyncio.get_running_loop().call_later(delay, self._wake.set)
        await self._wake.wait()
        if self._timer_handle is not None:
            self._timer_handle.cancel()
            self._timer_handle = None


class ZmqDealerClientTransport(ClientTransport):
    """Async ZMQ DEALER client transport for tests/tools with unique per-connect ROUTING_ID."""

    def __init__(
        self,
        ep: Endpoint,
        opts: TransportOptions,
        handler: ClientHandler,
        *,
        agent_id: str = "client",
        clock: Clock | None = None,
    ) -> None:
        self._ep = ep
        self._opts = opts
        self._handler = handler
        self._agent_id = agent_id
        self._clock = clock or SystemClock()
        self.routing_id: bytes = f"A:{agent_id}:{uuid.uuid4().hex[:16]}".encode("ascii")

        self._ctx: zmq.asyncio.Context | None = None
        self._sock: zmq.asyncio.Socket | None = None
        self._wake = asyncio.Event()
        self._sched = DualPriorityScheduler(
            hi_max_bytes=opts.hi_queue_max_bytes,
            lo_max_keys=opts.lo_max_keys,
            wake=self._wake.set,
        )
        self._closed: bool = False
        self._disconnect_fired: bool = False
        self._reader_task: asyncio.Task[None] | None = None
        self._writer_task: asyncio.Task[None] | None = None

    async def connect(self, timeout_s: float) -> None:
        ctx = zmq.asyncio.Context()
        ctx.setsockopt(zmq.LINGER, 0)
        sock = ctx.socket(zmq.DEALER)
        sock.setsockopt(zmq.ROUTING_ID, self.routing_id)
        sock.setsockopt(zmq.RECONNECT_IVL, -1)
        sock.setsockopt(zmq.IMMEDIATE, 1)
        _apply_common_zmq_opts(sock, self._opts)
        sock.connect(f"tcp://{self._ep.host}:{self._ep.port}")
        self._ctx = ctx
        self._sock = sock
        loop = asyncio.get_running_loop()
        self._reader_task = loop.create_task(self._read_loop())
        self._writer_task = loop.create_task(self._write_loop())

    async def _read_loop(self) -> None:
        sock = self._sock
        if sock is None:
            return
        try:
            while not self._closed:
                frame = await sock.recv()
                if not self._closed:
                    self._handler.on_frame(frame)
        except asyncio.CancelledError:
            pass
        except (zmq.ZMQError, OSError):
            if not self._closed:
                self.close("zmq_error")

    async def _write_loop(self) -> None:
        sock = self._sock
        if sock is None:
            return
        staged: bytes | None = None
        backoff = MicroBackoff()
        try:
            while not self._closed:
                f = staged if staged is not None else (self._sched.pop_hi() or self._sched.pop_lo())
                if f is None:
                    self._wake.clear()
                    if self._closed or self._sched.has_hi() or self._sched.has_lo():
                        continue
                    await self._wake.wait()
                    continue
                try:
                    await sock.send(f, flags=zmq.NOBLOCK, copy=False)
                    staged = None
                    backoff.reset()
                except zmq.Again:
                    staged = f
                    await asyncio.sleep(backoff.next())
        except asyncio.CancelledError:
            pass
        except (zmq.ZMQError, OSError):
            if not self._closed:
                self.close("zmq_error")

    def send(
        self,
        frame: bytes,
        prio: Prio = Prio.HI,
        coalesce_key: str | None = None,
    ) -> None:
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
        self._wake.set()
        pending = [t for t in (self._reader_task, self._writer_task) if t is not None and not t.done()]
        for t in pending:
            t.cancel()
        self._reader_task = None
        self._writer_task = None

        sock = self._sock
        self._sock = None
        ctx = self._ctx
        self._ctx = None

        def _finalize() -> None:
            if sock is not None:
                try:
                    sock.close(linger=0)
                except Exception:
                    pass
            if ctx is not None:
                try:
                    ctx.destroy(linger=0)
                except Exception:
                    pass

        try:
            loop = asyncio.get_running_loop()
            loop_open = not loop.is_closed()
        except RuntimeError:
            loop_open = False

        if pending and loop_open:
            remaining = len(pending)

            def _on_task_done(_t: asyncio.Task[None]) -> None:
                nonlocal remaining
                remaining -= 1
                if remaining <= 0:
                    _finalize()

            for t in pending:
                t.add_done_callback(_on_task_done)
        else:
            _finalize()

        if not self._disconnect_fired:
            self._disconnect_fired = True
            self._handler.on_disconnect(reason)

    @property
    def closed(self) -> bool:
        return self._closed
