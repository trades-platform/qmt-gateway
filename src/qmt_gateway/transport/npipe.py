"""Windows named pipe ``npipe://./pipe/<name>`` server/client transports (§3.10).

One ``qgw-npipe-<name>`` reactor thread per endpoint owns every Win32 handle, overlapped op and the IOCP port; the
asyncio loop (Selector, Proactor or uvloop alike) only exchanges commands/events with it:

    loop thread                                         reactor thread (sole owner of handles / ops / port)
    NpipePeerSession (TcpPeerSession subclass)
      ^ asyncio.Protocol callbacks
    _NpipeStreamTransport (asyncio.Transport) --cmd deque + wake packet--> NpipeReactor --> PipeServerBackend
      ^-------------------- loop.call_soon_threadsafe(pipe_accepted/data/eof/tx_done/error/closed) <--+

Reactor rules: an issued op stays in ``_inflight`` until its completion packet is dequeued (R1; synchronous success
still queues a packet), ops failing at issue have no packet (R2), ERROR_PIPE_CONNECTED has no packet (R3), wake
packets carry a non-zero cookie (R4), only the reactor thread calls Win32 (R6), CloseHandle with ops in flight is
fine because their packets still arrive (R7), and ops that never complete are leaked into ``_LEAKED``, never freed.
"""

from __future__ import annotations

import asyncio
import collections
import logging
import threading
import time
import uuid
from collections.abc import Callable, Iterable
from typing import Any, Protocol, cast

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.errors import ConfigError
from qmt_gateway.transport.limits import ConnectionLimiter
from qmt_gateway.transport.npipe_backend import (
    EOF_ERRORS,
    ERROR_ACCESS_DENIED,
    ERROR_BROKEN_PIPE,
    ERROR_MORE_DATA,
    ERROR_OPERATION_ABORTED,
    ERROR_PIPE_BUSY,
    IO_CHUNK,
    PIPE_UNLIMITED_INSTANCES,
    WAKE_COOKIE,
    IoOp,
    PipeError,
    PipeServerBackend,
    default_backend,
)
from qmt_gateway.transport.spi import (
    ClientHandler,
    ClientTransport,
    Endpoint,
    Prio,
    ServerHandler,
    ServerTransport,
    SessionSecurity,
    TransportOptions,
)
from qmt_gateway.transport.tcp import TcpPeerSession, _TcpClientProtocol, _write_buffer_limits

log = logging.getLogger("qmt_gateway.transport.npipe")

RX_CREDIT = 1 << 20  # max bytes posted to the loop but not yet consumed by the protocol (replaces pause commands)
STOP_DRAIN_S = 5.0
RETRY_MIN_S = 0.01
RETRY_MAX_S = 1.0
MAX_TIMER_MS = 1000

BackendFactory = Callable[[], PipeServerBackend]

# Ops whose completion never arrived during shutdown: kept alive forever (leak, never use-after-free).
_LEAKED: list[IoOp] = []


class RxCredit:
    """Single-writer counters shared by reactor (posted, blocked=True) and loop (consumed, blocked=False)."""

    __slots__ = ("posted", "consumed", "blocked")

    def __init__(self) -> None:
        self.posted = 0
        self.consumed = 0
        self.blocked = False


class _PipeSink(Protocol):
    def pipe_accepted(self, cid: int, remote_key: str, pid: int | None, credit: RxCredit) -> None: ...
    def pipe_data(self, cid: int, data: bytes) -> None: ...
    def pipe_eof(self, cid: int) -> None: ...
    def pipe_tx_done(self, cid: int, n: int) -> None: ...
    def pipe_error(self, cid: int, reason: str) -> None: ...
    def pipe_closed(self, cid: int) -> None: ...
    def pipe_squatted(self) -> None: ...


class _Listener:
    __slots__ = ("h", "op", "closed")

    def __init__(self, h: int) -> None:
        self.h = h
        self.op: IoOp | None = None
        self.closed = False


class _Conn:
    __slots__ = (
        "cid",
        "h",
        "server_side",
        "credit",
        "rx_op",
        "tx_op",
        "tx_len",
        "txq",
        "inflight",
        "closing",
        "aborting",
        "linger_deadline",
        "eof",
        "dead",
        "needs_assoc",
    )

    def __init__(self, cid: int, h: int, *, server_side: bool) -> None:
        self.cid = cid
        self.h: int | None = h
        self.server_side = server_side
        self.credit = RxCredit()
        self.rx_op: IoOp | None = None
        self.tx_op: IoOp | None = None
        self.tx_len = 0
        self.txq: collections.deque[memoryview] = collections.deque()
        self.inflight = 0
        self.closing = False
        self.aborting = False
        self.linger_deadline = 0.0
        self.eof = False
        self.dead = False
        self.needs_assoc = False


_Owner = _Listener | _Conn


class NpipeReactor:
    """IOCP completion loop on a dedicated thread; all methods prefixed ``_`` run on that thread only."""

    def __init__(
        self,
        *,
        pipe_name: str,
        backend: PipeServerBackend,
        loop: asyncio.AbstractEventLoop,
        sink: _PipeSink,
        thread_name: str,
        backlog: int = 4,
        buffer_bytes: int = 64 << 10,
        sddl: str = "",
        linger_s: float = 2.0,
        exit_when_idle: bool = False,
    ) -> None:
        self._name = pipe_name
        self._backend = backend
        self._loop = loop
        self._sink = sink
        self._thread_name = thread_name
        self._backlog = max(1, backlog)
        self._buffer_bytes = buffer_bytes
        self._sddl = sddl
        self._linger_s = linger_s
        self._exit_when_idle = exit_when_idle

        self._port_lock = threading.Lock()
        self._port_open = False
        self._port_closed = False
        self._wake_posted = False
        self._cmds: collections.deque[tuple[Any, ...]] = collections.deque()

        self._inflight: dict[int, tuple[IoOp, _Owner, str]] = {}
        self._conns: dict[int, _Conn] = {}
        self._listeners: dict[int, _Listener] = {}
        self._instances = 0
        # Last server instance kept open (no I/O) while no replacement can be created: the name never has zero
        # instances of ours at runtime, so no other process can claim it in a retry/backoff window.
        self._anchor_h: int | None = None
        self._next_cid = 1
        self._accepting = False
        self._retry_at: float | None = None
        self._retry_delay = RETRY_MIN_S
        self._stopping = False
        self._stop_deadline = 0.0
        self._loop_dead = False
        self._thread: threading.Thread | None = None
        self.exited = False
        self.squatted = False
        self.create_failures = 0

    # ---- loop-thread API ----

    def start_server(self) -> None:
        """Claim the name with FILE_FLAG_FIRST_PIPE_INSTANCE before the thread exists (fail-closed, like EADDRINUSE)."""
        self._open_port()
        try:
            h0 = self._backend.create_instance(
                self._name, first=True, buffer_bytes=self._buffer_bytes, sddl=self._sddl
            )
        except PipeError as exc:
            self._close_port()
            if exc.winerror == ERROR_ACCESS_DENIED:
                raise ConfigError(
                    f"npipe name {self._name!r} already in use (another gateway or squatting process)"
                ) from exc
            raise ConfigError(f"npipe create failed for {self._name!r}: winerror={exc.winerror}") from exc
        except BaseException:
            self._close_port()
            raise
        self._listeners[h0] = _Listener(h0)
        self._instances = 1
        self._accepting = True

    def adopt_client(self, h: int) -> tuple[int, RxCredit]:
        """Adopt an opened client handle before start(); returns (cid, credit)."""
        if not self._port_open:
            self._open_port()
        c = self._new_conn(h, server_side=False)
        c.needs_assoc = True
        return c.cid, c.credit

    def start(self) -> None:
        t = threading.Thread(target=self._run, name=self._thread_name, daemon=True)
        self._thread = t
        t.start()

    def submit(self, cmd: tuple[Any, ...]) -> bool:
        """Queue a command for the reactor thread (thread-safe); False once the reactor has exited."""
        with self._port_lock:
            if self._port_closed or not self._port_open:
                return False
            self._cmds.append(cmd)
            if self._wake_posted:
                return True
            self._wake_posted = True
            try:
                self._backend.post_wake()
            except PipeError:
                self._wake_posted = False
                log.exception("npipe reactor %s: post_wake failed", self._name)
                return False
        return True

    async def shutdown(self, timeout_s: float = STOP_DRAIN_S + 1.0) -> None:
        """Stop the reactor and wait (without blocking the loop) until its thread exited."""
        t = self._thread
        if t is None:
            self._close_port()
            self.exited = True
            return
        self.submit(("stop",))
        deadline = time.monotonic() + timeout_s
        while t.is_alive() and time.monotonic() < deadline:
            await asyncio.sleep(0.005)
        if t.is_alive():
            log.error("npipe reactor thread %s did not exit within %.1fs", t.name, timeout_s)
        else:
            t.join()
        await asyncio.sleep(0)

    @property
    def thread(self) -> threading.Thread | None:
        return self._thread

    def inflight_count(self) -> int:
        return len(self._inflight)

    # ---- port helpers ----

    def _open_port(self) -> None:
        self._backend.open_port()
        with self._port_lock:
            self._port_open = True
            self._port_closed = False

    def _close_port(self) -> None:
        with self._port_lock:
            if not self._port_open or self._port_closed:
                return
            self._port_closed = True
            try:
                self._backend.close_port()
            except PipeError:
                log.exception("npipe reactor %s: close_port failed", self._name)

    def _post(self, fn: Callable[..., None], *args: Any) -> None:
        if self._loop_dead:
            return
        try:
            self._loop.call_soon_threadsafe(fn, *args)
        except RuntimeError:
            # Loop closed underneath us (R8): nobody will ever consume events, release everything ourselves.
            self._loop_dead = True
            if not self._stopping:
                self._begin_stop()

    # ---- thread main ----

    def _run(self) -> None:
        try:
            self._bootstrap()
            while not (self._stopping and (not self._inflight or time.monotonic() >= self._stop_deadline)):
                try:
                    addr = self._backend.wait(self._next_timeout_ms())
                except PipeError:
                    log.exception("npipe reactor %s: completion port wait failed", self._name)
                    break
                if addr == WAKE_COOKIE:
                    with self._port_lock:
                        self._wake_posted = False
                    self._drain_cmds()
                elif addr is not None:
                    self._on_completion(addr)
                self._on_timers()
        except BaseException:
            log.exception("npipe reactor %s crashed", self._name)
        finally:
            self._teardown()

    def _bootstrap(self) -> None:
        ready: list[int] = []
        failed: list[_Listener] = []
        for lst in list(self._listeners.values()):
            state = self._arm_listener(lst)
            if state == "connected":
                ready.append(lst.h)
            elif state == "failed":
                failed.append(lst)
        for c in list(self._conns.values()):
            if c.needs_assoc and c.h is not None:
                c.needs_assoc = False
                try:
                    self._backend.associate(c.h)
                except PipeError as exc:
                    self._conn_failed(c, exc.winerror, "associate")
                    continue
                self._issue_read(c)
        self._replenish()
        # Anchor invariant: failed instances are closed only after their replacements exist.
        for lst in failed:
            self._drop_listener(lst)
        if failed:
            self._replenish()
        for h in ready:
            self._adopt_server_conn(h)

    def _next_timeout_ms(self) -> int:
        now = time.monotonic()
        nxt = now + MAX_TIMER_MS / 1000.0
        if self._retry_at is not None:
            nxt = min(nxt, self._retry_at)
        if self._stopping:
            nxt = min(nxt, now + 0.1, self._stop_deadline)
        for c in self._conns.values():
            if c.closing and not c.aborting and c.h is not None:
                nxt = min(nxt, c.linger_deadline)
        return max(0, min(MAX_TIMER_MS, int((nxt - now) * 1000.0 + 0.999)))

    def _on_timers(self) -> None:
        now = time.monotonic()
        if self._retry_at is not None and now >= self._retry_at:
            self._retry_at = None
            self._replenish()
        for c in list(self._conns.values()):
            if c.closing and not c.aborting and c.h is not None and now >= c.linger_deadline:
                # Peer never drained our final frames: escalate graceful close to abort (pitfall #26).
                self._abort(c)

    def _drain_cmds(self) -> None:
        while True:
            try:
                cmd = self._cmds.popleft()
            except IndexError:
                return
            kind = cmd[0]
            try:
                if kind == "write":
                    self._cmd_write(cmd[1], cmd[2])
                elif kind == "close":
                    c = self._conns.get(cmd[1])
                    if c is not None:
                        self._close_graceful(c)
                elif kind == "abort":
                    c = self._conns.get(cmd[1])
                    if c is not None:
                        self._abort(c)
                elif kind == "kick":
                    c = self._conns.get(cmd[1])
                    if c is not None:
                        self._issue_read(c)
                elif kind == "stop_listen":
                    self._stop_listen()
                elif kind == "stop":
                    self._begin_stop()
            except Exception:
                log.exception("npipe reactor %s: command %s failed", self._name, kind)

    def _on_completion(self, addr: int) -> None:
        entry = self._inflight.pop(addr, None)
        if entry is None:
            log.error("npipe reactor %s: completion for unknown op %#x", self._name, addr)
            return
        op, owner, kind = entry
        err, payload = op.result()
        if isinstance(owner, _Listener):
            owner.op = None
            self._on_connect_done(owner, err)
            return
        owner.inflight -= 1
        if kind == "read":
            owner.rx_op = None
            self._on_read_done(owner, err, payload)
        else:
            owner.tx_op = None
            self._on_write_done(owner, err, payload)
        self._maybe_finish(owner)

    # ---- listening instances ----

    def _arm_listener(self, lst: _Listener) -> str:
        """Associate + ConnectNamedPipe -> "armed" | "connected" (ERROR_PIPE_CONNECTED, R3) | "failed".

        A failed instance (e.g. 232: a client came and went before ConnectNamedPipe, R2, no packet) is removed from
        the listening set but left open: the caller closes it only after a replacement exists (anchor invariant).
        """
        try:
            self._backend.associate(lst.h)
            op = self._backend.start_connect(lst.h)
        except PipeError as exc:
            self._listeners.pop(lst.h, None)
            log.debug("npipe %r: ConnectNamedPipe failed at issue (winerror=%s)", self._name, exc.winerror)
            return "failed"
        if op is None:
            self._listeners.pop(lst.h, None)
            return "connected"
        lst.op = op
        self._inflight[op.address] = (op, lst, "connect")
        return "armed"

    def _drop_listener(self, lst: _Listener) -> None:
        self._listeners.pop(lst.h, None)
        if lst.closed:
            return
        lst.closed = True
        if lst.op is not None:
            self._safe(self._backend.cancel_op, lst.h, lst.op)
        self._close_instance(lst.h)

    def _close_instance(self, h: int) -> None:
        """CloseHandle one server instance -- except our last one while still accepting (anchor invariant).

        A replacement is created first, ignoring the retry backoff; if that fails too the handle is parked as
        ``_anchor_h`` (no further I/O; cancelled ops still complete) and released once a replacement exists.
        """
        if self._instances == 1 and self._accepting and not self._stopping and self._anchor_h is None:
            self._replenish(force=True)
            if self._instances == 1:
                self._anchor_h = h
                log.warning("npipe %r: no replacement instance yet; keeping the last one open as anchor", self._name)
                return
        self._safe(self._backend.close_handle, h)
        self._instances -= 1

    def _release_anchor(self) -> None:
        h = self._anchor_h
        if h is None:
            return
        self._anchor_h = None
        self._safe(self._backend.close_handle, h)
        self._instances -= 1

    def _replenish(self, *, force: bool = False) -> None:
        """Keep ``backlog`` listening instances posted; always replenish before handing out or closing one.

        ``force`` skips a pending retry backoff (used right before closing what would be our last instance).
        """
        ready: list[int] = []
        failed: list[_Listener] = []
        attempts = 0
        while self._accepting and not self._stopping and len(self._listeners) < self._backlog:
            if self._retry_at is not None and not force:
                break
            attempts += 1
            if attempts > 2 * self._backlog + 2:
                self._schedule_retry(ERROR_PIPE_BUSY)
                break
            if self._instances >= PIPE_UNLIMITED_INSTANCES:
                self._schedule_retry(ERROR_PIPE_BUSY)
                break
            first = self._instances == 0
            try:
                h = self._backend.create_instance(
                    self._name, first=first, buffer_bytes=self._buffer_bytes, sddl=self._sddl
                )
            except PipeError as exc:
                if first and exc.winerror == ERROR_ACCESS_DENIED:
                    # Our instance count hit zero and someone else now owns the name.
                    self.squatted = True
                    self._accepting = False
                    log.critical(
                        "NPIPE_SQUATTED: npipe name %r taken over by another process; endpoint stopped accepting",
                        self._name,
                    )
                    self._post(self._sink.pipe_squatted)
                    break
                self.create_failures += 1
                self._schedule_retry(exc.winerror)
                break
            self._instances += 1
            self._retry_delay = RETRY_MIN_S
            # The fresh instance now holds the name: the anchor (if any) can go.
            self._release_anchor()
            lst = _Listener(h)
            self._listeners[h] = lst
            state = self._arm_listener(lst)
            if state == "connected":
                ready.append(h)
            elif state == "failed":
                failed.append(lst)
        for lst in failed:
            self._drop_listener(lst)
        for h in ready:
            self._adopt_server_conn(h)

    def _schedule_retry(self, winerror: int) -> None:
        if self._retry_at is None:
            self._retry_at = time.monotonic() + self._retry_delay
            self._retry_delay = min(RETRY_MAX_S, self._retry_delay * 2)
            log.warning("npipe %r: listener create/connect failed (winerror=%s); retrying", self._name, winerror)

    def _on_connect_done(self, lst: _Listener, err: int) -> None:
        self._listeners.pop(lst.h, None)
        if lst.closed:
            return
        # Replenish first while this instance still anchors the name, then hand it out or close it.
        self._replenish()
        if err != 0 or not self._accepting or self._stopping:
            self._drop_listener(lst)
            return
        self._adopt_server_conn(lst.h)

    def _stop_listen(self) -> None:
        self._accepting = False
        for lst in list(self._listeners.values()):
            self._drop_listener(lst)
        self._release_anchor()

    # ---- connections ----

    def _new_conn(self, h: int, *, server_side: bool) -> _Conn:
        cid = self._next_cid
        self._next_cid += 1
        c = _Conn(cid, h, server_side=server_side)
        self._conns[cid] = c
        return c

    def _adopt_server_conn(self, h: int) -> None:
        c = self._new_conn(h, server_side=True)
        try:
            pid = self._backend.client_pid(h)
        except PipeError:
            pid = None
        remote_key = f"npipe:pid={pid}" if pid is not None else "npipe:pid=?"
        # pipe_accepted is queued before any pipe_data of this cid: call_soon_threadsafe is FIFO.
        self._post(self._sink.pipe_accepted, c.cid, remote_key, pid, c.credit)
        self._issue_read(c)

    def _issue_read(self, c: _Conn) -> None:
        if c.rx_op is not None or c.closing or c.eof or c.h is None or c.needs_assoc:
            return
        cr = c.credit
        if cr.posted - cr.consumed >= RX_CREDIT:
            cr.blocked = True
            # Re-check after publishing blocked: the loop consumes, then checks blocked (no lost kick).
            if cr.posted - cr.consumed >= RX_CREDIT:
                return
            cr.blocked = False
        try:
            op = self._backend.start_read(c.h, IO_CHUNK)
        except PipeError as exc:
            if exc.winerror in EOF_ERRORS:
                # Peer closed before this read could be issued (R2, no packet): same graceful EOF as a completed
                # read, so frames still buffered in a paused transport are delivered before eof_received().
                c.eof = True
                self._post(self._sink.pipe_eof, c.cid)
            else:
                self._conn_failed(c, exc.winerror, "read")
            return
        c.rx_op = op
        c.inflight += 1
        self._inflight[op.address] = (op, c, "read")

    def _on_read_done(self, c: _Conn, err: int, payload: bytes | int) -> None:
        if c.closing:
            return
        data = payload if isinstance(payload, bytes) else b""
        if data:
            # Bytes that reached us are valid stream data whatever the status (_overlapped folds a final 109 read).
            c.credit.posted += len(data)
            self._post(self._sink.pipe_data, c.cid, data)
        if err in (0, ERROR_MORE_DATA, ERROR_OPERATION_ABORTED):
            # 0 bytes with success is a zero-length client WriteFile, not EOF (pipe EOF is only 109/232/233/64);
            # 995 is not our cancel (we never cancel reads unless closing): reissue, the stream is intact.
            self._issue_read(c)
            return
        if err in EOF_ERRORS:
            c.eof = True
            self._post(self._sink.pipe_eof, c.cid)
            return
        self._conn_failed(c, err, "read")

    def _cmd_write(self, cid: int, data: bytes) -> None:
        c = self._conns.get(cid)
        if c is None or c.aborting or c.h is None or not data:
            return
        mv = memoryview(data)
        for off in range(0, len(mv), IO_CHUNK):
            c.txq.append(mv[off : off + IO_CHUNK])
        self._pump_tx(c)

    def _pump_tx(self, c: _Conn) -> None:
        if c.tx_op is not None or c.h is None:
            return
        if not c.txq:
            if c.closing:
                self._close_handle(c)
            return
        chunk = c.txq.popleft()
        if len(chunk) < IO_CHUNK and c.txq and len(c.txq[0]) < IO_CHUNK:
            # Coalesce small frames into one WriteFile (<= 64 KiB): fewer syscalls and completion packets.
            parts = [chunk]
            size = len(chunk)
            while c.txq and size + len(c.txq[0]) <= IO_CHUNK:
                nxt = c.txq.popleft()
                parts.append(nxt)
                size += len(nxt)
            if len(parts) > 1:
                chunk = memoryview(b"".join(parts))
        try:
            op = self._backend.start_write(c.h, chunk)
        except PipeError as exc:
            c.txq.clear()
            self._conn_failed(c, exc.winerror, "write")
            if c.closing:
                self._close_handle(c)
            return
        c.tx_op = op
        c.tx_len = len(chunk)
        c.inflight += 1
        self._inflight[op.address] = (op, c, "write")

    def _on_write_done(self, c: _Conn, err: int, payload: bytes | int) -> None:
        n = payload if isinstance(payload, int) else 0
        if err == 0 and n == c.tx_len:
            self._post(self._sink.pipe_tx_done, c.cid, n)
            self._pump_tx(c)
            return
        c.txq.clear()
        if not c.aborting:
            self._conn_failed(c, err or ERROR_BROKEN_PIPE, "write")
        if c.closing:
            self._close_handle(c)

    def _conn_failed(self, c: _Conn, winerror: int, what: str) -> None:
        if c.closing or c.dead:
            return
        c.eof = True
        reason = "eof" if winerror in EOF_ERRORS else f"{what}_error:{winerror}"
        self._post(self._sink.pipe_error, c.cid, reason)

    def _close_graceful(self, c: _Conn) -> None:
        """Stop reading, drain queued writes (bounded by linger), then CloseHandle -- never DisconnectNamedPipe,
        which would discard buffered auth_fail/bye frames (pitfall #11)."""
        if c.closing:
            return
        c.closing = True
        c.linger_deadline = time.monotonic() + self._linger_s
        if c.rx_op is not None and c.h is not None:
            self._safe(self._backend.cancel_op, c.h, c.rx_op)
        if c.tx_op is None and not c.txq:
            self._close_handle(c)
        self._maybe_finish(c)

    def _abort(self, c: _Conn) -> None:
        if c.aborting:
            return
        c.aborting = True
        c.closing = True
        c.txq.clear()
        if c.h is not None:
            self._safe(self._backend.cancel_all, c.h)
            if c.server_side:
                # Immediately break the client side and discard unread data (slow consumer / bad frame).
                self._safe(self._backend.disconnect, c.h)
            self._close_handle(c)
        self._maybe_finish(c)

    def _close_handle(self, c: _Conn) -> None:
        if c.h is None:
            return
        if c.server_side:
            self._replenish()
        h = c.h
        c.h = None
        if c.server_side:
            self._close_instance(h)
        else:
            self._safe(self._backend.close_handle, h)
        self._maybe_finish(c)

    def _maybe_finish(self, c: _Conn) -> None:
        if c.dead or c.h is not None or c.inflight > 0:
            return
        c.dead = True
        self._conns.pop(c.cid, None)
        self._post(self._sink.pipe_closed, c.cid)
        if self._exit_when_idle and not self._conns and not self._listeners and not self._stopping:
            self._begin_stop()

    # ---- stop / teardown ----

    def _begin_stop(self) -> None:
        if self._stopping:
            return
        self._stopping = True
        self._stop_deadline = time.monotonic() + STOP_DRAIN_S
        self._stop_listen()
        for c in list(self._conns.values()):
            self._abort(c)

    def _teardown(self) -> None:
        try:
            if not self._stopping:
                self._begin_stop()
            self._release_anchor()
            for c in list(self._conns.values()):
                if c.h is not None:
                    self._safe(self._backend.cancel_all, c.h)
                    self._close_handle(c)
            deadline = max(self._stop_deadline, time.monotonic() + 0.1)
            while self._inflight and time.monotonic() < deadline:
                try:
                    addr = self._backend.wait(100)
                except PipeError:
                    break
                if addr is None or addr == WAKE_COOKIE:
                    continue
                entry = self._inflight.pop(addr, None)
                if entry is not None and isinstance(entry[1], _Conn):
                    entry[1].inflight -= 1
            if self._inflight:
                _LEAKED.extend(op for op, _owner, _kind in self._inflight.values())
                log.critical(
                    "npipe reactor %s: %d ops never completed after cancel; leaked on purpose",
                    self._name,
                    len(self._inflight),
                )
                self._inflight.clear()
        except BaseException:
            log.exception("npipe reactor %s teardown failed", self._name)
        finally:
            self._close_port()
            for c in list(self._conns.values()):
                if not c.dead:
                    c.dead = True
                    self._post(self._sink.pipe_closed, c.cid)
            self._conns.clear()
            self.exited = True

    def _safe(self, fn: Callable[..., None], *args: Any) -> None:
        try:
            fn(*args)
        except PipeError as exc:
            log.debug("npipe reactor %s: %s failed: winerror=%s", self._name, fn.__name__, exc.winerror)


class _NpipeStreamTransport(asyncio.Transport):
    """Loop-side asyncio.Transport over one reactor connection (lets TcpPeerSession run unchanged)."""

    def __init__(self, reactor: NpipeReactor, cid: int, credit: RxCredit, extra: dict[str, Any]) -> None:
        super().__init__(extra)
        self._reactor = reactor
        self._cid = cid
        self._credit = credit
        self._protocol: asyncio.BaseProtocol | None = None
        self._closing = False
        self._aborted = False
        self._lost = False
        self._paused = False
        self._pending: list[bytes] = []
        self._eof_pending = False
        self._deliver_scheduled = False
        self._submitted = 0
        self._done = 0
        self._high = 64 << 10
        self._low = 16 << 10
        self._protocol_paused = False
        self._drain_wake: tuple[int, Callable[[], None]] | None = None
        self._error_exc: OSError | None = None

    # ---- asyncio.BaseTransport ----

    def set_protocol(self, protocol: asyncio.BaseProtocol) -> None:
        self._protocol = protocol

    def get_protocol(self) -> asyncio.BaseProtocol:
        assert self._protocol is not None
        return self._protocol

    def is_closing(self) -> bool:
        return self._closing

    def close(self) -> None:
        if self._closing:
            return
        self._closing = True
        self._reactor.submit(("close", self._cid))

    # ---- read side ----

    def is_reading(self) -> bool:
        return not self._paused and not self._closing

    def pause_reading(self) -> None:
        if self._closing or self._paused:
            return
        self._paused = True

    def resume_reading(self) -> None:
        if self._closing or not self._paused:
            return
        self._paused = False
        if (self._pending or self._eof_pending) and not self._deliver_scheduled:
            self._deliver_scheduled = True
            asyncio.get_running_loop().call_soon(self._deliver_pending)

    def _deliver_pending(self) -> None:
        self._deliver_scheduled = False
        while self._pending and not self._paused and not self._closing:
            self._deliver(self._pending.pop(0))
        if self._eof_pending and not self._pending and not self._paused and not self._closing:
            self._eof_pending = False
            self._on_eof()

    def _deliver(self, data: bytes) -> None:
        cr = self._credit
        cr.consumed += len(data)
        if cr.blocked:
            cr.blocked = False
            self._reactor.submit(("kick", self._cid))
        proto = self._protocol
        if proto is None:
            return
        try:
            cast(asyncio.Protocol, proto).data_received(data)
        except Exception:
            log.exception("npipe protocol data_received failed; aborting connection")
            self.abort()

    # ---- write side ----

    def set_write_buffer_limits(self, high: int | None = None, low: int | None = None) -> None:
        if high is None:
            high = 64 << 10 if low is None else 4 * low
        if low is None:
            low = high // 4
        if not high >= low >= 0:
            raise ValueError(f"high ({high!r}) must be >= low ({low!r}) must be >= 0")
        self._high = high
        self._low = low
        self._maybe_pause_protocol()

    def get_write_buffer_limits(self) -> tuple[int, int]:
        return (self._low, self._high)

    def get_write_buffer_size(self) -> int:
        return self._submitted - self._done

    def set_drain_wake(self, level: int, wake: Callable[[], None]) -> None:
        """Also call ``wake`` when completions drop the buffer from >= ``level`` to below it.

        Writes complete in up to 64 KiB steps; a writer parked on a level above the low-water mark (e.g. the HI
        watermark) would otherwise only resume once the whole backlog drained to ``low``.
        """
        self._drain_wake = (level, wake)

    def write(self, data: bytes | bytearray | memoryview[Any]) -> None:
        if self._closing or not data:
            return
        payload = bytes(data)
        self._submitted += len(payload)
        self._reactor.submit(("write", self._cid, payload))
        self._maybe_pause_protocol()

    def writelines(self, list_of_data: Iterable[bytes | bytearray | memoryview[Any]]) -> None:
        self.write(b"".join(list_of_data))

    def write_eof(self) -> None:
        raise NotImplementedError("npipe transport does not support half-close")

    def can_write_eof(self) -> bool:
        return False

    def abort(self) -> None:
        if self._aborted or self._lost:
            return
        self._aborted = True
        self._closing = True
        self._reactor.submit(("abort", self._cid))

    def _maybe_pause_protocol(self) -> None:
        # Pause at size >= high (not asyncio's > high): TcpPeerSession only sends LO while size < high, so a
        # buffer of exactly ``high`` bytes must pause too or nothing would ever resume its writer.
        size = self.get_write_buffer_size()
        if size == 0 or size < self._high or self._protocol_paused:
            return
        self._protocol_paused = True
        proto = self._protocol
        if proto is not None:
            try:
                proto.pause_writing()
            except Exception:
                log.exception("npipe protocol pause_writing failed")

    def _maybe_resume_protocol(self) -> None:
        if not self._protocol_paused or self.get_write_buffer_size() > self._low:
            return
        self._protocol_paused = False
        proto = self._protocol
        if proto is not None:
            try:
                proto.resume_writing()
            except Exception:
                log.exception("npipe protocol resume_writing failed")

    # ---- reactor events (loop thread) ----

    def _on_data(self, data: bytes) -> None:
        if self._lost or self._closing:
            return
        if self._paused or self._pending:
            self._pending.append(data)
            return
        self._deliver(data)

    def _on_eof(self) -> None:
        if self._lost or self._closing:
            return
        if self._paused or self._pending:
            self._eof_pending = True
            return
        proto = self._protocol
        keep_open = None
        if proto is not None:
            try:
                keep_open = cast(asyncio.Protocol, proto).eof_received()
            except Exception:
                log.exception("npipe protocol eof_received failed")
        if not keep_open:
            self.close()

    def _on_tx_done(self, n: int) -> None:
        before = self.get_write_buffer_size()
        self._done = min(self._submitted, self._done + n)
        dw = self._drain_wake
        if dw is not None and before >= dw[0] > self.get_write_buffer_size():
            try:
                dw[1]()
            except Exception:
                log.exception("npipe drain wake failed")
        self._maybe_resume_protocol()

    def _on_error(self, reason: str) -> None:
        if self._lost:
            return
        if reason != "eof" and self._error_exc is None:
            self._error_exc = OSError(reason)
            log.warning("npipe connection %d failed: %s", self._cid, reason)
        else:
            log.debug("npipe connection %d failed: %s", self._cid, reason)
        self.abort()

    def _on_closed(self) -> None:
        if self._lost:
            return
        self._lost = True
        self._closing = True
        self._done = self._submitted
        proto = self._protocol
        if proto is not None:
            try:
                proto.connection_lost(self._error_exc)
            except Exception:
                log.exception("npipe protocol connection_lost failed")


class NpipePeerSession(TcpPeerSession):
    """TcpPeerSession over _NpipeStreamTransport: HI/LO writer, slow-consumer abort, HI flush on close, stats."""

    def __init__(
        self,
        opts: TransportOptions,
        handler: ServerHandler,
        limiter: ConnectionLimiter,
        on_session_closed: Callable[[TcpPeerSession], None] | None = None,
        *,
        on_admitted: Callable[[TcpPeerSession], None] | None = None,
        clock: Clock | None = None,
        record_failure: Callable[[str, str], bool] | None = None,
    ) -> None:
        super().__init__(
            opts, handler, limiter, on_session_closed=on_session_closed, on_admitted=on_admitted, clock=clock
        )
        self.peer_id = f"npipe-{uuid.uuid4().hex[:12]}"
        self.transport_name = "npipe"
        self._record_failure_fn = record_failure

    def record_auth_failure(self, kind: str) -> bool:
        """Like TCP: counted once per connection through the server, which raises ``AUTH_FAIL_BAN`` on a new ban."""
        fn = self._record_failure_fn
        if fn is None:
            return super().record_auth_failure(kind)
        if self.auth_fail_recorded:
            return False
        self.auth_fail_recorded = True
        t = self._ticket
        if t is None or t.counted_key is None:
            return False
        return fn(t.counted_key, kind)

    def _build_security(self, tr: asyncio.Transport) -> SessionSecurity:
        pid = tr.get_extra_info("client_pid")
        return SessionSecurity(
            transport="npipe",
            local_ipc=True,
            effective_ip=None,
            peer_pid=pid if isinstance(pid, int) else None,
            limiter_key=self.limiter_key,
        )

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        super().connection_made(transport)
        if isinstance(transport, _NpipeStreamTransport) and self._admitted:
            # HI frames flow while buffered < hi_write_watermark: wake the writer when completions cross it.
            transport.set_drain_wake(self._opts.hi_write_watermark, self._writer_wake.set)


class NpipeServerTransport(ServerTransport):
    """``npipe://./pipe/<name>`` listener; remote_ip is ``npipe:pid=<client pid>`` for ConnectionLimiter buckets."""

    def __init__(
        self,
        ep: Endpoint,
        opts: TransportOptions,
        handler: ServerHandler,
        *,
        limiter: ConnectionLimiter | None = None,
        clock: Clock | None = None,
        backend_factory: BackendFactory | None = None,
    ) -> None:
        if ep.scheme != "npipe" or not ep.path:
            raise ValueError(f"not an npipe endpoint: {ep.raw!r}")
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
        self._backend_factory: BackendFactory = backend_factory or default_backend
        self._reactor: NpipeReactor | None = None
        self._sessions: set[TcpPeerSession] = set()
        self._adapters: dict[int, _NpipeStreamTransport] = {}
        self._stopping = False

    @property
    def reactor(self) -> NpipeReactor | None:
        return self._reactor

    async def start(self) -> None:
        _write_buffer_limits(self.opts)
        loop = asyncio.get_running_loop()
        reactor = NpipeReactor(
            pipe_name=self.ep.path,
            backend=self._backend_factory(),
            loop=loop,
            sink=self,
            thread_name=f"qgw-npipe-{self.ep.path}",
            backlog=self.opts.npipe_backlog,
            buffer_bytes=self.opts.npipe_buffer_bytes,
            sddl=self.opts.npipe_sddl,
            linger_s=self.opts.npipe_close_linger_s,
        )
        reactor.start_server()
        self._reactor = reactor
        reactor.start()
        log.info("npipe listener started on %s", self.ep.pipe_path)

    async def stop(self, grace_s: float = 1.0) -> None:
        self._stopping = True
        reactor = self._reactor
        if reactor is None:
            return
        reactor.submit(("stop_listen",))
        sessions = list(self._sessions)
        for session in sessions:
            session.close("server_stop")
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.1, grace_s)
        while self._adapters and loop.time() < deadline:
            await asyncio.sleep(0.01)
        for tr in list(self._adapters.values()):
            tr.abort()
        all_sessions = set(sessions) | set(self._sessions)
        writer_tasks = [
            s._writer_task for s in all_sessions if s._writer_task is not None and not s._writer_task.done()
        ]
        if writer_tasks:
            for t in writer_tasks:
                t.cancel()
            await asyncio.gather(*writer_tasks, return_exceptions=True)
        await reactor.shutdown()
        for cid in list(self._adapters):
            self.pipe_closed(cid)
        self._reactor = None

    @property
    def bound_address(self) -> str:
        return f"npipe://./pipe/{self.ep.path}"

    def tick(self, now_mono: float) -> None:
        for session in list(self._sessions):
            session.tick(now_mono)

    # ---- reactor sink (loop thread) ----

    def pipe_accepted(self, cid: int, remote_key: str, pid: int | None, credit: RxCredit) -> None:
        reactor = self._reactor
        if reactor is None:
            return
        tr = _NpipeStreamTransport(
            reactor,
            cid,
            credit,
            {"peername": (remote_key, 0), "socket": None, "pipe_name": self.ep.path, "client_pid": pid},
        )
        self._adapters[cid] = tr
        if self._stopping:
            tr.abort()
            return
        # Ticketed admission: rejected connections are never registered as sessions.
        session = NpipePeerSession(
            self.opts,
            self.handler,
            self.limiter,
            on_session_closed=self._sessions.discard,
            on_admitted=self._sessions.add,
            clock=self._clock,
            record_failure=self._record_failure,
        )
        tr.set_protocol(session)
        session.connection_made(tr)

    def pipe_data(self, cid: int, data: bytes) -> None:
        tr = self._adapters.get(cid)
        if tr is not None:
            tr._on_data(data)

    def pipe_eof(self, cid: int) -> None:
        tr = self._adapters.get(cid)
        if tr is not None:
            tr._on_eof()

    def pipe_tx_done(self, cid: int, n: int) -> None:
        tr = self._adapters.get(cid)
        if tr is not None:
            tr._on_tx_done(n)

    def pipe_error(self, cid: int, reason: str) -> None:
        tr = self._adapters.get(cid)
        if tr is not None:
            tr._on_error(reason)

    def pipe_closed(self, cid: int) -> None:
        tr = self._adapters.pop(cid, None)
        if tr is None:
            return
        proto = tr._protocol
        tr._on_closed()
        if isinstance(proto, TcpPeerSession):
            self._sessions.discard(proto)

    def _record_failure(self, key: str, kind: str) -> bool:
        """Northbound auth failure of a pipe client (pool ``local``); a new ban raises ``AUTH_FAIL_BAN`` exactly as on
        TCP/WS/UDS listeners (the Agent link accounts its failures on the limiter directly, never through here)."""
        newly = self.limiter.record_auth_failure(key)
        if newly:
            fn = self.alert_fn
            if fn is not None:
                try:
                    fn(
                        "AUTH_FAIL_BAN",
                        "WARNING",
                        "northbound source banned after repeated authentication failures",
                        {"listener": "northbound", "pool": "local", "stage": kind},
                    )
                except Exception:
                    log.exception("AUTH_FAIL_BAN alert failed")
        return newly

    def pipe_squatted(self) -> None:
        fn = self.alert_fn
        if fn is None:
            return
        try:
            fn(
                "NPIPE_SQUATTED",
                "CRITICAL",
                f"npipe name {self.ep.path!r} taken over by another process; endpoint stopped accepting",
                {"endpoint": self.bound_address, "pipe_name": self.ep.path},
            )
        except Exception:
            log.exception("npipe NPIPE_SQUATTED alert failed")


class NpipeClientTransport(ClientTransport):
    """npipe:// client for tests and tools (one reactor thread per connection, exits once the pipe closed)."""

    def __init__(
        self,
        ep: Endpoint,
        opts: TransportOptions,
        handler: ClientHandler,
        *,
        clock: Clock | None = None,
        backend_factory: BackendFactory | None = None,
    ) -> None:
        if ep.scheme != "npipe" or not ep.path:
            raise ValueError(f"not an npipe endpoint: {ep.raw!r}")
        _write_buffer_limits(opts)
        self._ep = ep
        self._opts = opts
        self._handler = handler
        self._clock = clock or SystemClock()
        self._backend_factory: BackendFactory = backend_factory or default_backend
        self._reactor: NpipeReactor | None = None
        self._tr: _NpipeStreamTransport | None = None
        self._proto: _TcpClientProtocol | None = None

    @property
    def reactor(self) -> NpipeReactor | None:
        return self._reactor

    async def connect(self, timeout_s: float) -> None:
        _write_buffer_limits(self._opts)
        loop = asyncio.get_running_loop()
        proto = _TcpClientProtocol(self._opts, self._handler)
        backend = self._backend_factory()
        reactor = NpipeReactor(
            pipe_name=self._ep.path,
            backend=backend,
            loop=loop,
            sink=self,
            thread_name=f"qgw-npipe-cli-{self._ep.path}",
            linger_s=self._opts.npipe_close_linger_s,
            exit_when_idle=True,
        )
        deadline = loop.time() + max(0.0, timeout_s)
        delay = 0.001
        while True:
            try:
                h = backend.open_client(self._ep.pipe_path)
                break
            except PipeError as exc:
                if exc.winerror != ERROR_PIPE_BUSY or loop.time() >= deadline:
                    raise ConnectionError(f"npipe connect failed (winerror={exc.winerror}): {self._ep.raw}") from exc
            # Never WaitNamedPipe on the loop thread: it blocks and cannot be interrupted.
            await asyncio.sleep(delay)
            delay = min(0.1, delay * 2)
        try:
            cid, credit = reactor.adopt_client(h)
        except BaseException:
            try:
                backend.close_handle(h)
            except PipeError:
                pass
            raise
        tr = _NpipeStreamTransport(reactor, cid, credit, {"peername": (self._ep.pipe_path, 0), "socket": None})
        tr.set_protocol(proto)
        self._reactor = reactor
        self._tr = tr
        self._proto = proto
        reactor.start()
        proto.connection_made(tr)

    def send(self, frame: bytes, prio: Prio = Prio.HI, coalesce_key: str | None = None) -> bool:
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
        return SessionSecurity(transport="npipe", local_ipc=True)

    @property
    def closed(self) -> bool:
        return self._proto is None or self._proto._closed

    # ---- reactor sink (loop thread) ----

    def _adapter(self, cid: int) -> _NpipeStreamTransport | None:
        tr = self._tr
        return tr if tr is not None and tr._cid == cid else None

    def pipe_accepted(self, cid: int, remote_key: str, pid: int | None, credit: RxCredit) -> None:
        return None

    def pipe_data(self, cid: int, data: bytes) -> None:
        tr = self._adapter(cid)
        if tr is not None:
            tr._on_data(data)

    def pipe_eof(self, cid: int) -> None:
        tr = self._adapter(cid)
        if tr is not None:
            tr._on_eof()

    def pipe_tx_done(self, cid: int, n: int) -> None:
        tr = self._adapter(cid)
        if tr is not None:
            tr._on_tx_done(n)

    def pipe_error(self, cid: int, reason: str) -> None:
        tr = self._adapter(cid)
        if tr is not None:
            tr._on_error(reason)

    def pipe_closed(self, cid: int) -> None:
        tr = self._adapter(cid)
        if tr is not None:
            tr._on_closed()

    def pipe_squatted(self) -> None:
        return None
