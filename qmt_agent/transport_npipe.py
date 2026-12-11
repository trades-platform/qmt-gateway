# -*- coding: utf-8 -*-
"""Windows named pipe client transport ``npipe://./pipe/<name>`` (Python 3.6, zero third-party deps).

The default backend drives the CPython built-in ``_winapi`` overlapped I/O (compiled into python3x.dll, unlike
``_ctypes.pyd`` which embedded distributions may strip). No ``builtins.open`` (works inside the T-P2B-15 S1/S2
sandboxes), no ``socket``/``select`` (bypasses Winsock and the QMT ``isAllowedIP`` hook entirely).

Lifecycle invariants (doc/design.md §3.10):

- I1: the pipe handle is closed exactly once, only after ``users == 0`` (no handle-value reuse races);
- I2: an overlapped op object stays referenced (``_rx_op``/``_tx_op``/``_GRAVEYARD``) until the kernel confirmed
  completion -- ``_winapi.Overlapped.cancel()`` clears ``pending`` before the kernel finished (W1);
- I3: issuing an op and registering it happen under one lock, and nothing is issued once closed;
- I4: at most one in-flight op per direction.

Closing order is always cancel -> wait for the op event -> CloseHandle -> drop the op; an op whose completion cannot
be confirmed is parked in ``_GRAVEYARD`` together with its handle forever (leak rather than use-after-free).
"""

import logging
import math
import threading

from qmt_agent.compat import mono
from qmt_agent.constants import PREAUTH_MAX_FRAME_BYTES
from qmt_agent.framing import ConnectError, FrameDecoder, FrameError, TransportClosed, encode_frame
from qmt_agent.transport_tcp import SyncTransport

log = logging.getLogger("qmt_agent.transport_npipe")

GENERIC_READ = 0x80000000
FILE_WRITE_DATA = 0x0002
OPEN_EXISTING = 3
FILE_FLAG_OVERLAPPED = 0x40000000
SECURITY_SQOS_PRESENT = 0x00100000
SECURITY_IDENTIFICATION = 0x00010000
WAIT_OBJECT_0 = 0
WAIT_TIMEOUT = 0x102

ERROR_FILE_NOT_FOUND = 2
ERROR_ACCESS_DENIED = 5
ERROR_INVALID_HANDLE = 6
ERROR_NETNAME_DELETED = 64
ERROR_BROKEN_PIPE = 109
ERROR_SEM_TIMEOUT = 121
ERROR_PIPE_BUSY = 231
ERROR_NO_DATA = 232
ERROR_PIPE_NOT_CONNECTED = 233
ERROR_MORE_DATA = 234
ERROR_OPERATION_ABORTED = 995
ERROR_IO_INCOMPLETE = 996
ERROR_IO_PENDING = 997
ERROR_NOT_FOUND = 1168
EOF_ERRORS = frozenset((ERROR_BROKEN_PIPE, ERROR_NO_DATA, ERROR_PIPE_NOT_CONNECTED, ERROR_NETNAME_DELETED))

RX_CHUNK = 65536
TX_CHUNK = 65536
REAP_WAIT_MS = 2000
BUSY_SLICE_MS = 100

PIPE_PREFIX = "\\\\.\\pipe\\"

# Ops (with their handle) whose cancellation could not be confirmed: kept alive forever (leak, never UAF).
_GRAVEYARD = []
_default_pipe_io_factory = None


class PipeIoError(Exception):
    """Win32 pipe failure carrying ``winerror`` (Linux OSError has no such attribute)."""

    def __init__(self, winerror, msg=""):
        Exception.__init__(self, winerror, msg or ("winerror %s" % winerror))
        self.winerror = winerror


def _winerror_of(exc):
    err = getattr(exc, "winerror", None)
    if isinstance(err, int):
        return err
    return -1


def set_default_pipe_io(factory):
    """Install a process-wide PipeIo factory (None restores the ``_winapi`` default); returns the previous one."""
    global _default_pipe_io_factory
    prev = _default_pipe_io_factory
    _default_pipe_io_factory = factory
    return prev


def pipe_path_for(pipe_name):
    return PIPE_PREFIX + pipe_name


class WinapiPipeIo(object):
    """PipeIo backend over the built-in ``_winapi`` module (imported lazily: the module itself loads on Linux)."""

    def __init__(self):
        import _winapi

        self._w = _winapi

    def open_pipe(self, path):
        w = self._w
        try:
            return w.CreateFile(
                path,
                GENERIC_READ | FILE_WRITE_DATA,
                0,
                w.NULL,
                OPEN_EXISTING,
                FILE_FLAG_OVERLAPPED | SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION,
                w.NULL,
            )
        except OSError as exc:
            raise PipeIoError(_winerror_of(exc), str(exc))

    def wait_named_pipe(self, path, ms):
        try:
            self._w.WaitNamedPipe(path, int(ms))
        except OSError as exc:
            raise PipeIoError(_winerror_of(exc), str(exc))

    def read(self, h, n):
        try:
            return self._w.ReadFile(h, int(n), overlapped=True)
        except OSError as exc:
            raise PipeIoError(_winerror_of(exc), str(exc))

    def write(self, h, data):
        try:
            return self._w.WriteFile(h, data, overlapped=True)
        except OSError as exc:
            raise PipeIoError(_winerror_of(exc), str(exc))

    def wait(self, op, ms):
        try:
            rc = self._w.WaitForSingleObject(op.event, int(ms))
        except OSError as exc:
            raise PipeIoError(_winerror_of(exc), str(exc))
        return rc == WAIT_OBJECT_0

    def result(self, op):
        try:
            n, err = op.GetOverlappedResult(False)
        except OSError as exc:
            raise PipeIoError(_winerror_of(exc), str(exc))
        return int(n), int(err)

    def data(self, op):
        try:
            buf = op.getbuffer()
        except ValueError as exc:
            raise PipeIoError(ERROR_IO_INCOMPLETE, str(exc))
        return bytes(buf) if buf is not None else b""

    def cancel(self, op):
        try:
            op.cancel()
        except OSError as exc:
            raise PipeIoError(_winerror_of(exc), str(exc))

    def close(self, h):
        try:
            self._w.CloseHandle(h)
        except OSError as exc:
            raise PipeIoError(_winerror_of(exc), str(exc))


def _make_pipe_io():
    factory = _default_pipe_io_factory
    try:
        return factory() if factory is not None else WinapiPipeIo()
    except ImportError:
        raise ConnectError("npipe:// gateway URLs require Windows (_winapi unavailable)")


def _connect_hint(winerror, path):
    if winerror == ERROR_FILE_NOT_FOUND:
        return "gateway npipe not listening: %s (gateway down or wrong pipe name)" % path
    if winerror == ERROR_ACCESS_DENIED:
        return (
            "access denied opening %s: gateway run-as user / elevation may differ from QMT "
            "(check agent_listen.npipe.sddl)" % path
        )
    return "npipe open failed (winerror=%s): %s" % (winerror, path)


def _wait_ms(timeout_s):
    t = float(timeout_s)
    if t <= 0:
        return 0
    # Round up with a 1ms floor: a 0 < t < 1ms wait truncated to 0 would busy-spin the resident pump.
    return max(1, int(math.ceil(t * 1000.0)))


class SyncNamedPipeTransport(SyncTransport):
    """One-shot overlapped named pipe client with the SyncTcpTransport surface.

    Resident pump: recv_some()/send_nonblocking() from one thread, zero helper threads. Bridge/direct: recv_frame()
    on the reader thread and send_frame() on the writer thread concurrently (full duplex needs FILE_FLAG_OVERLAPPED:
    a synchronous handle serializes every I/O on the file object). close() is idempotent from any thread.
    """

    __slots__ = (
        "_io",
        "_pipe_io",
        "_name",
        "_path",
        "_h",
        "_lock",
        "_users",
        "_started",
        "_closed",
        "_reaped",
        "_close_reason",
        "_rx_op",
        "_rx_buf",
        "_tx_op",
        "_tx_len",
        "_tx_since",
        "_dec",
        "_max_frame_bytes",
        "_io_timeout_s",
        "_connect_deadline",
        "_log",
    )

    def __init__(self, pipe_name, max_frame_bytes=PREAUTH_MAX_FRAME_BYTES, io_timeout_s=5.0, pipe_io=None, logger=None):
        self._pipe_io = pipe_io
        self._io = None
        self._name = pipe_name
        self._path = pipe_path_for(pipe_name)
        self._h = None
        self._lock = threading.Lock()
        self._users = 0
        self._started = False
        self._closed = False
        self._reaped = False
        self._close_reason = None
        self._rx_op = None
        self._rx_buf = b""
        self._tx_op = None
        self._tx_len = 0
        self._tx_since = 0.0
        self._max_frame_bytes = int(max_frame_bytes)
        self._dec = FrameDecoder(self._max_frame_bytes)
        self._io_timeout_s = float(io_timeout_s)
        self._connect_deadline = None
        self._log = logger if logger is not None else log

    @property
    def path(self):
        return self._path

    # ---- lifecycle ----

    def _prepare_connect(self):
        with self._lock:
            if self._started or self._closed:
                raise ConnectError("SyncNamedPipeTransport is one-shot and cannot be reused")
            self._started = True
        try:
            io = self._pipe_io if self._pipe_io is not None else _make_pipe_io()
        except ConnectError:
            self.close("connect_error")
            raise
        with self._lock:
            self._io = io
        return io

    def connect(self, timeout_s):
        io = self._prepare_connect()
        deadline = mono() + max(0.05, float(timeout_s))
        while True:
            if self._closed:
                raise ConnectError("closed during connect")
            try:
                h = io.open_pipe(self._path)
            except PipeIoError as exc:
                if exc.winerror != ERROR_PIPE_BUSY:
                    self.close("connect_error")
                    raise ConnectError(_connect_hint(exc.winerror, self._path))
                rem_ms = int((deadline - mono()) * 1000.0)
                if rem_ms <= 0:
                    self.close("connect_error")
                    raise ConnectError("npipe busy: %s" % self._path)
                try:
                    # WaitNamedPipe cannot be interrupted by close(): slice it; never pass 0 (= server default wait).
                    io.wait_named_pipe(self._path, max(1, min(rem_ms, BUSY_SLICE_MS)))
                except PipeIoError as exc2:
                    if exc2.winerror == ERROR_FILE_NOT_FOUND:
                        self.close("connect_error")
                        raise ConnectError(_connect_hint(ERROR_FILE_NOT_FOUND, self._path))
                    if exc2.winerror != ERROR_SEM_TIMEOUT:
                        self.close("connect_error")
                        raise ConnectError(_connect_hint(exc2.winerror, self._path))
                # A free instance may be grabbed by a concurrent client between WaitNamedPipe and CreateFile.
                continue
            self._finish_connect(io, h)
            return

    def begin_connect(self, deadline_mono):
        self._prepare_connect()
        self._connect_deadline = deadline_mono

    def poll_connect(self):
        if self._closed:
            raise ConnectError("closed during connect")
        if self._connect_deadline is None:
            raise ConnectError("begin_connect required")
        if self._h is not None:
            return "connected"
        io = self._io
        try:
            h = io.open_pipe(self._path)
        except PipeIoError as exc:
            if self._closed:
                raise ConnectError("closed during connect")
            if exc.winerror == ERROR_PIPE_BUSY:
                if mono() < self._connect_deadline:
                    return "pending"
                self.close("connect_timeout")
                raise ConnectError("connect timeout: npipe busy: %s" % self._path)
            self.close("connect_error")
            raise ConnectError(_connect_hint(exc.winerror, self._path))
        self._finish_connect(io, h)
        return "connected"

    def extend_connect_deadline(self, delta_s):
        if self._connect_deadline is not None:
            self._connect_deadline += max(0.0, delta_s)

    def _finish_connect(self, io, h):
        with self._lock:
            if not self._closed:
                self._h = h
                h = None
        if h is not None:
            try:
                io.close(h)
            except PipeIoError:
                pass
            raise ConnectError("closed during connect")
        self._log.info("transport=npipe path=%s connected", self._path)

    def set_max_frame_bytes(self, n):
        if n <= 0:
            raise ValueError("max_frame_bytes must be positive")
        self._max_frame_bytes = int(n)
        self._dec.set_max_frame_bytes(n)

    def is_closed(self):
        return self._closed

    def close(self, reason):
        reap = False
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._close_reason = reason
            io = self._io
            if io is not None:
                # Cancel under the lock: the handle is still open here (I1) and the op cannot be dropped meanwhile.
                for op in (self._rx_op, self._tx_op):
                    if op is not None:
                        try:
                            io.cancel(op)
                        except PipeIoError:
                            pass
            if self._users == 0 and not self._reaped:
                self._reaped = reap = True
        if reap:
            self._reap()

    def _enter(self):
        with self._lock:
            if self._closed:
                raise TransportClosed(self._close_reason or "closed")
            if self._h is None:
                raise TransportClosed("not connected")
            self._users += 1

    def _leave(self):
        reap = False
        with self._lock:
            self._users -= 1
            if self._closed and self._users == 0 and not self._reaped:
                self._reaped = reap = True
        if reap:
            self._reap()

    def _reap(self):
        """Runs exactly once with users == 0: cancel -> wait -> CloseHandle -> drop (never the other order)."""
        with self._lock:
            h = self._h
            self._h = None
            ops = [op for op in (self._rx_op, self._tx_op) if op is not None]
            self._rx_op = None
            self._tx_op = None
            io = self._io
        if io is None:
            return
        safe = True
        for op in ops:
            try:
                io.cancel(op)
            except PipeIoError:
                pass
            try:
                done = io.wait(op, REAP_WAIT_MS)
            except PipeIoError:
                done = False
            if not done:
                _GRAVEYARD.append((op, h))
                safe = False
                self._log.critical(
                    "npipe op not completed %dms after cancel; parked with its handle (leak)", REAP_WAIT_MS,
                )
                continue
            try:
                io.result(op)
            except PipeIoError:
                pass
        if h is not None and safe:
            try:
                io.close(h)
            except PipeIoError:
                pass

    def _closed_exc(self):
        return TransportClosed(self._close_reason or "closed")

    def _fail(self, exc, kind):
        """Map a pipe error into close()+TransportClosed; EOF-ish winerrors become 'eof'."""
        if self._closed:
            raise self._closed_exc()
        if exc.winerror in EOF_ERRORS:
            self.close("eof")
            raise TransportClosed("eof")
        self.close("%s_error" % kind)
        raise TransportClosed("%s error: winerror=%s" % (kind, exc.winerror))

    # ---- receive ----

    def recv_some(self, timeout_s, max_bytes=65536):
        """One overlapped read bounded by timeout_s (0.0 = poll); bytes, or None on timeout; TransportClosed on EOF.

        A pending read survives across calls (its buffer stays owned by ``_rx_op``) so a poll that times out never
        cancels it: the next call simply waits on the same op (single in-flight read, I4). That op was sized by the
        call that issued it, so bytes beyond this call's ``max_bytes`` are kept and returned first next time.
        """
        self._enter()
        try:
            return self._recv_some(timeout_s, max(1, int(max_bytes)))
        finally:
            self._leave()

    def _recv_some(self, timeout_s, max_bytes):
        if self._rx_buf:
            return self._cap(self._rx_buf, max_bytes)
        io = self._io
        op = self._rx_op
        if op is None:
            fail = None
            with self._lock:
                if self._closed:
                    raise self._closed_exc()
                try:
                    op, err = io.read(self._h, min(max_bytes, RX_CHUNK))
                except PipeIoError as exc:
                    fail = exc
                else:
                    if err == ERROR_IO_PENDING:
                        self._rx_op = op
            if fail is not None:
                self._fail(fail, "recv")
            if err != ERROR_IO_PENDING:
                # Synchronous completion: GetOverlappedResult must run before getbuffer() (W3).
                try:
                    n, _err = io.result(op)
                except PipeIoError as exc:
                    self._fail(exc, "recv")
                return self._take_data(op, max_bytes) if n > 0 else None
        try:
            done = io.wait(op, _wait_ms(timeout_s))
        except PipeIoError:
            # The op stays in _rx_op: _reap() decides between CloseHandle and the graveyard.
            self.close("recv_error")
            raise self._closed_exc()
        if not done:
            if self._closed:
                raise self._closed_exc()
            return None
        try:
            n, err = io.result(op)
        except PipeIoError as exc:
            # Raised errors (e.g. 109 on 3.6, W2) are completed ops: safe to drop.
            with self._lock:
                if self._rx_op is op:
                    self._rx_op = None
            self._fail(exc, "recv")
        if err == ERROR_IO_INCOMPLETE:
            return None
        with self._lock:
            if self._rx_op is op:
                self._rx_op = None
        if err == ERROR_OPERATION_ABORTED:
            if self._closed:
                raise self._closed_exc()
            # Not our cancel (e.g. the issuing thread exited): reissue next call, the stream is intact.
            return None
        # n == 0 on success is not EOF: pipe EOF is only signalled by 109/232/233.
        return self._take_data(op, max_bytes) if n > 0 else None

    def _take_data(self, op, max_bytes):
        try:
            data = self._io.data(op)
        except PipeIoError as exc:
            self._fail(exc, "recv")
        return self._cap(data, max_bytes)

    def _cap(self, data, max_bytes):
        """Return at most ``max_bytes`` of ``data``; the tail is kept in ``_rx_buf`` (reader thread only)."""
        if len(data) > max_bytes:
            self._rx_buf = data[max_bytes:]
            return data[:max_bytes]
        self._rx_buf = b""
        return data

    def recv_frame(self):
        while True:
            try:
                payload = self._dec.pop_frame()
            except FrameError as exc:
                self.close("bad_frame")
                raise TransportClosed(str(exc))
            if payload is not None:
                return payload
            chunk = self.recv_some(self._io_timeout_s, RX_CHUNK)
            if chunk:
                self._dec.feed(chunk)

    # ---- send ----

    def _issue_write(self, chunk):
        """Issue one overlapped write of ``chunk`` (<= TX_CHUNK); returns bytes now owned by the transport."""
        io = self._io
        size = chunk.nbytes
        fail = None
        with self._lock:
            if self._closed:
                raise self._closed_exc()
            try:
                op, err = io.write(self._h, chunk)
            except PipeIoError as exc:
                fail = exc
            else:
                if err == ERROR_IO_PENDING:
                    # The op holds a Py_buffer on chunk (zero copy): the bytes stay alive while the kernel reads.
                    self._tx_op = op
                    self._tx_len = size
                    self._tx_since = mono()
                    return size
        if fail is not None:
            self._fail(fail, "send")
        try:
            n, _err = io.result(op)
        except PipeIoError as exc:
            self._fail(exc, "send")
        if n != size:
            self.close("short_write")
            raise TransportClosed("short_write")
        return n

    def _finish_write(self):
        """Reap the completed in-flight write (caller verified its event is signalled)."""
        io = self._io
        op = self._tx_op
        try:
            n, err = io.result(op)
        except PipeIoError as exc:
            with self._lock:
                if self._tx_op is op:
                    self._tx_op = None
            self._fail(exc, "send")
        if err == ERROR_IO_INCOMPLETE:
            return False
        with self._lock:
            if self._tx_op is op:
                self._tx_op = None
        if err == ERROR_OPERATION_ABORTED:
            if self._closed:
                raise self._closed_exc()
            # A foreign cancel may have dropped part of a frame: the byte stream is no longer trustworthy.
            self.close("send_aborted")
            raise TransportClosed("send_aborted")
        if n != self._tx_len:
            self.close("short_write")
            raise TransportClosed("short_write")
        return True

    def _wait_tx(self, ms):
        try:
            return self._io.wait(self._tx_op, ms)
        except PipeIoError:
            self.close("send_error")
            raise self._closed_exc()

    def send_nonblocking(self, data):
        """Hand at most one TX_CHUNK to the kernel without blocking; returns bytes taken over (0 = backpressure).

        "Taken over" mirrors TCP's "copied into the socket buffer": the bytes are either written or in flight in an
        op that owns them. A write pending longer than io_timeout_s closes the link with send_timeout.
        """
        self._enter()
        try:
            if self._tx_op is not None:
                if not self._wait_tx(0):
                    if (mono() - self._tx_since) >= self._io_timeout_s:
                        self.close("send_timeout")
                        raise TransportClosed("send_timeout")
                    return 0
                if not self._finish_write():
                    return 0
            n = min(len(data), TX_CHUNK)
            if n <= 0:
                return 0
            return self._issue_write(memoryview(data)[:n])
        finally:
            self._leave()

    def _drain_tx(self, timeout_s):
        """Block until the in-flight write completed, bounded by ``timeout_s`` of zero progress (send_timeout)."""
        deadline = mono() + timeout_s
        while self._tx_op is not None:
            rem = deadline - mono()
            if rem <= 0 or not self._wait_tx(_wait_ms(rem)):
                if self._closed:
                    raise self._closed_exc()
                self.close("send_timeout")
                raise TransportClosed("send_timeout")
            self._finish_write()

    def send_frame(self, payload):
        """Blocking sendall(): returns only once every byte of the frame sits in the pipe (never in flight), so a
        following close() cannot truncate it and a stalled peer surfaces as send_timeout on this very call."""
        try:
            framed = encode_frame(payload, max_frame_bytes=self._max_frame_bytes)
        except FrameError as exc:
            self.close("bad_outbound_frame")
            raise TransportClosed(str(exc))
        mv = memoryview(framed)
        total = len(mv)
        off = 0
        self._enter()
        try:
            self._drain_tx(self._io_timeout_s)
            while off < total:
                off += self._issue_write(mv[off:off + TX_CHUNK])
                self._drain_tx(self._io_timeout_s)
        finally:
            self._leave()
