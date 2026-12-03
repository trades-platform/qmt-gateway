# -*- coding: utf-8 -*-
"""In-memory fake Windows named pipe filesystem (NPFS) for cross-platform npipe:// tests (Python 3.6 syntax).

One FakeNpfs "kernel" serves both faces of the transport layer so Linux CI exercises every state machine:

- FakeAgentPipeIo: the qmt_agent ``PipeIo`` seam with CPython 3.6 ``_winapi.Overlapped`` quirks (W1 cancel clears
  ``pending`` before the kernel completes, W2 GetOverlappedResult raises on 109, W3 getbuffer() before
  GetOverlappedResult raises, W4 ReadFile raises on immediate failure);
- FakeServerBackend: the gateway ``PipeServerBackend`` with IOCP semantics (synchronous success still queues a
  completion packet, failures at issue queue nothing, ERROR_PIPE_CONNECTED queues nothing, CloseHandle completes
  pending ops with 995 whose packets still arrive);
- FakePipeServer: a blocking, thread-free server helper for agent unit tests.

Byte-mode pipes with ``buffer_bytes`` quota per direction: a write larger than the free quota stays pending while
holding the caller buffer (like an NPFS write IRP) until the reader drains; reads return at most what is buffered.
A zero-length write completes one waiting read with 0 bytes (not EOF); ``fold_eof_tail`` makes a gateway read that
drains the last bytes after the client closed complete with 109 *and* that data (CPython ``_overlapped`` folding).
Safety probes: every op registers a ``weakref.finalize`` -- an op object collected while its kernel record is still
pending is a use-after-free (the kernel would write into freed memory); agent handles closed with a pending op and
leaked handles are reported too. Tests call ``assert_clean()`` at teardown.
"""

import collections
import itertools
import threading
import time
import weakref

from qmt_agent.transport_npipe import PipeIoError

ERROR_FILE_NOT_FOUND = 2
ERROR_ACCESS_DENIED = 5
ERROR_INVALID_HANDLE = 6
ERROR_BROKEN_PIPE = 109
ERROR_SEM_TIMEOUT = 121
ERROR_PIPE_BUSY = 231
ERROR_NO_DATA = 232
ERROR_PIPE_NOT_CONNECTED = 233
ERROR_OPERATION_ABORTED = 995
ERROR_IO_INCOMPLETE = 996
ERROR_IO_PENDING = 997
WAKE_COOKIE = 1
MAX_INSTANCES = 255

_LISTENING = "listening"
_CONNECTED = "connected"
_DISCONNECTED = "disconnected"


def _norm(name):
    return name.casefold() if hasattr(name, "casefold") else name.lower()


def _name_from_path(path):
    prefix = "\\\\.\\pipe\\"
    if not path.startswith(prefix):
        raise ValueError("not a local pipe path: %r" % (path,))
    return path[len(prefix):]


class _OpState(object):
    """Kernel-side op record; it never references the caller-visible op, so finalizers can detect UAF."""

    __slots__ = (
        "addr",
        "kind",
        "hrec",
        "pending",
        "done",
        "err",
        "n",
        "data",
        "want",
        "wbuf",
        "woff",
        "port",
        "stuck",
        "due",
    )

    def __init__(self, addr, kind, hrec):
        self.addr = addr
        self.kind = kind
        self.hrec = hrec
        self.pending = True
        self.done = False
        self.err = 0
        self.n = 0
        self.data = b""
        self.want = 0
        self.wbuf = None
        self.woff = 0
        self.port = None
        self.stuck = False
        self.due = None


class _HandleRec(object):
    __slots__ = ("hid", "kind", "inst", "side", "port", "ops", "closed", "owner", "pid")

    def __init__(self, hid, kind, inst, side, owner, pid=None):
        self.hid = hid
        self.kind = kind
        self.inst = inst
        self.side = side
        self.port = None
        self.ops = []
        self.closed = False
        self.owner = owner
        self.pid = pid


class _PortRec(object):
    __slots__ = ("hid", "queue", "closed", "ops")

    def __init__(self, hid):
        self.hid = hid
        self.queue = collections.deque()
        self.closed = False
        self.ops = set()


class _Instance(object):
    __slots__ = (
        "key",
        "name",
        "state",
        "buffer_bytes",
        "server",
        "client",
        "server_open",
        "client_open",
        "ever_connected",
        "inbox",
        "readers",
        "writers",
        "connect_op",
        "foreign",
    )

    def __init__(self, key, name, buffer_bytes, foreign=False):
        self.key = key
        self.name = name
        self.state = _LISTENING
        self.buffer_bytes = int(buffer_bytes)
        self.server = None
        self.client = None
        self.server_open = True
        self.client_open = False
        self.ever_connected = False
        # inbox["s"] = bytes waiting for the server to read; inbox["c"] = bytes for the client
        self.inbox = {"s": bytearray(), "c": bytearray()}
        self.readers = {"s": collections.deque(), "c": collections.deque()}
        self.writers = {"s": collections.deque(), "c": collections.deque()}
        self.connect_op = None
        self.foreign = foreign


def _peer(side):
    return "c" if side == "s" else "s"


class FakeNpfs(object):
    """Fake kernel: pipe namespace, instances, handles, ops, completion ports and fault injection."""

    def __init__(self, buffer_bytes=65536):
        self.cv = threading.Condition(threading.RLock())
        self.default_buffer_bytes = int(buffer_bytes)
        self.pipes = {}
        self.handles = {}
        self.ports = {}
        self._hids = itertools.count(0x100, 4)
        self._addrs = itertools.count(0x10000, 0x40)
        self.violations = []
        # ---- fault injection ----
        self.force_pending = False
        self.max_read_chunk = None
        self.delay_completion_ms = 0
        self.busy = 0
        self.deny_access = False
        self.spurious_abort = 0
        self.cancel_stuck = False
        # Gateway (IOCP) reads that drain the inbox after the client closed complete with 109 *and* the tail bytes
        # (_overlapped's getresult() folds ERROR_BROKEN_PIPE into a successful read).
        self.fold_eof_tail = False
        self._fail_next = {}
        self._delayed = []
        self.stats = collections.Counter()

    # ---- fault injection API ----

    def fail_next(self, kind, winerror, count=1):
        """Fail the next ``count`` issues of kind ('open', 'read', 'write', 'connect', 'create') with winerror."""
        with self.cv:
            self._fail_next[kind] = [int(winerror), int(count)]

    def _take_fail(self, kind):
        ent = self._fail_next.get(kind)
        if not ent:
            return None
        ent[1] -= 1
        if ent[1] <= 0:
            del self._fail_next[kind]
        return ent[0]

    def squat(self, name, buffer_bytes=4096):
        """A foreign process owns an instance of ``name`` (FIRST_PIPE_INSTANCE must now fail with 5)."""
        with self.cv:
            inst = self._new_instance(name, buffer_bytes, foreign=True)
            rec = self._new_handle("server", inst, "s", "squatter")
            inst.server = rec
            return rec.hid

    # ---- introspection ----

    def open_handles(self, owner=None):
        with self.cv:
            return [
                h
                for h in self.handles.values()
                if not h.closed and (owner is None or h.owner == owner) and h.owner != "squatter"
            ]

    def pending_ops(self):
        with self.cv:
            out = []
            for h in self.handles.values():
                out.extend(st for st in h.ops if st.pending)
            return out

    def release_stuck(self):
        """Complete every op that ignored cancellation (cancel_stuck) with 995; returns how many."""
        with self.cv:
            self.cancel_stuck = False
            stuck = [st for h in self.handles.values() for st in h.ops if st.pending and st.stuck]
            for st in stuck:
                st.stuck = False
                self._cancel(st)
            return len(stuck)

    def instance_count(self, name):
        with self.cv:
            pipe = self.pipes.get(_norm(name))
            return len(pipe) if pipe else 0

    def assert_clean(self, check_handles=True):
        """Raise AssertionError on any UAF / ordering violation or (optionally) a leaked handle."""
        with self.cv:
            self._deliver_due()
            viol = list(self.violations)
            leaked = [(h.hid, h.kind, h.owner) for h in self.open_handles()] if check_handles else []
            ports = [p.hid for p in self.ports.values() if not p.closed] if check_handles else []
        if viol:
            raise AssertionError("fake NPFS violations: %r" % (viol,))
        if leaked or ports:
            raise AssertionError("fake NPFS leaked handles=%r ports=%r" % (leaked, ports))

    # ---- kernel internals (call with self.cv held) ----

    def _new_instance(self, name, buffer_bytes, foreign=False):
        key = _norm(name)
        inst = _Instance(key, name, buffer_bytes or self.default_buffer_bytes, foreign=foreign)
        self.pipes.setdefault(key, []).append(inst)
        return inst

    def _drop_instance_if_dead(self, inst):
        if inst.server_open or inst.client_open:
            return
        pipe = self.pipes.get(inst.key)
        if pipe is not None and inst in pipe:
            pipe.remove(inst)
            if not pipe:
                del self.pipes[inst.key]

    def _new_handle(self, kind, inst, side, owner, pid=None):
        hid = next(self._hids)
        rec = _HandleRec(hid, kind, inst, side, owner, pid)
        self.handles[hid] = rec
        return rec

    def _handle(self, h, error_cls):
        rec = self.handles.get(h)
        if rec is None or rec.closed:
            raise error_cls(ERROR_INVALID_HANDLE, "invalid handle %r" % (h,))
        return rec

    def _new_op(self, kind, hrec):
        st = _OpState(next(self._addrs), kind, hrec)
        hrec.ops.append(st)
        if hrec.port is not None:
            st.port = hrec.port
            hrec.port.ops.add(st)
        return st

    def _complete(self, st, err, n=0, data=b"", reported_pending=True):
        if not st.pending:
            return
        delay = self.delay_completion_ms
        if delay and reported_pending and st.due is None and err != ERROR_OPERATION_ABORTED:
            st.due = time.time() + delay / 1000.0
            st.err, st.n, st.data = err, n, data
            self._delayed.append(st)
            return
        self._finish(st, err, n, data)

    def _finish(self, st, err, n, data):
        st.pending = False
        st.done = True
        st.err = err
        st.n = n
        st.data = data
        try:
            st.hrec.ops.remove(st)
        except ValueError:
            pass
        port = st.port
        if port is not None:
            port.ops.discard(st)
            if not port.closed:
                port.queue.append(st.addr)
        self.stats["completed"] += 1
        self.cv.notify_all()

    def _deliver_due(self):
        if not self._delayed:
            return
        now = time.time()
        keep = []
        for st in self._delayed:
            if st.pending and st.due is not None and st.due <= now:
                self._finish(st, st.err, st.n, st.data)
            elif st.pending:
                keep.append(st)
        self._delayed = keep

    def _next_due(self):
        dues = [st.due for st in self._delayed if st.pending and st.due is not None]
        return min(dues) if dues else None

    def _wait(self, pred, timeout_s):
        """cv.wait_for honouring lazily delivered delayed completions."""
        deadline = None if timeout_s is None else time.time() + max(0.0, timeout_s)
        while True:
            self._deliver_due()
            if pred():
                return True
            now = time.time()
            if deadline is not None and now >= deadline:
                return False
            slice_s = 0.05 if deadline is None else deadline - now
            nd = self._next_due()
            if nd is not None:
                slice_s = min(slice_s, max(0.0, nd - now))
            self.cv.wait(max(0.0005, slice_s))

    def _pump(self, inst):
        """Move bytes from pending writes into inboxes and satisfy pending reads until no progress."""
        progress = True
        while progress:
            progress = False
            for side in ("s", "c"):
                box = inst.inbox[side]
                writers = inst.writers[_peer(side)]
                while writers:
                    st = writers[0]
                    if not st.pending:
                        writers.popleft()
                        continue
                    if len(st.wbuf) == 0:
                        # Zero-length WriteFile: completes at once and satisfies one waiting read with 0 bytes.
                        writers.popleft()
                        st.wbuf = None
                        self._complete(st, 0, 0)
                        progress = True
                        readers = inst.readers[side]
                        while readers and not box:
                            rd = readers.popleft()
                            if rd.pending:
                                self._complete(rd, 0, 0, b"")
                                break
                        continue
                    space = inst.buffer_bytes - len(box)
                    if space <= 0:
                        break
                    left = len(st.wbuf) - st.woff
                    take = min(space, left)
                    box += st.wbuf[st.woff:st.woff + take]
                    st.woff += take
                    progress = True
                    if st.woff >= len(st.wbuf):
                        writers.popleft()
                        st.wbuf = None
                        self._complete(st, 0, st.woff)
                readers = inst.readers[side]
                while readers and box:
                    st = readers[0]
                    if not st.pending:
                        readers.popleft()
                        continue
                    readers.popleft()
                    take = min(st.want, len(box), self.max_read_chunk or len(box))
                    data = bytes(box[:take])
                    del box[:take]
                    progress = True
                    err = 0
                    if self.fold_eof_tail and side == "s" and not box and not inst.writers[_peer(side)]:
                        if self._eof_error(inst, side) == ERROR_BROKEN_PIPE:
                            err = ERROR_BROKEN_PIPE
                    self._complete(st, err, take, data)
            for side in ("s", "c"):
                if inst.inbox[side]:
                    continue
                err = self._eof_error(inst, side)
                if err is None:
                    continue
                readers = inst.readers[side]
                while readers:
                    st = readers.popleft()
                    if st.pending:
                        self._complete(st, err)
                        progress = True

    def _eof_error(self, inst, side):
        """Error a reader on ``side`` gets once its inbox is empty, or None while the peer is alive."""
        if inst.state == _DISCONNECTED:
            return ERROR_PIPE_NOT_CONNECTED
        if side == "c":
            if not inst.server_open:
                return ERROR_BROKEN_PIPE
        else:
            if inst.ever_connected and not inst.client_open:
                return ERROR_BROKEN_PIPE
        return None

    def _issue_read(self, rec, want, error_cls, sync_ok):
        """Returns (st, completed_now); raises error_cls when the read fails at issue (no completion)."""
        inst = rec.inst
        side = rec.side
        fail = self._take_fail("read")
        if fail is not None:
            raise error_cls(fail, "injected read failure")
        if inst.state == _DISCONNECTED:
            raise error_cls(ERROR_PIPE_NOT_CONNECTED, "pipe disconnected")
        if side == "s" and not inst.ever_connected:
            err = ERROR_PIPE_NOT_CONNECTED if inst.state == _LISTENING else ERROR_BROKEN_PIPE
            raise error_cls(err, "not connected")
        box = inst.inbox[side]
        if not box and not inst.writers[_peer(side)]:
            err = self._eof_error(inst, side)
            if err is not None:
                raise error_cls(err, "broken pipe at issue")
        st = self._new_op("read", rec)
        st.want = int(want)
        if self.spurious_abort > 0 and rec.owner == "agent" and not box:
            self.spurious_abort -= 1
            self._complete(st, ERROR_OPERATION_ABORTED, reported_pending=False)
            return st, False
        inst.readers[side].append(st)
        self._pump(inst)
        completed_now = st.done and sync_ok and not self.force_pending
        return st, completed_now

    def _issue_write(self, rec, data, error_cls, sync_ok):
        inst = rec.inst
        side = rec.side
        fail = self._take_fail("write")
        if fail is not None:
            raise error_cls(fail, "injected write failure")
        if inst.state == _DISCONNECTED:
            raise error_cls(ERROR_PIPE_NOT_CONNECTED, "pipe disconnected")
        peer_open = inst.client_open if side == "s" else inst.server_open
        if not peer_open:
            raise error_cls(ERROR_NO_DATA, "the pipe is being closed")
        st = self._new_op("write", rec)
        st.wbuf = memoryview(data).cast("B") if not isinstance(data, (bytes, bytearray)) else memoryview(data)
        inst.writers[side].append(st)
        self._pump(inst)
        completed_now = st.done and sync_ok and not self.force_pending
        return st, completed_now

    def _cancel(self, st):
        if not st.pending:
            return
        if st.due is not None:
            # Already completed by the "driver", only its visibility was delayed: cancel cannot undo it.
            self._finish(st, st.err, st.n, st.data)
            return
        if self.cancel_stuck:
            st.stuck = True
            return
        inst = st.hrec.inst
        for q in (inst.readers["s"], inst.readers["c"], inst.writers["s"], inst.writers["c"]):
            try:
                q.remove(st)
            except ValueError:
                pass
        if inst.connect_op is st:
            inst.connect_op = None
        n = st.woff if st.kind == "write" else 0
        self._complete(st, ERROR_OPERATION_ABORTED, n, reported_pending=False)

    def _close_handle(self, rec, allow_pending):
        if rec.closed:
            return
        pend = [st for st in rec.ops if st.pending]
        if pend and not allow_pending:
            self.violations.append("CloseHandle(%#x) with %d pending op(s)" % (rec.hid, len(pend)))
        for st in pend:
            if not st.stuck:
                self._cancel(st)
        rec.closed = True
        inst = rec.inst
        if rec.side == "s":
            inst.server_open = False
        else:
            inst.client_open = False
        self._pump(inst)
        self._drop_instance_if_dead(inst)
        self.cv.notify_all()

    def _open_client(self, path, owner, pid, error_cls):
        name = _name_from_path(path)
        fail = self._take_fail("open")
        if fail is not None:
            raise error_cls(fail, "injected open failure")
        pipe = self.pipes.get(_norm(name))
        if not pipe:
            raise error_cls(ERROR_FILE_NOT_FOUND, "pipe not found: %s" % path)
        if self.deny_access:
            raise error_cls(ERROR_ACCESS_DENIED, "access denied: %s" % path)
        if self.busy > 0:
            self.busy -= 1
            raise error_cls(ERROR_PIPE_BUSY, "all pipe instances are busy")
        inst = None
        for cand in pipe:
            if cand.state == _LISTENING and cand.server_open and not cand.ever_connected:
                inst = cand
                break
        if inst is None:
            raise error_cls(ERROR_PIPE_BUSY, "all pipe instances are busy")
        rec = self._new_handle("client", inst, "c", owner, pid)
        inst.client = rec
        inst.client_open = True
        inst.ever_connected = True
        inst.state = _CONNECTED
        st = inst.connect_op
        if st is not None:
            inst.connect_op = None
            self._complete(st, 0)
        self.cv.notify_all()
        return rec.hid

    def _wait_named_pipe(self, path, ms, error_cls):
        key = _norm(_name_from_path(path))
        if not self.pipes.get(key):
            raise error_cls(ERROR_FILE_NOT_FOUND, "pipe not found: %s" % path)

        def _free():
            pipe = self.pipes.get(key)
            if not pipe:
                return True
            return any(c.state == _LISTENING and c.server_open and not c.ever_connected for c in pipe)

        if not self._wait(_free, ms / 1000.0):
            raise error_cls(ERROR_SEM_TIMEOUT, "semaphore timeout")
        if not self.pipes.get(key):
            raise error_cls(ERROR_FILE_NOT_FOUND, "pipe not found: %s" % path)


def _register_uaf_probe(npfs, op, st, label):
    def _finalized(st=st, label=label, violations=npfs.violations):
        if st.pending:
            violations.append("UAF: %s op %#x collected while the kernel still owns it" % (label, st.addr))

    f = weakref.finalize(op, _finalized)
    f.atexit = False


class _FakeWinapiOverlapped(object):
    """Mimics CPython 3.6 _winapi.Overlapped: its ``pending`` flag is cleared by cancel() (W1)."""

    __slots__ = ("st", "pending", "completed", "event", "__weakref__")

    def __init__(self, st):
        self.st = st
        self.pending = False
        self.completed = False
        self.event = st.addr


class FakeAgentPipeIo(object):
    """qmt_agent PipeIo over FakeNpfs with CPython 3.6 _winapi semantics."""

    def __init__(self, npfs, pid=4242):
        self.npfs = npfs
        self.pid = int(pid)

    def open_pipe(self, path):
        npfs = self.npfs
        with npfs.cv:
            return npfs._open_client(path, "agent", self.pid, PipeIoError)

    def wait_named_pipe(self, path, ms):
        npfs = self.npfs
        with npfs.cv:
            npfs._wait_named_pipe(path, int(ms), PipeIoError)

    def _rec(self, h):
        return self.npfs._handle(h, PipeIoError)

    def read(self, h, n):
        npfs = self.npfs
        with npfs.cv:
            rec = self._rec(h)
            st, now = npfs._issue_read(rec, n, PipeIoError, True)
            ov = _FakeWinapiOverlapped(st)
            _register_uaf_probe(npfs, ov, st, "agent-read")
            if now:
                return ov, 0
            ov.pending = True
            return ov, ERROR_IO_PENDING

    def write(self, h, data):
        npfs = self.npfs
        with npfs.cv:
            rec = self._rec(h)
            st, now = npfs._issue_write(rec, data, PipeIoError, True)
            ov = _FakeWinapiOverlapped(st)
            _register_uaf_probe(npfs, ov, st, "agent-write")
            if now:
                return ov, 0
            ov.pending = True
            return ov, ERROR_IO_PENDING

    def wait(self, op, ms):
        npfs = self.npfs
        st = op.st
        with npfs.cv:
            if ms <= 0:
                npfs._deliver_due()
                return st.done
            return npfs._wait(lambda: st.done, ms / 1000.0)

    def result(self, op):
        npfs = self.npfs
        st = op.st
        with npfs.cv:
            npfs._deliver_due()
            if not st.done:
                return 0, ERROR_IO_INCOMPLETE
            op.pending = False
            if st.err in (0, ERROR_OPERATION_ABORTED):
                op.completed = True
                return st.n, st.err
            raise PipeIoError(st.err, "GetOverlappedResult failed")

    def data(self, op):
        if not op.completed:
            self.npfs.violations.append("getbuffer() before GetOverlappedResult (W3) on op %#x" % op.st.addr)
            raise PipeIoError(ERROR_IO_INCOMPLETE, "can't get read buffer before GetOverlappedResult()")
        return op.st.data

    def cancel(self, op):
        npfs = self.npfs
        with npfs.cv:
            if op.pending:
                npfs._cancel(op.st)
            op.pending = False

    def close(self, h):
        npfs = self.npfs
        with npfs.cv:
            rec = self._rec(h)
            npfs._close_handle(rec, allow_pending=False)


class _FakeIoOp(object):
    __slots__ = ("st", "__weakref__")

    def __init__(self, st):
        self.st = st

    @property
    def address(self):
        return self.st.addr

    def result(self):
        st = self.st
        if not st.done:
            return ERROR_IO_INCOMPLETE, 0
        if st.kind == "read":
            return st.err, st.data if st.err in (0, ERROR_BROKEN_PIPE) else b""
        return st.err, st.n


class FakeServerBackend(object):
    """Gateway PipeServerBackend over FakeNpfs (IOCP completion-packet semantics)."""

    def __init__(self, npfs, error_cls=PipeIoError, pid=7000):
        self.npfs = npfs
        self.error_cls = error_cls
        self.pid = int(pid)
        self.port = None
        self.created = 0

    def _rec(self, h):
        return self.npfs._handle(h, self.error_cls)

    def _op(self, st, label):
        op = _FakeIoOp(st)
        _register_uaf_probe(self.npfs, op, st, label)
        return op

    def open_port(self):
        npfs = self.npfs
        with npfs.cv:
            hid = next(npfs._hids)
            self.port = _PortRec(hid)
            npfs.ports[hid] = self.port

    def create_instance(self, name, first, buffer_bytes, sddl):
        npfs = self.npfs
        with npfs.cv:
            fail = npfs._take_fail("create")
            if fail is not None:
                raise self.error_cls(fail, "injected create failure")
            pipe = npfs.pipes.get(_norm(name))
            if first and pipe:
                raise self.error_cls(ERROR_ACCESS_DENIED, "FILE_FLAG_FIRST_PIPE_INSTANCE: name exists")
            if pipe and len(pipe) >= MAX_INSTANCES:
                raise self.error_cls(ERROR_PIPE_BUSY, "instance limit")
            inst = npfs._new_instance(name, buffer_bytes)
            rec = npfs._new_handle("server", inst, "s", "gateway")
            inst.server = rec
            self.created += 1
            npfs.cv.notify_all()
            return rec.hid

    def associate(self, h):
        npfs = self.npfs
        with npfs.cv:
            rec = self._rec(h)
            if self.port is None or self.port.closed:
                raise self.error_cls(ERROR_INVALID_HANDLE, "port not open")
            rec.port = self.port

    def start_connect(self, h):
        npfs = self.npfs
        with npfs.cv:
            rec = self._rec(h)
            inst = rec.inst
            fail = npfs._take_fail("connect")
            if fail is not None:
                raise self.error_cls(fail, "injected connect failure")
            if inst.ever_connected:
                if inst.client_open and inst.state == _CONNECTED:
                    return None
                raise self.error_cls(ERROR_NO_DATA, "client came and went")
            st = npfs._new_op("connect", rec)
            inst.connect_op = st
            return self._op(st, "gw-connect")

    def start_read(self, h, size):
        npfs = self.npfs
        with npfs.cv:
            rec = self._rec(h)
            st, _now = npfs._issue_read(rec, size, self.error_cls, False)
            return self._op(st, "gw-read")

    def start_write(self, h, data):
        npfs = self.npfs
        with npfs.cv:
            rec = self._rec(h)
            st, _now = npfs._issue_write(rec, data, self.error_cls, False)
            return self._op(st, "gw-write")

    def cancel_op(self, h, op):
        npfs = self.npfs
        with npfs.cv:
            npfs._cancel(op.st)

    def cancel_all(self, h):
        npfs = self.npfs
        with npfs.cv:
            rec = self._rec(h)
            for st in list(rec.ops):
                npfs._cancel(st)

    def disconnect(self, h):
        npfs = self.npfs
        with npfs.cv:
            rec = self._rec(h)
            inst = rec.inst
            if inst.state != _CONNECTED:
                raise self.error_cls(ERROR_PIPE_NOT_CONNECTED, "not connected")
            inst.state = _DISCONNECTED
            inst.inbox["s"] = bytearray()
            inst.inbox["c"] = bytearray()
            for side in ("s", "c"):
                for q in (inst.readers[side], inst.writers[side]):
                    while q:
                        st = q.popleft()
                        if st.pending:
                            npfs._complete(st, ERROR_PIPE_NOT_CONNECTED, st.woff if st.kind == "write" else 0)
            npfs.cv.notify_all()

    def close_handle(self, h):
        npfs = self.npfs
        with npfs.cv:
            rec = self._rec(h)
            # R7: closing with ops in flight is legal on IOCP handles; they complete with 995.
            npfs._close_handle(rec, allow_pending=True)

    def client_pid(self, h):
        npfs = self.npfs
        with npfs.cv:
            rec = self._rec(h)
            cli = rec.inst.client
            return cli.pid if cli is not None else None

    def open_client(self, path):
        npfs = self.npfs
        with npfs.cv:
            return npfs._open_client(path, "gateway-client", self.pid, self.error_cls)

    def wait(self, timeout_ms):
        npfs = self.npfs
        port = self.port
        with npfs.cv:
            if port is None or port.closed:
                raise self.error_cls(ERROR_INVALID_HANDLE, "port closed")
            if not npfs._wait(lambda: bool(port.queue), max(0, timeout_ms) / 1000.0):
                return None
            return port.queue.popleft()

    def post_wake(self):
        npfs = self.npfs
        with npfs.cv:
            port = self.port
            if port is None or port.closed:
                raise self.error_cls(ERROR_INVALID_HANDLE, "port closed")
            port.queue.append(WAKE_COOKIE)
            npfs.cv.notify_all()

    def close_port(self):
        npfs = self.npfs
        with npfs.cv:
            port = self.port
            if port is None or port.closed:
                return
            pend = [st for st in port.ops if st.pending and not st.stuck]
            if pend:
                npfs.violations.append("completion port closed with %d pending op(s)" % len(pend))
            port.closed = True


class FakeServerConn(object):
    """Blocking server end of one fake pipe connection (test thread only)."""

    def __init__(self, server, h):
        self.server = server
        self.be = server.be
        self.h = h
        self.closed = False
        self._buf = bytearray()

    def _wait(self, op, timeout_s):
        npfs = self.be.npfs
        with npfs.cv:
            if not npfs._wait(lambda: op.st.done, timeout_s):
                return None
        return op.result()

    def recv(self, max_bytes=65536, timeout_s=2.0):
        """bytes (b'' on EOF) or None on timeout (the pending read is cancelled and drained)."""
        try:
            op = self.be.start_read(self.h, max_bytes)
        except PipeIoError as exc:
            if exc.winerror in (ERROR_BROKEN_PIPE, ERROR_PIPE_NOT_CONNECTED, ERROR_NO_DATA):
                return b""
            raise
        res = self._wait(op, timeout_s)
        if res is None:
            self.be.cancel_op(self.h, op)
            res = self._wait(op, 1.0)
            if res is None or res[0] != 0 or not res[1]:
                return None
        err, data = res
        if err == 0:
            return data
        if err in (ERROR_BROKEN_PIPE, ERROR_PIPE_NOT_CONNECTED, ERROR_NO_DATA):
            return b""
        raise PipeIoError(err, "fake server read failed")

    def recv_exact(self, n, timeout_s=2.0):
        deadline = time.time() + timeout_s
        while len(self._buf) < n:
            rem = deadline - time.time()
            if rem <= 0:
                raise AssertionError("fake server recv_exact timed out (%d/%d)" % (len(self._buf), n))
            chunk = self.recv(1 << 20, rem)
            if chunk is None:
                continue
            if chunk == b"":
                raise EOFError("fake server: EOF after %d/%d bytes" % (len(self._buf), n))
            self._buf += chunk
        out = bytes(self._buf[:n])
        del self._buf[:n]
        return out

    def recv_frame(self, timeout_s=2.0):
        hdr = self.recv_exact(4, timeout_s)
        n = int.from_bytes(hdr, "big")
        return self.recv_exact(n, timeout_s)

    def send(self, data, timeout_s=2.0):
        op = self.be.start_write(self.h, memoryview(bytes(data)))
        res = self._wait(op, timeout_s)
        if res is None:
            self.be.cancel_op(self.h, op)
            self._wait(op, 1.0)
            raise AssertionError("fake server send timed out")
        err, n = res
        if err != 0 or n != len(data):
            raise PipeIoError(err or ERROR_BROKEN_PIPE, "fake server write failed")

    def send_frame(self, payload, timeout_s=2.0):
        self.send(len(payload).to_bytes(4, "big") + bytes(payload), timeout_s)

    def disconnect(self):
        self.be.disconnect(self.h)

    def close(self):
        if not self.closed:
            self.closed = True
            self.be.close_handle(self.h)


class FakePipeServer(object):
    """Thread-free blocking pipe server for agent unit tests (FIRST_PIPE_INSTANCE + ``backlog`` listeners)."""

    def __init__(self, npfs, name, backlog=1, buffer_bytes=None, first=True):
        self.npfs = npfs
        self.name = name
        self.backlog = int(backlog)
        self.buffer_bytes = buffer_bytes or npfs.default_buffer_bytes
        self.be = FakeServerBackend(npfs)
        self.listeners = []
        self.conns = []
        for i in range(self.backlog):
            self._listen(first=first and i == 0)

    @property
    def url(self):
        return "npipe://./pipe/%s" % self.name

    def _listen(self, first=False):
        h = self.be.create_instance(self.name, first=first, buffer_bytes=self.buffer_bytes, sddl="")
        op = self.be.start_connect(h)
        self.listeners.append((h, op))

    def accept(self, timeout_s=2.0):
        npfs = self.npfs
        deadline = time.time() + timeout_s
        while True:
            for idx, (h, op) in enumerate(self.listeners):
                if op is None or op.st.done:
                    if op is not None and op.st.err != 0:
                        raise AssertionError("fake listener connect failed: %s" % op.st.err)
                    del self.listeners[idx]
                    self._listen()
                    conn = FakeServerConn(self, h)
                    self.conns.append(conn)
                    return conn
            with npfs.cv:
                rem = deadline - time.time()
                if rem <= 0:
                    raise AssertionError("fake pipe server accept timed out")
                npfs._wait(lambda: any(op is None or op.st.done for _h, op in self.listeners), rem)

    def close(self):
        for conn in self.conns:
            conn.close()
        for h, op in self.listeners:
            if op is not None:
                self.be.cancel_op(h, op)
            self.be.close_handle(h)
        self.listeners = []
