"""Component tests for the npipe:// gateway transport (T-NP-01..12, T-NP-17).

Every test runs against tests/agent/fake_npfs.py (IOCP completion semantics, UAF / handle-leak sentinels); on Windows
the backend-agnostic ones also run against the real IOCP backend and kernel pipes.
"""

from __future__ import annotations

import asyncio
import gc
import itertools
import os
import sys
import threading
import time
from collections.abc import Callable, Iterator
from typing import Any

import pytest

from qmt_agent.compat import parse_gateway_endpoint
from qmt_agent.framing import FrameDecoder, TransportClosed, encode_frame
from qmt_agent.transport_npipe import SyncNamedPipeTransport
from qmt_gateway.config import load_config_text
from qmt_gateway.errors import ConfigError
from qmt_gateway.transport import registry
from qmt_gateway.transport.limits import ConnectionLimiter
from qmt_gateway.transport.npipe import (
    RX_CREDIT,
    NpipeClientTransport,
    NpipePeerSession,
    NpipeReactor,
    NpipeServerTransport,
    RxCredit,
    _NpipeStreamTransport,
)
from qmt_gateway.transport.npipe_backend import PipeError, PipeServerBackend
from qmt_gateway.transport.spi import Endpoint, PeerSession, Prio, TransportOptions
from tests.agent.fake_npfs import FakeAgentPipeIo, FakeNpfs, FakeServerBackend
from tests.agent.npipe_cases import NPIPE_URI_ACCEPT, NPIPE_URI_REJECT

pytestmark = pytest.mark.npipe
_SEQ = itertools.count()
BACKENDS = ["fake", "real"] if sys.platform == "win32" else ["fake"]


def _name(prefix: str) -> str:
    return f"{prefix}-{os.getpid()}-{next(_SEQ)}"


async def _wait_until(pred: Callable[[], bool], timeout: float = 5.0, interval: float = 0.005) -> None:
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        if pred():
            return
        await asyncio.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s")


class NpEnv:
    def __init__(self, kind: str, buffer_bytes: int = 65536) -> None:
        self.kind = kind
        self.npfs = FakeNpfs(buffer_bytes=buffer_bytes) if kind == "fake" else None

    def backend_factory(self, pid: int = 7000) -> Callable[[], PipeServerBackend] | None:
        npfs = self.npfs
        if npfs is None:
            return None
        return lambda: FakeServerBackend(npfs, error_cls=PipeError, pid=pid)

    def agent(self, name: str, *, pid: int = 4242, **kw: Any) -> SyncNamedPipeTransport:
        kw.setdefault("io_timeout_s", 2.0)
        kw.setdefault("max_frame_bytes", 40 << 20)
        io = FakeAgentPipeIo(self.npfs, pid=pid) if self.npfs is not None else None
        return SyncNamedPipeTransport(name, pipe_io=io, **kw)

    def server(
        self,
        name: str,
        handler: Any,
        opts: TransportOptions | None = None,
        limiter: ConnectionLimiter | None = None,
    ) -> NpipeServerTransport:
        return NpipeServerTransport(
            Endpoint.parse(f"npipe://./pipe/{name}"),
            opts or TransportOptions(max_frame_bytes=40 << 20, preauth_max_frame_bytes=40 << 20),
            handler,
            limiter=limiter,
            backend_factory=self.backend_factory(),
        )

    def check(self) -> None:
        if self.npfs is not None:
            gc.collect()
            self.npfs.assert_clean()


@pytest.fixture(params=BACKENDS)
def npenv(request: pytest.FixtureRequest) -> Iterator[NpEnv]:
    env = NpEnv(request.param)
    yield env
    env.check()


@pytest.fixture
def fake_env() -> Iterator[NpEnv]:
    env = NpEnv("fake")
    yield env
    env.check()


class _Handler:
    def __init__(self, echo: bool = False) -> None:
        self.echo = echo
        self.sessions: list[PeerSession] = []
        self.frames: list[bytes] = []
        self.disconnects: list[tuple[PeerSession, str]] = []

    def on_connect(self, s: PeerSession) -> None:
        self.sessions.append(s)

    def on_frame(self, s: PeerSession, frame: bytes) -> None:
        self.frames.append(frame)
        if self.echo:
            s.send(frame, prio=Prio.HI)

    def on_disconnect(self, s: PeerSession, reason: str) -> None:
        self.disconnects.append((s, reason))


class _ClientHandler:
    def __init__(self) -> None:
        self.frames: list[bytes] = []
        self.disconnects: list[str] = []

    def on_frame(self, frame: bytes) -> None:
        self.frames.append(frame)

    def on_disconnect(self, reason: str) -> None:
        self.disconnects.append(reason)


def _qgw_threads() -> list[str]:
    return [t.name for t in threading.enumerate() if t.is_alive() and t.name.startswith("qgw-npipe")]


# ---- T-NP-01 ----


def test_np01_endpoint_parse_parity_with_agent() -> None:
    for url, name in NPIPE_URI_ACCEPT:
        ep = Endpoint.parse(url)
        assert (ep.scheme, ep.host, ep.port, ep.path) == ("npipe", ".", 0, name)
        assert ep.pipe_path == "\\\\.\\pipe\\" + name
        assert parse_gateway_endpoint(url)[3] == ep.path
    for url in NPIPE_URI_REJECT:
        with pytest.raises(ValueError):
            Endpoint.parse(url)
        with pytest.raises(ValueError):
            parse_gateway_endpoint(url)
    tcp = Endpoint.parse("tcp://127.0.0.1:7101")
    assert tcp.path == "" and tcp.port == 7101


def _cfg_text(endpoints: str, npipe_block: str = "") -> str:
    return f"""
node_id: "1"
agent_listen:
  endpoints: {endpoints}
{npipe_block}
agents:
  a1: {{provider: htsc, auth_token: "npipe_component_token_at_least_32_chars_x"}}
"""


def test_np01_config_casefold_dedupe_and_ranges() -> None:
    cfg = load_config_text(
        _cfg_text(
            '["tcp://127.0.0.1:7101", "npipe://./pipe/qgw"]',
            "  npipe: {backlog: 2, buffer_bytes: 8192, close_linger_ms: 500}",
        )
    )
    assert cfg.agent_listen.npipe.backlog == 2
    assert load_config_text(_cfg_text('["npipe://./pipe/qgw"]')).agent_listen.npipe.backlog == 4
    for endpoints, block in (
        ('["npipe://./pipe/QGW", "npipe://./pipe/qgw"]', ""),
        ('["npipe://host/pipe/qgw"]', ""),
        ('["npipe://./pipe/qgw"]', "  npipe: {backlog: 0}"),
        ('["npipe://./pipe/qgw"]', "  npipe: {backlog: 17}"),
        ('["npipe://./pipe/qgw"]', "  npipe: {buffer_bytes: 1024}"),
        ('["npipe://./pipe/qgw"]', "  npipe: {close_linger_ms: 50}"),
        ('["npipe://./pipe/qgw"]', '  npipe: {sddl: "garbage"}'),
        ('["npipe://./pipe/qgw"]', "  npipe: {unknown_field: 1}"),
    ):
        with pytest.raises(ConfigError):
            load_config_text(_cfg_text(endpoints, block))


@pytest.mark.skipif(sys.platform == "win32", reason="default IOCP backend exists on Windows")
async def test_registry_default_npipe_backend_requires_windows() -> None:
    srv = registry.create_server("npipe://./pipe/qgw-reg", TransportOptions(), _Handler())
    assert isinstance(srv, NpipeServerTransport)
    with pytest.raises(ConfigError, match="require Windows"):
        await srv.start()
    assert _qgw_threads() == []


# ---- T-NP-02 / T-NP-03 ----


async def test_np02_agent_resident_roundtrip(npenv: NpEnv) -> None:
    name = _name("np02")
    h = _Handler(echo=True)
    srv = npenv.server(name, h)
    await srv.start()
    try:
        assert srv.bound_address == f"npipe://./pipe/{name}"

        def _agent() -> bytes:
            t = npenv.agent(name, pid=4321)
            t.connect(1.0)
            try:
                framed = encode_frame(b'{"t":"register"}')
                sent = 0
                deadline = time.perf_counter() + 3.0
                while sent < len(framed) and time.perf_counter() < deadline:
                    sent += t.send_nonblocking(memoryview(framed)[sent:])
                dec = FrameDecoder(1 << 20)
                while time.perf_counter() < deadline:
                    chunk = t.recv_some(0.05)
                    if chunk:
                        dec.feed(chunk)
                    frame = dec.pop_frame()
                    if frame is not None:
                        return frame
                raise AssertionError("no echo")
            finally:
                t.close("done")

        assert await asyncio.to_thread(_agent) == b'{"t":"register"}'
        await _wait_until(lambda: len(h.disconnects) == 1)
        sess = h.sessions[0]
        assert sess.transport_name == "npipe" and sess.peer_id.startswith("npipe-")
        if npenv.kind == "fake":
            assert sess.remote_ip == "npipe:pid=4321"
        else:
            assert sess.remote_ip == f"npipe:pid={os.getpid()}"
        assert srv.limiter.total_connections == 0
    finally:
        await srv.stop()
    assert _qgw_threads() == []


async def test_np03_32mib_frames_tiny_buffer_forced_pending_half_packets() -> None:
    env = NpEnv("fake", buffer_bytes=4096)
    npfs = env.npfs
    assert npfs is not None
    npfs.force_pending = True
    name = _name("np03")
    h = _Handler(echo=False)
    opts = TransportOptions(max_frame_bytes=40 << 20, preauth_max_frame_bytes=40 << 20, npipe_buffer_bytes=4096)
    srv = env.server(name, h, opts)
    await srv.start()
    try:
        t = env.agent(name, io_timeout_s=10.0)
        await asyncio.to_thread(t.connect, 1.0)
        await _wait_until(lambda: len(h.sessions) == 1)
        sess = h.sessions[0]
        npfs.max_read_chunk = 7
        for i in range(10):
            await asyncio.to_thread(t.send_frame, b"half-%03d" % i)
        await _wait_until(lambda: len(h.frames) == 10)
        assert h.frames == [b"half-%03d" % i for i in range(10)]
        npfs.max_read_chunk = None
        big = os.urandom(1 << 16) * 512
        await asyncio.to_thread(t.send_frame, big)
        await _wait_until(lambda: len(h.frames) == 11, timeout=60.0)
        assert npfs.stats["completed"] > (32 << 20) // 4096
        assert h.frames[-1] == big
        sess.send(big, prio=Prio.HI)
        got = await asyncio.wait_for(asyncio.to_thread(t.recv_frame), timeout=60.0)
        assert got == big
        t.close("done")
        await _wait_until(lambda: len(h.disconnects) == 1)
    finally:
        await srv.stop()
    env.check()


# ---- T-NP-04 ----


async def test_np04_backlog_one_sixteen_concurrent_agents(npenv: NpEnv) -> None:
    name = _name("np04")
    h = _Handler()
    srv = npenv.server(name, h, TransportOptions(npipe_backlog=1))
    await srv.start()
    agents = [npenv.agent(name, pid=500 + i) for i in range(16)]
    try:
        t0 = time.perf_counter()
        await asyncio.gather(*(asyncio.to_thread(a.connect, 3.0) for a in agents))
        await _wait_until(lambda: len(h.sessions) == 16, timeout=5.0)
        assert time.perf_counter() - t0 < 3.0
    finally:
        for a in agents:
            a.close("done")
        await _wait_until(lambda: len(h.disconnects) == 16)
        await srv.stop()


# ---- T-NP-06 / T-NP-07 / T-NP-08 ----


async def test_np06_broken_pipe_mid_frame_single_disconnect_limiter_zero(npenv: NpEnv) -> None:
    name = _name("np06")
    h = _Handler()
    srv = npenv.server(name, h)
    await srv.start()
    try:
        t = npenv.agent(name)
        await asyncio.to_thread(t.connect, 1.0)
        await _wait_until(lambda: len(h.sessions) == 1)
        framed = encode_frame(b"0123456789")
        assert t.send_nonblocking(memoryview(framed)[:7]) == 7
        t.close("crash")
        await _wait_until(lambda: len(h.disconnects) == 1)
        await asyncio.sleep(0.05)
        assert len(h.disconnects) == 1 and h.disconnects[0][1] == "eof"
        assert h.frames == []
        assert srv.limiter.total_connections == 0 and srv.limiter.preauth_connections == 0
    finally:
        await srv.stop()


async def test_np07_graceful_close_delivers_hi_frames_before_eof(npenv: NpEnv) -> None:
    name = _name("np07")
    h = _Handler()
    srv = npenv.server(name, h)
    await srv.start()
    try:
        t = npenv.agent(name)
        await asyncio.to_thread(t.connect, 1.0)
        await _wait_until(lambda: len(h.sessions) == 1)
        sess = h.sessions[0]
        for i in range(50):
            sess.send(b"ctrl-%02d" % i, prio=Prio.HI)
        sess.send(b'{"t":"auth_fail"}', prio=Prio.HI)
        sess.close("auth_failed")

        def _drain() -> tuple[list[bytes], str]:
            out: list[bytes] = []
            while True:
                try:
                    out.append(t.recv_frame())
                except TransportClosed as exc:
                    return out, str(exc)

        frames, reason = await asyncio.to_thread(_drain)
        assert frames[-1] == b'{"t":"auth_fail"}' and len(frames) == 51
        assert reason == "eof"
        await _wait_until(lambda: len(h.disconnects) == 1)
        assert h.disconnects[0][1] == "auth_failed"
    finally:
        await srv.stop()


async def test_np08_slow_consumer_abort_breaks_client() -> None:
    env = NpEnv("fake", buffer_bytes=4096)
    name = _name("np08")
    h = _Handler()
    opts = TransportOptions(hi_queue_max_bytes=256 << 10, npipe_close_linger_s=0.2, npipe_buffer_bytes=4096)
    srv = env.server(name, h, opts)
    await srv.start()
    try:
        t = env.agent(name)
        await asyncio.to_thread(t.connect, 1.0)
        await _wait_until(lambda: len(h.sessions) == 1)
        sess = h.sessions[0]
        chunk = b"z" * 32768
        for _ in range(200):
            if sess.closed:
                break
            sess.send(chunk, prio=Prio.HI)
            await asyncio.sleep(0)
        await _wait_until(lambda: len(h.disconnects) == 1)
        assert h.disconnects[0][1] == "slow_consumer"

        def _read_until_closed() -> str:
            while True:
                try:
                    t.recv_some(1.0)
                except TransportClosed as exc:
                    return str(exc)

        assert await asyncio.to_thread(_read_until_closed) == "eof"
        t.close("done")
    finally:
        await srv.stop()
    env.check()


# ---- T-NP-09 ----


async def test_np09_limiter_buckets_per_pid_and_isolated_from_tcp(fake_env: NpEnv) -> None:
    name = _name("np09")
    h = _Handler()
    limiter = ConnectionLimiter(ban_max_failures=2, max_per_ip=2)
    srv = fake_env.server(name, h, limiter=limiter)
    await srv.start()
    agents: list[SyncNamedPipeTransport] = []
    try:
        for _ in range(5):
            limiter.record_auth_failure("127.0.0.1")
        limiter.record_auth_failure("npipe:pid=101")
        limiter.record_auth_failure("npipe:pid=101")
        assert limiter.is_banned("npipe:pid=101") and limiter.is_banned("127.0.0.1")

        banned = fake_env.agent(name, pid=101)
        agents.append(banned)
        await asyncio.to_thread(banned.connect, 1.0)

        def _closed_by_gateway() -> str:
            try:
                while True:
                    banned.recv_some(1.0)
            except TransportClosed as exc:
                return str(exc)

        assert await asyncio.to_thread(_closed_by_gateway) == "eof"
        for pid in (102, 103, 102):
            a = fake_env.agent(name, pid=pid)
            agents.append(a)
            await asyncio.to_thread(a.connect, 1.0)
        await _wait_until(lambda: len(h.sessions) == 3)
        assert sorted(s.remote_ip for s in h.sessions) == ["npipe:pid=102", "npipe:pid=102", "npipe:pid=103"]
        assert limiter.rejected_counts.get("banned") == 1
        third = fake_env.agent(name, pid=102)
        agents.append(third)
        await asyncio.to_thread(third.connect, 1.0)
        await _wait_until(lambda: limiter.rejected_counts.get("max_per_ip") == 1)
    finally:
        for a in agents:
            a.close("done")
        await srv.stop()
    assert limiter.total_connections == 0


# ---- T-NP-10 ----


async def test_np10_squatted_name_fails_start_closed(fake_env: NpEnv) -> None:
    assert fake_env.npfs is not None
    name = _name("np10")
    fake_env.npfs.squat(name.upper())
    srv = fake_env.server(name, _Handler())
    with pytest.raises(ConfigError, match="already in use"):
        await srv.start()
    assert srv.reactor is None and _qgw_threads() == []


@pytest.mark.skipif(sys.platform != "win32", reason="real Windows named pipes")
async def test_np10_real_squatted_name_fails_start() -> None:
    import _winapi

    name = _name("np10r")
    h = _winapi.CreateNamedPipe(
        "\\\\.\\pipe\\" + name, _winapi.PIPE_ACCESS_DUPLEX | _winapi.FILE_FLAG_OVERLAPPED, 0, 2, 4096, 4096, 50, 0
    )
    try:
        srv = NpEnv("real").server(name, _Handler())
        with pytest.raises(ConfigError, match="already in use"):
            await srv.start()
    finally:
        _winapi.CloseHandle(h)


# ---- reactor edge cases (R2/R3, create retries, credit) ----


class _SinkRecorder:
    def __init__(self) -> None:
        self.events: list[tuple[str, int]] = []

    def pipe_accepted(self, cid: int, remote_key: str, pid: int | None, credit: RxCredit) -> None:
        self.events.append(("accepted", cid))

    def pipe_data(self, cid: int, data: bytes) -> None:
        self.events.append(("data", cid))

    def pipe_eof(self, cid: int) -> None:
        self.events.append(("eof", cid))

    def pipe_tx_done(self, cid: int, n: int) -> None:
        self.events.append(("tx", cid))

    def pipe_error(self, cid: int, reason: str) -> None:
        self.events.append(("error", cid))

    def pipe_closed(self, cid: int) -> None:
        self.events.append(("closed", cid))

    def pipe_squatted(self) -> None:
        self.events.append(("squatted", 0))


async def test_reactor_pipe_connected_and_client_came_and_went(fake_env: NpEnv) -> None:
    npfs = fake_env.npfs
    assert npfs is not None
    factory = fake_env.backend_factory()
    assert factory is not None
    for case in ("connected", "gone"):
        name = _name(f"r3-{case}")
        sink = _SinkRecorder()
        reactor = NpipeReactor(
            pipe_name=name,
            backend=factory(),
            loop=asyncio.get_running_loop(),
            sink=sink,
            thread_name=f"qgw-npipe-{name}",
            backlog=1,
        )
        reactor.start_server()
        early = fake_env.agent(name)
        early.connect(1.0)
        if case == "gone":
            early.close("gone")
        reactor.start()
        try:
            if case == "connected":
                # ERROR_PIPE_CONNECTED: no completion packet, adopted immediately (R3).
                await _wait_until(lambda: ("accepted", 1) in sink.events)
                early.close("done")
                await _wait_until(lambda: ("eof", 1) in sink.events)
                reactor.submit(("close", 1))
                await _wait_until(lambda: ("closed", 1) in sink.events)
            later = fake_env.agent(name)
            await asyncio.to_thread(later.connect, 2.0)
            await _wait_until(lambda: sum(1 for e in sink.events if e[0] == "accepted") >= 1)
            later.close("done")
        finally:
            await reactor.shutdown()
        assert reactor.exited and reactor.inflight_count() == 0


async def test_reactor_retries_failed_instance_creation(fake_env: NpEnv) -> None:
    npfs = fake_env.npfs
    assert npfs is not None
    name = _name("retry")
    h = _Handler()
    srv = fake_env.server(name, h, TransportOptions(npipe_backlog=1))
    await srv.start()
    try:
        npfs.fail_next("create", 1450, count=3)
        agents = [fake_env.agent(name, pid=900 + i) for i in range(3)]
        for a in agents:
            await asyncio.to_thread(a.connect, 3.0)
        await _wait_until(lambda: len(h.sessions) == 3)
        assert srv.reactor is not None and srv.reactor.create_failures >= 1
        for a in agents:
            a.close("done")
        await _wait_until(lambda: len(h.disconnects) == 3)
    finally:
        await srv.stop()


async def test_pause_reading_stops_reads_via_credit_and_resume_delivers_in_order(fake_env: NpEnv) -> None:
    name = _name("credit")
    h = _Handler()
    srv = fake_env.server(name, h)
    await srv.start()
    try:
        t = fake_env.agent(name)
        await asyncio.to_thread(t.connect, 1.0)
        await _wait_until(lambda: len(h.sessions) == 1)
        sess = h.sessions[0]
        sess.pause_reading()
        frames = [bytes([i % 256]) * 60000 for i in range(64)]  # ~3.8 MiB > RX_CREDIT

        def _send_all() -> None:
            for f in frames:
                t.send_frame(f)

        sender = asyncio.ensure_future(asyncio.to_thread(_send_all))
        tr = sess._transport  # type: ignore[attr-defined]
        await _wait_until(lambda: tr._credit.blocked, timeout=5.0)
        await asyncio.sleep(0.05)
        assert h.frames == []
        assert tr._credit.posted - tr._credit.consumed >= RX_CREDIT
        sess.resume_reading()
        await asyncio.wait_for(sender, timeout=10.0)
        await _wait_until(lambda: len(h.frames) == len(frames), timeout=10.0)
        assert h.frames == frames
        t.close("done")
        await _wait_until(lambda: len(h.disconnects) == 1)
    finally:
        await srv.stop()


# ---- review regressions: read/EOF semantics, watermark, anchor, squat alert, client handle ----


def _server_read_pending(npfs: FakeNpfs) -> bool:
    return any(st.kind == "read" and st.hrec.side == "s" for st in npfs.pending_ops())


async def _connected(env: NpEnv, name: str, h: _Handler, **kw: Any) -> SyncNamedPipeTransport:
    assert env.npfs is not None
    t = env.agent(name, **kw)
    await asyncio.to_thread(t.connect, 1.0)
    await _wait_until(lambda: len(h.sessions) == 1)
    npfs = env.npfs
    await _wait_until(lambda: _server_read_pending(npfs))
    return t


async def test_zero_length_client_write_is_not_eof(fake_env: NpEnv) -> None:
    npfs = fake_env.npfs
    assert npfs is not None
    name = _name("zw")
    h = _Handler()
    srv = fake_env.server(name, h)
    await srv.start()
    try:
        t = await _connected(fake_env, name, h)
        io = FakeAgentPipeIo(npfs)
        op, _err = io.write(t._h, memoryview(b""))
        assert io.result(op) == (0, 0)
        await asyncio.sleep(0.05)
        await asyncio.to_thread(t.send_frame, b"after-zero")
        await _wait_until(lambda: h.frames == [b"after-zero"])
        assert h.disconnects == []
        t.close("done")
        await _wait_until(lambda: len(h.disconnects) == 1)
    finally:
        await srv.stop()


async def test_broken_pipe_read_carrying_tail_bytes_delivers_them_before_eof(fake_env: NpEnv) -> None:
    npfs = fake_env.npfs
    assert npfs is not None
    name = _name("tail")
    h = _Handler()
    srv = fake_env.server(name, h)
    await srv.start()
    try:
        t = await _connected(fake_env, name, h)
        npfs.fold_eof_tail = True
        npfs.max_read_chunk = 7
        # Holding the fake kernel lock: the reactor's next read is only issued once the client is gone, so the
        # last 7 bytes complete together with ERROR_BROKEN_PIPE (folded by _overlapped's getresult()).
        with npfs.cv:
            t.send_frame(b"0123456789")
            t.close("done")
        await _wait_until(lambda: len(h.disconnects) == 1)
        assert h.frames == [b"0123456789"]
        assert h.disconnects[0][1] == "eof"
    finally:
        await srv.stop()


async def test_eof_at_read_issue_keeps_frames_buffered_by_pause_reading(fake_env: NpEnv) -> None:
    npfs = fake_env.npfs
    assert npfs is not None
    name = _name("synceof")
    h = _Handler()
    srv = fake_env.server(name, h)
    await srv.start()
    try:
        t = await _connected(fake_env, name, h)
        sess = h.sessions[0]
        sess.pause_reading()
        with npfs.cv:
            for i in range(3):
                t.send_frame(b"p%d" % i)
            t.close("done")
        tr = sess._transport  # type: ignore[attr-defined]
        # The read issued after the client left fails at issue with 109 (no completion packet, R2).
        await _wait_until(lambda: tr._eof_pending or tr._closing)
        assert h.frames == []
        sess.resume_reading()
        await _wait_until(lambda: len(h.disconnects) == 1)
        assert h.frames == [b"p0", b"p1", b"p2"]
        assert h.disconnects[0][1] == "eof"
    finally:
        await srv.stop()


async def test_read_failure_reason_reaches_connection_lost(fake_env: NpEnv) -> None:
    npfs = fake_env.npfs
    assert npfs is not None
    name = _name("rderr")
    h = _Handler()
    srv = fake_env.server(name, h)
    await srv.start()
    try:
        npfs.fail_next("read", 1450)
        t = fake_env.agent(name)
        await asyncio.to_thread(t.connect, 1.0)
        await _wait_until(lambda: len(h.disconnects) == 1)
        assert h.disconnects[0][1] == "conn_error:OSError"
        t.close("done")
    finally:
        await srv.stop()


class _StubReactor:
    def __init__(self) -> None:
        self.cmds: list[tuple[Any, ...]] = []

    def submit(self, cmd: tuple[Any, ...]) -> bool:
        self.cmds.append(cmd)
        return True


class _FlowProto(asyncio.Protocol):
    def __init__(self) -> None:
        self.paused = 0
        self.resumed = 0

    def pause_writing(self) -> None:
        self.paused += 1

    def resume_writing(self) -> None:
        self.resumed += 1


def test_stream_transport_pauses_at_exact_high_and_wakes_below_drain_level() -> None:
    tr = _NpipeStreamTransport(_StubReactor(), 1, RxCredit(), {})  # type: ignore[arg-type]
    proto = _FlowProto()
    tr.set_protocol(proto)
    tr.set_write_buffer_limits(high=64 << 10, low=16 << 10)
    wakes: list[int] = []
    tr.set_drain_wake(1 << 20, lambda: wakes.append(tr.get_write_buffer_size()))
    tr.write(b"x" * (64 << 10))
    assert proto.paused == 1  # exactly high must pause: TcpPeerSession sends LO only while buffered < high
    tr._on_tx_done(64 << 10)
    assert proto.resumed == 1
    tr.write(b"y" * (1 << 20))
    tr.write(b"z" * (64 << 10))
    tr._on_tx_done(64 << 10)
    assert wakes == []
    tr._on_tx_done(64 << 10)
    assert wakes == [(1 << 20) - (64 << 10)]
    assert proto.resumed == 1


async def test_exact_lo_watermark_write_does_not_stall_lo_frames(fake_env: NpEnv) -> None:
    name = _name("wm")
    h = _Handler()
    srv = fake_env.server(name, h)
    await srv.start()
    try:
        t = await _connected(fake_env, name, h)
        sess = h.sessions[0]
        big = b"w" * (TransportOptions().lo_write_watermark - 4)  # framed: exactly lo_write_watermark bytes
        sess.send(big, prio=Prio.HI)
        sess.send(b"lo-after", prio=Prio.LO, coalesce_key="k")

        def _read_two() -> list[bytes]:
            dec = FrameDecoder(1 << 20)
            out: list[bytes] = []
            deadline = time.perf_counter() + 3.0
            while len(out) < 2 and time.perf_counter() < deadline:
                chunk = t.recv_some(0.05)
                if chunk:
                    dec.feed(chunk)
                frame = dec.pop_frame()
                while frame is not None:
                    out.append(frame)
                    frame = dec.pop_frame()
            return out

        assert await asyncio.to_thread(_read_two) == [big, b"lo-after"]
        t.close("done")
        await _wait_until(lambda: len(h.disconnects) == 1)
    finally:
        await srv.stop()


async def test_npipe_nonpositive_write_watermarks_rejected_without_leaks(fake_env: NpEnv) -> None:
    """NpipeServerTransport and NpipeClientTransport reject nonpositive watermarks with zero leaked resources."""
    npfs = fake_env.npfs
    assert npfs is not None
    name = _name("bad-wm")
    ep = Endpoint.parse(f"npipe://./pipe/{name}")
    before_threads = {t.name for t in threading.enumerate() if t.name.startswith("qgw-")}
    limiter = ConnectionLimiter(
        max_total=8,
        max_preauth=8,
        max_per_ip=8,
        ban_max_failures=5,
        ban_window_s=60.0,
        ban_duration_s=300.0,
    )

    bad_opts = (
        TransportOptions(lo_write_watermark=0),
        TransportOptions(lo_write_watermark=-1),
        TransportOptions(hi_write_watermark=0),
        TransportOptions(hi_write_watermark=-1),
    )
    for bad in bad_opts:
        with pytest.raises(ValueError, match="write_watermark must be > 0"):
            NpipeServerTransport(ep, bad, _Handler(), backend_factory=fake_env.backend_factory())
        with pytest.raises(ValueError, match="write_watermark must be > 0"):
            NpipeClientTransport(ep, bad, _ClientHandler(), backend_factory=fake_env.backend_factory())
        with pytest.raises(ValueError, match="write_watermark must be > 0"):
            NpipePeerSession(bad, _Handler(), limiter)

    assert npfs.open_handles() == []
    assert [p for p in npfs.ports.values() if not p.closed] == []
    assert {t.name for t in threading.enumerate() if t.name.startswith("qgw-")} == before_threads

    # Also verify start() and connect() fail before opening handles/ports/threads even if opts are swapped later.
    srv_mut = NpipeServerTransport(ep, TransportOptions(), _Handler(), backend_factory=fake_env.backend_factory())
    srv_mut.opts = TransportOptions(lo_write_watermark=0)
    with pytest.raises(ValueError, match="write_watermark must be > 0"):
        await srv_mut.start()
    assert srv_mut.reactor is None
    assert npfs.open_handles() == []
    assert [p for p in npfs.ports.values() if not p.closed] == []

    srv_ok = fake_env.server(name, _Handler())
    await srv_ok.start()
    try:
        cli_mut = NpipeClientTransport(
            ep, TransportOptions(), _ClientHandler(), backend_factory=fake_env.backend_factory()
        )
        cli_mut._opts = TransportOptions(hi_write_watermark=0)
        handles_before = len(npfs.open_handles())
        ports_before = sum(1 for p in npfs.ports.values() if not p.closed)
        with pytest.raises(ValueError, match="write_watermark must be > 0"):
            await cli_mut.connect(1.0)
        assert cli_mut.reactor is None
        assert len(npfs.open_handles()) == handles_before
        assert sum(1 for p in npfs.ports.values() if not p.closed) == ports_before
    finally:
        await srv_ok.stop()
    assert {t.name for t in threading.enumerate() if t.name.startswith("qgw-")} == before_threads


async def test_last_instance_is_anchored_while_replacements_fail(fake_env: NpEnv) -> None:
    npfs = fake_env.npfs
    assert npfs is not None
    name = _name("anchor")
    h = _Handler()
    srv = fake_env.server(name, h, TransportOptions(npipe_backlog=1))
    await srv.start()
    reactor = srv.reactor
    assert reactor is not None
    try:
        npfs.fail_next("create", 1450, count=10**6)
        t = fake_env.agent(name)
        await asyncio.to_thread(t.connect, 1.0)
        await _wait_until(lambda: len(h.sessions) == 1)
        t.close("bye")
        await _wait_until(lambda: len(h.disconnects) == 1)
        await asyncio.sleep(0.05)
        # The only instance (no listener could be created) stays open: the name is never free to squat.
        assert npfs.instance_count(name) == 1
        assert reactor._anchor_h is not None and reactor.create_failures >= 2
        with npfs.cv:
            npfs._fail_next.pop("create", None)
        later = fake_env.agent(name, pid=4343)
        await asyncio.to_thread(later.connect, 3.0)
        await _wait_until(lambda: len(h.sessions) == 2)
        await _wait_until(lambda: reactor._anchor_h is None)
        later.close("done")
        await _wait_until(lambda: len(h.disconnects) == 2)
    finally:
        await srv.stop()


async def test_squatted_name_on_rebuild_raises_critical_npipe_squatted_alert(fake_env: NpEnv) -> None:
    npfs = fake_env.npfs
    factory = fake_env.backend_factory()
    assert npfs is not None and factory is not None
    name = _name("squat")
    srv = fake_env.server(name, _Handler())
    alerts: list[tuple[str, str, str, dict[str, Any]]] = []
    srv.alert_fn = lambda code, level, msg, data: alerts.append((code, level, msg, data))
    backend = factory()
    reactor = NpipeReactor(
        pipe_name=name, backend=backend, loop=asyncio.get_running_loop(), sink=srv, thread_name="unused", backlog=1
    )
    reactor.start_server()
    try:
        # Thread-less white-box run: lose every instance, then a squatter claims the name before the rebuild.
        lst = next(iter(reactor._listeners.values()))
        reactor._listeners.clear()
        backend.close_handle(lst.h)
        reactor._instances = 0
        npfs.squat(name)
        reactor._replenish()
        await _wait_until(lambda: len(alerts) == 1)
        assert reactor.squatted and not reactor._accepting
        code, level, _msg, data = alerts[0]
        assert (code, level, data["pipe_name"]) == ("NPIPE_SQUATTED", "CRITICAL", name)
    finally:
        await reactor.shutdown()


async def test_client_connect_closes_handle_when_adopt_fails(fake_env: NpEnv) -> None:
    npfs = fake_env.npfs
    assert npfs is not None
    name = _name("adopt")
    srv = fake_env.server(name, _Handler())
    await srv.start()

    class _PortFails(FakeServerBackend):
        def open_port(self) -> None:
            raise PipeError(1450, "no completion port")

    try:
        cli = NpipeClientTransport(
            Endpoint.parse(f"npipe://./pipe/{name}"),
            TransportOptions(),
            _ClientHandler(),
            backend_factory=lambda: _PortFails(npfs, error_cls=PipeError),
        )
        with pytest.raises(PipeError):
            await cli.connect(1.0)
        assert npfs.open_handles(owner="gateway-client") == []
    finally:
        await srv.stop()


# ---- client transport, T-NP-17 ----


async def test_gateway_client_transport_roundtrip(npenv: NpEnv) -> None:
    name = _name("cli")
    h = _Handler(echo=True)
    srv = npenv.server(name, h)
    await srv.start()
    try:
        ch = _ClientHandler()
        cli = NpipeClientTransport(
            Endpoint.parse(f"npipe://./pipe/{name}"), TransportOptions(), ch, backend_factory=npenv.backend_factory(55)
        )
        await cli.connect(2.0)
        for i in range(20):
            cli.send(b"c%02d" % i)
        await _wait_until(lambda: len(ch.frames) == 20)
        assert ch.frames == [b"c%02d" % i for i in range(20)]
        cli.close("bye")
        await _wait_until(lambda: ch.disconnects == ["bye"] and len(h.disconnects) == 1)
        assert cli.closed
        await _wait_until(lambda: cli.reactor is not None and cli.reactor.exited)
    finally:
        await srv.stop()
    with pytest.raises(ConnectionError):
        await NpipeClientTransport(
            Endpoint.parse(f"npipe://./pipe/{name}"), TransportOptions(), _ClientHandler(),
            backend_factory=npenv.backend_factory(),
        ).connect(0.2)


async def test_np17_stop_with_active_sessions_and_inflight_ops(npenv: NpEnv) -> None:
    name = _name("np17")
    h = _Handler()
    srv = npenv.server(name, h, TransportOptions(npipe_backlog=3))
    await srv.start()
    agents = [npenv.agent(name, pid=60 + i) for i in range(4)]
    reactor = srv.reactor
    assert reactor is not None
    try:
        for a in agents:
            await asyncio.to_thread(a.connect, 2.0)
        await _wait_until(lambda: len(h.sessions) == 4)
        # 4 pending reads + 3 pending ConnectNamedPipe listeners in flight when stop() begins.
        await _wait_until(lambda: reactor.inflight_count() == 4 + 3)
    finally:
        await srv.stop(grace_s=0.5)
    assert reactor.exited and reactor.inflight_count() == 0
    assert reactor.thread is not None and not reactor.thread.is_alive()
    assert sorted(r for _s, r in h.disconnects) == ["server_stop"] * 4
    assert srv.limiter.total_connections == 0
    assert _qgw_threads() == []
    for a in agents:
        with pytest.raises(TransportClosed):
            while True:
                a.recv_some(1.0)
        a.close("done")


# ---- Windows-only: T-NP-11 / T-NP-12 ----


@pytest.mark.skipif(sys.platform != "win32", reason="real Windows named pipes")
@pytest.mark.parametrize("loop_kind", ["selector", "proactor"])
def test_np11_real_pipe_under_selector_and_proactor_loops(loop_kind: str) -> None:
    factory = asyncio.SelectorEventLoop if loop_kind == "selector" else asyncio.ProactorEventLoop  # type: ignore[attr-defined]

    async def _main() -> None:
        env = NpEnv("real")
        name = _name(f"np11-{loop_kind}")
        h = _Handler(echo=True)
        srv = env.server(name, h)
        await srv.start()
        try:
            t = env.agent(name)
            await asyncio.to_thread(t.connect, 1.0)
            await asyncio.to_thread(t.send_frame, b"loop-" + loop_kind.encode())
            assert await asyncio.to_thread(t.recv_frame) == b"loop-" + loop_kind.encode()
            t.close("done")
            await _wait_until(lambda: len(h.disconnects) == 1)
        finally:
            await srv.stop()

    with asyncio.Runner(loop_factory=factory) as runner:
        runner.run(_main())


@pytest.mark.skipif(sys.platform != "win32", reason="real Windows named pipes")
async def test_np12_real_handle_count_stable_over_200_cycles() -> None:
    import ctypes
    from ctypes import wintypes

    k32 = ctypes.WinDLL("kernel32", use_last_error=True)  # type: ignore[attr-defined]
    k32.GetCurrentProcess.restype = wintypes.HANDLE
    k32.GetProcessHandleCount.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]

    def _handles() -> int:
        n = wintypes.DWORD(0)
        assert k32.GetProcessHandleCount(k32.GetCurrentProcess(), ctypes.byref(n))
        return int(n.value)

    env = NpEnv("real")
    name = _name("np12")
    h = _Handler(echo=True)
    opts = TransportOptions(
        max_frame_bytes=40 << 20,
        preauth_max_frame_bytes=40 << 20,
        max_total_connections=512,
        max_preauth_connections=512,
        max_connections_per_ip=512,
    )
    srv = env.server(name, h, opts=opts)
    await srv.start()
    try:

        def _cycles(n: int) -> None:
            for _ in range(n):
                t = env.agent(name)
                t.connect(2.0)
                t.send_frame(b"ping")
                assert t.recv_frame() == b"ping"
                t.close("cycle")

        await asyncio.to_thread(_cycles, 20)
        await _wait_until(lambda: len(h.disconnects) == 20, timeout=10.0)
        gc.collect()
        before = _handles()
        await asyncio.to_thread(_cycles, 200)
        await _wait_until(lambda: len(h.disconnects) == 220, timeout=20.0)
        await asyncio.sleep(0.2)
        gc.collect()
        assert _handles() - before < 40
    finally:
        await srv.stop()
