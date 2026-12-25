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

from qmt_agent.framing import FrameDecoder, TransportClosed, encode_frame
from qmt_agent.transport_npipe import SyncNamedPipeTransport
from qmt_gateway.config import load_config_text
from qmt_gateway.errors import ConfigError
from qmt_gateway.transport.limits import ConnectionLimiter
from qmt_gateway.transport.npipe import (
    NpipeServerTransport,
)
from qmt_gateway.transport.npipe_backend import PipeError, PipeServerBackend
from qmt_gateway.transport.spi import Endpoint, PeerSession, Prio, TransportOptions
from tests.agent.fake_npfs import FakeAgentPipeIo, FakeNpfs, FakeServerBackend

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


def _qgw_threads() -> list[str]:
    return [t.name for t in threading.enumerate() if t.is_alive() and t.name.startswith("qgw-npipe")]


# ---- T-NP-01 ----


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


# ---- review regressions: read/EOF semantics, watermark, anchor, squat alert, client handle ----


# ---- client transport, T-NP-17 ----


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
