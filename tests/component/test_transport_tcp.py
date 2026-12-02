"""Component tests for TcpServerTransport & TcpClientTransport (T-FRM-03, T-TRN-01..08)."""

from __future__ import annotations

import asyncio
import socket
import struct
import sys
import time
from typing import Any

from qmt_gateway.clock import FakeClock
from qmt_gateway.transport.framing import encode_frame
from qmt_gateway.transport.limits import ConnectionLimiter
from qmt_gateway.transport.spi import Endpoint, PeerSession, Prio, TransportOptions
from qmt_gateway.transport.tcp import TcpClientTransport, TcpServerTransport


async def _wait_until(pred: Any, timeout: float = 5.0, interval: float = 0.01) -> None:
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        if pred():
            return
        await asyncio.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s")


class _RecordingServerHandler:
    def __init__(self) -> None:
        self.connected: list[PeerSession] = []
        self.frames: list[tuple[PeerSession, bytes]] = []
        self.disconnected: list[tuple[PeerSession, str]] = []
        self.connect_ev = asyncio.Event()
        self.frame_ev = asyncio.Event()
        self.disconnect_ev = asyncio.Event()

    def on_connect(self, s: PeerSession) -> None:
        self.connected.append(s)
        self.connect_ev.set()

    def on_frame(self, s: PeerSession, frame: bytes) -> None:
        self.frames.append((s, frame))
        self.frame_ev.set()

    def on_disconnect(self, s: PeerSession, reason: str) -> None:
        self.disconnected.append((s, reason))
        self.disconnect_ev.set()


class _RecordingClientHandler:
    def __init__(self) -> None:
        self.frames: list[bytes] = []
        self.disconnected: list[str] = []
        self.frame_ev = asyncio.Event()
        self.disconnect_ev = asyncio.Event()

    def on_frame(self, frame: bytes) -> None:
        self.frames.append(frame)
        self.frame_ev.set()

    def on_disconnect(self, reason: str) -> None:
        self.disconnected.append(reason)
        self.disconnect_ev.set()


async def test_trn_01_02_04_sockopts_lifecycle_and_writer_tasks() -> None:
    sh = _RecordingServerHandler()
    opts = TransportOptions(preauth_max_frame_bytes=64 << 10, max_frame_bytes=1 << 20)
    srv = TcpServerTransport(Endpoint.parse("tcp://127.0.0.1:0"), opts, sh)
    await srv.start()
    cli = None
    try:
        ch = _RecordingClientHandler()
        cli = TcpClientTransport(Endpoint.parse(srv.bound_address), opts, ch)
        await cli.connect(timeout_s=2.0)
        await asyncio.wait_for(sh.connect_ev.wait(), timeout=5.0)

        # T-TRN-01: Verify TCP_NODELAY & SO_KEEPALIVE (& TCP_USER_TIMEOUT on Linux)
        sess = sh.connected[0]
        sock = sess._transport.get_extra_info("socket")  # type: ignore[union-attr]
        assert sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY) != 0
        assert sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE) != 0
        if sys.platform.startswith("linux"):
            ut = getattr(socket, "TCP_USER_TIMEOUT", 18)
            assert sock.getsockopt(socket.IPPROTO_TCP, ut) == opts.tcp_user_timeout_ms

        # T-TRN-04: Send burst of frames; asyncio task count stays constant (single-wake writer)
        tasks_before = len(asyncio.all_tasks())
        for i in range(100):
            sess.send(f'{{"seq":{i}}}'.encode(), prio=Prio.HI)
        await _wait_until(lambda: len(ch.frames) >= 100, timeout=5.0)
        assert len(ch.frames) == 100
        assert len(asyncio.all_tasks()) <= tasks_before + 1

        # T-TRN-02: Reentrant close triggers on_disconnect exactly once
        sess.close("test_close_1")
        sess.close("test_close_2")
        await asyncio.wait_for(sh.disconnect_ev.wait(), timeout=5.0)
        await asyncio.wait_for(ch.disconnect_ev.wait(), timeout=5.0)
        assert len(sh.disconnected) == 1
        assert len(ch.disconnected) == 1
    finally:
        if cli is not None:
            cli.close("done")
        await srv.stop()


async def test_frm_03_preauth_vs_postauth_frame_limit() -> None:
    sh = _RecordingServerHandler()
    opts = TransportOptions(preauth_max_frame_bytes=1024, max_frame_bytes=100_000)
    srv = TcpServerTransport(Endpoint.parse("tcp://127.0.0.1:0"), opts, sh)
    await srv.start()
    cli1 = None
    cli2 = None
    try:
        # 1) Preauth > 1024 rejected immediately
        ch1 = _RecordingClientHandler()
        cli1 = TcpClientTransport(Endpoint.parse(srv.bound_address), opts, ch1)
        await cli1.connect(2.0)
        await asyncio.wait_for(sh.connect_ev.wait(), 5.0)
        cli1.send(b"{" + b"a" * 2000 + b"}")
        await asyncio.wait_for(sh.disconnect_ev.wait(), 5.0)
        assert sh.disconnected[0][1] == "bad_frame"
        cli1.close("done")

        # 2) After set_max_frame_bytes(100_000), 10 KiB frame passes
        sh.connect_ev.clear()
        sh.frame_ev.clear()
        ch2 = _RecordingClientHandler()
        cli2 = TcpClientTransport(Endpoint.parse(srv.bound_address), opts, ch2)
        await cli2.connect(2.0)
        await asyncio.wait_for(sh.connect_ev.wait(), 5.0)
        s2 = sh.connected[-1]
        s2.set_max_frame_bytes(100_000)
        big = b"{" + b"b" * 10_000 + b"}"
        cli2.send(big)
        await asyncio.wait_for(sh.frame_ev.wait(), 5.0)
        assert sh.frames[-1][1] == big
        cli2.close("done")
    finally:
        if cli1 is not None:
            cli1.close("done")
        if cli2 is not None:
            cli2.close("done")
        await srv.stop()


async def test_trn_05_06_08_hol_hi_overflow_and_pause_reading() -> None:
    sh = _RecordingServerHandler()
    opts = TransportOptions(
        hi_queue_max_bytes=16 * 1024,
        lo_write_watermark=4096,
        hi_write_watermark=64 * 1024,
        sndbuf=16 * 1024,
    )
    srv = TcpServerTransport(Endpoint.parse("tcp://127.0.0.1:0"), opts, sh)
    await srv.start()
    raw_sock = None
    try:
        ep = Endpoint.parse(srv.bound_address)
        # Raw slow reader socket (doesn't read while flooding LO + HI)
        raw_sock = socket.create_connection((ep.host, ep.port), timeout=2.0)
        raw_sock.setblocking(True)
        raw_sock.settimeout(2.0)
        await asyncio.wait_for(sh.connect_ev.wait(), 5.0)
        sess = sh.connected[0]

        # T-TRN-05: Flood 5000 LO frames for 10 symbols + 1 HI frame; HI arrives ahead of coalesced LO
        for i in range(500):
            for sym in range(10):
                sess.send(f'{{"q":{sym},"n":{i}}}'.encode(), prio=Prio.LO, coalesce_key=f"S{sym}")
        sess.send(b'{"hi":"urgent"}', prio=Prio.HI)

        await _wait_until(lambda: sess.stats().frames_out > 0, timeout=5.0)
        # Read first frames from raw_sock
        got_hi_idx = -1
        for idx in range(25):
            hdr = raw_sock.recv(4)
            if len(hdr) < 4:
                break
            (ln,) = struct.unpack(">I", hdr)
            body = b""
            while len(body) < ln:
                body += raw_sock.recv(ln - len(body))
            if body == b'{"hi":"urgent"}':
                got_hi_idx = idx
                break
        assert got_hi_idx >= 0 and got_hi_idx < 15
        assert sess.stats().coalesced_total > 0

        # T-TRN-08: pause_reading stops delivery until resume_reading
        sess.pause_reading()
        raw_sock.sendall(encode_frame(b'{"from":"client"}'))
        await asyncio.sleep(0.05)
        assert len(sh.frames) == 0
        sess.resume_reading()
        await asyncio.wait_for(sh.frame_ev.wait(), 5.0)
        assert sh.frames[0][1] == b'{"from":"client"}'

        # T-TRN-06: HI overflow -> slow_consumer close
        sess._transport.pause_reading()  # type: ignore[union-attr]
        # Push > hi_queue_max_bytes without draining on loop
        for _ in range(30):
            sess.send(b"x" * 1024, prio=Prio.HI)
        await asyncio.wait_for(sh.disconnect_ev.wait(), 5.0)
        assert sh.disconnected[0][1] == "slow_consumer"
    finally:
        if raw_sock is not None:
            raw_sock.close()
        await srv.stop()


async def test_trn_07_connection_limits_and_ban() -> None:
    clock = FakeClock()
    limiter = ConnectionLimiter(
        max_total=3,
        max_preauth=2,
        max_per_ip=2,
        ban_max_failures=2,
        ban_window_s=60.0,
        ban_duration_s=300.0,
        clock=clock,
    )
    sh = _RecordingServerHandler()
    srv = TcpServerTransport(Endpoint.parse("tcp://127.0.0.1:0"), TransportOptions(), sh, limiter=limiter, clock=clock)
    await srv.start()
    socks: list[socket.socket] = []
    try:
        ep = Endpoint.parse(srv.bound_address)
        s1 = socket.create_connection((ep.host, ep.port), timeout=2.0)
        s2 = socket.create_connection((ep.host, ep.port), timeout=2.0)
        socks.extend([s1, s2])
        await _wait_until(lambda: len(sh.connected) == 2, timeout=5.0)

        # 3rd preauth connection exceeds max_preauth=2 -> rejected without calling on_connect
        s3 = socket.create_connection((ep.host, ep.port), timeout=2.0)
        socks.append(s3)
        await _wait_until(lambda: limiter.rejected_counts.get("max_preauth", 0) >= 1, timeout=5.0)
        assert len(sh.connected) == 2

        s1.close()
        s2.close()
        s3.close()
        await _wait_until(lambda: len(sh.disconnected) == 2, timeout=5.0)

        # Auth failure ban
        assert limiter.record_auth_failure("127.0.0.1") is False
        assert limiter.record_auth_failure("127.0.0.1") is True
        assert limiter.is_banned("127.0.0.1") is True
        s4 = socket.create_connection((ep.host, ep.port), timeout=2.0)
        socks.append(s4)
        await _wait_until(lambda: limiter.rejected_counts.get("banned", 0) >= 1, timeout=5.0)
    finally:
        for s in socks:
            try:
                s.close()
            except OSError:
                pass
        await srv.stop()
