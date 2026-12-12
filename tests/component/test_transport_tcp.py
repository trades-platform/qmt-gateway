"""Component tests for TcpServerTransport & TcpClientTransport (T-FRM-03, T-TRN-01..08)."""

from __future__ import annotations

import asyncio
import socket
import struct
import sys
import time
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.transport.framing import encode_frame
from qmt_gateway.transport.limits import ConnectionLimiter
from qmt_gateway.transport.spi import Endpoint, PeerSession, Prio, TransportOptions
from qmt_gateway.transport.tcp import (
    TcpClientTransport,
    TcpPeerSession,
    TcpServerTransport,
    _TcpClientProtocol,
    _write_buffer_limits,
)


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


class _ProactorLikeTransport(asyncio.transports._FlowControlMixin):
    """Test transport inheriting CPython's _FlowControlMixin with Proactor write accounting.

    Mirrors ``_ProactorBaseWritePipeTransport``: even the first write on an idle connection remains
    counted in ``get_write_buffer_size()`` until IOCP completion drains it, and ``_FlowControlMixin``
    pauses the protocol only when ``size > _high_water``.
    """

    def __init__(self, loop: asyncio.AbstractEventLoop, protocol: asyncio.Protocol) -> None:
        super().__init__(extra={"peername": ("127.0.0.1", 50000)}, loop=loop)
        self._protocol = protocol
        self._pending_write = 0
        self._buffer = bytearray()
        self._closing = False
        self.submitted: list[bytes] = []

    def get_write_buffer_size(self) -> int:
        return self._pending_write + len(self._buffer)

    def write(self, data: bytes | bytearray | memoryview) -> None:
        if self._closing or not data:
            return
        chunk = bytes(data)
        if self._pending_write == 0:
            self._pending_write = len(chunk)
            self.submitted.append(chunk)
        else:
            self._buffer.extend(chunk)
        self._maybe_pause_protocol()

    def complete_write(self) -> None:
        if self._pending_write == 0:
            return
        self._pending_write = 0
        if self._buffer:
            nxt = bytes(self._buffer)
            self._buffer.clear()
            self._pending_write = len(nxt)
            self.submitted.append(nxt)
            self._maybe_pause_protocol()
        else:
            self._maybe_resume_protocol()

    def close(self) -> None:
        if self._closing:
            return
        self._closing = True
        self._pending_write = 0
        self._buffer.clear()
        self._loop.call_soon(self._protocol.connection_lost, None)

    def abort(self) -> None:
        self.close()


async def test_exact_lo_watermark_does_not_stall_lo_on_proactor_transport() -> None:
    """Filling the write buffer to exact lo_write_watermark must still wake and deliver queued LO."""
    loop = asyncio.get_running_loop()
    opts = TransportOptions(lo_write_watermark=4096, hi_write_watermark=64 * 1024)
    hi_payload = b"h" * (opts.lo_write_watermark - 4)  # 4B header + payload == exact lo_write_watermark
    lo_payload = b"lo-after"

    # 1) Server side: TcpPeerSession
    sh = _RecordingServerHandler()
    limiter = ConnectionLimiter(
        max_total=8,
        max_preauth=8,
        max_per_ip=8,
        ban_max_failures=5,
        ban_window_s=60.0,
        ban_duration_s=300.0,
    )
    sess = TcpPeerSession(opts, sh, limiter)
    tr = _ProactorLikeTransport(loop, sess)
    sess.connection_made(tr)
    try:
        sess.send(hi_payload, prio=Prio.HI)
        sess.send(lo_payload, prio=Prio.LO, coalesce_key="q:000001.SZ")
        await _wait_until(lambda: len(tr.submitted) == 1, timeout=1.0)
        await asyncio.sleep(0.02)
        assert tr.get_write_buffer_size() == opts.lo_write_watermark
        assert len(tr.submitted) == 1  # LO held back while buffered >= lo_write_watermark

        # Completion drains the write buffer to 0 without any second producer event.
        tr.complete_write()
        await _wait_until(lambda: len(tr.submitted) == 2, timeout=1.0)
        assert tr.submitted == [encode_frame(hi_payload), encode_frame(lo_payload)]

        # Also cover two writes summing to exact lo_write_watermark (_pending_write + _buffer == watermark).
        tr.complete_write()
        tr.submitted.clear()
        p1 = b"a" * 1996  # 2000 wire bytes
        p2 = b"b" * (opts.lo_write_watermark - 2000 - 4)  # 2096 wire bytes -> total 4096
        lo2 = b"lo-split"
        sess.send(p1, prio=Prio.HI)
        sess.send(p2, prio=Prio.HI)
        sess.send(lo2, prio=Prio.LO, coalesce_key="q:000002.SZ")
        await _wait_until(lambda: tr.get_write_buffer_size() == opts.lo_write_watermark, timeout=1.0)
        await asyncio.sleep(0.02)
        assert len(tr.submitted) == 1
        tr.complete_write()  # submits p2 (2096 bytes)
        tr.complete_write()  # drains to 0 -> resume_writing wakes writer for lo2
        await _wait_until(lambda: len(tr.submitted) == 3, timeout=1.0)
        assert tr.submitted == [encode_frame(p1), encode_frame(p2), encode_frame(lo2)]
    finally:
        sess.close("done")
        await asyncio.wait_for(sh.disconnect_ev.wait(), timeout=1.0)

    # 2) Client side: _TcpClientProtocol
    ch = _RecordingClientHandler()
    cli_proto = _TcpClientProtocol(opts, ch)
    tr2 = _ProactorLikeTransport(loop, cli_proto)
    cli_proto.connection_made(tr2)
    try:
        cli_proto.send(hi_payload, prio=Prio.HI)
        cli_proto.send(lo_payload, prio=Prio.LO, coalesce_key="q:000001.SZ")
        await _wait_until(lambda: len(tr2.submitted) == 1, timeout=1.0)
        await asyncio.sleep(0.02)
        assert tr2.get_write_buffer_size() == opts.lo_write_watermark
        assert len(tr2.submitted) == 1

        tr2.complete_write()
        await _wait_until(lambda: len(tr2.submitted) == 2, timeout=1.0)
        assert tr2.submitted == [encode_frame(hi_payload), encode_frame(lo_payload)]
    finally:
        cli_proto.close("done")
        await asyncio.wait_for(ch.disconnect_ev.wait(), timeout=1.0)


async def test_exact_lo_watermark_loopback_delivers_lo() -> None:
    """End-to-end loopback check (runs on real ProactorEventLoop on Windows)."""
    sh = _RecordingServerHandler()
    opts = TransportOptions(lo_write_watermark=4096, hi_write_watermark=64 * 1024)
    srv = TcpServerTransport(Endpoint.parse("tcp://127.0.0.1:0"), opts, sh)
    await srv.start()
    cli = None
    try:
        ch = _RecordingClientHandler()
        cli = TcpClientTransport(Endpoint.parse(srv.bound_address), opts, ch)
        await cli.connect(timeout_s=2.0)
        await asyncio.wait_for(sh.connect_ev.wait(), timeout=5.0)
        sess = sh.connected[0]

        hi_payload = b"w" * (opts.lo_write_watermark - 4)
        lo_payload = b"lo-after"
        sess.send(hi_payload, prio=Prio.HI)
        sess.send(lo_payload, prio=Prio.LO, coalesce_key="k")
        await _wait_until(lambda: len(ch.frames) >= 2, timeout=2.0)
        assert ch.frames[:2] == [hi_payload, lo_payload]
    finally:
        if cli is not None:
            cli.close("done")
        await srv.stop()


def test_nonpositive_write_watermarks_rejected() -> None:
    """Nonpositive lo/hi write watermarks must fail fast before opening any TCP connection."""
    ep = Endpoint.parse("tcp://127.0.0.1:0")
    sh = _RecordingServerHandler()
    ch = _RecordingClientHandler()
    limiter = ConnectionLimiter(
        max_total=8,
        max_preauth=8,
        max_per_ip=8,
        ban_max_failures=5,
        ban_window_s=60.0,
        ban_duration_s=300.0,
    )
    for bad in (
        TransportOptions(lo_write_watermark=0),
        TransportOptions(lo_write_watermark=-1),
        TransportOptions(hi_write_watermark=0),
        TransportOptions(hi_write_watermark=-1),
    ):
        with pytest.raises(ValueError, match="write_watermark must be > 0"):
            _write_buffer_limits(bad)
        with pytest.raises(ValueError, match="write_watermark must be > 0"):
            TcpPeerSession(bad, sh, limiter)
        with pytest.raises(ValueError, match="write_watermark must be > 0"):
            TcpServerTransport(ep, bad, sh)
        with pytest.raises(ValueError, match="write_watermark must be > 0"):
            _TcpClientProtocol(bad, ch)
        with pytest.raises(ValueError, match="write_watermark must be > 0"):
            TcpClientTransport(ep, bad, ch)

    assert _write_buffer_limits(TransportOptions(lo_write_watermark=1, hi_write_watermark=1)) == (0, 0)
