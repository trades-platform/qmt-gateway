"""Component tests for ZmqRouterServerTransport and SyncZmqDealerTransport SPI (T-ZMQ-01..08)."""

from __future__ import annotations

import asyncio
import threading
import time

import pytest
import zmq

from qmt_agent.framing import ConnectError, TransportClosed
from qmt_agent.transport_zmq import SyncZmqDealerTransport
from qmt_gateway.transport.spi import Endpoint, PeerSession, Prio, TransportOptions
from qmt_gateway.transport.zmq_router import ZmqDealerClientTransport, ZmqPeerSession, ZmqRouterServerTransport


class _ZmqServerHandler:
    def __init__(self) -> None:
        self.connected: list[PeerSession] = []
        self.frames: list[tuple[PeerSession, bytes]] = []
        self.disconnected: list[tuple[PeerSession, str]] = []
        self.frame_ev = asyncio.Event()
        self.disconnect_ev = asyncio.Event()

    def on_connect(self, s: PeerSession) -> None:
        self.connected.append(s)

    def on_frame(self, s: PeerSession, frame: bytes) -> None:
        self.frames.append((s, frame))
        self.frame_ev.set()

    def on_disconnect(self, s: PeerSession, reason: str) -> None:
        self.disconnected.append((s, reason))
        self.disconnect_ev.set()


class _ZmqClientHandler:
    def __init__(self) -> None:
        self.frames: list[bytes] = []
        self.disconnected: list[str] = []
        self.frame_ev = asyncio.Event()

    def on_frame(self, frame: bytes) -> None:
        self.frames.append(frame)
        self.frame_ev.set()

    def on_disconnect(self, reason: str) -> None:
        self.disconnected.append(reason)


@pytest.mark.zmq
async def test_zmq_01_02_04_08_routing_id_tombstone_unreachable_and_allow_ips() -> None:
    sh = _ZmqServerHandler()
    opts = TransportOptions(zmq_allow_ips=("127.0.0.1",), max_frame_bytes=1 << 20)
    srv = ZmqRouterServerTransport(Endpoint.parse("zmq+tcp://127.0.0.1:0"), opts, sh)
    await srv.start()
    c1 = None
    c2 = None
    try:
        ep = Endpoint.parse(srv.bound_address)
        # T-ZMQ-01: Two clients get unique ROUTING_IDs & RECONNECT_IVL=-1
        c1h = _ZmqClientHandler()
        c2h = _ZmqClientHandler()
        c1 = ZmqDealerClientTransport(ep, opts, c1h, agent_id="ag1")
        c2 = ZmqDealerClientTransport(ep, opts, c2h, agent_id="ag1")
        assert c1.routing_id != c2.routing_id
        await c1.connect(2.0)
        await c2.connect(2.0)
        assert c1._sock is not None and c1._sock.getsockopt(zmq.RECONNECT_IVL) == -1

        c1.send(b'{"hi":1}')
        await asyncio.wait_for(sh.frame_ev.wait(), 5.0)
        assert len(sh.connected) == 1
        s1 = sh.connected[0]
        assert isinstance(s1, ZmqPeerSession)

        # Reply round-trip
        s1.send(b'{"ack":1}', prio=Prio.HI)
        await asyncio.wait_for(c1h.frame_ev.wait(), 5.0)
        assert c1h.frames[0] == b'{"ack":1}'

        # T-ZMQ-02: Closing s1 tombstones its routing_id; subsequent frames from same ident are dropped
        s1.close("kicked")
        await asyncio.wait_for(sh.disconnect_ev.wait(), 5.0)
        frames_before = len(sh.frames)
        c1.send(b'{"stale":true}')
        await asyncio.sleep(0.08)
        assert len(sh.frames) == frames_before

        # T-ZMQ-04: Sending to an unreachable fake peer triggers EHOSTUNREACH on that session only; writer survives
        sh.disconnect_ev.clear()
        ghost = ZmqPeerSession(b"A:ghost:deadbeef", srv, opts)
        srv._sessions[ghost.ident] = ghost
        ghost.send(b'{"ping":1}', prio=Prio.HI)
        await asyncio.wait_for(sh.disconnect_ev.wait(), 5.0)
        assert sh.disconnected[-1][1] == "unreachable"

        # c2 still works through the SAME surviving writer loop!
        sh.frame_ev.clear()
        c2.send(b'{"hi":2}')
        await asyncio.wait_for(sh.frame_ev.wait(), 5.0)
        s2 = sh.connected[-1]
        s2.send(b'{"ack":2}', prio=Prio.HI)
        await asyncio.wait_for(c2h.frame_ev.wait(), 5.0)
        assert c2h.frames[0] == b'{"ack":2}'
    finally:
        if c1 is not None:
            c1.close("done")
        if c2 is not None:
            c2.close("done")
        await srv.stop()


@pytest.mark.zmq
async def test_zmq_03_05_06_staged_frame_maxmsgsize_and_lo_coalescing() -> None:
    sh = _ZmqServerHandler()
    opts = TransportOptions(zmq_allow_ips=("127.0.0.1",), max_frame_bytes=4096)
    srv = ZmqRouterServerTransport(Endpoint.parse("zmq+tcp://127.0.0.1:0"), opts, sh)
    await srv.start()
    cli = None
    real_sock = srv._sock
    try:
        ep = Endpoint.parse(srv.bound_address)
        # T-ZMQ-03: Simulate zmq.Again in router writer -> staged frame preserved, 0 HI loss
        ch = _ZmqClientHandler()
        cli = ZmqDealerClientTransport(ep, opts, ch, agent_id="ag-staged")
        await cli.connect(2.0)
        cli.send(b'{"hello":1}')
        await asyncio.wait_for(sh.frame_ev.wait(), 5.0)
        sess = sh.connected[0]
        assert isinstance(sess, ZmqPeerSession)

        # Wrap send_multipart to raise zmq.Again on first 2 calls
        assert real_sock is not None
        again_left = [2]

        class _ProxySock:
            def __getattr__(self, name: str) -> object:
                return getattr(real_sock, name)

            async def send_multipart(self, parts: object, flags: int = 0, copy: bool = True) -> object:
                if again_left[0] > 0:
                    again_left[0] -= 1
                    raise zmq.Again()
                return await real_sock.send_multipart(parts, flags=flags, copy=copy)

        srv._sock = _ProxySock()  # type: ignore[assignment]
        for i in range(10):
            sess.send(f'{{"hi":{i}}}'.encode(), prio=Prio.HI)
        # Also push LO frames that coalesce during cooldown (T-ZMQ-06)
        for i in range(50):
            sess.send(f'{{"q":{i}}}'.encode(), prio=Prio.LO, coalesce_key="600000.SH")

        deadline = time.perf_counter() + 5.0
        while len([f for f in ch.frames if b'"hi":' in f]) < 10 and time.perf_counter() < deadline:
            await asyncio.sleep(0.01)
        hi_frames = [f for f in ch.frames if b'"hi":' in f]
        assert hi_frames == [f'{{"hi":{i}}}'.encode() for i in range(10)]
        assert sess.stats().coalesced_total > 0

        # T-ZMQ-05: Oversized frame (>MAXMSGSIZE) rejected without crashing server
        sh.frame_ev.clear()
        cli._sock.setsockopt(zmq.MAXMSGSIZE, -1)  # type: ignore[union-attr]
        cli.send(b"{" + b"z" * 10000 + b"}")
        await asyncio.sleep(0.08)
        assert not any(len(f) > 4096 for _s, f in sh.frames)
    finally:
        srv._sock = real_sock
        if cli is not None:
            cli.close("done")
        await srv.stop()


@pytest.mark.zmq
async def test_zmq_07_sync_zmq_dealer_transport_spi_with_socketpair() -> None:
    """Verify SyncZmqDealerTransport (using socket.socketpair() wakeup) obeys all SyncTransport SPI guarantees."""
    sh = _ZmqServerHandler()
    opts = TransportOptions(zmq_allow_ips=("127.0.0.1",), max_frame_bytes=1 << 20)
    srv = ZmqRouterServerTransport(Endpoint.parse("zmq+tcp://127.0.0.1:0"), opts, sh)
    await srv.start()
    zt = None
    try:
        ep = Endpoint.parse(srv.bound_address)
        zt = SyncZmqDealerTransport(ep.host, ep.port, agent_id="sync-zmq-1", max_frame_bytes=1 << 20, io_timeout_s=2.0)

        # Connect on worker thread (blocking SPI)
        await asyncio.to_thread(zt.connect, 5.0)

        # One-shot check: second connect raises ConnectError
        with pytest.raises(ConnectError):
            zt.connect(1.0)

        # Send & receive round-trip
        await asyncio.to_thread(zt.send_frame, b'{"v":1,"t":"hb","ts_us":1}')
        await asyncio.wait_for(sh.frame_ev.wait(), 5.0)
        assert sh.frames[0][1] == b'{"v":1,"t":"hb","ts_us":1}'

        sh.connected[0].send(b'{"v":1,"t":"hb","ts_us":2}', prio=Prio.HI)
        got = await asyncio.to_thread(zt.recv_frame)
        assert got == b'{"v":1,"t":"hb","ts_us":2}'

        # Cross-thread close() unblocks blocking recv_frame() with TransportClosed
        recv_exc: list[BaseException] = []

        def _reader() -> None:
            assert zt is not None
            try:
                zt.recv_frame()
            except BaseException as exc:
                recv_exc.append(exc)

        rt = threading.Thread(target=_reader, daemon=True)
        rt.start()
        await asyncio.sleep(0.05)
        zt.close("test_wakeup")
        rt.join(5.0)
        assert not rt.is_alive()
        assert len(recv_exc) == 1 and isinstance(recv_exc[0], TransportClosed)
    finally:
        if zt is not None:
            zt.close("cleanup")
            zt.join_io(0.5)
        await srv.stop()


@pytest.mark.zmq
async def test_zmq_08_zap_allow_ips_blocks_disallowed() -> None:
    sh = _ZmqServerHandler()
    opts = TransportOptions(zmq_allow_ips=("192.0.2.99",))  # 127.0.0.1 NOT allowed
    srv = ZmqRouterServerTransport(Endpoint.parse("zmq+tcp://127.0.0.1:0"), opts, sh)
    await srv.start()
    zt = None
    try:
        ep = Endpoint.parse(srv.bound_address)
        zt = SyncZmqDealerTransport(ep.host, ep.port, agent_id="blocked", io_timeout_s=1.0)
        with pytest.raises(ConnectError):
            await asyncio.to_thread(zt.connect, 0.8)
    finally:
        if zt is not None:
            zt.close("cleanup")
            zt.join_io(0.5)
        await srv.stop()
