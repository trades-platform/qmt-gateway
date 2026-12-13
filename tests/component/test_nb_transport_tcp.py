"""TCP session refactor, IPv6, transport tick and client pause (T-NB-TRN-01..06, T-NB-TRN-15..18)."""

from __future__ import annotations

import asyncio
import inspect
import socket
import time
from collections.abc import Callable
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.transport.limits import ConnectionLimiter
from qmt_gateway.transport.npipe import NpipeClientTransport, NpipeServerTransport
from qmt_gateway.transport.npipe_backend import PipeError
from qmt_gateway.transport.spi import Endpoint, PeerSession, Prio, TransportOptions
from qmt_gateway.transport.tcp import TcpClientTransport, TcpPeerSession, TcpServerTransport
from qmt_gateway.transport.tls import TlsServerSettings
from qmt_gateway.transport.ws import WsServerTransport
from tests.agent.fake_npfs import FakeNpfs, FakeServerBackend
from tests.helpers.pki import PkiMaterial
from tests.helpers.transport_kit import (
    LoopTurns,
    RecordingClientHandler,
    RecordingServerHandler,
    assert_closed_by_server,
    lp,
    port_of,
    wait_until,
)

NB_OPTS = dict(
    auth_timeout_ms=5000,
    inbound_frames_per_turn=256,
    inbound_bytes_per_turn=1 << 20,
    close_flush_timeout_ms=1000,
)


def _npipe_pair(
    npfs: FakeNpfs, name: str, handler: Any, opts: TransportOptions, client_pid: int = 55
) -> tuple[NpipeServerTransport, NpipeClientTransport, RecordingClientHandler]:
    srv = NpipeServerTransport(
        Endpoint.parse(f"npipe://./pipe/{name}"),
        opts,
        handler,
        backend_factory=lambda: FakeServerBackend(npfs, error_cls=PipeError, pid=7000),
    )
    ch = RecordingClientHandler()
    cli = NpipeClientTransport(
        Endpoint.parse(f"npipe://./pipe/{name}"),
        opts,
        ch,
        backend_factory=lambda: FakeServerBackend(npfs, error_cls=PipeError, pid=client_pid),
    )
    return srv, cli, ch


async def test_nb_trn_01_npipe_session_security_context() -> None:
    npfs = FakeNpfs()
    h = RecordingServerHandler()
    srv, cli, _ch = _npipe_pair(npfs, "qgw-nb-trn01", h, TransportOptions(), client_pid=4321)
    await srv.start()
    try:
        await cli.connect(2.0)
        await wait_until(lambda: len(h.connected) == 1)
        sec = h.connected[0].security()
        assert sec.transport == "npipe" and sec.local_ipc is True and sec.encrypted is False
        assert sec.effective_ip is None and sec.proxied is False and sec.cb_type == "none"
        assert sec.limiter_key == "npipe:pid=4321" == h.connected[0].limiter_key
        assert cli.security().local_ipc is True
    finally:
        cli.close("done")
        await srv.stop(0.5)


async def test_nb_trn_02_wait_hi_below_always_yields() -> None:
    h = RecordingServerHandler()
    srv = TcpServerTransport(Endpoint.parse("tcp://127.0.0.1:0"), TransportOptions(), h)
    await srv.start()
    cli = TcpClientTransport(Endpoint.parse(srv.bound_address), TransportOptions(), RecordingClientHandler())
    try:
        await cli.connect(2.0)
        await wait_until(lambda: len(h.connected) == 1)
        s = h.connected[0]
        assert s.hi_backlog_bytes() == 0
        with LoopTurns() as turns:
            start = turns.turn
            for _ in range(100):
                await s.wait_hi_below(1)
            assert turns.turn - start >= 100
    finally:
        cli.close("done")
        await srv.stop(0.5)


async def test_nb_trn_03_ipv6_listener_and_bracketed_bound_address() -> None:
    if not socket.has_ipv6:
        pytest.skip("IPv6 unavailable on this host")
    h = RecordingServerHandler(echo=True)
    srv = TcpServerTransport(Endpoint.parse("tcp://[::1]:0"), TransportOptions(), h)
    try:
        await srv.start()
    except OSError as exc:
        pytest.skip(f"cannot bind ::1: {exc}")
    ch = RecordingClientHandler()
    cli = TcpClientTransport(Endpoint.parse(srv.bound_address), TransportOptions(), ch)
    try:
        assert srv.bound_address.startswith("tcp://[::1]:") and port_of(srv.bound_address) > 0
        assert srv._server is not None
        lsock = srv._server.sockets[0]
        assert lsock.family == socket.AF_INET6
        assert lsock.getsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY) == 1
        await cli.connect(2.0)
        cli.send(b"ping-v6", Prio.HI)
        await wait_until(lambda: ch.frames == [b"ping-v6"])
        sess = h.connected[0]
        assert sess.remote_ip == "::1" and sess.security().effective_ip == "::1" and sess.security().loopback
    finally:
        cli.close("done")
        await srv.stop(0.5)


class _FakeTransport(asyncio.Transport):
    def __init__(self, peer: tuple[Any, ...]) -> None:
        super().__init__({"peername": peer, "socket": None})
        self.closed = False

    def get_extra_info(self, name: str, default: Any = None) -> Any:
        return self._extra.get(name, default)

    def write(self, data: Any) -> None:
        return None

    def get_write_buffer_size(self) -> int:
        return 0

    def set_write_buffer_limits(self, high: int | None = None, low: int | None = None) -> None:
        return None

    def close(self) -> None:
        self.closed = True

    def abort(self) -> None:
        self.closed = True

    def is_closing(self) -> bool:
        return self.closed

    def pause_reading(self) -> None:
        return None

    def resume_reading(self) -> None:
        return None


async def test_nb_trn_04_ipv4_mapped_peer_normalized_before_limiter() -> None:
    lim = ConnectionLimiter(max_per_ip=1, clock=FakeClock())
    h = RecordingServerHandler()
    s1 = TcpPeerSession(TransportOptions(), h, lim)
    tr1 = _FakeTransport(("::ffff:203.0.113.7", 40000, 0, 0))
    s1.connection_made(tr1)
    assert s1.remote_ip == "203.0.113.7" and s1.limiter_key == "203.0.113.7"
    assert s1.security().effective_ip == "203.0.113.7"
    assert lim.source_count("203.0.113.7") == 1
    # The IPv4 spelling of the same source shares the per-source bucket.
    s2 = TcpPeerSession(TransportOptions(), h, lim)
    tr2 = _FakeTransport(("203.0.113.7", 40001))
    s2.connection_made(tr2)
    assert tr2.closed and lim.rejected_counts == {"max_per_ip": 1}
    # Bans keyed on the IPv4 form apply to mapped peers.
    s1.connection_lost(None)
    for _ in range(lim.ban_max_failures):
        lim.record_auth_failure("203.0.113.7")
    s3 = TcpPeerSession(TransportOptions(), h, lim)
    tr3 = _FakeTransport(("::FFFF:203.0.113.7", 40002, 0, 0))
    s3.connection_made(tr3)
    assert tr3.closed and lim.rejected_counts.get("banned") == 1
    assert len(h.connected) == 1


async def test_nb_trn_05_tick_closes_unhanded_connections_once(pki: PkiMaterial) -> None:
    clock = FakeClock()
    lim = ConnectionLimiter(max_preauth=32, ban_max_failures=1000, clock=clock)
    opts = TransportOptions(
        **NB_OPTS,
        tls=TlsServerSettings(cert_file=str(pki.server_a_cert), key_file=str(pki.server_a_key)),
    )
    h = RecordingServerHandler()
    tls_srv = TcpServerTransport(Endpoint.parse("tls://127.0.0.1:0"), opts, h, limiter=lim, clock=clock)
    ws_srv = WsServerTransport(
        Endpoint.parse("ws://127.0.0.1:0/qgw"), TransportOptions(**NB_OPTS), h, limiter=lim, clock=clock
    )
    await tls_srv.start()
    await ws_srv.start()
    socks = []
    try:
        for srv in (tls_srv, ws_srv):
            for _ in range(3):
                socks.append(socket.create_connection(("127.0.0.1", port_of(srv.bound_address))))
        await wait_until(lambda: tls_srv.inflight_handshakes == 3 and ws_srv.session_count == 3)
        assert lim.preauth_connections == 6
        clock.advance(4.9)
        tls_srv.tick(clock.mono())
        ws_srv.tick(clock.mono())
        assert lim.preauth_connections == 6 and lim.tracked_failures == 0
        clock.advance(0.1)
        for _ in range(3):  # repeated ticks never double count
            tls_srv.tick(clock.mono())
            ws_srv.tick(clock.mono())
        await wait_until(lambda: lim.preauth_connections == 0 and lim.total_connections == 0)
        assert len(lim._failures["127.0.0.1"]) == 6
        assert tls_srv.metrics.get("nb_tls_handshake_fail_total{kind=timeout}") == 3
        assert ws_srv.metrics.get("nb_ws_upgrade_fail_total{status=timeout}") == 3
        for s in socks:
            await assert_closed_by_server(s)
        assert h.connected == [] and h.disconnected == []

        # Expired before its gate task first ran (the Windows Proactor interleaving): finalize() alone releases the
        # ticket and aborts; the socket still closes, failure counted once.
        states: list[str] = []

        def expire_on_accept(gate: Any) -> None:
            assert gate.task is not None
            states.append(inspect.getcoroutinestate(gate.task.get_coro()))
            gate.check_deadline(gate.accepted_mono + 5.0)

        tls_srv._on_gate_created = expire_on_accept  # type: ignore[method-assign]
        late = socket.create_connection(("127.0.0.1", port_of(tls_srv.bound_address)))
        socks.append(late)
        await wait_until(lambda: states != [] and lim.preauth_connections == 0 and lim.total_connections == 0)
        assert states == [inspect.CORO_CREATED] and tls_srv.inflight_handshakes == 0
        assert tls_srv.metrics.get("nb_tls_handshake_fail_total{kind=timeout}") == 4
        assert len(lim._failures["127.0.0.1"]) == 7
        await assert_closed_by_server(late)
        assert h.connected == [] and h.disconnected == []
    finally:
        for s in socks:
            s.close()
        await tls_srv.stop(0.2)
        await ws_srv.stop(0.2)


async def test_nb_trn_06_client_pause_reading_tcp_and_npipe() -> None:
    async def scenario(make: Callable[[RecordingServerHandler], Any]) -> None:
        h = RecordingServerHandler()
        srv, cli, ch = await make(h)
        try:
            await wait_until(lambda: len(h.connected) == 1)
            s = h.connected[0]
            s.send(b"f0", Prio.HI)
            await wait_until(lambda: ch.frames == [b"f0"])
            cli.pause_reading()
            for i in range(1, 6):
                s.send(f"f{i}".encode(), Prio.HI)
            await asyncio.sleep(0.15)
            assert ch.frames == [b"f0"]
            cli.resume_reading()
            await wait_until(lambda: len(ch.frames) == 6)
            assert ch.frames == [f"f{i}".encode() for i in range(6)]
        finally:
            cli.close("done")
            await srv.stop(0.5)

    async def tcp(h: RecordingServerHandler) -> Any:
        srv = TcpServerTransport(Endpoint.parse("tcp://127.0.0.1:0"), TransportOptions(), h)
        await srv.start()
        ch = RecordingClientHandler()
        cli = TcpClientTransport(Endpoint.parse(srv.bound_address), TransportOptions(), ch)
        await cli.connect(2.0)
        return srv, cli, ch

    async def npipe(h: RecordingServerHandler) -> Any:
        srv, cli, ch = _npipe_pair(FakeNpfs(), "qgw-nb-trn06", h, TransportOptions())
        await srv.start()
        await cli.connect(2.0)
        return srv, cli, ch

    await scenario(tcp)
    await scenario(npipe)


async def test_nb_trn_15_many_small_frames_processed_over_bounded_turns() -> None:
    opts = TransportOptions(**NB_OPTS)
    h = RecordingServerHandler()
    srv = TcpServerTransport(Endpoint.parse("tcp://127.0.0.1:0"), opts, h)
    await srv.start()
    port = port_of(srv.bound_address)
    flood = socket.create_connection(("127.0.0.1", port))
    ch = RecordingClientHandler()
    other = TcpClientTransport(Endpoint.parse(srv.bound_address), TransportOptions(), ch)
    try:
        await wait_until(lambda: len(h.connected) == 1)
        flood_sess = h.connected[0]
        await other.connect(2.0)
        await wait_until(lambda: len(h.connected) == 2)
        turns_seen: list[int] = []
        answered_at: list[int] = []
        with LoopTurns() as turns:

            def on_frame(s: PeerSession, frame: bytes) -> None:
                if s is flood_sess:
                    turns_seen.append(turns.turn)
                else:  # "hb" / "rpc" on the other session are answered immediately
                    answered_at.append(len(turns_seen))
                    s.send(b"ack:" + frame, Prio.HI)

            h.on_frame_hook = on_frame
            flood.sendall(b"".join(lp(b"x") for _ in range(10_000)))
            await asyncio.sleep(0)
            other.send(b"hb", Prio.HI)
            other.send(b"rpc", Prio.HI)
            await wait_until(lambda: len(turns_seen) == 10_000, timeout=10.0)
            await wait_until(lambda: ch.frames == [b"ack:hb", b"ack:rpc"])
        per_turn: dict[int, int] = {}
        for t in turns_seen:
            per_turn[t] = per_turn.get(t, 0) + 1
        assert max(per_turn.values()) <= 256
        assert len(per_turn) >= 10_000 // 256
        assert answered_at and min(answered_at) < 10_000  # the other session was served mid-flood
        assert not flood_sess.closed
    finally:
        flood.close()
        other.close("done")
        await srv.stop(0.5)


async def test_nb_trn_16_terminal_frame_flushed_in_order_before_close() -> None:
    h = RecordingServerHandler()
    srv = TcpServerTransport(Endpoint.parse("tcp://127.0.0.1:0"), TransportOptions(**NB_OPTS), h)
    await srv.start()
    ch = RecordingClientHandler()
    cli = TcpClientTransport(Endpoint.parse(srv.bound_address), TransportOptions(), ch)
    try:
        await cli.connect(2.0)
        await wait_until(lambda: len(h.connected) == 1)
        s = h.connected[0]
        for i in range(3):
            assert s.send(f"ev{i}".encode(), Prio.HI) is True
        s.send(b"quote", Prio.LO, coalesce_key="q:600000.SH")
        s.close("bye_test", terminal=b"BYE")
        assert s.closed and s.send(b"after", Prio.HI) is False
        await wait_until(lambda: ch.disconnected != [])
        assert ch.frames == [b"ev0", b"ev1", b"ev2", b"BYE"]
        assert h.disconnected == [(s, "bye_test")]
    finally:
        cli.close("done")
        await srv.stop(0.5)


async def test_nb_trn_17_close_aborts_when_peer_stops_reading() -> None:
    opts = TransportOptions(
        auth_timeout_ms=5000,
        close_flush_timeout_ms=300,
        sndbuf=16384,
        hi_write_watermark=64 << 10,
        hi_queue_max_bytes=256 << 20,
    )
    h = RecordingServerHandler()
    srv = TcpServerTransport(Endpoint.parse("tcp://127.0.0.1:0"), opts, h)
    await srv.start()
    raw = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    raw.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    raw.connect(("127.0.0.1", port_of(srv.bound_address)))
    try:
        await wait_until(lambda: len(h.connected) == 1)
        s = h.connected[0]
        chunk = b"z" * 65536
        for _ in range(256):  # 16 MiB that the peer never reads
            s.send(chunk, Prio.HI)
        await asyncio.sleep(0.2)
        t0 = time.perf_counter()
        s.close("bye_test", terminal=b"BYE")
        await wait_until(lambda: h.disconnected != [], timeout=3.0)
        elapsed = time.perf_counter() - t0
        assert 0.25 <= elapsed < 1.0, elapsed
        assert h.disconnected[0][1] == "bye_test"
    finally:
        raw.close()
        await srv.stop(0.5)


async def test_nb_trn_18_large_frame_in_one_turn_then_budgeted_small_frames() -> None:
    opts = TransportOptions(
        auth_timeout_ms=5000,
        inbound_frames_per_turn=256,
        inbound_bytes_per_turn=1 << 20,
        max_frame_bytes=8 << 20,
        preauth_max_frame_bytes=8 << 20,
    )
    h = RecordingServerHandler()
    srv = TcpServerTransport(Endpoint.parse("tcp://127.0.0.1:0"), opts, h)
    await srv.start()
    big_sock = socket.create_connection(("127.0.0.1", port_of(srv.bound_address)))
    ch = RecordingClientHandler()
    other = TcpClientTransport(Endpoint.parse(srv.bound_address), TransportOptions(), ch)
    try:
        await wait_until(lambda: len(h.connected) == 1)
        big_sess = h.connected[0]
        await other.connect(2.0)
        await wait_until(lambda: len(h.connected) == 2)
        events: list[tuple[int, int]] = []
        with LoopTurns() as turns:

            def on_frame(s: PeerSession, frame: bytes) -> None:
                if s is big_sess:
                    events.append((turns.turn, len(frame)))
                else:
                    s.send(b"hb-ack", Prio.HI)

            h.on_frame_hook = on_frame
            payload = lp(b"B" * (4 << 20)) + b"".join(lp(b"s") for _ in range(2000))
            writer = asyncio.get_running_loop().run_in_executor(None, big_sock.sendall, payload)
            other.send(b"hb", Prio.HI)
            await wait_until(lambda: len(events) == 2001, timeout=15.0)
            await writer
            await wait_until(lambda: ch.frames == [b"hb-ack"])
        assert events[0][1] == 4 << 20
        big_turn = events[0][0]
        assert all(t > big_turn for t, _ in events[1:])  # nothing else dispatched in the large frame's turn
        per_turn: dict[int, int] = {}
        for t, _ in events[1:]:
            per_turn[t] = per_turn.get(t, 0) + 1
        assert max(per_turn.values()) <= 256 and len(per_turn) >= 2000 // 256
        assert not big_sess.closed
        big_sock.sendall(lp(b"tail"))  # reading never stalled
        await wait_until(lambda: len(events) == 2002)
    finally:
        big_sock.close()
        other.close("done")
        await srv.stop(0.5)
