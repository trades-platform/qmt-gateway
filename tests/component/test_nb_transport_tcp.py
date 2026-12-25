"""TCP session refactor, IPv6, transport tick and client pause (T-NB-TRN-01..06, T-NB-TRN-15..18)."""

from __future__ import annotations

import inspect
import socket
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.transport.limits import ConnectionLimiter
from qmt_gateway.transport.npipe import NpipeClientTransport, NpipeServerTransport
from qmt_gateway.transport.npipe_backend import PipeError
from qmt_gateway.transport.spi import Endpoint, Prio, TransportOptions
from qmt_gateway.transport.tcp import TcpClientTransport, TcpServerTransport
from qmt_gateway.transport.tls import TlsServerSettings
from qmt_gateway.transport.ws import WsServerTransport
from tests.agent.fake_npfs import FakeNpfs, FakeServerBackend
from tests.helpers.pki import PkiMaterial
from tests.helpers.transport_kit import (
    RecordingClientHandler,
    RecordingServerHandler,
    assert_closed_by_server,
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


