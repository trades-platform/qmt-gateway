"""TLS accept gate, mTLS, deadlines and PEM reload on real sockets (T-NB-TLS-06..17, 24, 28..31, 34).

Every §6.2 scenario runs on the default asyncio loop and again on uvloop (Linux) inside the same test item.
Clients that must control which bytes share a TCP segment with the TLS Finished flight use ``ssl.MemoryBIO``
over a blocking socket in a worker thread; everything else uses ``asyncio.open_connection(ssl=...)``.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import shutil
import socket
import ssl
import sys
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from qmt_gateway.clock import Clock, FakeClock
from qmt_gateway.constants import NB_ALPN_TLS, NB_WS_SUBPROTOCOL
from qmt_gateway.transport.limits import AdmissionTicket, ConnectionLimiter
from qmt_gateway.transport.spi import Endpoint, TransportOptions
from qmt_gateway.transport.tcp import TcpClientTransport, TcpPeerSession, TcpServerTransport, _TlsAcceptGate
from qmt_gateway.transport.tls import TlsClientSettings, TlsServerSettings
from qmt_gateway.transport.ws import OP_BINARY, WsServerTransport, WsSettings, encode_ws_frame
from tests.helpers.pki import PkiMaterial
from tests.helpers.transport_kit import RecordingClientHandler, RecordingServerHandler, lp, port_of, wait_until

try:
    import uvloop
except ImportError:  # pragma: no cover - uvloop is a Linux/macOS-only dev dependency
    uvloop = None

NB: dict[str, Any] = dict(
    auth_timeout_ms=5000,
    inbound_frames_per_turn=256,
    inbound_bytes_per_turn=1 << 20,
    close_flush_timeout_ms=200,
)
FAIL_PREFIX = "nb_tls_handshake_fail_total"
H2_PREFACE = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
TLS12 = ssl.TLSVersion.TLSv1_2


# ---------------------------------------------------------------------------------------------- loops


async def _on_uvloop(scenario: Callable[[], Awaitable[None]]) -> None:
    """Re-run ``scenario`` on a fresh uvloop loop in a worker thread (no-op where uvloop is unavailable)."""
    if uvloop is None or sys.platform == "win32":
        return

    def run() -> None:
        with asyncio.Runner(loop_factory=uvloop.new_event_loop) as runner:
            runner.run(scenario())

    await asyncio.to_thread(run)


async def _both_loops(scenario: Callable[[], Awaitable[None]]) -> None:
    await scenario()
    await _on_uvloop(scenario)


# ---------------------------------------------------------------------------------------------- server rig


@dataclass
class _Rig:
    srv: TcpServerTransport
    h: RecordingServerHandler
    lim: ConnectionLimiter
    port: int

    def fails(self) -> int:
        return len(self.lim._failures.get("127.0.0.1", ()))

    def metric(self, key: str) -> int:
        return self.srv.metrics.get(key, 0)

    def tls_fail(self, kind: str) -> int:
        return self.metric(f"{FAIL_PREFIX}{{kind={kind}}}")

    def tls_fail_total(self) -> int:
        return sum(v for k, v in self.srv.metrics.items() if k.startswith(FAIL_PREFIX))

    async def settled(self) -> None:
        """All gates finalized, no admission held (call only once the connection is known to be accepted)."""
        await wait_until(
            lambda: (
                self.srv.inflight_handshakes == 0
                and self.lim.total_connections == 0
                and self.lim.preauth_connections == 0
            )
        )

    async def stop(self) -> None:
        await self.srv.stop(0.5)


def _settings(pki: PkiMaterial, **kw: Any) -> TlsServerSettings:
    return TlsServerSettings(cert_file=str(pki.server_a_cert), key_file=str(pki.server_a_key), **kw)


def _mtls(pki: PkiMaterial, client_auth: str = "required", **kw: Any) -> TlsServerSettings:
    return _settings(pki, client_auth=client_auth, client_ca_file=str(pki.ca_cert), **kw)


async def _start(
    pki: PkiMaterial,
    *,
    scheme: str = "tls",
    settings: TlsServerSettings | None = None,
    clock: Clock | None = None,
    lim: ConnectionLimiter | None = None,
    cls: type[TcpServerTransport] | None = None,
    **opt_kw: Any,
) -> _Rig:
    lim = lim or ConnectionLimiter(max_preauth=32, ban_max_failures=1000, clock=clock)
    h = RecordingServerHandler(echo=True)
    opts = TransportOptions(**{**NB, **opt_kw}, tls=settings or _settings(pki))
    if scheme == "wss":
        srv: TcpServerTransport = (cls or WsServerTransport)(
            Endpoint.parse("wss://127.0.0.1:0/qgw"), opts, h, limiter=lim, clock=clock
        )
    else:
        srv = (cls or TcpServerTransport)(Endpoint.parse("tls://127.0.0.1:0"), opts, h, limiter=lim, clock=clock)
    await srv.start()
    return _Rig(srv, h, lim, port_of(srv.bound_address))


def _count_releases(lim: ConnectionLimiter) -> tuple[list[AdmissionTicket], list[object]]:
    """Wrap ``lim.release``: (effective releases of a not-yet-released ticket, all calls)."""
    effective: list[AdmissionTicket] = []
    calls: list[object] = []
    orig = lim.release

    def wrapped(t: Any, **kw: Any) -> None:
        calls.append(t)
        if isinstance(t, AdmissionTicket) and not t.released:
            effective.append(t)
        orig(t, **kw)

    lim.release = wrapped  # type: ignore[method-assign]
    return effective, calls


def _spy_start_tls(srv: TcpServerTransport) -> list[Any]:
    """Record every ``start_tls`` result (None = raw lost) while delegating to the running loop."""
    results: list[Any] = []

    async def spy(*args: Any, **kw: Any) -> Any:
        results.append("started")
        tr = await asyncio.get_running_loop().start_tls(*args, **kw)
        results.append(tr)
        return tr

    srv.start_tls_fn = spy
    return results


def _capture_gates(srv: TcpServerTransport) -> list[_TlsAcceptGate]:
    gates: list[_TlsAcceptGate] = []
    srv._on_gate_created = gates.append  # type: ignore[method-assign]
    return gates


# ---------------------------------------------------------------------------------------------- clients


async def _probe(port: int, ctx: ssl.SSLContext) -> bool:
    """True iff the TLS handshake completes and a frame is echoed back by the (echoing) server handler."""
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection("127.0.0.1", port, ssl=ctx, server_hostname="127.0.0.1"), 3.0
        )
    except TimeoutError:
        raise AssertionError("TLS connect hung") from None
    except (ssl.SSLError, ConnectionError, OSError):
        return False
    try:
        writer.write(lp(b"ping"))
        try:
            data = await asyncio.wait_for(reader.readexactly(len(lp(b"ping"))), 3.0)
        except TimeoutError:
            raise AssertionError("TLS session neither echoed nor closed") from None
        except (asyncio.IncompleteReadError, ssl.SSLError, ConnectionError, OSError):
            return False
        return data == lp(b"ping")
    finally:
        await _close_writer(writer)


async def _close_writer(writer: asyncio.StreamWriter) -> None:
    with contextlib.suppress(Exception):
        writer.close()
        await asyncio.wait_for(writer.wait_closed(), 1.0)


async def _read_to_close(reader: asyncio.StreamReader, timeout: float = 3.0) -> bytes:
    """Read until the server closes (EOF, reset or TLS alert); hanging is a test failure."""
    buf = bytearray()
    try:
        async with asyncio.timeout(timeout):
            while True:
                chunk = await reader.read(65536)
                if not chunk:
                    break
                buf += chunk
    except TimeoutError:
        raise AssertionError("server did not close the connection") from None
    except (ssl.SSLError, ConnectionError, OSError):
        pass
    return bytes(buf)


def _sock_closed_by_server(s: socket.socket, timeout: float = 3.0) -> bool:
    s.settimeout(timeout)
    try:
        while s.recv(65536):
            pass
        return True
    except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError):
        return True
    except TimeoutError:
        return False


def _rst_close(s: socket.socket) -> None:
    s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, b"\x01\x00\x00\x00\x00\x00\x00\x00")
    s.close()


def _client_hello(pki: PkiMaterial) -> bytes:
    out = ssl.MemoryBIO()
    obj = pki.client_context().wrap_bio(ssl.MemoryBIO(), out, server_hostname="127.0.0.1")
    with contextlib.suppress(ssl.SSLWantReadError):
        obj.do_handshake()
    hello = out.read()
    assert len(hello) > 100
    return hello


def _upgrade_request(port: int) -> bytes:
    return (
        "GET /qgw HTTP/1.1\r\n"
        f"Host: 127.0.0.1:{port}\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
        "Sec-WebSocket-Version: 13\r\n"
        f"Sec-WebSocket-Protocol: {NB_WS_SUBPROTOCOL}\r\n\r\n"
    ).encode("ascii")


class _BioClient:
    """Blocking TLS client over ``ssl.MemoryBIO`` (use from a worker thread).

    ``handshake()`` stops right after the client produced its final flight (TLS 1.3: [Certificate,
    CertificateVerify,] Finished) *without sending it*; ``finish(app)`` then puts that flight, optional
    application data and an optional close_notify into ONE ``sendall`` so they share a TCP segment."""

    def __init__(self, port: int, ctx: ssl.SSLContext) -> None:
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=3.0)
        self.inc = ssl.MemoryBIO()
        self.out = ssl.MemoryBIO()
        self.obj = ctx.wrap_bio(self.inc, self.out, server_side=False, server_hostname="127.0.0.1")

    def handshake(self) -> None:
        while True:
            try:
                self.obj.do_handshake()
                return
            except ssl.SSLWantReadError:
                pending = self.out.read()
                if pending:
                    self.sock.sendall(pending)
                data = self.sock.recv(65536)
                if not data:
                    raise ConnectionError("server closed during the TLS handshake") from None
                self.inc.write(data)

    def finish(self, app: bytes = b"", *, close_notify: bool = False) -> None:
        if app:
            self.obj.write(app)
        if close_notify:
            with contextlib.suppress(ssl.SSLError):
                self.obj.unwrap()
        self.sock.sendall(self.out.read())

    def send(self, app: bytes) -> None:
        self.obj.write(app)
        self.sock.sendall(self.out.read())

    def _pump(self) -> bool:
        try:
            data = self.sock.recv(65536)
        except (ConnectionResetError, ConnectionAbortedError):
            return False
        if not data:
            self.inc.write_eof()
            return False
        self.inc.write(data)
        return True

    def _available(self) -> tuple[bytes, bool]:
        buf = bytearray()
        while True:
            try:
                chunk = self.obj.read(65536)
            except ssl.SSLWantReadError:
                return bytes(buf), False
            except ssl.SSLError:
                return bytes(buf), True
            if not chunk:
                return bytes(buf), True
            buf += chunk

    def read_until(self, marker: bytes) -> bytes:
        buf = bytearray()
        while True:
            data, closed = self._available()
            buf += data
            if marker in buf or closed:
                return bytes(buf)
            if not self._pump():
                buf += self._available()[0]
                return bytes(buf)

    def read_to_close(self) -> bytes:
        buf = bytearray()
        while True:
            data, closed = self._available()
            buf += data
            if closed:
                return bytes(buf)
            if not self._pump():
                buf += self._available()[0]
                return bytes(buf)

    def close(self) -> None:
        self.sock.close()


async def _bio(port: int, ctx: ssl.SSLContext) -> _BioClient:
    cli = await asyncio.to_thread(_BioClient, port, ctx)
    await asyncio.to_thread(cli.handshake)
    return cli


def _spy_gate_bytes(gates: list[_TlsAcceptGate], seen: list[tuple[bool, int]]) -> Callable[[_TlsAcceptGate], None]:
    """``_on_gate_created`` hook recording (handed_off, len) of every byte chunk the gate itself receives."""

    def on_gate(g: _TlsAcceptGate) -> None:
        gates.append(g)
        orig = g.data_received

        def spy(data: bytes) -> None:
            seen.append((g.handed_off, len(data)))
            orig(data)

        g.data_received = spy  # type: ignore[method-assign]

    return on_gate


# ---------------------------------------------------------------------------------------------- §6.2


async def test_nb_tls_06_default_listener_rejects_tls12_client(pki: PkiMaterial) -> None:
    async def scenario() -> None:
        rig = await _start(pki)
        try:
            assert rig.srv.tls_holder is not None
            assert rig.srv.tls_holder.current().ctx.minimum_version == ssl.TLSVersion.TLSv1_3
            assert not await _probe(rig.port, pki.client_context(max_version=TLS12))
            await rig.settled()
            assert rig.tls_fail("ssl_error") == 1 and rig.tls_fail_total() == 1 and rig.fails() == 1
            assert rig.h.connected == [] and rig.h.frames == []
            assert await _probe(rig.port, pki.client_context())  # TLS 1.3 clients are unaffected
            await rig.settled()
            assert len(rig.h.connected) == 1 and rig.h.connected[0].security().tls_version == "TLSv1.3"
            assert rig.fails() == 1
        finally:
            await rig.stop()

    await _both_loops(scenario)


async def test_nb_tls_07_lan_min_version_tls12_allows_tls12(pki: PkiMaterial) -> None:
    async def scenario() -> None:
        rig = await _start(pki, settings=_settings(pki, min_version="TLSv1_2"), exposure="lan")
        try:
            assert await _probe(rig.port, pki.client_context(max_version=TLS12))
            await wait_until(lambda: len(rig.h.connected) == 1)
            s12 = rig.h.connected[0]
            sec = s12.security()
            assert sec.tls_version == "TLSv1.2" and sec.alpn == NB_ALPN_TLS and sec.encrypted
            assert isinstance(s12, TcpPeerSession) and s12._transport is not None
            cipher = s12._transport.get_extra_info("cipher")[0]
            assert cipher.startswith("ECDHE-") and ("GCM" in cipher or "CHACHA20" in cipher)
            assert rig.h.frames_of(s12) == [b"ping"]
            assert await _probe(rig.port, pki.client_context())
            await wait_until(lambda: len(rig.h.connected) == 2)
            assert rig.h.connected[1].security().tls_version == "TLSv1.3"
            await rig.settled()
            assert rig.tls_fail_total() == 0 and rig.fails() == 0
        finally:
            await rig.stop()

    await _both_loops(scenario)


async def test_nb_tls_08_missing_alpn_closes_without_processing_early_bytes(pki: PkiMaterial) -> None:
    async def scenario() -> None:
        rig = await _start(pki)
        gates: list[_TlsAcceptGate] = []
        seen: list[tuple[bool, int]] = []
        rig.srv._on_gate_created = _spy_gate_bytes(gates, seen)  # type: ignore[method-assign]
        try:
            # (a) asyncio client without ALPN writes a frame right after its handshake.
            assert not await _probe(rig.port, pki.client_context(alpn=()))
            await rig.settled()
            assert rig.tls_fail("alpn") == 1
            # (b) the frame shares the TCP segment with the client Finished: buffered by the gate, never replayed.
            cli = await _bio(rig.port, pki.client_context(alpn=()))
            try:
                await asyncio.to_thread(cli.finish, lp(b"early-1") + lp(b"early-2"))
                assert await asyncio.to_thread(cli.read_to_close) == b""
            finally:
                cli.close()
            await rig.settled()
            assert len(gates) == 2 and not any(g.handed_off for g in gates)
            assert (False, len(lp(b"early-1")) * 2) in seen  # the early bytes really reached the gate
            assert rig.tls_fail("alpn") == 2
            assert rig.h.connected == [] and rig.h.frames == [] and rig.h.disconnected == []
            assert rig.srv.session_count == 0
        finally:
            await rig.stop()

    await _both_loops(scenario)


async def test_nb_tls_09_mtls_required_without_valid_client_cert_fails(pki: PkiMaterial) -> None:
    async def scenario() -> None:
        rig = await _start(pki, settings=_mtls(pki, "required"))
        try:
            assert not await _probe(rig.port, pki.client_context())  # no certificate at all
            await rig.settled()
            assert rig.tls_fail("ssl_error") == 1 and rig.fails() == 1
            rogue = pki.client_context(cert=pki.rogue_server_cert, key=pki.rogue_server_key)  # untrusted chain
            assert not await _probe(rig.port, rogue)
            await rig.settled()
            assert rig.tls_fail("ssl_error") == 2 and rig.tls_fail_total() == 2 and rig.fails() == 2
            assert rig.h.connected == [] and rig.h.frames == []
            assert await _probe(rig.port, pki.client_context(cert=pki.client_ok_cert, key=pki.client_ok_key))
            await rig.settled()
            assert len(rig.h.connected) == 1
        finally:
            await rig.stop()

    await _both_loops(scenario)


async def test_nb_tls_10_mtls_optional_cert_fingerprint(pki: PkiMaterial) -> None:
    async def scenario() -> None:
        rig = await _start(pki, settings=_mtls(pki, "optional"))
        server_fp = bytes.fromhex(pki.fingerprint(pki.server_a_cert))
        try:
            assert await _probe(rig.port, pki.client_context())
            await wait_until(lambda: len(rig.h.connected) == 1)
            anon = rig.h.connected[0].security()
            assert anon.client_cert_sha256 is None
            assert anon.transport == "tls" and anon.encrypted and anon.tls_version == "TLSv1.3"
            assert anon.alpn == NB_ALPN_TLS and anon.cb_type == "qgw-cert-sha256"
            assert anon.cb_candidates == (server_fp,) and anon.tls_gen == 1
            assert anon.effective_ip == "127.0.0.1" and anon.loopback and not anon.proxied

            ch = RecordingClientHandler()
            client_settings = TlsClientSettings(
                ca_file=str(pki.ca_cert), cert_file=str(pki.client_ok_cert), key_file=str(pki.client_ok_key)
            )
            cli = TcpClientTransport(
                Endpoint.parse(rig.srv.bound_address), TransportOptions(tls_client=client_settings), ch
            )
            await cli.connect(3.0)
            try:
                await wait_until(lambda: len(rig.h.connected) == 2)
                sec = rig.h.connected[1].security()
                assert sec.client_cert_sha256 == pki.fingerprint(pki.client_ok_cert)
                assert cli.security().cb_candidates == (server_fp,)
                cli.send(b"hello")
                await wait_until(lambda: ch.frames == [b"hello"])
            finally:
                cli.close("done")
            await rig.settled()
            assert rig.tls_fail_total() == 0 and rig.fails() == 0
        finally:
            await rig.stop()

    await _both_loops(scenario)


async def test_nb_tls_11_crl_revoked_client_fails(pki: PkiMaterial) -> None:
    async def scenario() -> None:
        rig = await _start(pki, settings=_mtls(pki, "required", crl_file=str(pki.crl)))
        try:
            revoked = pki.client_context(cert=pki.client_revoked_cert, key=pki.client_revoked_key)
            assert not await _probe(rig.port, revoked)
            await rig.settled()
            assert rig.tls_fail("ssl_error") == 1 and rig.fails() == 1
            assert rig.h.connected == []
            assert await _probe(rig.port, pki.client_context(cert=pki.client_ok_cert, key=pki.client_ok_key))
            await wait_until(lambda: len(rig.h.connected) == 1)
            assert rig.h.connected[0].security().client_cert_sha256 == pki.fingerprint(pki.client_ok_cert)
            await rig.settled()
            assert rig.fails() == 1
        finally:
            await rig.stop()

    await _both_loops(scenario)


async def test_nb_tls_12_handshake_timeout_counted_once(pki: PkiMaterial) -> None:
    async def tick_first() -> None:
        clock = FakeClock()
        rig = await _start(pki, clock=clock)
        try:
            s = socket.create_connection(("127.0.0.1", rig.port))
            try:
                await wait_until(lambda: rig.srv.inflight_handshakes == 1)
                clock.advance(4.9)
                rig.srv.tick(clock.mono())
                await asyncio.sleep(0.05)
                assert rig.srv.inflight_handshakes == 1 and rig.fails() == 0
                clock.advance(0.1)
                for _ in range(3):
                    rig.srv.tick(clock.mono())
                await rig.settled()
                assert await asyncio.to_thread(_sock_closed_by_server, s)
            finally:
                s.close()
            assert rig.tls_fail("timeout") == 1 and rig.tls_fail_total() == 1 and rig.fails() == 1
            assert rig.h.connected == []
        finally:
            await rig.stop()

    async def realtime_first() -> None:
        # The fake clock never moves: only the real-time ssl_handshake_timeout (remaining budget) can fire.
        clock = FakeClock()
        rig = await _start(pki, clock=clock, auth_timeout_ms=300)
        try:
            s = socket.create_connection(("127.0.0.1", rig.port))
            try:
                await wait_until(lambda: rig.srv.inflight_handshakes == 1)
                t0 = time.perf_counter()
                await rig.settled()
                assert time.perf_counter() - t0 < 2.0
                assert await asyncio.to_thread(_sock_closed_by_server, s)
            finally:
                s.close()
            assert rig.tls_fail("timeout") == 1 and rig.fails() == 1
            clock.advance(10.0)
            rig.srv.tick(clock.mono())  # a later tick never counts the same connection again
            assert rig.tls_fail("timeout") == 1 and rig.tls_fail_total() == 1 and rig.fails() == 1
            assert rig.metric("nb_tls_handshake_eof_total") == 0
            assert rig.h.connected == []
        finally:
            await rig.stop()

    async def scenario() -> None:
        await tick_first()
        await realtime_first()

    await _both_loops(scenario)


async def test_nb_tls_13_zero_byte_eof_and_reset_not_counted(pki: PkiMaterial) -> None:
    async def scenario() -> None:
        lim = ConnectionLimiter(max_preauth=32, ban_max_failures=2)
        rig = await _start(pki, lim=lim)
        hello = _client_hello(pki)
        actions: list[Callable[[socket.socket], None]] = [
            lambda s: s.close(),  # zero-byte EOF (L4 health check)
            _rst_close,  # zero-byte reset
            lambda s: (s.sendall(hello[: len(hello) // 2]), s.shutdown(socket.SHUT_WR)),  # EOF mid-handshake
            lambda s: (s.sendall(hello[: len(hello) // 2]), _rst_close(s)),  # reset mid-handshake
        ]
        try:
            for _round in range(2):
                for act in actions:
                    s = socket.create_connection(("127.0.0.1", rig.port))
                    try:
                        await wait_until(lambda: rig.srv.inflight_handshakes == 1)
                        act(s)
                        await rig.settled()
                    finally:
                        s.close()
            assert rig.tls_fail_total() == 0 and rig.fails() == 0 and lim.tracked_failures == 0
            assert not lim.is_banned("127.0.0.1")
            assert rig.h.connected == []
            assert await _probe(rig.port, pki.client_context())
        finally:
            await rig.stop()

    await _both_loops(scenario)


async def test_nb_tls_14_upgrade_request_in_finished_flight_gets_101(pki: PkiMaterial) -> None:
    async def scenario() -> None:
        rig = await _start(pki, scheme="wss")
        gates: list[_TlsAcceptGate] = []
        seen: list[tuple[bool, int]] = []
        rig.srv._on_gate_created = _spy_gate_bytes(gates, seen)  # type: ignore[method-assign]
        try:
            cli = await _bio(rig.port, pki.client_context(alpn=("http/1.1",)))
            try:
                request = _upgrade_request(rig.port)
                await asyncio.to_thread(cli.finish, request)  # Finished + upgrade request in one sendall
                head = await asyncio.to_thread(cli.read_until, b"\r\n\r\n")
                assert head.startswith(b"HTTP/1.1 101 "), head
                # The request arrived before the hand-off (same flight) and was replayed in full.
                assert seen and seen[0] == (False, len(request))
                await wait_until(lambda: len(rig.h.connected) == 1)
                sec = rig.h.connected[0].security()
                assert sec.transport == "wss" and sec.alpn == "http/1.1"
                await asyncio.to_thread(cli.send, encode_ws_frame(OP_BINARY, b"hello", mask=os.urandom(4)))
                echoed = await asyncio.to_thread(cli.read_until, b"hello")
                assert echoed == encode_ws_frame(OP_BINARY, b"hello")
            finally:
                cli.close()
            await rig.settled()
            assert rig.tls_fail_total() == 0 and rig.fails() == 0
            assert not any(k.startswith("nb_ws_upgrade_fail_total") for k in rig.srv.metrics)
        finally:
            await rig.stop()

    await _both_loops(scenario)


async def test_nb_tls_15_early_data_over_cap_aborts_and_counts(pki: PkiMaterial) -> None:
    async def over_cap(rig: _Rig, alpn: tuple[str, ...], cap: int) -> None:
        cli = await _bio(rig.port, pki.client_context(alpn=alpn))
        try:
            await asyncio.to_thread(cli.finish, b"\x00" * (cap + 2048))
            assert await asyncio.to_thread(cli.read_to_close) == b""
        finally:
            cli.close()
        await rig.settled()
        assert rig.tls_fail("early_data") == 1 and rig.tls_fail_total() == 1 and rig.fails() == 1
        assert rig.h.connected == [] and rig.srv.session_count == 0

    async def scenario() -> None:
        tls_default = await _start(pki)
        wss_default = await _start(pki, scheme="wss", ws=WsSettings(max_handshake_bytes=2048))
        try:
            assert tls_default.srv._early_data_cap() == 64 << 10  # tls: preauth_max_frame_bytes
            assert wss_default.srv._early_data_cap() == 2048  # wss: min(preauth, ws.max_handshake_bytes)
            await over_cap(wss_default, ("http/1.1",), 2048)
        finally:
            await tls_default.stop()
            await wss_default.stop()
        rig = await _start(pki, early_data_cap=1024)
        try:
            # Within the cap: buffered early frames are replayed to the session in order.
            cli = await _bio(rig.port, pki.client_context())
            try:
                await asyncio.to_thread(cli.finish, lp(b"a" * 400) + lp(b"b" * 400))
                await wait_until(lambda: len(rig.h.frames) == 2)
                assert [f for _s, f in rig.h.frames] == [b"a" * 400, b"b" * 400]
            finally:
                cli.close()
            await rig.settled()
            assert rig.tls_fail_total() == 0
            rig.h.connected.clear()
            await over_cap(rig, (NB_ALPN_TLS,), 1024)
        finally:
            await rig.stop()

    await _both_loops(scenario)


async def test_nb_tls_16_failed_handshakes_do_not_leak_preauth(pki: PkiMaterial) -> None:
    async def garbage(port: int) -> None:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        await _read_to_close(reader)
        await _close_writer(writer)

    async def no_cert(port: int) -> None:
        assert not await _probe(port, pki.client_context())

    async def mid_handshake_disconnect(port: int, hello: bytes) -> None:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(hello[: len(hello) // 2])
        await writer.drain()
        await asyncio.sleep(0.01)
        await _close_writer(writer)

    async def scenario() -> None:
        rig = await _start(pki, settings=_mtls(pki, "required"))
        hello = _client_hello(pki)
        try:
            assert rig.lim.max_preauth == 32
            for batch in range(4):
                jobs = []
                for i in range(batch * 10, batch * 10 + 10):
                    if i % 3 == 0:
                        jobs.append(garbage(rig.port))
                    elif i % 3 == 1:
                        jobs.append(no_cert(rig.port))
                    else:
                        jobs.append(mid_handshake_disconnect(rig.port, hello))
                await asyncio.gather(*jobs)
            await rig.settled()
            assert rig.lim.rejected_counts == {}  # all 40 went through the gate
            assert rig.lim.preauth_connections == 0 and rig.lim.preauth_for_listener(rig.srv.listener_id) == 0
            assert rig.tls_fail("ssl_error") == 27 and rig.tls_fail_total() == 27 and rig.fails() == 27
            assert rig.h.connected == []
            assert await _probe(rig.port, pki.client_context(cert=pki.client_ok_cert, key=pki.client_ok_key))
            assert len(rig.h.connected) == 1
        finally:
            await rig.stop()

    await _both_loops(scenario)


async def test_nb_tls_17_stop_during_inflight_handshakes(pki: PkiMaterial) -> None:
    async def scenario() -> None:
        rig = await _start(pki)
        hello = _client_hello(pki)
        socks = [socket.create_connection(("127.0.0.1", rig.port)) for _ in range(4)]
        try:
            for _ in range(3):
                s = socket.create_connection(("127.0.0.1", rig.port))
                s.sendall(hello[: len(hello) // 2])
                socks.append(s)
            await wait_until(lambda: rig.srv.inflight_handshakes == 7)
            assert rig.lim.preauth_connections == 7
            tasks = list(rig.srv._inflight.values())
            t0 = time.perf_counter()
            await rig.srv.stop(1.0)
            assert time.perf_counter() - t0 < 0.9  # finished well within the grace period
            assert all(t.done() for t in tasks)
            assert rig.srv.inflight_handshakes == 0
            assert rig.lim.total_connections == 0 and rig.lim.preauth_connections == 0
            assert rig.tls_fail_total() == 0 and rig.fails() == 0
            assert rig.h.connected == []
            for s in socks:
                assert await asyncio.to_thread(_sock_closed_by_server, s)
        finally:
            for s in socks:
                s.close()

    await _both_loops(scenario)


async def test_nb_tls_24_gate_cancelled_before_first_step(pki: PkiMaterial) -> None:
    async def scenario() -> None:
        rig = await _start(pki)
        effective, calls = _count_releases(rig.lim)
        started = _spy_start_tls(rig.srv)
        gates: list[_TlsAcceptGate] = []

        def cancel_now(g: _TlsAcceptGate) -> None:
            gates.append(g)
            assert g.task is not None and not g.task.done()
            g.task.cancel()

        rig.srv._on_gate_created = cancel_now  # type: ignore[method-assign]
        try:
            s = socket.create_connection(("127.0.0.1", rig.port))
            try:
                await wait_until(lambda: len(gates) == 1)
                await rig.settled()
                assert await asyncio.to_thread(_sock_closed_by_server, s)
            finally:
                s.close()
            gate = gates[0]
            assert gate.task is not None and gate.task.cancelled() and gate.finalized and not gate.handed_off
            assert started == []
            assert len(effective) == 1 and len(calls) == 1
            gate.finalize()  # idempotent
            gate.revoke()
            assert len(effective) == 1 and len(calls) == 1
            assert rig.lim.total_connections == 0 and rig.lim.preauth_connections == 0
            assert rig.tls_fail_total() == 0 and rig.fails() == 0 and rig.h.connected == []
        finally:
            await rig.stop()

    await _both_loops(scenario)


async def test_nb_tls_28_eof_right_after_handshake_no_connect_no_failure(pki: PkiMaterial) -> None:
    async def scenario() -> None:
        rig = await _start(pki)
        results = _spy_start_tls(rig.srv)
        gates = _capture_gates(rig.srv)
        try:
            for _ in range(2):
                cli = await _bio(rig.port, pki.client_context())
                try:
                    await asyncio.to_thread(cli.finish, b"", close_notify=True)  # Finished + close_notify
                    assert await asyncio.to_thread(cli.read_to_close) == b""
                finally:
                    cli.close()
                await rig.settled()
            assert len(gates) == 2 and not any(g.handed_off for g in gates)
            assert results.count("started") == 2
            assert rig.h.connected == [] and rig.h.disconnected == []
            assert rig.tls_fail_total() == 0 and rig.fails() == 0
        finally:
            await rig.stop()

    await _both_loops(scenario)


async def test_nb_tls_29_handshake_completed_after_deadline_before_tick(pki: PkiMaterial) -> None:
    async def scenario() -> None:
        clock = FakeClock()
        rig = await _start(pki, clock=clock)
        results = _spy_start_tls(rig.srv)
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", rig.port)
            try:
                await wait_until(lambda: results == ["started"])
                clock.advance(5.5)  # past the unified deadline, but no tick()
                await asyncio.wait_for(writer.start_tls(pki.client_context(), server_hostname="127.0.0.1"), 3.0)
                assert await _read_to_close(reader) == b""
            finally:
                await _close_writer(writer)
            await rig.settled()
            assert len(results) == 2 and results[1] is not None  # the server-side handshake did complete
            assert rig.tls_fail("timeout") == 1 and rig.tls_fail_total() == 1 and rig.fails() == 1
            assert rig.h.connected == [] and rig.srv.session_count == 0
            rig.srv.tick(clock.mono())
            assert rig.tls_fail("timeout") == 1 and rig.fails() == 1
        finally:
            await rig.stop()

    await _both_loops(scenario)


async def test_nb_tls_30_alpn_rules_wss_and_tls(pki: PkiMaterial) -> None:
    async def scenario() -> None:
        wss = await _start(pki, scheme="wss")
        try:
            # wss: no ALPN at all is accepted and upgrades.
            reader, writer = await asyncio.open_connection(
                "127.0.0.1", wss.port, ssl=pki.client_context(alpn=()), server_hostname="127.0.0.1"
            )
            try:
                writer.write(_upgrade_request(wss.port))
                head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 3.0)
                assert head.startswith(b"HTTP/1.1 101 ")
                await wait_until(lambda: len(wss.h.connected) == 1)
                assert wss.h.connected[0].security().alpn is None
            finally:
                await _close_writer(writer)
            # wss: an h2-only client gets ALPN None, its HTTP/2 preface is answered with 400.
            reader, writer = await asyncio.open_connection(
                "127.0.0.1", wss.port, ssl=pki.client_context(alpn=("h2",)), server_hostname="127.0.0.1"
            )
            try:
                assert writer.get_extra_info("ssl_object").selected_alpn_protocol() is None
                writer.write(H2_PREFACE)
                assert (await _read_to_close(reader)).startswith(b"HTTP/1.1 400 ")
            finally:
                await _close_writer(writer)
            await wss.settled()
            assert wss.metric("nb_ws_upgrade_fail_total{status=400}") == 1
            assert len(wss.h.connected) == 1 and wss.tls_fail_total() == 0
        finally:
            await wss.stop()

        tls = await _start(pki)
        try:
            # tls: qgw-nb/1 not selected (client offers only h2) -> closed before any protocol byte.
            assert not await _probe(tls.port, pki.client_context(alpn=("h2",)))
            await tls.settled()
            assert tls.tls_fail("alpn") == 1 and tls.h.connected == [] and tls.h.frames == []
            assert await _probe(tls.port, pki.client_context(alpn=("h2", NB_ALPN_TLS)))
            await wait_until(lambda: len(tls.h.connected) == 1)
            assert tls.h.connected[0].security().alpn == NB_ALPN_TLS
        finally:
            await tls.stop()

    await _both_loops(scenario)


class _BoomSession(TcpPeerSession):
    def _on_admitted(self) -> None:
        raise RuntimeError("injected connection_made failure")


class _BoomServer(TcpServerTransport):
    def _new_session(self) -> TcpPeerSession:
        return _BoomSession(self.opts, self.handler, self.limiter, server=self)


class _SetProtocolFails:
    """SSL transport proxy whose ``set_protocol`` raises (everything else is delegated)."""

    def __init__(self, tr: Any) -> None:
        self._tr = tr

    def set_protocol(self, protocol: Any) -> None:
        raise RuntimeError("injected set_protocol failure")

    def __getattr__(self, name: str) -> Any:
        return getattr(self._tr, name)


async def test_nb_tls_31_raw_lost_sockopts_and_handoff_failures(pki: PkiMaterial) -> None:
    async def raw_lost_before_first_step() -> None:
        rig = await _start(pki)
        effective, _calls = _count_releases(rig.lim)
        started = _spy_start_tls(rig.srv)
        gates: list[_TlsAcceptGate] = []

        def lose(g: _TlsAcceptGate) -> None:
            gates.append(g)
            g.connection_lost(None)

        rig.srv._on_gate_created = lose  # type: ignore[method-assign]
        try:
            s = socket.create_connection(("127.0.0.1", rig.port))
            try:
                await wait_until(lambda: len(gates) == 1)
                await rig.settled()
                assert await asyncio.to_thread(_sock_closed_by_server, s)
            finally:
                s.close()
            assert started == [] and gates[0].raw_lost and gates[0].finalized
            assert len(effective) == 1 and rig.tls_fail_total() == 0 and rig.h.connected == []
        finally:
            await rig.stop()

    async def sockopts_before_handshake() -> None:
        rig = await _start(pki, keepalive_idle_s=17)
        seen: list[str] = []

        async def checking_start_tls(raw: Any, *args: Any, **kw: Any) -> Any:
            sock = raw.get_extra_info("socket")
            assert sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY) != 0
            assert sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE) != 0
            if hasattr(socket, "TCP_KEEPIDLE"):
                assert sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE) == 17
            assert not raw.is_reading()  # paused synchronously at accept
            assert rig.lim.total_connections == 1  # ticket taken before the handshake
            seen.append("checked")
            return await asyncio.get_running_loop().start_tls(raw, *args, **kw)

        rig.srv.start_tls_fn = checking_start_tls
        try:
            assert await _probe(rig.port, pki.client_context())
            assert seen == ["checked"]
        finally:
            await rig.stop()

    async def handoff_failure(rig: _Rig, expect_disconnect: bool) -> None:
        effective, _calls = _count_releases(rig.lim)
        try:
            assert not await _probe(rig.port, pki.client_context())
            await rig.settled()
            assert len(effective) == 1
            assert rig.srv.session_count == 0 and not rig.srv._pending
            assert rig.h.frames == [] and rig.tls_fail_total() == 0 and rig.fails() == 0
            if expect_disconnect:
                assert [r for _s, r in rig.h.disconnected] == ["handoff_error"]
            else:
                assert rig.h.connected == [] and rig.h.disconnected == []
        finally:
            await rig.stop()

    async def scenario() -> None:
        await raw_lost_before_first_step()
        await sockopts_before_handshake()

        rig = await _start(pki)

        async def failing_set_protocol(*args: Any, **kw: Any) -> Any:
            tr = await asyncio.get_running_loop().start_tls(*args, **kw)
            return None if tr is None else _SetProtocolFails(tr)

        rig.srv.start_tls_fn = failing_set_protocol
        await handoff_failure(rig, expect_disconnect=False)
        await handoff_failure(await _start(pki, cls=_BoomServer), expect_disconnect=False)

        rig = await _start(pki)

        def boom(_s: Any) -> None:
            raise RuntimeError("injected on_connect failure")

        rig.h.on_connect_hook = boom
        await handoff_failure(rig, expect_disconnect=True)

    await _both_loops(scenario)


# ---------------------------------------------------------------------------------------------- §6.3 (TLS-34)


async def test_nb_tls_34_pem_ca_bundle_crl_versioned_symlink_reload(pki: PkiMaterial, tmp_path: Path) -> None:
    # D5: the atomic versioned-directory switch (os.replace over a directory symlink) is POSIX-only; on Windows
    # ``current`` is a plain directory updated through the manual flow (files replaced, then an explicit reload).
    posix = sys.platform != "win32"
    c34_cert, c34_key = pki.issue_client(tmp_path, "qgw-client-34")

    def version(name: str, revoked: tuple[Path, ...]) -> Path:
        d = tmp_path / name
        d.mkdir()
        shutil.copyfile(pki.ca_bundle, d / "ca.pem")
        pki.write_crl(d / "crl.pem", revoked)
        return d

    def switch(name: str) -> None:
        if not posix:
            for f in ("ca.pem", "crl.pem"):
                os.replace(tmp_path / name / f, tmp_path / "current" / f)
            return
        tmp_link = tmp_path / f".current-{name}"
        os.symlink(name, tmp_link)
        os.replace(tmp_link, tmp_path / "current")  # atomic switch of the versioned directory

    version("v1", ())
    if posix:
        os.symlink("v1", tmp_path / "current")
    else:
        shutil.copytree(tmp_path / "v1", tmp_path / "current")
    settings = _settings(
        pki,
        client_auth="required",
        client_ca_file=str(tmp_path / "current" / "ca.pem"),
        crl_file=str(tmp_path / "current" / "crl.pem"),
    )
    rig = await _start(pki, settings=settings)
    holder = rig.srv.tls_holder
    assert holder is not None
    ctx34 = pki.client_context(cert=c34_cert, key=c34_key)
    ctx_ok = pki.client_context(cert=pki.client_ok_cert, key=pki.client_ok_key)
    try:
        assert pki.ca_bundle.read_bytes().count(b"BEGIN CERTIFICATE") == 2
        assert len(holder.current().ctx.get_ca_certs()) == 2  # the whole PEM bundle was loaded
        assert holder.tls_gen == 1
        assert await _probe(rig.port, ctx34) and await _probe(rig.port, ctx_ok)

        version("v2", (c34_cert,))
        switch("v2")
        assert holder.files_changed()
        assert await holder.reload() is True
        assert holder.tls_gen == 2 and not holder.files_changed()
        assert not await _probe(rig.port, ctx34)
        await rig.settled()
        assert rig.tls_fail("ssl_error") == 1
        assert await _probe(rig.port, ctx_ok)
        if not posix:
            return  # the capture-time switch below needs the atomic directory symlink (POSIX-only, D5)

        # The symlink flips to v3 (revokes client_ok only) between reading and re-stat'ing the files.
        v3 = version("v3", (pki.client_ok_cert,))
        attempts: list[int] = []

        def flip_once(attempt: int) -> None:
            attempts.append(attempt)
            if attempt == 0:
                switch("v3")

        holder.after_capture_hook = flip_once
        assert await holder.reload() is True
        holder.after_capture_hook = None
        assert attempts == [0, 1] and holder.tls_gen == 3 and not holder.files_changed()
        captured = [(s.dev, s.ino) for s in holder._sigs[2:]]
        expected = [(st.st_dev, st.st_ino) for st in (os.stat(v3 / "ca.pem"), os.stat(v3 / "crl.pem"))]
        assert captured == expected  # CA and CRL both from v3: no mixed-generation snapshot
        assert not await _probe(rig.port, ctx_ok)  # v3 CRL in effect
        assert await _probe(rig.port, ctx34)  # v2 CRL no longer in effect
        await rig.settled()
        assert rig.tls_fail("ssl_error") == 2
    finally:
        await rig.stop()
