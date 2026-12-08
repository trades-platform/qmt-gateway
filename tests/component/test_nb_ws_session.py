"""WebSocket session/server/client component tests over real loopback sockets (T-NB-WS-31..39, 42..44)."""

from __future__ import annotations

import asyncio
import base64
import os
import socket
import ssl
import struct
import sys
import time
from collections.abc import Callable
from typing import Any

import pytest
from websockets.asyncio.client import connect as websockets_connect
from websockets.asyncio.server import ServerConnection
from websockets.asyncio.server import serve as websockets_serve
from websockets.exceptions import ConnectionClosedError

from qmt_gateway.clock import FakeClock
from qmt_gateway.constants import NB_WS_SUBPROTOCOL
from qmt_gateway.errors import ConfigError
from qmt_gateway.transport.limits import ConnectionLimiter
from qmt_gateway.transport.spi import Endpoint, Prio, TransportOptions
from qmt_gateway.transport.tls import CB_TYPE_CERT_SHA256, TlsClientSettings, TlsServerSettings
from qmt_gateway.transport.ws import (
    OP_BINARY,
    OP_CLOSE,
    OP_CONT,
    WsClientTransport,
    WsPeerSession,
    WsServerTransport,
    WsSettings,
    encode_ws_frame,
    ws_accept,
)
from tests.helpers.pki import PkiMaterial
from tests.helpers.transport_kit import RecordingClientHandler, RecordingServerHandler, port_of, wait_until

NB_OPTS: dict[str, Any] = dict(
    auth_timeout_ms=5000,
    inbound_frames_per_turn=256,
    inbound_bytes_per_turn=1 << 20,
    close_flush_timeout_ms=1000,
    preauth_max_frame_bytes=16384,
)
_IO_TIMEOUT = 5.0


# ------------------------------------------------------------------------------------------ helpers


def _key() -> str:
    return base64.b64encode(os.urandom(16)).decode("ascii")


def _upgrade_request(key: str, *, path: str = "/qgw") -> bytes:
    return (
        f"GET {path} HTTP/1.1\r\n"
        "Host: 127.0.0.1\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\n"
        "Sec-WebSocket-Version: 13\r\n"
        f"Sec-WebSocket-Protocol: {NB_WS_SUBPROTOCOL}\r\n"
        "\r\n"
    ).encode("ascii")


def _masked(opcode: int, payload: bytes, *, fin: bool = True) -> bytes:
    return encode_ws_frame(opcode, payload, mask=os.urandom(4), fin=fin)


def _close_frame(code: int) -> tuple[int, bytes]:
    return OP_CLOSE, code.to_bytes(2, "big")


def _headers(head: bytes) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for line in head.decode("latin-1").split("\r\n")[1:]:
        if line:
            name, _, value = line.partition(":")
            out.setdefault(name.strip().lower(), []).append(value.strip())
    return out


def _resp_101(
    accept: str,
    *,
    status: str = "101 Switching Protocols",
    protocol: str | None = NB_WS_SUBPROTOCOL,
    extra: str = "",
) -> bytes:
    lines = [f"HTTP/1.1 {status}", "Upgrade: websocket", "Connection: Upgrade", f"Sec-WebSocket-Accept: {accept}"]
    if protocol is not None:
        lines.append(f"Sec-WebSocket-Protocol: {protocol}")
    return ("\r\n".join(lines) + "\r\n" + extra + "\r\n").encode("ascii")


def _assert_101(head: bytes, key: str) -> None:
    assert head.startswith(b"HTTP/1.1 101 "), head
    hdrs = _headers(head)
    assert hdrs["sec-websocket-accept"] == [ws_accept(key)]
    assert hdrs["sec-websocket-protocol"] == [NB_WS_SUBPROTOCOL]
    assert "sec-websocket-extensions" not in hdrs


def _split_server_frames(data: bytes) -> list[tuple[int, bytes]]:
    """Server → client stream as (opcode, payload); the stream must end exactly on a frame boundary."""
    frames: list[tuple[int, bytes]] = []
    pos = 0
    while pos < len(data):
        assert len(data) - pos >= 2, "truncated frame header"
        b0, b1 = data[pos], data[pos + 1]
        assert b0 & 0x80 and not b0 & 0x70, "server frames are FIN=1, RSV=0"
        assert not b1 & 0x80, "server frames are unmasked"
        ln, hdr = b1 & 0x7F, 2
        if ln == 126:
            ln, hdr = int.from_bytes(data[pos + 2 : pos + 4], "big"), 4
        elif ln == 127:
            ln, hdr = int.from_bytes(data[pos + 2 : pos + 10], "big"), 10
        assert pos + hdr + ln <= len(data), "truncated frame payload"
        frames.append((b0 & 0x0F, data[pos + hdr : pos + hdr + ln]))
        pos += hdr + ln
    return frames


async def _read_frame(reader: asyncio.StreamReader) -> tuple[int, bytes]:
    async def run() -> tuple[int, bytes]:
        hdr = await reader.readexactly(2)
        assert not hdr[1] & 0x80, "server frames are unmasked"
        ln = hdr[1] & 0x7F
        if ln == 126:
            ln = int.from_bytes(await reader.readexactly(2), "big")
        elif ln == 127:
            ln = int.from_bytes(await reader.readexactly(8), "big")
        return hdr[0] & 0x0F, await reader.readexactly(ln)

    return await asyncio.wait_for(run(), _IO_TIMEOUT)


async def _read_to_eof(reader: asyncio.StreamReader) -> bytes:
    buf = bytearray()

    async def run() -> None:
        while True:
            try:
                chunk = await reader.read(65536)
            except (ConnectionResetError, ssl.SSLError):
                return
            if not chunk:
                return
            buf.extend(chunk)

    await asyncio.wait_for(run(), _IO_TIMEOUT)
    return bytes(buf)


async def _open_upgraded(
    port: int, *, ssl_ctx: ssl.SSLContext | None = None
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    reader, writer = await asyncio.open_connection(
        "127.0.0.1", port, ssl=ssl_ctx, server_hostname="127.0.0.1" if ssl_ctx is not None else None
    )
    key = _key()
    writer.write(_upgrade_request(key))
    head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), _IO_TIMEOUT)
    _assert_101(head, key)
    return reader, writer


def _close_writer(writer: asyncio.StreamWriter) -> None:
    try:
        writer.close()
    except (OSError, RuntimeError):
        pass


def _ws_server(
    scheme: str,
    handler: Any,
    *,
    pki: PkiMaterial | None = None,
    clock: FakeClock | None = None,
    limiter: ConnectionLimiter | None = None,
    server_cls: type[WsServerTransport] = WsServerTransport,
    **over: Any,
) -> WsServerTransport:
    kw = {**NB_OPTS, **over}
    if scheme == "wss":
        assert pki is not None
        kw["tls"] = TlsServerSettings(cert_file=str(pki.server_a_cert), key_file=str(pki.server_a_key))
    return server_cls(
        Endpoint.parse(f"{scheme}://127.0.0.1:0/qgw"), TransportOptions(**kw), handler, limiter=limiter, clock=clock
    )


def _count_failures(lim: ConnectionLimiter) -> list[str]:
    """Spy on the limiter's failure accounting (every recorded failure, in order)."""
    calls: list[str] = []
    orig = lim.record_auth_failure

    def spy(ip: str) -> bool:
        calls.append(ip)
        return orig(ip)

    lim.record_auth_failure = spy  # type: ignore[method-assign]
    return calls


class _FakeWsServer:
    """Raw asyncio HTTP endpoint: records each request head, answers ``respond(client_key)``, then waits for EOF."""

    def __init__(self, respond: Callable[[str], bytes]) -> None:
        self.respond = respond
        self.heads: list[bytes] = []
        self.ended = 0
        self._server: asyncio.AbstractServer | None = None

    async def start(self, host: str) -> int:
        self._server = await asyncio.start_server(self._handle, host, 0)
        return int(self._server.sockets[0].getsockname()[1])

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), _IO_TIMEOUT)
            self.heads.append(head)
            writer.write(self.respond(_headers(head)["sec-websocket-key"][0]))
            await writer.drain()
            while await asyncio.wait_for(reader.read(65536), _IO_TIMEOUT):
                pass
        except (OSError, asyncio.IncompleteReadError, asyncio.TimeoutError):
            pass
        finally:
            self.ended += 1
            _close_writer(writer)

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await asyncio.wait_for(self._server.wait_closed(), _IO_TIMEOUT)


class _TlsCaptureServer:
    """Raw TLS endpoint (stdlib ``ssl``) recording every decrypted application byte per connection; answers a
    complete upgrade request with a valid ``101``."""

    def __init__(self, ctx: ssl.SSLContext) -> None:
        self.ctx = ctx
        self.conns: list[bytearray] = []
        self.ended = 0
        self._server: asyncio.AbstractServer | None = None

    async def start(self) -> int:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        return int(self._server.sockets[0].getsockname()[1])

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        app = bytearray()
        self.conns.append(app)
        try:
            # Awaited inline (not via wait_for): on CPython 3.11 wait_for wraps the coroutine in a new task, and
            # that extra loop hop lets the ClientHello land in the StreamReader before start_tls() pauses reading.
            await writer.start_tls(self.ctx, ssl_handshake_timeout=_IO_TIMEOUT)
            if writer.transport is None:  # connection lost during the handshake
                return
            answered = False
            while chunk := await asyncio.wait_for(reader.read(65536), _IO_TIMEOUT):
                app.extend(chunk)
                if not answered and b"\r\n\r\n" in app:
                    answered = True
                    key = _headers(bytes(app).split(b"\r\n\r\n", 1)[0] + b"\r\n\r\n")["sec-websocket-key"][0]
                    writer.write(_resp_101(ws_accept(key)))
        except (OSError, ssl.SSLError, asyncio.IncompleteReadError, asyncio.TimeoutError):
            pass
        finally:
            self.ended += 1
            if writer.transport is not None:
                _close_writer(writer)

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await asyncio.wait_for(self._server.wait_closed(), _IO_TIMEOUT)


# ------------------------------------------------------------------------------------------ §7.3 server


async def test_nb_ws_31_wss_upgrade_through_tls_gate(pki: PkiMaterial) -> None:
    h = RecordingServerHandler(echo=True)
    srv = _ws_server("wss", h, pki=pki)
    await srv.start()
    port = port_of(srv.bound_address)
    fp = bytes.fromhex(pki.fingerprint(pki.server_a_cert))
    ch = RecordingClientHandler()
    cli = WsClientTransport(
        Endpoint.parse(srv.bound_address),
        TransportOptions(tls_client=TlsClientSettings(ca_file=str(pki.ca_cert))),
        ch,
    )
    writer: asyncio.StreamWriter | None = None
    try:
        assert srv.bound_address == f"wss://127.0.0.1:{port}/qgw"
        # Our client: TLS handshake → gate hand-off → 101 → frames in both directions.
        await cli.connect(_IO_TIMEOUT)
        await wait_until(lambda: len(h.connected) == 1)
        s = h.connected[0]
        assert isinstance(s, WsPeerSession) and s.state == "OPEN"
        sec = s.security()
        assert sec.transport == "wss" and sec.encrypted and sec.tls_version == "TLSv1.3"
        assert sec.alpn == "http/1.1" and sec.cb_type == CB_TYPE_CERT_SHA256 and sec.cb_candidates == (fp,)
        assert sec.effective_ip == "127.0.0.1" and sec.tls_gen == 1 and sec.client_cert_sha256 is None
        csec = cli.security()
        assert csec.transport == "wss" and csec.encrypted and csec.alpn == "http/1.1" and csec.cb_candidates == (fp,)
        cli.send(b"c2s-1", Prio.HI)
        await wait_until(lambda: ch.frames == [b"c2s-1"])
        assert s.send(b"s2c-1", Prio.HI)
        await wait_until(lambda: ch.frames == [b"c2s-1", b"s2c-1"])
        assert h.frames_of(s) == [b"c2s-1"]

        # Raw TLS client: upgrade request + first data frame written right after the handshake (same flight).
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(
                "127.0.0.1", port, ssl=pki.client_context(alpn=("http/1.1",)), server_hostname="127.0.0.1"
            ),
            _IO_TIMEOUT,
        )
        assert writer.get_extra_info("ssl_object").selected_alpn_protocol() == "http/1.1"
        key = _key()
        writer.write(_upgrade_request(key) + _masked(OP_BINARY, b"raw-c2s"))
        _assert_101(await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), _IO_TIMEOUT), key)
        assert await _read_frame(reader) == (OP_BINARY, b"raw-c2s")
        writer.write(_masked(OP_CLOSE, (1000).to_bytes(2, "big")))
        assert _split_server_frames(await _read_to_eof(reader)) == [_close_frame(1000)]

        cli.close("done")
        await wait_until(lambda: len(h.disconnected) == 2)
        assert [r for _s, r in h.disconnected] == ["peer_close", "peer_close"]
        assert srv.inflight_handshakes == 0 and srv.session_count == 0
        assert not any(k.startswith("nb_tls_handshake_fail_total") for k in srv.metrics)
        assert srv.limiter.total_connections == 0
    finally:
        cli.close("done")
        if writer is not None:
            _close_writer(writer)
        await srv.stop(0.5)


async def test_nb_ws_32_preauth_fragmented_message_capped_at_16k() -> None:
    h = RecordingServerHandler()
    srv = _ws_server("ws", h)
    await srv.start()
    writer: asyncio.StreamWriter | None = None
    try:
        reader, writer = await _open_upgraded(port_of(srv.bound_address))
        await wait_until(lambda: len(h.connected) == 1)
        s = h.connected[0]
        assert isinstance(s, WsPeerSession)
        # Exactly 16 KiB across two fragments is still within the pre-auth limit.
        writer.write(_masked(OP_BINARY, b"a" * 8192, fin=False) + _masked(OP_CONT, b"b" * 8192, fin=False))
        await wait_until(lambda: s._parser.in_message and s._parser.buffered == 16384)
        assert not s.closed
        # A continuation header claiming 60000 more bytes crosses the cap: rejected from the header alone,
        # before its payload is awaited or allocated.
        writer.write(struct.pack("!BBH", OP_CONT, 0x80 | 126, 60000) + os.urandom(4))
        data = await _read_to_eof(reader)
        assert _split_server_frames(data) == [_close_frame(1009)]
        assert s.close_code == 1009 and h.frames == []
        assert s._parser.buffered <= 16384 + 8
        await wait_until(lambda: len(h.disconnected) == 1)
        assert h.disconnected == [(s, "bad_frame")]
    finally:
        if writer is not None:
            _close_writer(writer)
        await srv.stop(0.5)


async def test_nb_ws_33_slow_upgrades_closed_at_deadline() -> None:
    clock = FakeClock()
    lim = ConnectionLimiter(max_preauth=32, max_per_ip=64, ban_max_failures=1000, clock=clock)
    failures = _count_failures(lim)
    h = RecordingServerHandler()
    srv = _ws_server("ws", h, clock=clock, limiter=lim)
    await srv.start()
    port = port_of(srv.bound_address)
    line = b"GET /qgw HTTP/1.1\r\n"
    socks: list[socket.socket] = []
    writer: asyncio.StreamWriter | None = None
    try:
        for _ in range(32):
            sk = socket.create_connection(("127.0.0.1", port))
            sk.sendall(line)
            socks.append(sk)
        await wait_until(
            lambda: srv.session_count == 32 and all(s.stats().bytes_in == len(line) for s in srv._sessions)
        )
        assert lim.preauth_connections == 32
        # The pre-auth pool is exhausted by the slow upgrades.
        extra = socket.create_connection(("127.0.0.1", port))
        socks.append(extra)
        await wait_until(lambda: lim.rejected_counts.get("max_preauth") == 1)

        clock.advance(4.9)
        srv.tick(clock.mono())
        assert lim.preauth_connections == 32 and failures == []
        clock.advance(0.1)
        for _ in range(3):  # repeated ticks never double count
            srv.tick(clock.mono())
        await wait_until(lambda: lim.preauth_connections == 0 and lim.total_connections == 0)
        assert srv.session_count == 0
        assert failures == ["127.0.0.1"] * 32
        assert srv.metrics.get("nb_ws_upgrade_fail_total{status=timeout}") == 32
        for sk in socks:
            sk.settimeout(2.0)
            try:
                assert sk.recv(64) == b""  # no HTTP response at all
            except ConnectionResetError:
                pass
        assert h.connected == [] and h.disconnected == []

        # Capacity is back: a fresh, well-behaved client upgrades normally.
        _reader, writer = await _open_upgraded(port)
        await wait_until(lambda: len(h.connected) == 1)
        assert lim.preauth_connections == 1 and len(failures) == 32
    finally:
        for sk in socks:
            sk.close()
        if writer is not None:
            _close_writer(writer)
        await srv.stop(0.5)


class _TailSpyWsServer(WsServerTransport):
    """Records the bytes that followed the first ``\\r\\n\\r\\n`` in the read that completed the upgrade head."""

    tails: list[bytes]

    def _new_session(self) -> WsPeerSession:
        s = super()._new_session()
        orig = s._handle_upgrade
        tails = self.__dict__.setdefault("tails", [])

        def spy(head: bytes, tail: bytes) -> None:
            tails.append(tail)
            orig(head, tail)

        s._handle_upgrade = spy  # type: ignore[method-assign]
        return s


async def test_nb_ws_34_frames_in_upgrade_segment_delivered_after_on_connect() -> None:
    h = RecordingServerHandler(echo=True)
    order: list[tuple[Any, ...]] = []
    h.on_connect_hook = lambda s: order.append(("connect", len(h.frames)))
    h.on_frame_hook = lambda s, f: order.append(("frame", f, s.handler_connected))
    srv = _ws_server("ws", h, server_cls=_TailSpyWsServer)
    assert isinstance(srv, _TailSpyWsServer)
    await srv.start()
    writer: asyncio.StreamWriter | None = None
    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", port_of(srv.bound_address))
        key = _key()
        f1, f2 = _masked(OP_BINARY, b"same-segment-1"), _masked(OP_BINARY, b"same-segment-2")
        writer.write(_upgrade_request(key) + f1 + f2)  # one write → one TCP segment on loopback
        _assert_101(await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), _IO_TIMEOUT), key)
        assert await _read_frame(reader) == (OP_BINARY, b"same-segment-1")
        assert await _read_frame(reader) == (OP_BINARY, b"same-segment-2")
        assert srv.tails == [f1 + f2], "upgrade head and data frames must arrive in the same read"
        assert order == [
            ("connect", 0),
            ("frame", b"same-segment-1", True),
            ("frame", b"same-segment-2", True),
        ]
    finally:
        if writer is not None:
            _close_writer(writer)
        await srv.stop(0.5)


# ------------------------------------------------------------------------------------------ §7.4 client


async def test_nb_ws_35_bad_accept_closes_client() -> None:
    fake = _FakeWsServer(lambda key: b"")
    port = await fake.start("127.0.0.1")
    wrong_accept = ws_accept(_key())
    cases: list[tuple[str, Callable[[str], bytes]]] = [
        # Wrong Accept followed by a frame in the same segment: the frame must never reach the handler.
        ("Sec-WebSocket-Accept", lambda key: _resp_101(wrong_accept) + encode_ws_frame(OP_BINARY, b"leak")),
        ("Sec-WebSocket-Accept", lambda key: _resp_101(key)),  # the unhashed key echoed back
        ("not 101", lambda key: b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"),
        ("Sec-WebSocket-Protocol", lambda key: _resp_101(ws_accept(key), protocol=None)),
        (
            "extensions",
            lambda key: _resp_101(ws_accept(key), extra="Sec-WebSocket-Extensions: permessage-deflate\r\n"),
        ),
    ]
    try:
        for i, (why, respond) in enumerate(cases):
            fake.respond = respond
            ch = RecordingClientHandler()
            cli = WsClientTransport(Endpoint.parse(f"ws://127.0.0.1:{port}/qgw"), TransportOptions(), ch)
            with pytest.raises(ConnectionError, match=why):
                await cli.connect(_IO_TIMEOUT)
            assert cli.closed
            await wait_until(lambda: fake.ended == i + 1)  # the client closed the TCP connection
            assert ch.frames == []
            cli.send(b"after-failure", Prio.HI)  # no-op on a failed connection
        assert len(fake.heads) == len(cases)
    finally:
        await fake.stop()


def test_nb_ws_36_reserved_or_unsafe_headers_rejected_at_construction(pki: PkiMaterial) -> None:
    endpoints = (
        (Endpoint.parse("ws://127.0.0.1:7280/qgw"), {}),
        (Endpoint.parse("wss://127.0.0.1:7443/qgw"), {"tls_client": TlsClientSettings(ca_file=str(pki.ca_cert))}),
    )
    reserved = [
        "sec-websocket-protocol",
        "Sec-WebSocket-Key",
        "SEC-WEBSOCKET-VERSION",
        "Sec-WebSocket-Accept",
        "sec-websocket-extensions",
        "Host",
        "HOST",
        "upgrade",
        "Connection",
        "Content-Length",
        "transfer-encoding",
        "Origin",
        "oRiGiN",
    ]
    bad_values = ["a\rb", "a\nb", "a\0b", "token\r\nX-Injected: 1"]
    bad_names = ["Bad Name", "X:Y", "", "X-Caf\u00e9"]

    def build(ep: Endpoint, extra: dict[str, Any], headers: tuple[tuple[str, str], ...]) -> WsClientTransport:
        opts = TransportOptions(ws=WsSettings(extra_headers=headers), **extra)
        return WsClientTransport(ep, opts, RecordingClientHandler())

    ok = ("CF-Access-Client-Id", "id.access")
    for ep, extra in endpoints:
        for name in reserved:
            with pytest.raises(ConfigError, match="reserved"):
                build(ep, extra, (ok, (name, "x")))
        for value in bad_values:
            with pytest.raises(ConfigError, match="CR/LF/NUL"):
                build(ep, extra, ((ok[0], value),))
        for name in bad_names:
            with pytest.raises(ConfigError, match="invalid"):
                build(ep, extra, ((name, "x"),))
        # Non-reserved custom headers are accepted and appended verbatim after the fixed request headers.
        cli = build(ep, extra, (ok, ("Authorization", "Bearer t0k")))
        req = cli.build_request(_key())
        assert req.endswith(b"\r\nCF-Access-Client-Id: id.access\r\nAuthorization: Bearer t0k\r\n\r\n")
        assert req.count(b"\r\nHost: ") == 1 and req.count(b"\r\nSec-WebSocket-Protocol: ") == 1


async def test_nb_ws_37_ipv6_host_header_bracketed() -> None:
    def respond(key: str) -> bytes:
        return _resp_101(ws_accept(key))

    # Request builder (no network): bracketed IPv6 literal with port.
    probe = WsClientTransport(Endpoint.parse("ws://[::1]:7280/qgw"), TransportOptions(), RecordingClientHandler())
    assert b"\r\nHost: [::1]:7280\r\n" in probe.build_request(_key())

    # On the wire: the captured request carries Host: [ip]:port (IPv4 spelled without brackets).
    for host, url_host in (("127.0.0.1", "127.0.0.1"), ("::1", "[::1]")):
        fake = _FakeWsServer(respond)
        try:
            port = await fake.start(host)
        except OSError:
            assert host == "::1", "IPv4 loopback must be available"
            continue  # IPv6 loopback unavailable: the builder assertion above still covers the format
        ep = Endpoint.parse(f"ws://{url_host}:{port}/qgw")
        cli = WsClientTransport(ep, TransportOptions(), RecordingClientHandler())
        try:
            await cli.connect(_IO_TIMEOUT)
            assert len(fake.heads) == 1
            head = fake.heads[0]
            assert head.startswith(b"GET /qgw HTTP/1.1\r\n")
            assert _headers(head)["host"] == [f"{url_host}:{port}"]
        finally:
            cli.close("done")
            await wait_until(lambda: fake.ended == 1)
            await fake.stop()


async def test_nb_ws_38_wrong_pin_writes_no_application_bytes(pki: PkiMaterial) -> None:
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(str(pki.server_a_cert), str(pki.server_a_key))
    ctx.set_alpn_protocols(["http/1.1"])
    tls_srv = _TlsCaptureServer(ctx)
    port = await tls_srv.start()
    ep = Endpoint.parse(f"wss://127.0.0.1:{port}/qgw")
    secret_hdr = ("X-Api-Token", "secret-token-38")
    try:
        # Wrong pin (a valid certificate of the same CA, just not this server's): fail before the upgrade request.
        ch = RecordingClientHandler()
        bad = WsClientTransport(
            ep,
            TransportOptions(
                tls_client=TlsClientSettings(
                    ca_file=str(pki.ca_cert), pin_sha256=(pki.fingerprint(pki.server_b_cert),)
                ),
                ws=WsSettings(extra_headers=(secret_hdr,)),
            ),
            ch,
        )
        with pytest.raises(ConnectionError, match="pinned"):
            await bad.connect(_IO_TIMEOUT)
        assert bad.closed and ch.frames == []
        await wait_until(lambda: tls_srv.ended == 1)
        assert len(tls_srv.conns) == 1 and bytes(tls_srv.conns[0]) == b""

        # Control: the correct pin (upper-case spelling) lets the same client write its upgrade request.
        good = WsClientTransport(
            ep,
            TransportOptions(
                tls_client=TlsClientSettings(
                    ca_file=str(pki.ca_cert), pin_sha256=(pki.fingerprint(pki.server_a_cert).upper(),)
                ),
                ws=WsSettings(extra_headers=(secret_hdr,)),
            ),
            RecordingClientHandler(),
        )
        try:
            await good.connect(_IO_TIMEOUT)
            got = bytes(tls_srv.conns[1])
            assert got.startswith(b"GET /qgw HTTP/1.1\r\n") and b"\r\nX-Api-Token: secret-token-38\r\n" in got
        finally:
            good.close("done")
        await wait_until(lambda: tls_srv.ended == 2)
        assert bytes(tls_srv.conns[0]) == b""
    finally:
        await tls_srv.stop()


async def test_nb_ws_39_interop_with_websockets_library() -> None:
    big = os.urandom(1 << 20)
    parts = [b"frag-1|" * 100, b"frag-2|" * 100, b"frag-3"]
    joined = b"".join(parts)

    # (a) our WsServerTransport <-> websockets client
    h = RecordingServerHandler(echo=True)
    h.on_connect_hook = lambda s: s.set_max_frame_bytes(2 << 20)
    srv = _ws_server("ws", h)
    await srv.start()
    uri = f"ws://127.0.0.1:{port_of(srv.bound_address)}/qgw"
    try:
        async with websockets_connect(
            uri, subprotocols=[NB_WS_SUBPROTOCOL], max_size=4 << 20, ping_interval=None, open_timeout=_IO_TIMEOUT
        ) as ws:
            assert ws.subprotocol == NB_WS_SUBPROTOCOL
            assert ws.response is not None and "Sec-WebSocket-Extensions" not in ws.response.headers
            await ws.send(big)
            assert await asyncio.wait_for(ws.recv(), _IO_TIMEOUT) == big
            # Fragmented message with non-empty fragments only (qgw.nb.v1 forbids empty data frames, see below).
            async with ws.send_context():
                ws.protocol.send_binary(parts[0], fin=False)
                ws.protocol.send_continuation(parts[1], fin=False)
                ws.protocol.send_continuation(parts[2], fin=True)
            assert await asyncio.wait_for(ws.recv(), _IO_TIMEOUT) == joined
            await asyncio.wait_for(await ws.ping(b"hb"), _IO_TIMEOUT)
        assert ws.close_code == 1000  # our server echoed the client's Close(1000)
        await wait_until(lambda: len(h.disconnected) == 1)
        s = h.connected[0]
        assert h.frames_of(s) == [big, joined] and h.disconnected == [(s, "peer_close")]

        # websockets' iterable send() ends with an empty FIN continuation frame: rejected with 1002 (D4 subset).
        async with websockets_connect(
            uri, subprotocols=[NB_WS_SUBPROTOCOL], ping_interval=None, open_timeout=_IO_TIMEOUT
        ) as ws2:
            with pytest.raises(ConnectionClosedError):
                await ws2.send(iter([b"x", b"y"]))
                await asyncio.wait_for(ws2.recv(), _IO_TIMEOUT)
        assert ws2.close_code == 1002
    finally:
        await srv.stop(0.5)

    # (b) websockets server <-> our WsClientTransport
    seen: dict[str, Any] = {}
    closes: list[int | None] = []

    async def handler(conn: ServerConnection) -> None:
        seen["subprotocol"] = conn.subprotocol
        seen["headers"] = conn.request.headers if conn.request is not None else None
        await conn.send(big)
        async with conn.send_context():
            conn.protocol.send_binary(parts[0], fin=False)
            conn.protocol.send_continuation(parts[1], fin=False)
            conn.protocol.send_continuation(parts[2], fin=True)
        async for msg in conn:
            await conn.send(msg)
        closes.append(conn.close_code)

    async with websockets_serve(
        handler, "127.0.0.1", 0, subprotocols=[NB_WS_SUBPROTOCOL], max_size=4 << 20, ping_interval=None
    ) as server:
        port = int(server.sockets[0].getsockname()[1])
        ch = RecordingClientHandler()
        cli = WsClientTransport(
            Endpoint.parse(f"ws://127.0.0.1:{port}/qgw"), TransportOptions(max_frame_bytes=2 << 20), ch
        )
        try:
            await cli.connect(_IO_TIMEOUT)
            await wait_until(lambda: len(ch.frames) == 2)
            assert ch.frames == [big, joined]
            assert seen["subprotocol"] == NB_WS_SUBPROTOCOL
            assert seen["headers"]["Host"] == f"127.0.0.1:{port}"
            big2 = os.urandom(1 << 20)
            cli.send(big2, Prio.HI)  # masked client frame (websockets fails unmasked ones with 1002)
            await wait_until(lambda: len(ch.frames) == 3)
            assert ch.frames[2] == big2
        finally:
            cli.close("done")
        await wait_until(lambda: closes == [1000])


async def test_nb_ws_42_terminal_frame_then_close_over_wss(pki: PkiMaterial) -> None:
    h = RecordingServerHandler()
    srv = _ws_server("wss", h, pki=pki)
    await srv.start()
    port = port_of(srv.bound_address)
    writers: list[asyncio.StreamWriter] = []
    variants = (
        ("event_too_large", [b"evt-1", b"evt-2" * 50, b"evt-3" * 20000], b"bye{E_PAYLOAD_TOO_LARGE}", 1009),
        ("auth_fail", [b"challenge-ish"], b"auth_fail{E_AUTH}", 1008),
    )
    try:
        for i, (reason, queued, terminal, code) in enumerate(variants):
            reader, writer = await _open_upgraded(port, ssl_ctx=pki.client_context(alpn=("http/1.1",)))
            writers.append(writer)
            await wait_until(lambda: len(h.connected) == i + 1)
            s = h.connected[i]
            # Queue the events and close in the same loop turn: nothing has been written yet.
            for ev in queued:
                assert s.send(ev, Prio.HI)
            assert s.hi_backlog_bytes() == sum(len(ev) for ev in queued)
            s.close(reason, terminal=terminal)
            assert s.send(b"late", Prio.HI) is False
            data = await _read_to_eof(reader)
            frames = _split_server_frames(data)
            assert frames == [(OP_BINARY, ev) for ev in queued] + [(OP_BINARY, terminal), _close_frame(code)]
            await wait_until(lambda: len(h.disconnected) == i + 1)
            assert h.disconnected[i] == (s, reason)
        assert srv.limiter.total_connections == 0
    finally:
        for w in writers:
            _close_writer(w)
        await srv.stop(0.5)


async def test_nb_ws_43_close_with_bye_aborts_slow_reader_within_flush_timeout() -> None:
    flush_ms = 200
    hi_wm = 256 << 10
    h = RecordingServerHandler()
    srv = _ws_server(
        "ws", h, close_flush_timeout_ms=flush_ms, hi_write_watermark=hi_wm, lo_write_watermark=64 << 10, sndbuf=16384
    )
    await srv.start()
    sk = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sk.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    sk.connect(("127.0.0.1", port_of(srv.bound_address)))
    sk.setblocking(False)
    reader, writer = await asyncio.open_connection(sock=sk)
    try:
        key = _key()
        writer.write(_upgrade_request(key))
        _assert_101(await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), _IO_TIMEOUT), key)
        writer.transport.pause_reading()  # the client stops reading for good
        await wait_until(lambda: len(h.connected) == 1)
        s = h.connected[0]
        assert isinstance(s, WsPeerSession)
        chunk = os.urandom(32 << 10)
        for _ in range(64):  # 2 MiB of HI frames: far more than the socket buffers can absorb
            assert s.send(chunk, Prio.HI)
        tr = s._transport
        assert tr is not None
        await wait_until(lambda: tr.get_write_buffer_size() >= hi_wm)  # writer is blocked on the slow reader
        await asyncio.sleep(0.05)
        assert s.hi_backlog_bytes() > 0 and not s.closed

        t0 = time.perf_counter()
        s.close("event_too_large", terminal=b"bye{E_PAYLOAD_TOO_LARGE}")
        assert s.draining
        await wait_until(lambda: len(h.disconnected) == 1, timeout=3.0)
        elapsed = time.perf_counter() - t0
        low = flush_ms / 1000.0 - (0.04 if sys.platform == "win32" else 0.02)
        assert low <= elapsed < flush_ms / 1000.0 + 0.6, elapsed
        assert h.disconnected == [(s, "event_too_large")] and not s.draining
        assert srv.limiter.total_connections == 0 and srv.session_count == 0
    finally:
        _close_writer(writer)
        await srv.stop(0.5)


async def test_nb_ws_44_upgrade_completed_after_deadline_gets_no_101() -> None:
    clock = FakeClock()
    lim = ConnectionLimiter(ban_max_failures=1000, clock=clock)
    failures = _count_failures(lim)
    h = RecordingServerHandler()
    srv = _ws_server("ws", h, clock=clock, limiter=lim)
    await srv.start()
    port = port_of(srv.bound_address)
    writers: list[asyncio.StreamWriter] = []

    async def first_part() -> tuple[asyncio.StreamReader, asyncio.StreamWriter, WsPeerSession, bytes, str]:
        before = set(srv._sessions)
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writers.append(writer)
        key = _key()
        req = _upgrade_request(key)
        writer.write(req[:40])
        await wait_until(lambda: any(s.stats().bytes_in == 40 for s in set(srv._sessions) - before))
        (sess,) = set(srv._sessions) - before
        assert isinstance(sess, WsPeerSession) and sess.state == "UPGRADING"
        return reader, writer, sess, req[40:], key

    try:
        # Control: the head completes just before the deadline → 101.
        reader, writer, early, rest, key = await first_part()
        clock.advance(4.9)
        writer.write(rest)
        _assert_101(await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), _IO_TIMEOUT), key)
        await wait_until(lambda: h.connected == [early])

        # The head completes exactly at the deadline, with no tick() in between → no 101, timeout counted once.
        reader, writer, late, rest, _key2 = await first_part()
        clock.advance(5.0)
        writer.write(rest)
        assert await _read_to_eof(reader) == b""
        await wait_until(lambda: late not in srv._sessions)
        assert late.closed and not late.handler_connected and h.connected == [early]
        assert srv.metrics.get("nb_ws_upgrade_fail_total{status=timeout}") == 1
        assert failures == ["127.0.0.1"]
        for _ in range(3):
            srv.tick(clock.mono())
        clock.advance(1.0)
        srv.tick(clock.mono())
        assert srv.metrics.get("nb_ws_upgrade_fail_total{status=timeout}") == 1 and failures == ["127.0.0.1"]
        assert lim.preauth_connections == 1 and lim.total_connections == 1  # only the control session
        assert h.disconnected == []
    finally:
        for w in writers:
            _close_writer(w)
        await srv.stop(0.5)
