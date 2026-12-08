"""Northbound security penetration suite (tasks §21; design D5–D10, D16, D23; spec ``northbound-security``).

T-NB-SEC-03, T-NB-SEC-05, T-NB-SEC-06, T-NB-SEC-09 .. T-NB-SEC-21: attacker's-view scenarios against the real stack
(``GatewayService`` + ``ScriptedAgent`` + ``NorthboundHub`` + real listeners, configuration through
``load_config_text`` and the ``qmt-gateway`` entry), driven by the raw protocol client ``tests/helpers/nb_client.py``,
TLS-terminating man-in-the-middle relays (:class:`_Relay`) and raw sockets. FakeClock with ``run_ticker=False``: time
moves only through ``NbHarness.advance`` (SDK clients use their own clock). The PKI is generated at runtime
(``tests/helpers/pki.py``). T-NB-SEC-04/07/08 and the SDK leg of T-NB-SEC-03 drive the real ``GatewayClient``; the
malicious gateway of T-NB-SEC-04 is ``tests/helpers/nb_fake_server.py``.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import itertools
import json
import os
import socket
import ssl
import struct
import sys
import textwrap
import tracemalloc
import traceback
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import msgspec
import pytest

import qmt_gateway.__main__ as gw_main
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import GatewayConfig, load_config_text
from qmt_gateway.constants import E_AUTH_FAILED, NB_ALPN_TLS, NB_SCHEMES, NB_WS_SUBPROTOCOL
from qmt_gateway.errors import ConfigError
from qmt_gateway.northbound.errors import NB_ERROR_MESSAGES
from qmt_gateway.northbound.hub import NorthboundHub, ServerFactory
from qmt_gateway.northbound.runtime import start_northbound
from qmt_gateway.northbound.session import NbSession, NbState
from qmt_gateway.protocol import nb_auth
from qmt_gateway.protocol.codec import decode_envelope, sniff_codec
from qmt_gateway.service import GatewayService
from qmt_gateway.sdk import ClientHandlers, ClientHooks, ClientState, GatewayClient
from qmt_gateway.sdk import TlsClientSettings as SdkTls
from qmt_gateway.transport import registry
from qmt_gateway.transport.spi import ClientHandler, ClientTransport, ServerHandler, ServerTransport, TransportOptions
from qmt_gateway.transport.tcp import TcpServerTransport
from qmt_gateway.transport.tls import TlsClientSettings
from qmt_gateway.transport.ws import OP_BINARY, OP_CLOSE, close_payload, encode_ws_frame, http_error_response
from tests.helpers.nb_client import Frame, NbTestClient, proxy_transport_factory
from tests.helpers.nb_fake_server import EPOCH_A, FakeConn, FakeNbServer, fake_secret, sdk_client
from tests.helpers.nb_harness import CREDIT, STOCK, FakeNpipe, NbHarness, config_yaml, run_python, secret_for
from tests.helpers.nb_rpc_kit import AgentScript, place
from tests.helpers.pki import PkiMaterial
from tests.helpers.scripted_agent import connect_ready_agent
from tests.helpers.transport_kit import port_of, wait_until
from tests.helpers.wire_capture import WireCapture

SID = "alpha1"
PROXY_SECRET = secret_for("edge-proxy")
VISITOR_A = "203.0.113.7"
VISITOR_B = "198.51.100.9"
VISITOR_C = "192.0.2.44"
CERT_CB = "qgw-cert-sha256"
RELAXED: dict[str, Any] = {"auth_fail_ban": {"max_failures": 1000}}
AUTH_FAILED_E = {"code": E_AUTH_FAILED, "msg": NB_ERROR_MESSAGES[E_AUTH_FAILED]}
CLOSE_TOO_BIG = encode_ws_frame(OP_CLOSE, close_payload(1009))
TLS12 = ssl.TLSVersion.TLSv1_2
_LEN = struct.Struct(">I")
_MIB = 1 << 20
_NPIPE_PID = 4321
_SEQ = itertools.count()
TCP_LISTENER: dict[str, Any] = {"url": "tcp://127.0.0.1:0"}


# ============================================================================================ hub state helpers


def _fails(h: NbHarness, reason: str | None = None) -> float:
    prefix = "nb_auth_fail_total{reason="
    return sum(
        v for k, v in h.metrics().items() if k.startswith(prefix) and (reason is None or k == f"{prefix}{reason}}}")
    )


def _source_failures(h: NbHarness, key: str, pool: str) -> int:
    return len(h.hub.pools[pool]._failures.get(key, ()))


def _alerts(h: NbHarness, code: str) -> list[Any]:
    return [a for a in h.svc.health().recent_alerts if a.code == code]


def _sessions_in(h: NbHarness, state: NbState) -> list[NbSession]:
    return [s for s in h.hub.sessions() if s.state is state]


def _tls(pki: PkiMaterial, **extra: Any) -> dict[str, Any]:
    return {"cert_file": str(pki.server_a_cert), "key_file": str(pki.server_a_key), **extra}


def _ca(pki: PkiMaterial, cert: Path | None = None, key: Path | None = None) -> TlsClientSettings:
    return TlsClientSettings(
        ca_file=str(pki.ca_cert), cert_file=str(cert) if cert else "", key_file=str(key) if key else ""
    )


def _fp(pki: PkiMaterial, cert: Path) -> bytes:
    return bytes.fromhex(pki.fingerprint(cert))


def _proxy_listener(**proxy: Any) -> dict[str, Any]:
    """Loopback ``ws://`` listener behind the trusted same-host edge proxy (``remote`` pool)."""
    return {
        "url": "ws://127.0.0.1:0/qgw",
        "exposure": "lan",
        "proxy": {"trusted": ["127.0.0.1/32"], "secret": PROXY_SECRET, **proxy},
    }


def _port(h: NbHarness, listener: int) -> int:
    return port_of(h.url(listener))


def _proxied(h: NbHarness, listener: int, xff: str, *, url: str | None = None) -> NbTestClient:
    """Client reaching ``listener`` through the trusted edge (proxy secret + ``X-Forwarded-For: xff``)."""
    target = url or h.url(listener)
    return h.client(url=target, transport_factory=proxy_transport_factory(target, secret=PROXY_SECRET, xff=(xff,)))


async def _rejected(h: NbHarness, clients: Sequence[NbTestClient], total_ms: float = 600) -> list[Frame]:
    """Deliver every pending counted failure (200–500 ms delay, 100 ms ticks): each client's ``auth_fail``."""
    for c in clients:
        await h.wait_state(c, NbState.PREAUTH_FAIL_DELAY, NbState.CLOSED)
    h.advance_steps(total_ms)
    frames = [await c.recv_until("auth_fail", timeout=3.0) for c in clients]
    for c in clients:
        await c.wait_closed()
    return frames


async def _guess(h: NbHarness, cli: NbTestClient, sid: str, secret: str) -> Frame:
    """One complete authentication attempt that must fail: connect, ``hello``, wait out the failure delay."""
    await cli.connect()
    cli.send_hello(sid, secret)
    return (await _rejected(h, [cli]))[0]


def _without_ts(raw: bytes) -> dict[str, Any]:
    obj: dict[str, Any] = json.loads(raw)
    obj.pop("ts_us", None)
    return obj


async def _refused(cli: NbTestClient) -> None:
    """The connection never reaches the hub (refused at accept or during TLS): no ``challenge`` ever arrives."""
    try:
        await cli.connect(timeout=3.0, wait_challenge=False)
    except OSError:
        return
    await cli.wait_closed()
    assert cli.received("challenge") == []


# ============================================================================================ raw wire helpers


async def _until_closed(reader: asyncio.StreamReader, timeout: float = 3.0) -> bytes:
    """Everything the server still sends until it closes (EOF, reset or TLS abort)."""
    out = bytearray()
    while True:
        try:
            chunk = await asyncio.wait_for(reader.read(65536), timeout)
        except TimeoutError:
            raise AssertionError(f"server did not close the connection (got {bytes(out)[:80]!r})") from None
        except (ConnectionError, ssl.SSLError, OSError):
            return bytes(out)
        if not chunk:
            return bytes(out)
        out += chunk


async def _tls_open(port: int, ctx: ssl.SSLContext) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    return await asyncio.open_connection("127.0.0.1", port, ssl=ctx, server_hostname="127.0.0.1")


async def _read_lp(reader: asyncio.StreamReader) -> bytes:
    (n,) = _LEN.unpack(await reader.readexactly(4))
    return await reader.readexactly(n)


async def _read_ws_frame(reader: asyncio.StreamReader) -> tuple[bytes, bytes]:
    """One unmasked (server → client) WebSocket frame: ``(payload, wire bytes)``."""
    wire = await reader.readexactly(2)
    n = wire[1] & 0x7F
    if n in (126, 127):
        ext = await reader.readexactly(2 if n == 126 else 8)
        wire += ext
        n = int.from_bytes(ext, "big")
    payload = await reader.readexactly(n)
    return payload, wire + payload


def _upgrade_request(port: int, headers: Sequence[tuple[str, str]] = ()) -> bytes:
    key = base64.b64encode(os.urandom(16)).decode("ascii")
    lines = [
        "GET /qgw HTTP/1.1",
        f"Host: 127.0.0.1:{port}",
        "Upgrade: websocket",
        "Connection: Upgrade",
        f"Sec-WebSocket-Key: {key}",
        "Sec-WebSocket-Version: 13",
        f"Sec-WebSocket-Protocol: {NB_WS_SUBPROTOCOL}",
        *(f"{n}: {v}" for n, v in headers),
    ]
    return ("\r\n".join(lines) + "\r\n\r\n").encode("latin-1")


def _ws_header(claimed: int) -> bytes:
    """Masked client binary-frame header announcing ``claimed`` payload bytes (minimal length encoding)."""
    if claimed < 126:
        ext, b1 = b"", claimed
    elif claimed < 65536:
        ext, b1 = claimed.to_bytes(2, "big"), 126
    else:
        ext, b1 = claimed.to_bytes(8, "big"), 127
    return bytes([0x80 | OP_BINARY, 0x80 | b1]) + ext + os.urandom(4)


def _client_hello(pki: PkiMaterial) -> bytes:
    out = ssl.MemoryBIO()
    obj = pki.client_context().wrap_bio(ssl.MemoryBIO(), out, server_hostname="127.0.0.1")
    with contextlib.suppress(ssl.SSLWantReadError):
        obj.do_handshake()
    hello = out.read()
    assert len(hello) > 100
    return hello


@dataclass
class _Upgrade:
    status: int
    head: bytes
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter

    async def close(self) -> None:
        self.writer.close()
        with contextlib.suppress(ConnectionError, OSError):
            await self.writer.wait_closed()


async def _raw_upgrade(
    port: int,
    *,
    xff: Sequence[str] = (),
    secret: str | None = PROXY_SECRET,
    extra: Sequence[tuple[str, str]] = (),
) -> _Upgrade:
    """Hand-written upgrade request (what any same-host process can send); returns the HTTP status line."""
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    headers = [("X-QGW-Proxy-Secret", secret)] if secret is not None else []
    headers += [("X-Forwarded-For", v) for v in xff]
    writer.write(_upgrade_request(port, [*headers, *extra]))
    head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5.0)
    return _Upgrade(int(head.split(b" ", 2)[1]), head, reader, writer)


class _RawConn:
    """Non-blocking raw TCP client on ``loop.sock_*`` (sends memoryviews without Python-level copies)."""

    def __init__(self, sock: socket.socket) -> None:
        self.sock = sock
        self.buf = bytearray()

    @classmethod
    async def preauth(cls, port: int, *, ws: bool) -> _RawConn:
        """Connected (and upgraded for ``ws``) with the ``challenge`` consumed: the hub session is ``PREAUTH``."""
        loop = asyncio.get_running_loop()
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setblocking(False)
        await loop.sock_connect(sock, ("127.0.0.1", port))
        conn = cls(sock)
        if ws:
            await loop.sock_sendall(sock, _upgrade_request(port))
            assert (await conn._until(b"\r\n\r\n")).startswith(b"HTTP/1.1 101 ")
            hdr = await conn._exact(2)
            n = hdr[1] & 0x7F
            if n == 126:
                n = int.from_bytes(await conn._exact(2), "big")
            payload = await conn._exact(n)
        else:
            payload = await conn._exact(_LEN.unpack(await conn._exact(4))[0])
        assert decode_envelope(payload)[0].t == "challenge"
        return conn

    async def _fill(self) -> None:
        chunk = await asyncio.wait_for(asyncio.get_running_loop().sock_recv(self.sock, 65536), 5.0)
        if not chunk:
            raise ConnectionError("eof")
        self.buf += chunk

    async def _exact(self, n: int) -> bytes:
        while len(self.buf) < n:
            await self._fill()
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    async def _until(self, sep: bytes) -> bytes:
        while (i := self.buf.find(sep)) < 0:
            await self._fill()
        return await self._exact(i + len(sep))

    async def flood(self, header: bytes, body: memoryview) -> None:
        """Send ``header`` then stream ``body`` until the server closes; fails if the server keeps reading."""
        loop = asyncio.get_running_loop()
        try:
            await asyncio.wait_for(loop.sock_sendall(self.sock, header), 5.0)
            await asyncio.wait_for(loop.sock_sendall(self.sock, body), 5.0)
            while await asyncio.wait_for(loop.sock_recv(self.sock, 65536), 5.0):
                pass
        except TimeoutError:
            raise AssertionError("the server kept the oversized pre-auth frame open") from None
        except (ConnectionError, OSError):
            pass
        finally:
            self.sock.close()


# ============================================================================================ capture & clients


def _capturing_factory(cap: WireCapture, inner: ServerFactory | None = None) -> ServerFactory:
    """Hub ``server_factory`` wrapping every listener's handler with :class:`WireCapture`."""

    def factory(url: str, opts: TransportOptions, handler: ServerHandler, **kw: Any) -> ServerTransport:
        make = inner or registry.create_server
        return make(url, opts, cap.wrap_server_handler(handler), **kw)

    return factory


def _client(
    h: NbHarness,
    url: str,
    *,
    tls: TlsClientSettings | None = None,
    cap: WireCapture | None = None,
    npipe: FakeNpipe | None = None,
) -> NbTestClient:
    """Raw protocol client whose transport (both directions) is optionally captured by ``cap``."""
    opts = TransportOptions(tls_client=tls)

    def make(cli: NbTestClient) -> ClientTransport:
        handler: ClientHandler = cap.wrap_client_handler(cli) if cap is not None else cli
        if npipe is not None:
            tr = npipe.client(url, handler, pid=_NPIPE_PID)
        else:
            tr = registry.create_client(url, opts, handler, allowed_schemes=NB_SCHEMES)
        return cap.wrap_client(tr) if cap is not None else tr

    return h.client(url=url, transport_factory=make)


class _Ipc:
    """The test's same-host IPC listener: ``unix`` on POSIX, the fake-NPFS ``npipe`` on Windows (``local`` pool)."""

    def __init__(self, tmp_path: Path) -> None:
        self.npipe = FakeNpipe() if sys.platform == "win32" else None
        if self.npipe is None:
            self.listener: dict[str, Any] = {"url": f"unix://{(tmp_path / 'nb.sock').as_posix()}"}
            self.key = f"unix:pid={os.getpid()}"
        else:
            self.listener = {"url": f"npipe://./pipe/qgw-sec-{os.getpid()}-{next(_SEQ)}"}
            self.key = f"npipe:pid={_NPIPE_PID}"

    def factory(self, cap: WireCapture | None = None) -> ServerFactory | None:
        inner = self.npipe.server_factory if self.npipe is not None else None
        return inner if cap is None else _capturing_factory(cap, inner)

    def client(self, h: NbHarness, listener: int, cap: WireCapture | None = None) -> NbTestClient:
        return _client(h, h.url(listener), cap=cap, npipe=self.npipe)


def _encodings(raw: bytes) -> set[bytes]:
    """Raw, hex (both cases) and base64/base64url forms of ``raw`` — padded, unpadded and the alignment-independent
    core of its encoding at every byte offset inside a longer blob."""
    out = {raw, raw.hex().encode(), raw.hex().upper().encode()}
    for enc in (base64.b64encode, base64.urlsafe_b64encode):
        out.add(enc(raw))
        out.add(enc(raw).rstrip(b"="))
        for shift in range(3):
            text = enc(b"\0" * shift + raw)
            out.add(text[4 if shift else 0 : 4 * ((shift + len(raw)) // 3)])
    return out


def _leaks(blobs: Iterable[bytes], secrets: Iterable[str]) -> list[tuple[str, bytes]]:
    """``(credential kind, needle)`` for every secret / derived-key form found in ``blobs``."""
    needles: list[tuple[str, bytes]] = []
    for secret in secrets:
        needles += [("secret", n) for n in _encodings(secret.encode())]
        needles += [("K", n) for n in _encodings(nb_auth.derive_key(secret))]
    data = list(blobs)
    return [(kind, n) for kind, n in needles if any(n in b for b in data)]


def _types(frames: Iterable[bytes]) -> set[str]:
    return {decode_envelope(f)[0].t for f in frames}


# ============================================================================================ man in the middle


def _server_ctx(cert: Path, key: Path, alpn: str) -> ssl.SSLContext:
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(str(cert), str(key))
    ctx.set_alpn_protocols([alpn])
    return ctx


def _downgrade_cb(p: dict[str, Any]) -> dict[str, Any]:
    return {**p, "cb_type": "none"}


Tamper = Callable[[dict[str, Any]], dict[str, Any]]


class _Relay:
    """Relay on 127.0.0.1 in front of a real listener: a man in the middle or, with ``inject``, the trusted edge.

    ``front`` is the TLS context presented to the client (an attacker's or the edge's certificate; ``None`` = plain
    TCP), ``back`` the one used towards the real listener (``None`` = plain TCP). Application bytes are pumped both
    ways and kept in :attr:`seen` (the plaintext a TLS-terminating relay observes). ``tamper`` maps handshake frame
    types (``challenge``, ``hello_ack``, ``auth_fail``) to rewrites of their ``p``, applied to server → client
    frames until ``hello_ack``/``auth_fail``; ``framing`` is ``"lp"`` (uint32 length prefix) or ``"ws"`` (HTTP 101
    head + WebSocket frames). ``inject`` adds request headers to the client's upgrade request (what the same-host
    edge proxy writes: ``X-QGW-Proxy-Secret``, ``X-Forwarded-For``)."""

    def __init__(
        self,
        upstream_port: int,
        *,
        front: ssl.SSLContext | None = None,
        back: ssl.SSLContext | None = None,
        tamper: Mapping[str, Tamper] | None = None,
        framing: str = "lp",
        inject: Sequence[tuple[str, str]] = (),
    ) -> None:
        self.upstream_port = upstream_port
        self.front = front
        self.back = back
        self.tamper = dict(tamper or {})
        self.framing = framing
        self.inject = tuple(inject)
        self.seen = bytearray()
        self.tampered: list[tuple[str, dict[str, Any], dict[str, Any]]] = []
        self.port = 0
        self._server: asyncio.Server | None = None
        self._tasks: set[asyncio.Task[Any]] = set()
        self._writers: list[asyncio.StreamWriter] = []

    async def __aenter__(self) -> _Relay:
        self._server = await asyncio.start_server(self._accept, "127.0.0.1", 0, ssl=self.front)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *exc: object) -> None:
        assert self._server is not None
        self._server.close()
        for w in self._writers:
            w.close()
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        with contextlib.suppress(Exception):
            await asyncio.wait_for(self._server.wait_closed(), 2.0)

    async def _accept(self, cr: asyncio.StreamReader, cw: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._tasks.add(task)
        self._writers.append(cw)
        try:
            ur, uw = await asyncio.open_connection(
                "127.0.0.1",
                self.upstream_port,
                ssl=self.back,
                server_hostname="127.0.0.1" if self.back is not None else None,
            )
        except (OSError, ssl.SSLError):
            cw.close()
            return
        self._writers.append(uw)
        await asyncio.gather(self._pump(cr, uw, c2s=True), self._pump(ur, cw, c2s=False), return_exceptions=True)

    async def _pump(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, *, c2s: bool) -> None:
        try:
            if c2s and self.inject:
                head = await reader.readuntil(b"\r\n\r\n")
                extra = "".join(f"{n}: {v}\r\n" for n, v in self.inject).encode("latin-1")
                head = head[:-2] + extra + b"\r\n"
                self.seen += head
                writer.write(head)
            if not c2s and self.tamper:
                await self._tamper_handshake(reader, writer)
            while data := await reader.read(65536):
                self.seen += data
                writer.write(data)
                await writer.drain()
        except (ConnectionError, OSError, ssl.SSLError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()

    async def _tamper_handshake(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        pending = dict(self.tamper)
        if self.framing == "ws":
            head = await reader.readuntil(b"\r\n\r\n")
            self.seen += head
            writer.write(head)
        while pending:
            if self.framing == "lp":
                hdr = await reader.readexactly(4)
                body = await reader.readexactly(_LEN.unpack(hdr)[0])
                wire = hdr + body
            else:
                body, wire = await _read_ws_frame(reader)
            self.seen += wire
            obj = json.loads(body)  # handshake frames are always JSON
            t = obj.get("t")
            fn = pending.pop(t, None)
            if fn is not None:
                before = dict(obj["p"])
                obj["p"] = fn(dict(before))
                self.tampered.append((t, before, obj["p"]))
                new = msgspec.json.encode(obj)
                wire = _LEN.pack(len(new)) + new if self.framing == "lp" else encode_ws_frame(OP_BINARY, new)
            writer.write(wire)
            if t in ("hello_ack", "auth_fail"):
                return


def _edge(
    h: NbHarness,
    listener: int,
    cert: Path,
    key: Path,
    *,
    xff: str = VISITOR_A,
    tamper: Mapping[str, Tamper] | None = None,
) -> _Relay:
    """The same-host TLS edge (topology P1) of the proxied ``ws`` ``listener``: terminates ``wss`` with ``cert`` and
    forwards to the loopback listener, writing the proxy secret and a single-item XFF; ``tamper`` makes it a forwarder
    behind the TLS termination point that rewrites handshake frames."""
    return _Relay(
        _port(h, listener),
        front=_server_ctx(cert, key, "http/1.1"),
        inject=(("X-QGW-Proxy-Secret", PROXY_SECRET), ("X-Forwarded-For", xff)),
        tamper=tamper,
        framing="ws",
    )


# ============================================================================================ SDK helpers


def _sdk_transport(
    cap: WireCapture | None = None, npipe: FakeNpipe | None = None
) -> Callable[[str, TransportOptions, ClientHandler], ClientTransport]:
    """``ClientHooks.transport_factory`` capturing the SDK's frames with ``cap`` (fake-NPFS for ``npipe``)."""

    def make(url: str, opts: TransportOptions, handler: ClientHandler) -> ClientTransport:
        inner = cap.wrap_client_handler(handler) if cap is not None else handler
        if npipe is not None:
            tr = npipe.client(url, inner, pid=_NPIPE_PID)
        else:
            tr = registry.create_client(url, opts, inner, allowed_schemes=NB_SCHEMES)
        return cap.wrap_client(tr) if cap is not None else tr

    return make


def _states(sink: list[ClientState]) -> ClientHandlers:
    return ClientHandlers(on_connection_state=lambda state, _detail: sink.append(state))


def _t_c(challenge: Mapping[str, Any], hello: Mapping[str, Any], cb_data: bytes) -> bytes:
    """``T_c`` of a ``hello`` answering ``challenge`` for one channel-binding value (computed without the secret)."""
    params = nb_auth.params_string(
        accounts=hello.get("accounts"),
        last_seq_map=hello.get("last_seq_map"),
        seq_epoch=hello.get("seq_epoch"),
        codecs=hello["codecs"],
        channel_mode=hello.get("channel_mode"),
        max_frame_bytes=hello.get("max_frame_bytes"),
    )
    return nb_auth.client_transcript(
        proto=challenge["proto"],
        gateway_id=challenge["gateway_id"],
        server_nonce=nb_auth.b64url_decode_32(challenge["server_nonce"]),
        server_codecs=challenge["codecs"],
        auth=challenge["auth"],
        cb_type=challenge["cb_type"],
        cb_data=cb_data,
        client_nonce=nb_auth.b64url_decode_32(hello["client_nonce"]),
        strategy_id=hello["strategy_id"],
        client_instance_id=hello["client_instance_id"],
        params=params,
    )


def _server_proof(key: bytes, t_c: bytes, ack: Mapping[str, Any]) -> bytes:
    t_s = nb_auth.server_transcript(
        t_c=t_c,
        session_id=ack["session_id"],
        codec=ack["codec"],
        gateway_id=ack["gateway_id"],
        seq_epoch=ack["seq_epoch"],
        accounts=ack["accounts"],
        can_trade=ack["can_trade"],
        observe_all=ack["observe_all"],
        hb_interval_ms=ack["hb_interval_ms"],
        hb_timeout_ms=ack["hb_timeout_ms"],
        max_frame_bytes=ack["max_frame_bytes"],
    )
    return nb_auth.server_proof(key, t_s)


def _handshake_of(cap: WireCapture) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    """``(challenge.p, hello.p, hello_ack.p)`` of the first handshake the client side of ``cap`` saw."""
    challenge, ack = (json.loads(f)["p"] for f in cap.client_received[:2])
    hello = json.loads(cap.client_sent[0])["p"]
    return challenge, hello, ack


def _store_text(path: Path) -> str:
    return path.read_text(encoding="utf-8") if path.exists() else ""


# ============================================================================================ entry (config layer)


def _entry_refuses(tmp_path: Path, capsys: pytest.CaptureFixture[str], text: str, *, never: Iterable[str] = ()) -> str:
    """Run the real ``qmt-gateway`` entry on ``text``: exit code 2 with exactly one sanitized stderr line, before any
    socket is bound or the service is started; the embedded loader raises the same message without an exception
    chain. ``never`` must not appear anywhere (message, traceback). Returns the message."""
    path = tmp_path / f"gateway-{next(_SEQ)}.yaml"
    path.write_text(text, encoding="utf-8")
    binds: list[Any] = []
    started: list[Any] = []
    real_bind = socket.socket.bind

    def spy_bind(self: socket.socket, address: Any) -> None:
        binds.append(address)
        real_bind(self, address)

    async def fake_run_gateway(*a: Any, **kw: Any) -> None:
        started.append(a)

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(socket.socket, "bind", spy_bind)
        mp.setattr(gw_main, "run_gateway", fake_run_gateway)
        rc = gw_main.main(["-c", str(path)])
    out = capsys.readouterr()
    assert (rc, binds, started) == (2, [], []), (rc, binds, out.err)
    err = out.err
    assert err.endswith("\n") and err.count("\n") == 1 and "Traceback" not in err, err
    with pytest.raises(ConfigError) as ei:
        load_config_text(text, env={})
    exc = ei.value
    assert str(exc) == err.strip()
    assert exc.__cause__ is None and (exc.__context__ is None or exc.__suppress_context__)
    rendered = "".join(traceback.format_exception(exc)) + repr(exc) + out.out + err
    for s in never:
        assert s not in rendered, (s, err)
    return err.strip()


# ============================================================================================ T-NB-SEC-03


def _capture_marks(cap: WireCapture) -> list[int]:
    return [len(lst) for lst in (cap.server_sent, cap.server_received, cap.client_sent, cap.client_received)]


def _assert_leg(name: str, cap: WireCapture, marks: list[int], sent: set[str], received: set[str]) -> None:
    """The frames one leg exchanged: non-empty, identical on both sides, the expected types, msgpack after the ack."""
    lists = (cap.server_sent, cap.server_received, cap.client_sent, cap.client_received)
    ss, sr, cs, cr = (lst[m:] for lst, m in zip(lists, marks, strict=True))
    assert ss and sr and cs and cr, name
    assert cs == sr, f"{name}: the server protocol layer received other frames than the client sent"
    assert cr == ss[: len(cr)], f"{name}: the client received other frames than the server sent"
    assert sent <= _types(cs) and received <= _types(cr), (name, _types(cs), _types(cr))
    assert any(b'"proof"' in f for f in cs) and any(b'"server_proof"' in f for f in cr), name
    assert any(sniff_codec(f) == "msgpack" for f in cr), name


async def test_nb_sec_03_wire_frames_never_carry_secret_or_key(tmp_path: Path, pki: PkiMaterial) -> None:
    """T-NB-SEC-03: ``WireCapture`` hooks both protocol layers (server ``PeerSession.send``/``on_frame``, client
    ``ClientTransport.send``/``on_frame``) on ``unix`` (fake-NPFS ``npipe`` on Windows), ``tls`` and ``wss``. Each
    leg runs a full handshake (msgpack negotiated), a trading/query RPC sequence and heartbeats, once with the raw
    protocol client and once with the SDK ``GatewayClient``; every leg captures a non-empty frame sequence that is
    identical on both sides, and no captured frame contains any strategy secret or its derived key ``K`` — raw, hex
    (either case), base64 or base64url (padded, unpadded, at any byte alignment)."""
    cap = WireCapture()
    ipc = _Ipc(tmp_path)
    tls = _tls(pki)
    legs: list[tuple[str, dict[str, Any]]] = [
        ("ipc", ipc.listener),
        ("tls", {"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": tls}),
        ("wss", {"url": "wss://127.0.0.1:0/qgw", "exposure": "lan", "tls": tls}),
    ]
    strategies: dict[str, dict[str, Any]] = {f"sec03{kind}{name}": {} for kind in ("", "sdk_") for name, _ in legs}
    listeners = [lc for _, lc in legs]
    async with NbHarness(tmp_path, strategies=strategies, listeners=listeners, server_factory=ipc.factory(cap)) as h:
        for i, (name, _lc) in enumerate(legs):
            sid = f"sec03{name}"
            marks = _capture_marks(cap)
            cli = ipc.client(h, i, cap) if name == "ipc" else _client(h, h.url(i), tls=_ca(pki), cap=cap)
            await cli.connect()
            ack = await cli.handshake(sid, h.secret(sid), codecs=("msgpack", "json"))
            assert ack["codec"] == "msgpack"
            assert (await cli.rpc("sys.ping")).e is None
            assert (await cli.rpc("get_account_status")).e is None
            placed = await place(cli, f"sec03-{name}")
            assert placed.e is None, placed.e
            uid = placed.p["order"]["order_uid"]
            for method, params in (
                ("get_order", {"order_uid": uid}),
                ("query_orders", {"account_id": STOCK}),
                ("cancel_order", {"account_id": STOCK, "order_uid": uid}),
            ):
                f = await cli.rpc(method, params)
                assert f.e is None, (method, f.e)
            h.advance(1000)
            await cli.recv_until("hb")
            cli.send_hb()
            assert (await cli.rpc("sys.ping")).e is None
            cli.close()
            await cli.wait_closed()
            await h.wait_until(lambda sid=sid: sid not in h.hub.active)
            _assert_leg(name, cap, marks, {"hello", "rpc_req", "hb"}, {"challenge", "hello_ack", "rpc_resp", "hb"})

        for i, (name, _lc) in enumerate(legs):
            sid = f"sec03sdk_{name}"
            marks = _capture_marks(cap)
            sdk = GatewayClient(
                h.url(i),
                sid,
                h.secret(sid),
                accounts=[STOCK],
                tls=None if name == "ipc" else SdkTls(ca_file=str(pki.ca_cert)),
                _hooks=ClientHooks(transport_factory=_sdk_transport(cap, ipc.npipe if name == "ipc" else None)),
            )
            await sdk.start()
            try:
                await asyncio.wait_for(sdk.wait_ready(), 5.0)
                await sdk.sys_ping()
                await sdk.get_account_status()
                res = await sdk.place_order(account_id=STOCK, biz="BUY", symbol="600000.SH", qty=100, price_e4=100_000)
                uid = res.order.order_uid
                assert (await sdk.get_order(order_uid=uid)).order.order_uid == uid
                await sdk.query_orders(account_id=STOCK)
                await sdk.cancel_order(account_id=STOCK, order_uid=uid)
                cr0 = marks[3]
                h.advance(1000)
                await wait_until(lambda cr0=cr0: "hb" in _types(cap.client_received[cr0:]))
                await sdk.sys_ping()
            finally:
                await sdk.close()
            await h.wait_until(lambda sid=sid: sid not in h.hub.active)
            _assert_leg(f"sdk-{name}", cap, marks, {"hello", "rpc_req"}, {"challenge", "hello_ack", "rpc_resp", "hb"})
        credentials = [h.secret(sid) for sid in strategies]
    assert _leaks(cap.frames(), credentials) == []
    # Positive control of the scanner: the same needles are found when a credential is planted in a frame.
    planted = cap.frames()[0] + base64.urlsafe_b64encode(b"\0" + nb_auth.derive_key(credentials[0]))
    assert [kind for kind, _ in _leaks([planted], credentials[:1])] == ["K"]


# ============================================================================================ T-NB-SEC-04

FORGED_ACK: dict[str, Any] = {
    "session_id": "s-forged-0001",
    "codec": "msgpack",
    "seq_epoch": EPOCH_A,
    "accounts": [STOCK],
    "can_trade": True,
    "observe_all": False,
    "hb_interval_ms": 1000,
    "hb_timeout_ms": 10000,
    "max_frame_bytes": 1048576,
}


def _fake_t_c(conn: FakeConn) -> bytes:
    """``T_c`` of the client's ``hello`` on a fake-gateway connection (computable without the secret)."""
    ch, sec = conn.challenge_p, conn.security
    cb = sec.cb_candidates[0] if ch["cb_type"] != "none" and sec.cb_candidates else b""
    return _t_c(ch, conn.hello or {}, cb)


async def test_nb_sec_04_reflected_or_forged_server_proof_rejected(tmp_path: Path, pki: PkiMaterial) -> None:
    """T-NB-SEC-04: a malicious gateway (``FakeNbServer`` on real ``tls`` and ``tcp`` transports) answers the SDK's
    ``hello`` with an otherwise well-formed ``hello_ack`` whose ``server_proof`` is the client's own ``proof``
    reflected back, or a proof over the right ``T_s`` under a key derived from another secret (an impostor without the
    strategy secret). ``GatewayClient`` rejects both before using any field: ``server_auth_failed``, connection closed
    right after its ``hello``, never ``REPLAYING``, no session, no cursor/epoch persisted. Control: the same forged
    ``hello_ack`` under the right key reaches ``LIVE`` and persists the epoch. Server side (real hub, raw client): a
    captured ``server_proof`` reused as ``proof``, or a server-label HMAC over the connection's own ``T_c``, gives
    ``E_AUTH_FAILED`` — the different domain labels make reflection useless in both directions."""
    variants: dict[str, Callable[[FakeConn], str]] = {
        "reflected": lambda conn: str((conn.hello or {})["proof"]),
        "impostor": lambda conn: nb_auth.b64url_encode(
            _server_proof(
                nb_auth.derive_key(fake_secret("impostor")),
                _fake_t_c(conn),
                {**FORGED_ACK, "gateway_id": conn.challenge_p["gateway_id"]},
            )
        ),
        "control": lambda conn: nb_auth.b64url_encode(
            _server_proof(
                nb_auth.derive_key(fake_secret(SID)),
                _fake_t_c(conn),
                {**FORGED_ACK, "gateway_id": conn.challenge_p["gateway_id"]},
            )
        ),
    }
    for scheme in ("tls", "tcp"):
        async with FakeNbServer(scheme, pki=pki) as srv:
            for name, proof_of in variants.items():
                store = tmp_path / f"seq04-{scheme}-{name}.json"
                seen: list[ClientState] = []
                cli = sdk_client(srv, clock=FakeClock(), seq_store_path=str(store), handlers=_states(seen))
                await cli.start()
                try:
                    conn = await srv.accept()
                    hello = await conn.expect_hello()
                    assert conn.proof_ok
                    conn.ack(**FORGED_ACK, proof=proof_of(conn))
                    if name == "control":
                        conn.replay_done_all()
                        await asyncio.wait_for(cli.wait_ready(), 5.0)
                        continue
                    await wait_until(lambda cli=cli: cli.state is ClientState.BACKOFF)
                    assert cli.state_detail == "server_auth_failed", (scheme, name, cli.state_detail)
                    await conn.wait_closed()
                    assert [f.t for f in conn.frames] == ["hello"], (scheme, name)
                    assert ClientState.REPLAYING not in seen and ClientState.LIVE not in seen
                    assert cli.stats.sessions == 0 and cli.stats.session_ends == ["server_auth_failed"]
                    assert hello["proof"] != srv.strategies[SID]
                finally:
                    await cli.close()
                assert (EPOCH_A in _store_text(store)) == (name == "control"), (scheme, name)

    async with NbHarness(tmp_path, northbound=RELAXED) as h:
        secret = h.secret(SID)
        legit = await h.connect(SID)
        assert legit.hello_ack is not None
        captured = legit.hello_ack["server_proof"]
        legit.close()
        await h.wait_until(lambda: SID not in h.hub.active)
        reused = h.client()
        await reused.connect()
        reused.send_hello(SID, secret, proof=captured)
        labelled = h.client()
        await labelled.connect()
        nonce = nb_auth.new_nonce()
        labelled.build_hello(SID, secret, client_nonce=nonce)
        assert labelled.t_c is not None
        ack_like = {**FORGED_ACK, "gateway_id": "qgw-test"}
        forged = nb_auth.b64url_encode(_server_proof(nb_auth.derive_key(secret), labelled.t_c, ack_like))
        labelled.send_hello(SID, secret, client_nonce=nonce, proof=forged)
        assert all(f.e == AUTH_FAILED_E for f in await _rejected(h, [reused, labelled]))
        assert _fails(h, "proof") == 2 and SID not in h.hub.active


# ============================================================================================ T-NB-SEC-05


async def test_nb_sec_05_rogue_ca_mitm_relay_fails_channel_binding(tmp_path: Path, pki: PkiMaterial) -> None:
    """T-NB-SEC-05: an attacker whose certificate (rogue CA) the victim was induced to trust terminates the victim's
    ``tls``/``wss`` session and relays every application byte to the real listener. The victim binds its proof to the
    rogue leaf, the server to its own leaf → ``E_AUTH_FAILED`` (counted as ``proof``), no session. The relay saw the
    whole handshake in plaintext yet holds neither the secret nor ``K``, and replaying the captured ``hello`` on its own
    connection to the real server fails as well. Control: a transparent TCP relay (TLS end-to-end) authenticates."""
    tls = _tls(pki)
    listeners = [
        {"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": tls},
        {"url": "wss://127.0.0.1:0/qgw", "exposure": "lan", "tls": tls},
    ]
    real_fp, rogue_fp = _fp(pki, pki.server_a_cert), _fp(pki, pki.rogue_server_cert)
    victim_trust = TlsClientSettings(ca_file=str(pki.rogue_ca_cert))
    async with NbHarness(tmp_path, listeners=listeners, northbound=RELAXED) as h:
        secret = h.secret(SID)
        for i, (scheme, alpn, path) in enumerate((("tls", NB_ALPN_TLS, ""), ("wss", "http/1.1", "/qgw"))):
            front = _server_ctx(pki.rogue_server_cert, pki.rogue_server_key, alpn)
            async with _Relay(_port(h, i), front=front, back=pki.client_context(alpn=(alpn,))) as mitm:
                victim = h.client(url=f"{scheme}://127.0.0.1:{mitm.port}{path}", tls=victim_trust)
                await victim.connect()
                assert victim.challenge is not None and victim.challenge["cb_type"] == CERT_CB
                assert victim.server_cb_data() == rogue_fp != real_fp
                s = h.session_for(victim)  # the challenge (and its nonce) came unchanged from the real server
                assert s is not None and s.security.cb_type == CERT_CB and s.security.cb_candidates == (real_fp,)
                hello = victim.send_hello(SID, secret)
                (f,) = await _rejected(h, [victim])
                assert f.e == AUTH_FAILED_E and s.close_reason == "auth_fail"
                assert _fails(h, "proof") == 2 * i + 1 and SID not in h.hub.active
                frame = victim.hello_frame(hello)
                if scheme == "tls":
                    assert _LEN.pack(len(frame)) + frame in mitm.seen  # relayed byte for byte
                assert victim.challenge["server_nonce"].encode() in mitm.seen  # the attacker reads the plaintext
                assert _leaks([bytes(mitm.seen)], [secret]) == []
                replay = h.client(i, tls=_ca(pki))
                await replay.connect()
                replay.send_raw(frame)
                (f2,) = await _rejected(h, [replay])
                assert f2.e == AUTH_FAILED_E and _fails(h, "proof") == 2 * i + 2
        assert SID not in h.hub.active and _fails(h) == _fails(h, "proof") == 4
        async with _Relay(_port(h, 0)) as transparent:
            ok = h.client(url=f"tls://127.0.0.1:{transparent.port}", tls=_ca(pki))
            await ok.connect()
            assert ok.server_cb_data() == real_fp
            await ok.handshake(SID, secret)
            assert (await ok.rpc("sys.ping")).e is None and SID in h.hub.active


# ============================================================================================ T-NB-SEC-06


async def test_nb_sec_06_mitm_downgrading_cb_type_to_none_fails(tmp_path: Path, pki: PkiMaterial) -> None:
    """T-NB-SEC-06: a man in the middle terminating the victim's TLS with its own certificate rewrites
    ``challenge.cb_type`` to ``none`` — in front of a direct ``tls`` and ``wss`` listener and in front of the trusted
    TLS edge of a proxied ``ws`` listener whose ``proxy.cert_files`` list two edge certificates. The victim (an
    ``allow_none`` client) proves over ``cb_type=none`` and empty ``cb_data``; the server keeps its own ``cb_type``
    and candidates → ``E_AUTH_FAILED`` (``proof``). Control: the same edge, rotated to the second certificate of the
    overlap and not tampered with, authenticates the visitor with its certificate binding."""
    tls = _tls(pki)
    listeners = [
        {"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": tls},
        {"url": "wss://127.0.0.1:0/qgw", "exposure": "lan", "tls": tls},
        _proxy_listener(cert_files=[str(pki.server_a_cert), str(pki.server_b_cert)]),
    ]
    edge_fps = (_fp(pki, pki.server_a_cert), _fp(pki, pki.server_b_cert))
    victim_trust = TlsClientSettings(ca_file=str(pki.rogue_ca_cert))
    async with NbHarness(tmp_path, listeners=listeners, northbound=RELAXED) as h:
        secret = h.secret(SID)
        async with _edge(h, 2, pki.server_a_cert, pki.server_a_key) as edge:
            legs = (
                ("tls", _port(h, 0), NB_ALPN_TLS, "", "lp", edge_fps[:1]),
                ("wss", _port(h, 1), "http/1.1", "/qgw", "ws", edge_fps[:1]),
                ("wss", edge.port, "http/1.1", "/qgw", "ws", edge_fps),
            )
            for i, (scheme, upstream, alpn, path, framing, candidates) in enumerate(legs):
                mitm_relay = _Relay(
                    upstream,
                    front=_server_ctx(pki.rogue_server_cert, pki.rogue_server_key, alpn),
                    back=pki.client_context(alpn=(alpn,)),
                    tamper={"challenge": _downgrade_cb},
                    framing=framing,
                )
                async with mitm_relay as mitm:
                    victim = h.client(url=f"{scheme}://127.0.0.1:{mitm.port}{path}", tls=victim_trust)
                    await victim.connect()
                    assert [(t, b["cb_type"], a["cb_type"]) for t, b, a in mitm.tampered] == [
                        ("challenge", CERT_CB, "none")
                    ]
                    assert victim.challenge is not None and victim.challenge["cb_type"] == "none"
                    assert victim.server_cb_data() == b""
                    s = h.session_for(victim)
                    assert s is not None and s.security.cb_type == CERT_CB and s.security.cb_candidates == candidates
                    victim.send_hello(SID, secret)
                    (f,) = await _rejected(h, [victim])
                    assert f.e == AUTH_FAILED_E and _fails(h, "proof") == i + 1 and SID not in h.hub.active
        assert _source_failures(h, VISITOR_A, "remote") == 1
        async with _edge(h, 2, pki.server_b_cert, pki.server_b_key) as rotated:
            ok = h.client(url=f"wss://127.0.0.1:{rotated.port}/qgw", tls=_ca(pki))
            await ok.connect()
            assert ok.challenge is not None and ok.challenge["cb_type"] == CERT_CB
            assert ok.server_cb_data() == edge_fps[1]
            await ok.handshake(SID, secret)
            sec = h.hub.active[SID].security
            assert sec.proxied and sec.effective_ip == VISITOR_A and _fails(h) == 3
            assert (await ok.rpc("sys.ping")).e is None


# ============================================================================================ T-NB-SEC-07


async def test_nb_sec_07_proxy_cert_rotation_overlap_binds_matching_candidate(tmp_path: Path, pki: PkiMaterial) -> None:
    """T-NB-SEC-07: a proxied ``ws`` listener lists the old and the new edge certificate in ``proxy.cert_files``
    (rotation overlap). ``GatewayClient`` (``channel_binding=required``) reaches ``LIVE`` through the same-host TLS
    edge serving either certificate; recomputing the transcripts from the captured handshake shows that both the
    client ``proof`` and the received ``server_proof`` verify only for the candidate the client actually saw (``T_s``
    binds ``SHA-256(T_c*)`` of the matching candidate). An edge certificate outside the list is refused
    (``E_AUTH_FAILED``; the SDK backs off with ``auth_fail:E_AUTH_FAILED``)."""
    other_cert, other_key = pki.issue_server(tmp_path, "qgw-edge-c")
    listeners = [_proxy_listener(cert_files=[str(pki.server_a_cert), str(pki.server_b_cert)])]
    candidates = {"A": _fp(pki, pki.server_a_cert), "B": _fp(pki, pki.server_b_cert)}
    async with NbHarness(tmp_path, listeners=listeners, northbound=RELAXED) as h:
        secret = h.secret(SID)
        key = nb_auth.derive_key(secret)
        edges = (("A", pki.server_a_cert, pki.server_a_key), ("B", pki.server_b_cert, pki.server_b_key))
        for name, cert, cert_key in edges:
            cap = WireCapture()
            async with _edge(h, 0, cert, cert_key) as edge:
                cli = GatewayClient(
                    f"wss://127.0.0.1:{edge.port}/qgw",
                    SID,
                    secret,
                    accounts=[STOCK],
                    tls=SdkTls(ca_file=str(pki.ca_cert)),
                    _hooks=ClientHooks(transport_factory=_sdk_transport(cap)),
                )
                await cli.start()
                try:
                    await asyncio.wait_for(cli.wait_ready(), 5.0)
                    await cli.sys_ping()
                    s = h.hub.active[SID]
                    assert s.security.proxied and s.security.effective_ip == VISITOR_A
                    assert s.security.cb_type == CERT_CB and s.security.cb_candidates == tuple(candidates.values())
                finally:
                    await cli.close()
                await h.wait_until(lambda: SID not in h.hub.active)
            challenge, hello, ack = _handshake_of(cap)
            assert challenge["cb_type"] == CERT_CB
            proof, server_proof = (nb_auth.b64url_decode_32(x) for x in (hello["proof"], ack["server_proof"]))
            transcripts = {n: _t_c(challenge, hello, cb) for n, cb in candidates.items()}
            client_bound = [n for n, t_c in transcripts.items() if nb_auth.client_proof(key, t_c) == proof]
            server_bound = [n for n, t_c in transcripts.items() if _server_proof(key, t_c, ack) == server_proof]
            assert client_bound == server_bound == [name]

        async with _edge(h, 0, other_cert, other_key) as stranger:
            cli = GatewayClient(
                f"wss://127.0.0.1:{stranger.port}/qgw",
                SID,
                secret,
                accounts=[STOCK],
                tls=SdkTls(ca_file=str(pki.ca_cert)),
                clock=FakeClock(),
            )
            await cli.start()
            try:
                await h.wait_until(lambda: _fails(h, "proof") == 1)
                h.advance_steps(600)
                await wait_until(lambda: cli.state is ClientState.BACKOFF)
                assert cli.state_detail == f"auth_fail:{E_AUTH_FAILED}" and cli.stats.sessions == 0
            finally:
                await cli.close()
        assert SID not in h.hub.active and _fails(h) == 1


# ============================================================================================ T-NB-SEC-08

PROTECTED_ACK_FIELDS: dict[str, Any] = {
    "session_id": "s-0123456789abcdef",
    "codec": "json",
    "gateway_id": "qgw-evil",
    "seq_epoch": "db-" + "e" * 32,
    "accounts": [CREDIT, STOCK],
    "can_trade": False,
    "observe_all": True,
    "hb_interval_ms": 60000,
    "hb_timeout_ms": 120000,
    "max_frame_bytes": 2 * 1048576,
    "server_proof": nb_auth.b64url_encode(bytes(32)),
}


async def test_nb_sec_08_allow_none_tampered_hello_ack_rejected_by_sdk(tmp_path: Path, pki: PkiMaterial) -> None:
    """T-NB-SEC-08: behind an edge whose certificate cannot be bound (proxied ``ws`` listener without
    ``proxy.cert_files`` → ``cb_type=none``; SDK ``channel_binding=allow_none``), a forwarder after the TLS termination
    point rewrites one protected ``hello_ack`` field per attempt — ``session_id``, ``codec``, ``gateway_id``,
    ``seq_epoch``, ``accounts``, ``can_trade``, ``observe_all``, ``hb_interval_ms``, ``hb_timeout_ms``,
    ``max_frame_bytes`` or ``server_proof`` itself. ``GatewayClient`` rejects every one (``server_auth_failed``, never
    ``REPLAYING``, no session) and persists neither the forged nor the real epoch. Controls: the untouched relay and a
    rewritten ``server_us`` (display only, not covered) reach ``LIVE`` and persist the gateway's epoch."""
    listeners = [_proxy_listener()]
    async with NbHarness(tmp_path, listeners=listeners, northbound=RELAXED) as h:
        secret = h.secret(SID)
        epoch = h.svc.seq_epoch
        cases: list[tuple[str, Any]] = [*PROTECTED_ACK_FIELDS.items(), ("server_us", 1), ("untouched", None)]
        for field, value in cases:
            tamper: dict[str, Tamper] = {}
            if value is not None:
                tamper["hello_ack"] = lambda p, field=field, value=value: {**p, field: value}
            store = tmp_path / f"seq08-{field}.json"
            seen: list[ClientState] = []
            async with _edge(h, 0, pki.server_a_cert, pki.server_a_key, tamper=tamper) as relay:
                cli = GatewayClient(
                    f"wss://127.0.0.1:{relay.port}/qgw",
                    SID,
                    secret,
                    accounts=[STOCK],
                    tls=SdkTls(ca_file=str(pki.ca_cert)),
                    channel_binding="allow_none",
                    seq_store_path=str(store),
                    client_instance_id="sec08-instance",
                    clock=FakeClock(),
                    handlers=_states(seen),
                )
                await cli.start()
                try:
                    if field in PROTECTED_ACK_FIELDS:
                        await wait_until(lambda relay=relay: relay.tampered != [])
                        ((t, before, after),) = relay.tampered
                        assert t == "hello_ack" and before[field] != after[field] == value, (field, before)
                        assert before["seq_epoch"] == epoch and before["gateway_id"] == "qgw-test"
                        await wait_until(lambda cli=cli: cli.state is ClientState.BACKOFF)
                        assert cli.state_detail == "server_auth_failed", (field, cli.state_detail)
                        assert ClientState.REPLAYING not in seen and cli.stats.sessions == 0, field
                    else:
                        await asyncio.wait_for(cli.wait_ready(), 5.0)
                        await cli.sys_ping()
                        assert [x[0] for x in relay.tampered] == (["hello_ack"] if field == "server_us" else [])
                finally:
                    await cli.close()
                await h.wait_until(lambda: SID not in h.hub.active)
            text = _store_text(store)
            assert "db-" + "e" * 32 not in text
            assert (epoch in text) == (field not in PROTECTED_ACK_FIELDS), (field, text)


# ============================================================================================ T-NB-SEC-09


async def test_nb_sec_09_failure_ban_locks_out_source_agent_link_unaffected(tmp_path: Path) -> None:
    """T-NB-SEC-09: five consecutive wrong proofs from 127.0.0.1 ban that source in the northbound ``local`` pool
    (``AUTH_FAIL_BAN{listener: northbound, pool: local}``): even the right secret is then closed at accept, until
    ``ban_s`` has elapsed. The Agent link on the same host is unaffected: it stays up and keeps serving the requests
    of an already established strategy session, an Agent reconnect from the banned address is admitted and orders of
    that session reach the new link."""
    async with NbHarness(tmp_path, strategies={SID: {}, "beta": {}}) as h:
        local = h.hub.pools["local"]
        beta = await h.connect("beta")
        for k in range(5):
            assert not local.is_banned("127.0.0.1")
            f = await _guess(h, h.client(), SID, secret_for(f"guess-{k}"))
            assert f.e == AUTH_FAILED_E
        assert local.is_banned("127.0.0.1") and _fails(h, "proof") == 5
        (ban,) = _alerts(h, "AUTH_FAIL_BAN")
        assert ban.data["listener"] == "northbound" and ban.data["pool"] == "local"
        blocked = h.client()
        await blocked.connect(wait_challenge=False)
        await blocked.wait_closed()
        assert blocked.frames == [] and h.metric("nb_conn_rejected_total{pool=local,reason=banned}") == 1
        await h.wait_until(lambda: h.hub.sessions() == [h.hub.active["beta"]])

        agent = h.agent
        assert agent is not None and not agent.disconnected.is_set()
        link = h.svc._app.agents.current_link("htsc-01")
        AgentScript(agent)  # canned reference-data replies
        f = await beta.rpc("get_market_data", {"symbols": ["600000.SH"], "period": "1d", "count": 10})
        assert f.e is None and [m for _, m, _ in agent.rpc_reqs].count("get_market_data") == 1
        assert h.svc._app.agents.current_link("htsc-01") is link
        agent.close()
        await h.wait_until(agent.disconnected.is_set)
        await h.wait_until(lambda: h.svc._app.agents.current_link("htsc-01") is None)
        h.agent = await connect_ready_agent(h.svc)
        assert (await place(beta, "sec09-1")).e is None
        assert [m for _, m, _ in h.agent.rpc_reqs].count("place_order") == 1
        assert local.is_banned("127.0.0.1") and not h.agent.disconnected.is_set()

        until = local._banned_until["127.0.0.1"]
        h.clock.advance(until - 0.001 - h.clock.mono())
        h.tick()
        late = h.client()
        await late.connect(wait_challenge=False)
        await late.wait_closed()
        assert late.frames == []
        h.clock.advance(until - h.clock.mono())
        h.tick()
        again = await h.connect(SID)
        assert again.hello_ack is not None and len(_alerts(h, "AUTH_FAIL_BAN")) == 1


# ============================================================================================ T-NB-SEC-10


async def test_nb_sec_10_ban_behind_trusted_proxy_isolates_one_visitor(tmp_path: Path) -> None:
    """T-NB-SEC-10: behind the trusted local proxy, visitor A's five wrong proofs ban A's effective IP in the
    ``remote`` pool; A is then turned away by the proxy pipeline (403 before any 101). Visitor B's established
    session continues, a new visitor C through the same proxy authenticates, and the proxy host itself (127.0.0.1) is
    banned in neither pool — a direct local connection still works."""
    listeners = [{"url": "tcp://127.0.0.1:0"}, _proxy_listener()]
    strategies: dict[str, dict[str, Any]] = {SID: {}, "beta": {}, "gamma": {}}
    async with NbHarness(tmp_path, strategies=strategies, listeners=listeners) as h:
        remote, local = h.hub.pools["remote"], h.hub.pools["local"]
        b = _proxied(h, 1, VISITOR_B)
        await b.connect()
        await b.handshake("beta", h.secret("beta"))
        for k in range(5):
            f = await _guess(h, _proxied(h, 1, VISITOR_A), SID, secret_for(f"guess-{k}"))
            assert f.e == AUTH_FAILED_E
        assert remote.is_banned(VISITOR_A)
        (ban,) = _alerts(h, "AUTH_FAIL_BAN")
        assert ban.data["listener"] == "northbound" and ban.data["pool"] == "remote"
        assert not any(p.is_banned("127.0.0.1") for p in (remote, local))
        assert not remote.is_banned(VISITOR_B) and not remote.is_banned(VISITOR_C)
        before = len(h.hub.sessions())
        up = await _raw_upgrade(_port(h, 1), xff=(VISITOR_A,))
        assert up.status == 403 and up.head == http_error_response(403)
        assert await _until_closed(up.reader) == b""
        await up.close()
        assert h.metric("nb_proxy_reject_total{reason=banned}") == 1 and len(h.hub.sessions()) == before
        c = _proxied(h, 1, VISITOR_C)
        await c.connect()
        await c.handshake("gamma", h.secret("gamma"))
        assert h.hub.active["gamma"].security.effective_ip == VISITOR_C
        assert (await b.rpc("sys.ping")).e is None and h.hub.active["beta"].security.effective_ip == VISITOR_B
        d = await h.connect(SID, listener=0)
        assert d.hello_ack is not None and h.hub.active[SID].peer.limiter_key == "127.0.0.1"
        assert _source_failures(h, "127.0.0.1", "local") == _source_failures(h, "127.0.0.1", "remote") == 0


# ============================================================================================ T-NB-SEC-11


async def test_nb_sec_11_leaked_secret_without_pinned_cert_fails_on_every_path(
    tmp_path: Path, pki: PkiMaterial
) -> None:
    """T-NB-SEC-11: an attacker holding the secret of a strategy pinned to a client certificate tries one-way TLS, an
    mTLS listener with another (CA-valid) client certificate, the local IPC listener and the trusted proxy. Every
    attempt gets ``auth_fail{E_AUTH_FAILED}`` identical (except ``ts_us``) to a wrong-secret attempt on the same path,
    after the same 200–500 ms delay, and is counted against that path's source (``pin``): the attacker cannot even
    learn that the leaked secret is right. Control: the pinned certificate over mTLS authenticates."""
    ipc = _Ipc(tmp_path)
    tls = _tls(pki)
    listeners = [
        {"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": tls},
        {"url": "tls://127.0.0.1:0", "exposure": "lan",
         "tls": {**tls, "client_auth": "optional", "client_ca_file": str(pki.ca_cert)}},
        ipc.listener,
        _proxy_listener(),
    ]  # fmt: skip
    pinned_fp = pki.fingerprint(pki.client_ok_cert)
    other_cert, other_key = pki.issue_client(tmp_path, "qgw-client-other")
    strategies = {"pinned": {"tls_client_cert_sha256": [pinned_fp]}}
    async with NbHarness(tmp_path, strategies=strategies, listeners=listeners, server_factory=ipc.factory()) as h:
        secret = h.secret("pinned")
        paths: dict[str, Callable[[], NbTestClient]] = {
            "tls_one_way": lambda: h.client(0, tls=_ca(pki)),
            "mtls_other_cert": lambda: h.client(1, tls=_ca(pki, other_cert, other_key)),
            "ipc": lambda: ipc.client(h, 2),
            "proxy": lambda: _proxied(h, 3, VISITOR_A),
        }
        pairs: dict[str, tuple[NbTestClient, NbTestClient]] = {}
        for name, make in paths.items():
            leaked, wrong = make(), make()
            for cli, attempt in ((leaked, secret), (wrong, secret_for("not-the-secret"))):
                await cli.connect()
                cli.send_hello("pinned", attempt)
            pairs[name] = (leaked, wrong)
        everyone = [c for pair in pairs.values() for c in pair]
        for c in everyone:
            await h.wait_state(c, NbState.PREAUTH_FAIL_DELAY)
        for c in everyone:
            s = h.session_for(c)
            assert s is not None and s.fail_at is not None and s.t_hello is not None
            assert 0.2 <= s.fail_at - s.t_hello <= 0.5
        frames = dict(zip(everyone, await _rejected(h, everyone), strict=True))
        for name, (leaked, wrong) in pairs.items():
            assert frames[leaked].e == frames[wrong].e == AUTH_FAILED_E, name
            assert _without_ts(frames[leaked].raw) == _without_ts(frames[wrong].raw), name
        assert _fails(h, "pin") == 4 and _fails(h, "proof") == 4 and "pinned" not in h.hub.active
        assert _source_failures(h, "127.0.0.1", "remote") == 4
        assert _source_failures(h, ipc.key, "local") == 2
        assert _source_failures(h, VISITOR_A, "remote") == 2
        good = await h.connect("pinned", listener=1, tls=_ca(pki, pki.client_ok_cert, pki.client_ok_key))
        assert good.hello_ack is not None and h.hub.active["pinned"].security.client_cert_sha256 == pinned_fp


# ============================================================================================ T-NB-SEC-12


async def test_nb_sec_12_slow_tls_upgrade_and_hello_closed_at_unified_deadline(
    tmp_path: Path, pki: PkiMaterial
) -> None:
    """T-NB-SEC-12: three slow-loris connections accepted at the same instant — a TLS handshake trickling its
    ClientHello, a ``wss`` connection trickling its upgrade request, a TLS session trickling its ``hello`` frame —
    each keep making progress but are all still open 1 ms before ``accept + auth_timeout_ms`` and all closed exactly
    at it (no 101, no ``auth_fail``), each counted once (``tls timeout``, ``ws upgrade timeout``, ``auth timeout``):
    three failures for the source, the ``remote`` pre-auth slots released, never counted again."""
    tls = _tls(pki)
    listeners = [
        {"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": tls},
        {"url": "wss://127.0.0.1:0/qgw", "exposure": "lan", "tls": tls},
    ]
    async with NbHarness(tmp_path, listeners=listeners) as h:
        tls_srv, wss_srv = (h.hub.listeners[i].srv for i in (0, 1))
        assert isinstance(tls_srv, TcpServerTransport) and isinstance(wss_srv, TcpServerTransport)
        remote = h.hub.pools["remote"]
        t0 = h.clock.mono()
        deadline = t0 + h.hub.auth_timeout_s
        client_hello = _client_hello(pki)

        r1, w1 = await asyncio.open_connection("127.0.0.1", _port(h, 0))
        w1.write(client_hello[:20])
        await h.wait_until(lambda: tls_srv.inflight_handshakes == 1)
        r2, w2 = await _tls_open(_port(h, 1), pki.client_context(alpn=("http/1.1",)))
        w2.write(b"GET /qgw HTTP/1.1\r\n")
        await h.wait_until(lambda: wss_srv.session_count == 1)
        r3, w3 = await _tls_open(_port(h, 0), pki.client_context())
        assert decode_envelope(await _read_lp(r3))[0].t == "challenge"
        w3.write(_LEN.pack(600) + b'{"v":1,')
        (s3,) = _sessions_in(h, NbState.PREAUTH)
        assert s3.deadline == pytest.approx(deadline) and remote.preauth_connections == 3

        for step in range(1, 5):
            h.clock.advance(t0 + step - h.clock.mono())
            h.tick()
            w1.write(client_hello[10 + 10 * step : 20 + 10 * step])
            w2.write(f"X-Slow-{step}: 1\r\n".encode())
            w3.write(b' "t":"hello",')
            await h.settle()
        h.clock.advance(deadline - 0.001 - h.clock.mono())
        h.tick()
        await h.settle()
        assert tls_srv.inflight_handshakes == 1 and wss_srv.session_count == 1 and s3.state is NbState.PREAUTH
        assert remote.preauth_connections == 3 and _source_failures(h, "127.0.0.1", "remote") == 0

        h.clock.advance(deadline - h.clock.mono())
        h.tick()
        assert [await _until_closed(r) for r in (r1, r2, r3)] == [b"", b"", b""]
        assert s3.state is NbState.CLOSED and s3.close_reason == "auth_timeout"
        counts = {
            "tls": h.metric("nb_tls_handshake_fail_total{kind=timeout}"),
            "upgrade": h.metric("nb_ws_upgrade_fail_total{status=timeout}"),
            "hello": _fails(h, "timeout"),
        }
        assert counts == {"tls": 1, "upgrade": 1, "hello": 1} and _fails(h) == 1
        assert _source_failures(h, "127.0.0.1", "remote") == 3
        h.advance_steps(3000)
        await h.settle()
        assert _source_failures(h, "127.0.0.1", "remote") == 3 and _fails(h) == 1
        assert h.metric("nb_tls_handshake_fail_total{kind=timeout}") == 1
        assert h.metric("nb_ws_upgrade_fail_total{status=timeout}") == 1
        await h.wait_until(lambda: remote.preauth_connections == 0 and remote.total_connections == 0)
        assert tls_srv.inflight_handshakes == 0 and wss_srv.session_count == 0 and h.hub.sessions() == []
        for w in (w1, w2, w3):
            w.close()


# ============================================================================================ T-NB-SEC-13


async def _open_preauth(
    h: NbHarness, listener: int, scheme: str, pki: PkiMaterial
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    """Raw connection (TLS / WS upgrade done as needed) that has consumed its ``challenge``."""
    url = h.url(listener)
    if scheme == "unix":
        reader, writer = await asyncio.open_unix_connection(url[len("unix://") :])
    elif scheme in ("tls", "wss"):
        alpn = NB_ALPN_TLS if scheme == "tls" else "http/1.1"
        reader, writer = await _tls_open(port_of(url), pki.client_context(alpn=(alpn,)))
    else:
        reader, writer = await asyncio.open_connection("127.0.0.1", port_of(url))
    if scheme in ("ws", "wss"):
        writer.write(_upgrade_request(port_of(url)))
        assert (await reader.readuntil(b"\r\n\r\n")).startswith(b"HTTP/1.1 101 ")
        payload, _wire = await _read_ws_frame(reader)
    else:
        payload = await _read_lp(reader)
    assert decode_envelope(payload)[0].t == "challenge"
    return reader, writer


async def _peak_growth(action: Callable[[], Awaitable[None]]) -> int:
    """Peak traced Python allocation growth (bytes) while ``action`` runs."""
    started = not tracemalloc.is_tracing()
    if started:
        tracemalloc.start()
    try:
        tracemalloc.reset_peak()
        base, _ = tracemalloc.get_traced_memory()
        await action()
        _, peak = tracemalloc.get_traced_memory()
    finally:
        if started:
            tracemalloc.stop()
    return peak - base


async def test_nb_sec_13_preauth_oversize_frame_closed_without_allocation(tmp_path: Path, pki: PkiMaterial) -> None:
    """T-NB-SEC-13: before authentication a frame announcing more than ``preauth_max_frame_bytes`` (cap + 1, the
    post-auth ``max_frame_bytes``, 4 GiB−1 / 2^40) on ``tcp``, ``unix``, ``tls``, ``ws`` and ``wss`` is refused on the
    header alone: the connection closes at once (FakeClock never moves) without ``auth_fail`` (WS: Close 1009), the
    source is charged one ``bad_frame`` failure. Streaming 8 MiB behind a 4 GiB / 2^40 header grows the traced heap by
    far less than 2 MiB: nothing proportional to the announced length is allocated or buffered."""
    tls = _tls(pki)
    legs: list[tuple[str, dict[str, Any]]] = [
        ("tcp", {"url": "tcp://127.0.0.1:0"}),
        ("ws", {"url": "ws://127.0.0.1:0/qgw"}),
        ("tls", {"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": tls}),
        ("wss", {"url": "wss://127.0.0.1:0/qgw", "exposure": "lan", "tls": tls}),
    ]
    if sys.platform != "win32":
        legs.append(("unix", {"url": f"unix://{(tmp_path / 'nb.sock').as_posix()}"}))
    async with NbHarness(tmp_path, listeners=[lc for _, lc in legs], northbound=RELAXED) as h:
        cap, post = h.hub.nb_cfg.preauth_max_frame_bytes, h.hub.nb_cfg.max_frame_bytes
        assert cap < post
        t0 = h.clock.mono()
        n = 0
        for i, (scheme, _lc) in enumerate(legs):
            ws = scheme in ("ws", "wss")
            for claimed in (cap + 1, post, (1 << 40) if ws else 0xFFFFFFFF):
                reader, writer = await _open_preauth(h, i, scheme, pki)
                (s,) = _sessions_in(h, NbState.PREAUTH)
                writer.write((_ws_header(claimed) if ws else _LEN.pack(claimed)) + b"\x00" * 1024)
                tail = await _until_closed(reader)
                writer.close()
                assert tail == (CLOSE_TOO_BIG if ws else b""), (scheme, claimed, tail[:40])
                n += 1
                await h.wait_until(lambda n=n: _fails(h, "bad_frame") == n)
                assert s.state is NbState.CLOSED and _sessions_in(h, NbState.PREAUTH) == []
        assert h.clock.mono() == t0 and _fails(h) == n
        assert _source_failures(h, "127.0.0.1", "local") == 6 and _source_failures(h, "127.0.0.1", "remote") == 6
        if sys.platform != "win32":
            assert _source_failures(h, f"unix:pid={os.getpid()}", "local") == 3

        body = bytes(8 * _MIB)
        for scheme, i, header in (("tcp", 0, _LEN.pack(0xFFFFFFFF)), ("ws", 1, _ws_header(1 << 40))):
            conn = await _RawConn.preauth(_port(h, i), ws=scheme == "ws")
            growth = await _peak_growth(lambda conn=conn, header=header: conn.flood(header, memoryview(body)))
            n += 1
            await h.wait_until(lambda n=n: _fails(h, "bad_frame") == n)
            assert growth < 2 * _MIB, (scheme, growth)
        await h.wait_until(lambda: all(p.preauth_connections == 0 for p in h.hub.pools.values()))


# ============================================================================================ T-NB-SEC-14


async def test_nb_sec_14_full_remote_pool_never_blocks_local_reconnect(tmp_path: Path, pki: PkiMaterial) -> None:
    """T-NB-SEC-14: 32 slow remote connections (16 TLS sessions that never send ``hello``, 16 ``wss`` connections
    that never send their upgrade) exhaust the ``remote`` pre-auth pool — a 33rd remote connection on a third
    listener is refused (``max_preauth``). A ``cancel_on_disconnect`` strategy on the local IPC listener loses its
    connection and reconnects 1 s later through the independent ``local`` pool while the remote pool stays full past
    the grace deadline: no disconnect-cancel is decided, its open order is untouched and the Agent sees no cancel."""
    ipc = _Ipc(tmp_path)
    tls = _tls(pki)
    listeners = [
        ipc.listener,
        {"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": tls},
        {"url": "wss://127.0.0.1:0/qgw", "exposure": "lan", "tls": tls},
        {"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": tls},
    ]
    strategies = {SID: {"cancel_on_disconnect": True, "disconnect_grace_ms": 3000}}
    nb = {"limits": {"remote": {"max_connections_per_source": 64}}}  # 32 attackers share one test address
    async with NbHarness(
        tmp_path, strategies=strategies, listeners=listeners, northbound=nb, server_factory=ipc.factory()
    ) as h:
        remote = h.hub.pools["remote"]
        secret = h.secret(SID)
        local = ipc.client(h, 0)
        await local.connect()
        await local.handshake(SID, secret)
        placed = await place(local, "sec14-1")
        assert placed.e is None
        order = placed.p["order"]

        slow_tls = [h.client(1, tls=_ca(pki)) for _ in range(16)]
        await asyncio.gather(*(c.connect(5.0) for c in slow_tls))
        slow_wss = [await _tls_open(_port(h, 2), pki.client_context(alpn=("http/1.1",))) for _ in range(16)]
        wss_srv = h.hub.listeners[2].srv
        assert isinstance(wss_srv, TcpServerTransport)
        await h.wait_until(lambda: wss_srv.session_count == 16)
        assert remote.preauth_connections == remote.max_preauth == 32
        await _refused(h.client(3, tls=_ca(pki)))
        assert h.metric("nb_conn_rejected_total{pool=remote,reason=max_preauth}") == 1

        local.close()
        await h.wait_until(lambda: SID not in h.hub.active)
        timer = h.hub.policy.timer(SID)
        assert timer is not None and timer.kind == "disconnect"
        h.advance(1000)
        again = ipc.client(h, 0)
        await again.connect()
        await again.handshake(SID, secret, client_instance_id="inst-00000002")
        assert h.hub.policy.timer(SID) is None and remote.preauth_connections == 32
        h.advance_steps(2500)  # beyond the original grace deadline; the remote pool is still exhausted
        assert h.clock.mono() > timer.deadline and remote.preauth_connections == 32
        assert list(h.hub.policy.decisions) == [] and _alerts(h, "STRATEGY_DISCONNECT_CANCEL") == []
        assert h.agent is not None and [m for _, m, _ in h.agent.rpc_reqs if m == "cancel_order"] == []
        f = await again.rpc("get_order", {"order_uid": order["order_uid"]})
        assert f.e is None and f.p["order"]["state"] not in ("CANCEL_PENDING", "CANCELLED")
        assert all(not c.closed for c in slow_tls)
        for _r, w in slow_wss:
            w.close()


# ============================================================================================ T-NB-SEC-15


async def test_nb_sec_15_ipv6_rotation_inside_one_slash64_shares_caps_and_ban(tmp_path: Path) -> None:
    """T-NB-SEC-15: (``::1``-only host, so the visitors' IPv6 addresses arrive through the trusted proxy) an attacker
    rotating addresses inside one ``/64`` shares one admission bucket: 8 concurrent addresses fill the per-source cap
    and the 9th gets 503; failures from five different addresses ban the whole ``/64`` (a never-seen address is 403,
    ``AUTH_FAIL_BAN``). ``allowed_ips`` still matches the exact 128-bit address, neighbouring ``/64`` s are unaffected
    and the established session inside the banned bucket is not cut."""
    listeners = [{"url": "tcp://127.0.0.1:0"}, _proxy_listener()]
    strategies: dict[str, dict[str, Any]] = {SID: {}, "v6pin": {"allowed_ips": ["2001:db8:1:2::7/128"]}}
    net = "2001:db8:1:2::/64"
    async with NbHarness(tmp_path, strategies=strategies, listeners=listeners) as h:
        remote = h.hub.pools["remote"]
        port = _port(h, 1)
        rotating = [_proxied(h, 1, f"2001:db8:1:2::{k:x}") for k in range(1, 9)]
        for c in rotating:
            await c.connect()
        assert remote.source_count(net) == 8
        up = await _raw_upgrade(port, xff=("2001:db8:1:2:ffff:ffff:ffff:fffe",))
        assert up.status == 503
        await up.close()
        neighbour = await _raw_upgrade(port, xff=("2001:db8:1:3::1",))
        assert neighbour.status == 101
        await neighbour.close()
        assert h.metric("nb_proxy_reject_total{reason=max_per_source}") == 1
        for c in rotating:
            c.close()
        await h.wait_until(lambda: remote.source_count(net) == 0)

        pinned = _proxied(h, 1, "2001:db8:1:2::7")
        await pinned.connect()
        await pinned.handshake("v6pin", h.secret("v6pin"))
        s = h.hub.active["v6pin"]
        assert s.security.effective_ip == "2001:db8:1:2::7" and s.peer.limiter_key == net
        f = await _guess(h, _proxied(h, 1, "2001:db8:1:2::8"), "v6pin", h.secret("v6pin"))
        assert f.e == AUTH_FAILED_E and _fails(h, "ip") == 1

        guessers = [_proxied(h, 1, f"2001:db8:1:2::{k:x}") for k in range(0x11, 0x15)]
        for g in guessers:
            await g.connect()
            g.send_hello(SID, secret_for("guess"))
        assert all(f.e == AUTH_FAILED_E for f in await _rejected(h, guessers))
        assert remote.is_banned("2001:db8:1:2::abcd") and not remote.is_banned("2001:db8:1:3::1")
        (ban,) = _alerts(h, "AUTH_FAIL_BAN")
        assert ban.data["pool"] == "remote"
        blocked = await _raw_upgrade(port, xff=("2001:db8:1:2::99",))
        assert blocked.status == 403
        await blocked.close()
        assert h.metric("nb_proxy_reject_total{reason=banned}") == 1
        other = _proxied(h, 1, "2001:db8:1:3::5")
        await other.connect()
        await other.handshake(SID, h.secret(SID))
        assert h.hub.active[SID].peer.limiter_key == "2001:db8:1:3::/64"
        v4 = _proxied(h, 1, VISITOR_B)
        await v4.connect()
        assert v4.challenge is not None
        assert (await pinned.rpc("sys.ping")).e is None


# ============================================================================================ T-NB-SEC-16


async def test_nb_sec_16_same_host_xff_forgery_without_proxy_secret_is_403(tmp_path: Path) -> None:
    """T-NB-SEC-16: a same-host process (peer 127.0.0.1, inside ``proxy.trusted``) forges ``X-Forwarded-For`` to pose
    as an allowed visitor — without the proxy secret, with a guessed one, with the leaked *strategy* secret, or via
    ``Forwarded``/``X-Real-IP``: every upgrade is a fixed-shape 403 (never echoing a header), no hub session or
    challenge, no failure charged to anybody, one throttled ``NB_PROXY_SECRET_MISMATCH``. Its fallback, the local
    listener with the leaked secret, is matched against its true address and fails (``ip``). The real edge works."""
    listeners = [{"url": "tcp://127.0.0.1:0"}, _proxy_listener()]
    strategies = {"edge": {"allowed_ips": ["203.0.113.0/24"]}}
    async with NbHarness(tmp_path, strategies=strategies, listeners=listeners) as h:
        port = _port(h, 1)
        leaked = h.secret("edge")
        guessed = secret_for("guessed-proxy-secret")
        attempts: list[tuple[str | None, tuple[str, ...], tuple[tuple[str, str], ...]]] = [
            (None, (VISITOR_A,), ()),
            (guessed, (VISITOR_A,), ()),
            (leaked, (VISITOR_A,), ()),
            (None, (), (("Forwarded", f"for={VISITOR_A}"), ("X-Real-IP", VISITOR_A))),
        ]
        for secret, xff, extra in attempts:
            up = await _raw_upgrade(port, xff=xff, secret=secret, extra=extra)
            assert up.status == 403 and up.head == http_error_response(403), up.head
            assert await _until_closed(up.reader) == b""
            await up.close()
        assert h.hub.sessions() == []
        assert h.metric("nb_proxy_reject_total{reason=secret}") == len(attempts)
        assert all(p.tracked_failures == 0 for p in h.hub.pools.values())
        assert h.hub.pools["remote"].source_count(VISITOR_A) == 0
        (alert,) = _alerts(h, "NB_PROXY_SECRET_MISMATCH")
        assert _leaks([repr(alert).encode()], [leaked, guessed, PROXY_SECRET]) == []

        f = await _guess(h, h.client(0), "edge", leaked)
        assert f.e == AUTH_FAILED_E and _fails(h, "ip") == 1 and _fails(h) == 1
        edge = _proxied(h, 1, VISITOR_A)
        await edge.connect()
        await edge.handshake("edge", leaked)
        sec = h.hub.active["edge"].security
        assert sec.proxied and sec.effective_ip == VISITOR_A


# ============================================================================================ T-NB-SEC-17


def test_nb_sec_17_plaintext_non_loopback_listener_refused_before_bind(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """T-NB-SEC-17: a plaintext ``tcp``/``ws`` listener on ``0.0.0.0``, ``::``, a LAN or global address, ``localhost``,
    ``127.1``, IPv4-mapped IPv6, a zoned link-local address or with URL userinfo makes the real ``qmt-gateway`` entry
    exit 2 with one sanitized line before any socket is bound or the service started (no relaxation switch exists);
    the message never repeats the spelled host or the userinfo. Control: the canonical loopback literals load."""
    db = tmp_path / "gw.db"
    hosts = (
        "0.0.0.0", "[::]", "192.168.1.10", "10.20.30.40", "[2001:db8::10]", "localhost", "127.1",
        "[::ffff:127.0.0.1]", "[::ffff:192.168.1.10]", "[fe80::1%eth0]", "[fe80::1%25eth0]", "user:pass@127.0.0.1",
    )  # fmt: skip
    distinctive = ("192.168.1.10", "10.20.30.40", "2001:db8::10", "localhost", "fe80::1", "eth0", "pass")
    for scheme, path in (("tcp", ""), ("ws", "/qgw")):
        for host in hosts:
            text = config_yaml(db, listeners=[{"url": f"{scheme}://{host}:7299{path}"}])
            _entry_refuses(tmp_path, capsys, text, never=[d for d in distinctive if d in host])
    for url in ("tcp://127.0.0.1:7299", "tcp://[::1]:7299", "ws://127.0.0.2:7299/qgw"):
        cfg = load_config_text(config_yaml(db, listeners=[{"url": url}]), env={})
        assert cfg.northbound is not None and cfg.northbound.listeners[0].effective_exposure() == "local"
    asyncio.run(_embedded_plaintext_refusals(tmp_path / "embedded.db"))


async def _embedded_plaintext_refusals(db: Path) -> None:
    """The embedded entry ``start_northbound(service, cfg)`` re-validates a programmatically built configuration that
    bypassed ``load_config``, and the hub itself never constructs a plaintext non-loopback listener: both refuse
    before any listener object exists or any socket is bound."""
    good = load_config_text(config_yaml(db, listeners=[{"url": "tcp://127.0.0.1:0"}]), env={})
    nb = good.northbound
    assert nb is not None

    def with_url(url: str) -> GatewayConfig:
        lc = msgspec.structs.replace(nb.listeners[0], url=url)
        return msgspec.structs.replace(good, northbound=msgspec.structs.replace(nb, listeners=[lc]))

    svc = await GatewayService.start(good, clock=FakeClock(), run_ticker=False)
    try:
        for url in ("tcp://0.0.0.0:0", "tcp://[::]:0", "ws://0.0.0.0:0/qgw", "tcp://192.168.1.10:0"):
            bad = with_url(url)
            made: list[Any] = []
            binds: list[Any] = []
            real_bind = socket.socket.bind

            def spy_bind(sock: socket.socket, address: Any, binds: list[Any] = binds) -> None:
                binds.append(address)
                real_bind(sock, address)

            with pytest.MonkeyPatch.context() as mp:
                mp.setattr(socket.socket, "bind", spy_bind)
                with pytest.raises(ConfigError, match="plaintext"):
                    await start_northbound(svc, bad, run_ticker=False)
                hub = NorthboundHub(svc, bad)
                hub.server_factory = lambda *a, made=made, **k: made.append(a) or registry.create_server(*a, **k)
                with pytest.raises(ConfigError, match="plaintext"):
                    hub.build_listeners()
            assert made == [] and hub.listeners == [] and binds == [], url
        # Only the configuration validation knows this one (loopback, so the hub guard would let it bind).
        lc = msgspec.structs.replace(nb.listeners[0], exposure="wan")
        wan = msgspec.structs.replace(good, northbound=msgspec.structs.replace(nb, listeners=[lc]))
        seen: list[Any] = []
        real = socket.socket.bind
        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(socket.socket, "bind", lambda sock, addr: (seen.append(addr), real(sock, addr))[1])
            with pytest.raises(ConfigError, match="always local"):
                await start_northbound(svc, wan, run_ticker=False)
        assert seen == []
    finally:
        await svc.stop()


# ============================================================================================ T-NB-SEC-18


async def test_nb_sec_18_wan_without_mtls_or_tls13_refused(
    tmp_path: Path, pki: PkiMaterial, capsys: pytest.CaptureFixture[str]
) -> None:
    """T-NB-SEC-18: a ``wan`` ``tls``/``wss`` listener without mandatory client certificates (``none``/``optional``)
    or downgraded to ``TLSv1_2`` — or a TLS listener without any ``exposure`` — makes the entry exit 2 before any
    bind (``lan`` may relax them: control). A correct ``wan`` listener then admits only mutually authenticated
    TLS 1.3: no client certificate, a TLS 1.2-only client and a certificate from a foreign CA never reach the hub
    (counted TLS failures); the valid client certificate authenticates over TLS 1.3."""
    db = tmp_path / "gw.db"
    ca = str(pki.ca_cert)
    weak: list[dict[str, Any]] = [
        {},
        {"client_auth": "optional", "client_ca_file": ca},
        {"client_auth": "required", "client_ca_file": ca, "min_version": "TLSv1_2"},
        {"client_auth": "optional", "client_ca_file": ca, "min_version": "TLSv1_2"},
    ]
    for scheme, path in (("tls", ""), ("wss", "/qgw")):
        url = f"{scheme}://0.0.0.0:7443{path}"
        for extra in weak:
            text = config_yaml(db, listeners=[{"url": url, "exposure": "wan", "tls": _tls(pki, **extra)}])
            assert "exposure wan requires" in _entry_refuses(tmp_path, capsys, text)
            lan = config_yaml(db, listeners=[{"url": url, "exposure": "lan", "tls": _tls(pki, **extra)}])
            assert load_config_text(lan, env={}).northbound is not None
        text = config_yaml(db, listeners=[{"url": url, "tls": _tls(pki)}])
        assert "exposure is required" in _entry_refuses(tmp_path, capsys, text)

    mtls = _tls(pki, client_auth="required", client_ca_file=ca)
    listeners = [
        {"url": "tls://127.0.0.1:0", "exposure": "wan", "tls": mtls},
        {"url": "wss://127.0.0.1:0/qgw", "exposure": "wan", "tls": mtls},
    ]
    async with NbHarness(tmp_path, strategies={SID: {}, "beta": {}}, listeners=listeners, northbound=RELAXED) as h:
        for i, (sid, alpn) in enumerate(((SID, NB_ALPN_TLS), ("beta", "http/1.1"))):
            await _refused(h.client(i, tls=_ca(pki)))
            await _refused(h.client(i, tls=_ca(pki, pki.rogue_server_cert, pki.rogue_server_key)))
            ctx12 = pki.client_context(cert=pki.client_ok_cert, key=pki.client_ok_key, max_version=TLS12, alpn=(alpn,))
            with pytest.raises(OSError):
                _r, w = await _tls_open(_port(h, i), ctx12)
                w.close()
            assert [x.strategy_id for x in h.hub.sessions()] == [SID] * i  # none of the attempts reached the hub
            cli = await h.connect(sid, listener=i, tls=_ca(pki, pki.client_ok_cert, pki.client_ok_key))
            sec = h.hub.active[sid].security
            assert cli.hello_ack is not None and sec.tls_version == "TLSv1.3"
            assert sec.client_cert_sha256 == pki.fingerprint(pki.client_ok_cert)
        assert h.metric("nb_tls_handshake_fail_total{kind=ssl_error}") == 6
        assert _source_failures(h, "127.0.0.1", "remote") == 6


# ============================================================================================ T-NB-SEC-19


def test_nb_sec_19_weak_or_reused_secrets_refused_without_echo(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """T-NB-SEC-19: strategy secrets that are too short (42), too long (257), contain a space / ``+`` ``/`` ``=``,
    have only 2 or 15 distinct characters; a strategy secret equal to the Agent token, to the proxy secret or to
    another strategy's secret; a weak proxy secret — each makes the entry exit 2 before any bind. Neither the message
    nor the traceback/representation of the ``ConfigError`` contains the secret or any 16-character piece of it."""
    db = tmp_path / "gw.db"
    base = secret_for("sec19")
    shared = secret_for("sec19-shared")
    proxy_listener = {
        "url": "ws://127.0.0.1:7281/qgw",
        "exposure": "lan",
        "proxy": {"trusted": ["127.0.0.1/32"], "secret": shared},
    }
    agents = {"htsc-01": {"provider": "htsc", "auth_token": shared}}

    def one(sid_secret: str) -> dict[str, Any]:
        return {SID: {"secret": sid_secret}}

    weak_proxy = {**proxy_listener, "proxy": {"trusted": ["127.0.0.1/32"], "secret": shared[:42]}}
    malformed = {
        "short": base[:42],
        "long": (base * 7)[:257],
        "space": base[:20] + " " + base[21:],
        "std_b64": base[:30] + "+/" + base[32:] + "=",
        "two_chars": "ab" * 25,
        "15_chars": ("ABCDEFGHIJKLMNO" * 3)[:44],
    }
    cases: list[tuple[str, str, str]] = [
        (name, config_yaml(db, strategies=one(value)), value) for name, value in malformed.items()
    ]
    cases += [
        ("agent_token", config_yaml(db, strategies=one(shared), extra={"agents": agents}), shared),
        ("proxy_secret", config_yaml(db, strategies=one(shared), listeners=[TCP_LISTENER, proxy_listener]), shared),
        ("other_strategy", config_yaml(db, strategies={SID: {"secret": shared}, "beta": {"secret": shared}}), shared),
        ("weak_proxy", config_yaml(db, listeners=[TCP_LISTENER, weak_proxy]), shared[:42]),
    ]
    for name, text, secret in cases:
        pieces = {secret[k : k + 16] for k in range(0, len(secret) - 15)} if len(set(secret)) >= 16 else set()
        msg = _entry_refuses(tmp_path, capsys, text, never=[secret, *pieces])
        if name in ("agent_token", "proxy_secret", "other_strategy"):
            assert "must differ from" in msg, (name, msg)
        else:
            assert ".secret must" in msg, (name, msg)


# ============================================================================================ T-NB-SEC-20


async def test_nb_sec_20_proxy_section_only_on_loopback_ws(
    tmp_path: Path, pki: PkiMaterial, capsys: pytest.CaptureFixture[str]
) -> None:
    """T-NB-SEC-20: a ``proxy`` section on a ``tls`` or ``wss`` listener (``lan`` or ``wan``), on ``tcp``, on a
    non-loopback ``ws`` listener or trusting a non-loopback network makes the entry exit 2 before any bind (the proxy
    secret never echoed). At runtime the direct listeners ignore forwarding headers completely: a client sending
    ``X-Forwarded-For`` and the real proxy secret to ``wss``/plain ``ws`` keeps its true address (not proxied), so a
    strategy limited to the forged network fails (``ip``) and no failure is charged to the forged address."""
    db = tmp_path / "gw.db"
    proxy = {"trusted": ["127.0.0.1/32"], "secret": PROXY_SECRET}
    mtls = _tls(pki, client_auth="required", client_ca_file=str(pki.ca_cert))
    bad: list[dict[str, Any]] = [
        {"url": "tls://127.0.0.1:7443", "exposure": "lan", "tls": _tls(pki), "proxy": proxy},
        {"url": "wss://127.0.0.1:8443/qgw", "exposure": "lan", "tls": _tls(pki), "proxy": proxy},
        {"url": "wss://0.0.0.0:8443/qgw", "exposure": "wan", "tls": mtls, "proxy": proxy},
        {"url": "tcp://127.0.0.1:7201", "proxy": proxy},
        {"url": "ws://0.0.0.0:7280/qgw", "exposure": "lan", "proxy": proxy},
        {"url": "ws://127.0.0.1:7280/qgw", "exposure": "lan", "proxy": {**proxy, "trusted": ["0.0.0.0/0"]}},
    ]
    for lc in bad:
        _entry_refuses(tmp_path, capsys, config_yaml(db, listeners=[lc]), never=[PROXY_SECRET])

    listeners = [{"url": "wss://127.0.0.1:0/qgw", "exposure": "lan", "tls": _tls(pki)}, {"url": "ws://127.0.0.1:0/qgw"}]
    strategies = {"edge": {"allowed_ips": ["203.0.113.0/24"]}}
    async with NbHarness(tmp_path, strategies=strategies, listeners=listeners, northbound=RELAXED) as h:
        clients: list[NbTestClient] = []
        for i, opts in ((0, TransportOptions(tls_client=_ca(pki))), (1, TransportOptions())):
            url = h.url(i)
            cli = h.client(url=url, transport_factory=proxy_transport_factory(
                url, secret=PROXY_SECRET, xff=(VISITOR_A,), opts=opts))  # fmt: skip
            await cli.connect()
            s = h.session_for(cli)
            assert s is not None and not s.security.proxied and s.security.effective_ip == "127.0.0.1"
            cli.send_hello("edge", h.secret("edge"))
            clients.append(cli)
        assert all(f.e == AUTH_FAILED_E for f in await _rejected(h, clients))
        assert _fails(h, "ip") == 2 and _source_failures(h, VISITOR_A, "remote") == 0
        assert _source_failures(h, "127.0.0.1", "remote") == _source_failures(h, "127.0.0.1", "local") == 1


# ============================================================================================ T-NB-SEC-21


_FRESH_CHECKOUT = textwrap.dedent(
    """
    import asyncio, os, stat, sys
    from pathlib import Path

    os.umask(0o022)
    root = Path(sys.argv[1])
    posix = sys.platform != "win32"

    from tests.helpers.pki import generate_pki

    pki = generate_pki(root / "pki")
    if posix:
        assert os.umask(0o022) == 0o022
        for key in (pki.server_a_key, pki.server_b_key, pki.client_ok_key, pki.client_revoked_key,
                    pki.mismatched_key, pki.rogue_server_key):
            assert stat.S_IMODE(key.stat().st_mode) == 0o600, (key, oct(key.stat().st_mode))
        assert stat.S_IMODE(pki.server_a_cert.stat().st_mode) == 0o644
    print("PKI_OK")

    from qmt_gateway.errors import ConfigError
    from qmt_gateway.transport.tls import TlsClientSettings
    from tests.helpers.nb_harness import NbHarness

    async def tls_flow():
        tls = {"cert_file": str(pki.server_a_cert), "key_file": str(pki.server_a_key),
               "client_auth": "required", "client_ca_file": str(pki.ca_cert)}
        (root / "run").mkdir()
        listeners = [{"url": "tls://127.0.0.1:0", "exposure": "wan", "tls": tls}]
        async with NbHarness(root / "run", listeners=listeners) as h:
            client = TlsClientSettings(ca_file=str(pki.ca_cert), cert_file=str(pki.client_ok_cert),
                                       key_file=str(pki.client_ok_key))
            cli = await h.connect("alpha1", tls=client)
            assert (await cli.rpc("sys.ping")).e is None
            assert cli.server_cb_data().hex() == pki.fingerprint(pki.server_a_cert)
        if posix:
            (root / "perm").mkdir()
            loose = [{"url": "tls://127.0.0.1:0", "exposure": "wan",
                      "tls": dict(tls, key_file=str(pki.server_a_key_0644))}]
            try:
                async with NbHarness(root / "perm", listeners=loose):
                    raise AssertionError("a 0644 private key must be refused")
            except ConfigError:
                pass

    asyncio.run(tls_flow())
    print("TLS_OK")

    import pytest
    from tests.contract.test_static_boundaries import test_nb_sta_04_no_private_key_in_tracked_files

    try:
        test_nb_sta_04_no_private_key_in_tracked_files()
    except pytest.skip.Exception:
        print("STA04_SKIPPED")
    else:
        print("STA04_OK")
    """
)


async def test_nb_sec_21_fresh_checkout_umask_0022_runtime_pki_only(tmp_path: Path) -> None:
    """T-NB-SEC-21: a fresh process with the default ``umask 0022`` (a fresh checkout's environment) generates the
    test PKI at runtime — private keys still ``0600`` (certificates ``0644``) — runs an mTLS component flow (hub,
    handshake, RPC, channel binding) only on that material, sees the deliberately over-permissive key refused, and
    passes the ``T-NB-STA-04`` scan (no PEM private key in any ``git ls-files`` entry). On Windows the same process
    runs without the POSIX mode checks (the CI matrix covers it)."""
    proc = await run_python("-c", _FRESH_CHECKOUT, str(tmp_path))
    assert proc.returncode == 0, proc.stderr[-3000:]
    lines = proc.stdout.split()
    assert lines[:2] == ["PKI_OK", "TLS_OK"] and lines[2] in ("STA04_OK", "STA04_SKIPPED"), proc.stdout
    keys = sorted((tmp_path / "pki").glob("*.key"))
    assert len(keys) == 7 and all(not k.resolve().is_relative_to(Path(__file__).resolve().parents[2]) for k in keys)
