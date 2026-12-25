"""WebSocket upgrade parser, frame state machine and session frame rules (T-NB-WS-01..30, T-NB-WS-40, T-NB-WS-41).

Pure checks drive ``UpgradeHeadScanner`` / ``parse_upgrade_head`` / ``validate_upgrade`` / ``WsFrameParser``
directly. Session checks drive a real ``WsPeerSession`` (built by an unstarted ``WsServerTransport`` with a
``FakeClock``) over ``FakeTransport``, which records every ``write``/``close``/``abort`` in call order — including
writes after ``close()``, so "Close frame first, nothing after" is observable.
"""

from __future__ import annotations

import asyncio
import base64
import logging
import os
import secrets
import struct
import tracemalloc
from collections.abc import AsyncIterator, Callable, Iterable, Sequence
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from qmt_gateway.clock import FakeClock
from qmt_gateway.transport.limits import ConnectionLimiter
from qmt_gateway.transport.proxy import ProxySettings
from qmt_gateway.transport.spi import Endpoint, Prio, TransportOptions
from qmt_gateway.transport.ws import (
    OP_BINARY,
    OP_CLOSE,
    OP_CONT,
    OP_PING,
    OP_PONG,
    OP_TEXT,
    HttpReject,
    UpgradeHeadScanner,
    WsEvent,
    WsFrameParser,
    WsPeerSession,
    WsProtocolError,
    WsServerTransport,
    WsSettings,
    http_error_response,
    parse_upgrade_head,
    validate_upgrade,
    ws_accept,
)
from tests.helpers.transport_kit import RecordingServerHandler, wait_until

LISTEN = "ws://127.0.0.1:7280/qgw"
PATH = "/qgw"
SUBPROTOCOL = "qgw.nb.v1"
KEY = "dGhlIHNhbXBsZSBub25jZQ=="  # RFC 6455 §1.3 sample nonce
ACCEPT = "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
MASK = b"\x37\xfa\x21\x3d"
PREAUTH_MAX = 16 << 10
NB_OPTS: dict[str, Any] = dict(
    auth_timeout_ms=5000,
    inbound_frames_per_turn=256,
    inbound_bytes_per_turn=1 << 20,
    close_flush_timeout_ms=1000,
    preauth_max_frame_bytes=PREAUTH_MAX,
    max_frame_bytes=1 << 20,
)
_REASONS = {
    400: "Bad Request",
    403: "Forbidden",
    404: "Not Found",
    405: "Method Not Allowed",
    426: "Upgrade Required",
    431: "Request Header Fields Too Large",
    503: "Service Unavailable",
}
_BASE_HEADERS: tuple[tuple[str, str], ...] = (
    ("Host", "127.0.0.1:7280"),
    ("Upgrade", "websocket"),
    ("Connection", "Upgrade"),
    ("Sec-WebSocket-Key", KEY),
    ("Sec-WebSocket-Version", "13"),
    ("Sec-WebSocket-Protocol", SUBPROTOCOL),
)


# ------------------------------------------------------------------------------------------ builders


def _request(
    *,
    method: str = "GET",
    target: str = PATH,
    version: str = "HTTP/1.1",
    drop: Sequence[str] = (),
    override: dict[str, str] | None = None,
    extra: Sequence[tuple[str, str]] = (),
    raw_lines: Sequence[str] = (),
    body: bytes = b"",
) -> bytes:
    dropped = {d.lower() for d in drop}
    repl = {k.lower(): v for k, v in (override or {}).items()}
    lines = [f"{method} {target} {version}"]
    lines += [f"{n}: {repl.get(n.lower(), v)}" for n, v in _BASE_HEADERS if n.lower() not in dropped]
    lines += [f"{n}: {v}" for n, v in extra]
    lines += list(raw_lines)
    return ("\r\n".join(lines) + "\r\n\r\n").encode("latin-1") + body


def _padded_request(total: int, **kw: Any) -> bytes:
    """A request whose head (ending in its only ``\\r\\n\\r\\n``) is exactly ``total`` bytes."""
    extra = list(kw.pop("extra", ()))
    base = _request(extra=[*extra, ("X-Pad", "")], **kw)
    out = _request(extra=[*extra, ("X-Pad", "a" * (total - len(base)))], **kw)
    assert len(out) == total and out.count(b"\r\n\r\n") == 1
    return out


def _error_bytes(status: int) -> bytes:
    extra = b"Sec-WebSocket-Version: 13\r\n" if status == 426 else b""
    return (
        f"HTTP/1.1 {status} {_REASONS[status]}\r\nConnection: close\r\n".encode()
        + extra
        + (b"Content-Length: 0\r\n\r\n")
    )


def _frame(
    op: int,
    payload: bytes = b"",
    *,
    fin: bool = True,
    mask: bytes | None = MASK,
    rsv: int = 0,
    form: str | None = None,
    length: int | None = None,
) -> bytes:
    """Client frame builder independent of the module under test.

    ``form`` forces the length encoding ('7'/'16'/'64'); ``length`` overrides the declared payload length."""
    n = len(payload) if length is None else length
    b0 = (0x80 if fin else 0) | (rsv << 4) | op
    mbit = 0x80 if mask is not None else 0
    form = form or ("7" if n < 126 else "16" if n < 65536 else "64")
    if form == "7":
        head = bytes([b0, mbit | n])
    elif form == "16":
        head = bytes([b0, mbit | 126]) + struct.pack("!H", n)
    else:
        head = bytes([b0, mbit | 127]) + struct.pack("!Q", n)
    if mask is None:
        return head + payload
    return head + mask + bytes(b ^ mask[i & 3] for i, b in enumerate(payload))


def _fragments(op: int, parts: Sequence[bytes]) -> bytes:
    last = len(parts) - 1
    return b"".join(_frame(op if i == 0 else OP_CONT, p, fin=i == last) for i, p in enumerate(parts))


def _close_frame(code: int) -> bytes:
    """Server Close frame as it must appear on the wire (unmasked, FIN, status code only)."""
    return b"\x88\x02" + struct.pack("!H", code)


def _split_server_frames(data: bytes) -> list[tuple[bool, int, bytes]]:
    out: list[tuple[bool, int, bytes]] = []
    pos = 0
    while pos < len(data):
        b0, b1 = data[pos], data[pos + 1]
        assert b0 & 0x70 == 0, "server frames must not set RSV bits (no extension negotiated)"
        assert b1 & 0x80 == 0, "server frames must be unmasked"
        ln, hdr = b1 & 0x7F, 2
        if ln == 126:
            ln, hdr = struct.unpack_from("!H", data, pos + 2)[0], 4
        elif ln == 127:
            ln, hdr = struct.unpack_from("!Q", data, pos + 2)[0], 10
        assert pos + hdr + ln <= len(data), "truncated server frame"
        out.append((bool(b0 & 0x80), b0 & 0x0F, data[pos + hdr : pos + hdr + ln]))
        pos += hdr + ln
    return out


def _chunks(data: bytes, cuts: Iterable[int]) -> list[bytes]:
    points = sorted({c for c in cuts if 0 < c < len(data)})
    bounds = [0, *points, len(data)]
    return [data[a:b] for a, b in zip(bounds, bounds[1:]) if b > a]


def _srv_parser(max_bytes: int = 1 << 20) -> WsFrameParser:
    return WsFrameParser(expect_masked=True, max_message_bytes=max_bytes)


def _run(
    chunks: Iterable[bytes], *, expect_masked: bool = True, max_bytes: int = 1 << 20
) -> tuple[list[WsEvent], int | None]:
    """Feed chunks; returns (events collected, WsProtocolError code or None). Any other exception propagates."""
    p = WsFrameParser(expect_masked=expect_masked, max_message_bytes=max_bytes)
    events: list[WsEvent] = []
    try:
        for c in chunks:
            events.extend(p.feed(c))
    except WsProtocolError as exc:
        return events, exc.code
    return events, None


def _err(data: bytes | Sequence[bytes], *, max_bytes: int = 1 << 20) -> WsProtocolError:
    p = _srv_parser(max_bytes)
    with pytest.raises(WsProtocolError) as ei:
        for c in [data] if isinstance(data, bytes) else data:
            p.feed(c)
    return ei.value


def _pure_status(raw: bytes, *, allowed_origins: Sequence[str] = ()) -> int:
    """101 when accepted, else the HttpReject status (scanner → grammar → semantics, as the session runs them)."""
    try:
        res = UpgradeHeadScanner(8192).feed(raw)
        assert res is not None, "request head not terminated"
        validate_upgrade(parse_upgrade_head(res[0]), path=PATH, allowed_origins=allowed_origins)
    except HttpReject as rej:
        return rej.status
    return 101


async def _settle(n: int = 20) -> None:
    for _ in range(n):
        await asyncio.sleep(0)


# ------------------------------------------------------------------------------------------ session harness


class FakeTransport(asyncio.Transport):
    """Records writes/close/abort in order; close()/abort() deliver ``connection_lost(None)`` on the next turn."""

    def __init__(self, peer: str = "127.0.0.1") -> None:
        super().__init__()
        self._peer = (peer, 50000)
        self.log: list[tuple[str, bytes]] = []
        self.closing = False
        self.reading_paused = False
        self.protocol: asyncio.BaseProtocol | None = None

    def get_extra_info(self, name: str, default: Any = None) -> Any:
        if name == "peername":
            return self._peer
        if name == "sockname":
            return ("127.0.0.1", 7280)
        return default

    def write(self, data: Any) -> None:
        self.log.append(("write", bytes(data)))

    def close(self) -> None:
        self.log.append(("close", b""))
        self._lose()

    def abort(self) -> None:
        self.log.append(("abort", b""))
        self._lose()

    def _lose(self) -> None:
        if self.closing:
            return
        self.closing = True
        assert self.protocol is not None
        asyncio.get_running_loop().call_soon(self.protocol.connection_lost, None)

    def is_closing(self) -> bool:
        return self.closing

    def get_write_buffer_size(self) -> int:
        return 0

    def set_write_buffer_limits(self, high: int | None = None, low: int | None = None) -> None:
        return None

    def pause_reading(self) -> None:
        self.reading_paused = True

    def resume_reading(self) -> None:
        self.reading_paused = False

    def is_reading(self) -> bool:
        return not self.reading_paused

    @property
    def written(self) -> bytes:
        return b"".join(d for k, d in self.log if k == "write")


class Harness:
    def __init__(
        self,
        *,
        clock: FakeClock | None = None,
        ws: WsSettings | None = None,
        proxy: ProxySettings | None = None,
        peer: str = "127.0.0.1",
        limiter: ConnectionLimiter | None = None,
        **opts: Any,
    ) -> None:
        self.clock = clock or FakeClock()
        self.handler = RecordingServerHandler()
        options = TransportOptions(ws=ws, proxy=proxy, **{**NB_OPTS, **opts})
        self.srv = WsServerTransport(Endpoint.parse(LISTEN), options, self.handler, limiter=limiter, clock=self.clock)
        self.session: WsPeerSession = self.srv._new_session()
        self.tr = FakeTransport(peer)
        self.tr.protocol = self.session
        self.session.connection_made(self.tr)

    def feed(self, *chunks: bytes) -> None:
        for c in chunks:
            self.session.data_received(c)

    async def open(self, *, authenticate: bool = False) -> None:
        self.feed(_request())
        assert self.http_head().startswith(b"HTTP/1.1 101 Switching Protocols\r\n")
        assert self.session.state == "OPEN" and len(self.handler.connected) == 1
        if authenticate:
            self.session.mark_authenticated()

    def http_head(self) -> bytes:
        data = self.tr.written
        idx = data.find(b"\r\n\r\n")
        assert idx >= 0, data
        return data[: idx + 4]

    def frames(self) -> list[tuple[bool, int, bytes]]:
        return _split_server_frames(self.tr.written[len(self.http_head()) :])

    def pongs(self) -> list[bytes]:
        return [p for _, op, p in self.frames() if op == OP_PONG]

    def reasons(self) -> list[str]:
        return [r for _, r in self.handler.disconnected]

    async def expect_http_reject(self, status: int) -> None:
        await wait_until(lambda: self.session.state == "CLOSED", timeout=2.0)
        assert self.tr.log == [("write", _error_bytes(status)), ("close", b"")], self.tr.log
        assert self.handler.connected == [] and self.handler.disconnected == []
        assert self.srv.metrics.get(f"nb_ws_upgrade_fail_total{{status={status}}}") == 1

    async def expect_ws_close(self, code: int) -> None:
        """Close(code) is the last write, transport.close() follows it, nothing after, never abort()."""
        await wait_until(lambda: self.session.state == "CLOSED", timeout=2.0)
        kinds = [k for k, _ in self.tr.log]
        assert "abort" not in kinds, kinds
        ci = kinds.index("close")
        assert ci == len(kinds) - 1, f"activity after transport.close(): {self.tr.log[ci:]}"
        assert self.tr.log[ci - 1] == ("write", _close_frame(code)), self.tr.log[ci - 1]
        assert [op for _, op, _ in self.frames()].count(OP_CLOSE) == 1
        assert self.session.close_code == code

    def shutdown(self) -> None:
        if not self.tr.closing:
            self.tr.abort()


@pytest.fixture
async def mk() -> AsyncIterator[Callable[..., Harness]]:
    made: list[Harness] = []

    def factory(**kw: Any) -> Harness:
        h = Harness(**kw)
        made.append(h)
        return h

    yield factory
    for h in made:
        h.shutdown()
    await _settle()


async def _assert_upgrade(
    mk: Callable[..., Harness], raw: bytes, status: int, *, allowed_origins: tuple[str, ...] = ()
) -> Harness:
    assert _pure_status(raw, allowed_origins=allowed_origins) == status, raw
    h = mk(ws=WsSettings(allowed_origins=allowed_origins))
    h.feed(raw)
    if status == 101:
        assert h.http_head().startswith(b"HTTP/1.1 101 Switching Protocols\r\n"), h.tr.log
        assert h.session.state == "OPEN" and len(h.handler.connected) == 1
    else:
        await h.expect_http_reject(status)
    return h


async def _session_close(mk: Callable[..., Harness], data: bytes, code: int, **open_kw: Any) -> Harness:
    h = mk()
    await h.open(**open_kw)
    h.feed(data)
    await h.expect_ws_close(code)
    return h


# ------------------------------------------------------------------------------------------ §7.1 upgrade


async def test_nb_ws_01_missing_subprotocol_400(mk: Callable[..., Harness]) -> None:
    await _assert_upgrade(mk, _request(drop=("Sec-WebSocket-Protocol",)), 400)
    await _assert_upgrade(mk, _request(override={"Sec-WebSocket-Protocol": "qgw.nb.v2, chat"}), 400)
    await _assert_upgrade(mk, _request(override={"Sec-WebSocket-Protocol": ""}), 400)
    h = await _assert_upgrade(mk, _request(override={"Sec-WebSocket-Protocol": "chat, qgw.nb.v1"}), 101)
    assert f"Sec-WebSocket-Protocol: {SUBPROTOCOL}\r\n".encode() in h.http_head()


async def test_nb_ws_02_origin_not_allowed_403(mk: Callable[..., Harness]) -> None:
    evil = _request(extra=[("Origin", "https://evil.example")])
    h = await _assert_upgrade(mk, evil, 403)
    # Not an authentication failure (a hostile page must not be able to get loopback banned).
    assert h.session.auth_fail_recorded is False and h.srv.limiter.tracked_failures == 0
    allowed = ("https://ops.example",)
    await _assert_upgrade(mk, _request(extra=[("Origin", "https://ops.example")]), 101, allowed_origins=allowed)
    for near_miss in ("https://ops.example/", "https://OPS.example", "https://ops.example.evil", "null"):
        await _assert_upgrade(mk, _request(extra=[("Origin", near_miss)]), 403, allowed_origins=allowed)
    await _assert_upgrade(mk, _request(), 101, allowed_origins=allowed)  # non-browser clients send no Origin


@pytest.mark.parametrize(
    ("raw_list", "status"),
    [
        pytest.param(
            [_request(target=t) for t in ("/other", "/qgw/", "/QGW", "/qgw/x", "/", "*", "http://127.0.0.1:7280/qgw")],
            404,
            id="path_mismatch",
        ),
        pytest.param(
            [_request(target=t) for t in ("/qgw?x=1", "/qgw?", "/qgw#frag", "/other?x=1")],
            400,
            id="query_or_fragment",
        ),
        pytest.param(
            [_request(method=m) for m in ("POST", "PUT", "HEAD", "OPTIONS", "get")],
            405,
            id="method_not_get",
        ),
        pytest.param([_request(drop=("Host",))], 400, id="missing_host"),
        pytest.param([_request(override={"Host": "anything.example:1"})], 101, id="arbitrary_host_ok"),
    ],
)
async def test_nb_ws_upgrade_basic_status_matrix(
    mk: Callable[..., Harness], raw_list: list[bytes], status: int
) -> None:
    for raw in raw_list:
        await _assert_upgrade(mk, raw, status)


async def test_nb_ws_06_version_not_13_426(mk: Callable[..., Harness]) -> None:
    for raw in (
        _request(override={"Sec-WebSocket-Version": "8"}),
        _request(override={"Sec-WebSocket-Version": "13, 8"}),
        _request(drop=("Sec-WebSocket-Version",)),
    ):
        h = await _assert_upgrade(mk, raw, 426)
        assert b"\r\nSec-WebSocket-Version: 13\r\n" in h.tr.written


async def test_nb_ws_07_head_too_large_431(mk: Callable[..., Harness]) -> None:
    # Limit is inclusive: an 8192-byte head is accepted, 8193 is not.
    assert _pure_status(_padded_request(8192)) == 101
    assert _pure_status(_padded_request(8193)) == 431
    # Unterminated head: rejected as soon as the buffer exceeds the limit (no further reading).
    sc = UpgradeHeadScanner(8192)
    assert sc.feed(b"G" * 8192) is None
    with pytest.raises(HttpReject) as ei:
        sc.feed(b"E")
    assert ei.value.status == 431
    big = _padded_request(9000)
    h = mk()
    h.feed(big[:8192])
    await _settle()
    assert h.tr.log == [] and h.session.state == "UPGRADING"
    h.feed(big[8192:8193])
    await h.expect_http_reject(431)
    h.feed(big[8193:])
    assert len(h.tr.log) == 2
    # Header line count: 64 accepted, 65 → 431.
    fill = 64 - len(_BASE_HEADERS)
    await _assert_upgrade(mk, _request(extra=[(f"X-H{i}", "v") for i in range(fill)]), 101)
    await _assert_upgrade(mk, _request(extra=[(f"X-H{i}", "v") for i in range(fill + 1)]), 431)
    # Request line ≤ 2048 bytes (D4); longer lines are a 400.
    assert _pure_status(_request(target="/" + "a" * 2034)) == 404  # 2048-byte line: parsed, wrong path
    await _assert_upgrade(mk, _request(target="/" + "a" * 2035), 400)


async def test_nb_ws_08_rfc6455_accept_vector(mk: Callable[..., Harness]) -> None:
    assert ws_accept("dGhlIHNhbXBsZSBub25jZQ==") == "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
    h = mk()
    log_len_at_connect: list[int] = []
    h.handler.on_connect_hook = lambda s: log_len_at_connect.append(len(h.tr.log))
    h.feed(_request())
    lines = h.http_head().decode("ascii").split("\r\n")
    assert lines[0] == "HTTP/1.1 101 Switching Protocols"
    headers = dict(ln.split(": ", 1) for ln in lines[1:] if ln)
    assert headers == {
        "Upgrade": "websocket",
        "Connection": "Upgrade",
        "Sec-WebSocket-Accept": ACCEPT,
        "Sec-WebSocket-Protocol": SUBPROTOCOL,
    }
    assert log_len_at_connect == [1]  # on_connect only after the 101 was written
    assert h.session.state == "OPEN"


async def test_nb_ws_09_duplicate_single_value_headers_400(mk: Callable[..., Harness]) -> None:
    allowed = ("https://ops.example",)
    dups: list[list[tuple[str, str]]] = [
        [("Origin", "https://ops.example"), ("Origin", "https://ops.example")],
        [("Host", "127.0.0.1:7280")],
        [("HOST", "other.example")],
        [("upgrade", "websocket")],
        [("Sec-WebSocket-Key", KEY)],
        [("sec-websocket-version", "13")],
        [("X-QGW-Proxy-Secret", "a"), ("x-qgw-proxy-secret", "a")],
    ]
    for extra in dups:
        await _assert_upgrade(mk, _request(extra=extra), 400, allowed_origins=allowed)
    # Multi-valued headers may repeat.
    await _assert_upgrade(mk, _request(extra=[("Sec-WebSocket-Protocol", "chat")]), 101)
    await _assert_upgrade(mk, _request(extra=[("Connection", "keep-alive")]), 101)


async def test_nb_ws_10_any_body_header_400(mk: Callable[..., Harness]) -> None:
    for extra, body in (
        ([("Content-Length", "5")], b"hello"),
        ([("Content-Length", "0")], b""),
        ([("Content-Length", "")], b""),
        ([("Content-Length", "0"), ("Content-Length", "0")], b""),
        ([("content-length", "0")], b""),
        ([("Transfer-Encoding", "chunked")], b"0\r\n\r\n"),
        ([("Transfer-Encoding", "identity")], b""),
    ):
        raw = _request(extra=extra, body=body)
        assert _pure_status(raw) == 400, extra
        h = mk()
        h.feed(raw)
        await h.expect_http_reject(400)


async def test_nb_ws_11_extensions_not_negotiated(mk: Callable[..., Harness]) -> None:
    raw = _request(extra=[("Sec-WebSocket-Extensions", "permessage-deflate; client_max_window_bits")])
    h = await _assert_upgrade(mk, raw, 101)
    head = h.http_head()
    assert b"extensions" not in head.lower()
    payload = b"\x00" * 64 + b"compressible" * 8
    assert h.session.send(payload, Prio.HI)
    await wait_until(lambda: len(h.frames()) == 1)
    assert h.tr.written[len(head)] == 0x82  # FIN|binary, RSV1 clear: not compressed
    assert h.frames() == [(True, OP_BINARY, payload)]
    h.feed(_frame(OP_BINARY, b"plain"))
    assert h.handler.frames_of(h.session) == [b"plain"]
    h.feed(_frame(OP_BINARY, b"\xf2H\xcd\xc9\xc9\x07\x00", rsv=4))  # "compressed" frame: RSV1 not negotiated
    await h.expect_ws_close(1002)
    assert h.handler.frames_of(h.session) == [b"plain"]


# ------------------------------------------------------------------------------------------ §7.2 frames


async def test_nb_ws_13_unmasked_frame_close_1002_written_first(mk: Callable[..., Harness]) -> None:
    e = _err(_frame(OP_BINARY, b"hi", mask=None))
    assert (e.code, e.reason) == (1002, "mask")
    with pytest.raises(WsProtocolError) as ei:  # client side: masked server frames are equally fatal
        WsFrameParser(expect_masked=False, max_message_bytes=1024).feed(_frame(OP_BINARY, b"hi"))
    assert ei.value.code == 1002
    h = await _session_close(mk, _frame(OP_BINARY, b"hi", mask=None), 1002)
    assert h.handler.frames == [] and h.reasons() == ["bad_frame"]
    # Same when the unmasked frame shares the segment with the upgrade request.
    h2 = mk()
    h2.feed(_request() + _frame(OP_PING, b"x", mask=None))
    await h2.expect_ws_close(1002)
    assert h2.http_head().startswith(b"HTTP/1.1 101 ")


@pytest.mark.parametrize(
    ("reason", "streams", "session_stream"),
    [
        pytest.param(
            "rsv",
            [_frame(OP_BINARY, b"x", rsv=r) for r in (4, 2, 1, 7)]
            + [_frame(OP_PING, b"", rsv=r) for r in (4, 2, 1, 7)],
            _frame(OP_BINARY, b"x", rsv=2),
            id="rsv_bits",
        ),
        pytest.param(
            "opcode",
            [_frame(op, b"x") for op in (0x3, 0x4, 0x5, 0x6, 0x7, 0xB, 0xC, 0xD, 0xE, 0xF)],
            _frame(0x3, b"x"),
            id="unknown_opcode",
        ),
        pytest.param(
            "orphan_continuation",
            [
                _frame(OP_CONT, b"x"),
                _frame(OP_CONT, b"x", fin=False),
                _frame(OP_BINARY, b"whole") + _frame(OP_CONT, b"x"),
            ],
            _frame(OP_CONT, b"x"),
            id="orphan_continuation",
        ),
        pytest.param(
            "interleaved_message",
            [
                _frame(first, b"a", fin=False) + _frame(second, b"b")
                for first, second in ((OP_BINARY, OP_BINARY), (OP_TEXT, OP_BINARY), (OP_BINARY, OP_TEXT))
            ],
            _frame(OP_BINARY, b"a", fin=False) + _frame(OP_BINARY, b"b"),
            id="interleaved_message",
        ),
    ],
)
async def test_nb_ws_frame_protocol_errors_1002(
    mk: Callable[..., Harness], reason: str, streams: list[bytes], session_stream: bytes
) -> None:
    for stream in streams:
        e = _err(stream)
        assert (e.code, e.reason) == (1002, reason)
    h = await _session_close(mk, session_stream, 1002)
    assert h.handler.frames == []


async def test_nb_ws_16_non_minimal_length_1002(mk: Callable[..., Harness]) -> None:
    # Rejected as soon as the extended length is readable (payload never awaited).
    for n, form in ((0, "16"), (5, "16"), (125, "16"), (5, "64"), (125, "64"), (65535, "64")):
        hdr = _frame(OP_BINARY, b"", form=form, length=n)
        e = _err(hdr)
        assert (e.code, e.reason) == (1002, "non_minimal_length"), (n, form)
    e = _err(bytes([0x82, 0xFF]) + struct.pack("!Q", 1 << 63))
    assert e.code == 1002  # 64-bit length with the most significant bit set
    assert _run([_frame(OP_BINARY, b"a" * 126)]) == ([WsEvent("data", b"a" * 126)], None)
    assert _run([_frame(OP_BINARY, b"b" * 65536)]) == ([WsEvent("data", b"b" * 65536)], None)
    await _session_close(mk, _frame(OP_BINARY, b"x" * 5, form="16"), 1002)


async def test_nb_ws_17_control_frame_rules_1002(mk: Callable[..., Harness]) -> None:
    for frame in (
        _frame(OP_PING, b"p" * 126),
        _frame(OP_PONG, b"p" * 200),
        _frame(OP_CLOSE, struct.pack("!H", 1000) + b"r" * 124),
        _frame(OP_PING, b"p", fin=False),
        _frame(OP_PONG, b"", fin=False),
        _frame(OP_CLOSE, struct.pack("!H", 1000), fin=False),
    ):
        e = _err(frame)
        assert (e.code, e.reason) == (1002, "control_frame")
    assert _run([_frame(OP_PING, b"p" * 125)]) == ([WsEvent("ping", b"p" * 125)], None)
    await _session_close(mk, _frame(OP_PING, b"p" * 126), 1002)
    await _session_close(mk, _frame(OP_PING, b"p", fin=False), 1002)


async def test_nb_ws_20_zero_length_data_frame_1002(mk: Callable[..., Harness]) -> None:
    for stream in (
        _frame(OP_BINARY, b""),
        _frame(OP_TEXT, b""),
        _frame(OP_BINARY, b"", fin=False),
        _frame(OP_BINARY, b"a", fin=False) + _frame(OP_CONT, b"", fin=False),
        _frame(OP_BINARY, b"a", fin=False) + _frame(OP_CONT, b""),
    ):
        assert _err(stream).reason == "empty_data_frame"
    assert _run([_frame(OP_PING, b"")]) == ([WsEvent("ping", b"")], None)  # empty control frames are fine
    bombing = _frame(OP_BINARY, b"a", fin=False) + _frame(OP_CONT, b"", fin=False) * 1000
    h = await _session_close(mk, bombing, 1002)
    assert h.handler.frames == []


async def test_nb_ws_21_more_than_128_fragments_1009(mk: Callable[..., Harness]) -> None:
    ok = _fragments(OP_BINARY, [b"a"] * 128)
    assert _run([ok + ok]) == ([WsEvent("data", b"a" * 128)] * 2, None)  # counter resets per message
    e = _err(_fragments(OP_BINARY, [b"a"] * 129))
    assert (e.code, e.reason) == (1009, "too_many_fragments")
    p = _srv_parser()
    assert p.feed(b"".join(_frame(OP_BINARY if i == 0 else OP_CONT, b"a", fin=False) for i in range(128))) == []
    with pytest.raises(WsProtocolError) as ei:
        p.feed(_frame(OP_CONT, b"a")[:2])  # the 129th fragment is refused on its first two header bytes
    assert ei.value.code == 1009
    h = await _session_close(mk, _fragments(OP_BINARY, [b"a"] * 129), 1009)
    assert h.handler.frames == []


async def test_nb_ws_22_size_checked_before_allocation_1009(mk: Callable[..., Harness]) -> None:
    claim_100mib = bytes([0x82, 0xFF]) + struct.pack("!Q", 100 << 20) + MASK + b"\x00" * 4096
    p = _srv_parser(1 << 20)
    tracemalloc.start()
    try:
        with pytest.raises(WsProtocolError) as ei:
            p.feed(claim_100mib)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert (ei.value.code, ei.value.reason) == (1009, "message_too_big")
    assert peak < 1 << 20, peak
    # Reassembled bytes + next header over the limit: rejected on the header, before its payload arrives.
    p = _srv_parser(PREAUTH_MAX)
    assert p.feed(b"".join(_frame(OP_BINARY if i == 0 else OP_CONT, b"x" * 4096, fin=False) for i in range(4))) == []
    with pytest.raises(WsProtocolError) as ei:
        p.feed(_frame(OP_CONT, b"y")[:6])  # header + mask only
    assert ei.value.code == 1009 and p.buffered <= PREAUTH_MAX + 14
    assert _run([_frame(OP_BINARY, b"z" * PREAUTH_MAX)], max_bytes=PREAUTH_MAX)[1] is None  # limit inclusive
    # Session: pre-auth cap (16 KiB) and post-auth cap both enforced with Close(1009).
    h = mk()
    await h.open()
    tracemalloc.start()
    try:
        h.feed(claim_100mib)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < 1 << 20, peak
    await h.expect_ws_close(1009)
    h2 = mk()
    await h2.open(authenticate=True)
    h2.session.set_max_frame_bytes(1 << 20)
    h2.feed(_frame(OP_BINARY, b"k" * (64 << 10)))
    assert h2.handler.frames_of(h2.session) == [b"k" * (64 << 10)]
    h2.feed(claim_100mib)
    await h2.expect_ws_close(1009)


async def test_nb_ws_23_invalid_utf8_text_1007(mk: Callable[..., Harness]) -> None:
    for bad in (b"\xff", b"abc\xc0\xaf", b"\xed\xa0\x80", b"\xe2\x82"):
        e = _err(_frame(OP_TEXT, bad))
        assert (e.code, e.reason) == (1007, "invalid_utf8"), bad
    euro = "€".encode()  # 3 bytes, split across fragments: valid once reassembled
    assert _run([_fragments(OP_TEXT, [b"a" + euro[:1], euro[1:2], euro[2:] + b"z"])]) == (
        [WsEvent("data", b"a" + euro + b"z")],
        None,
    )
    assert _err(_fragments(OP_TEXT, [b"ok", b"\xff"])).code == 1007
    assert _run([_frame(OP_BINARY, b"\xff\xfe")]) == ([WsEvent("data", b"\xff\xfe")], None)  # binary: opaque
    h = await _session_close(mk, _frame(OP_TEXT, b"\xff"), 1007)
    assert h.handler.frames == []


async def test_nb_ws_24_close_payload_validation_1002(mk: Callable[..., Harness]) -> None:
    bad_payloads = [b"\x03"] + [
        struct.pack("!H", c) for c in (0, 999, 1004, 1005, 1006, 1012, 1013, 1014, 1015, 1016, 2999, 5000, 65535)
    ]
    bad_payloads.append(struct.pack("!H", 1000) + b"bye\xff")
    for payload in bad_payloads:
        assert _err(_frame(OP_CLOSE, payload)).code == 1002, payload
    for code in (1000, 1001, 1002, 1003, 1007, 1008, 1009, 1010, 1011, 3000, 4999):
        body = struct.pack("!H", code) + "bye ✓".encode()
        p = _srv_parser()
        assert p.feed(_frame(OP_CLOSE, body) + _frame(OP_BINARY, b"after")) == [WsEvent("close", body, code)]
        assert p.feed(_frame(OP_BINARY, b"later")) == []  # nothing parsed after Close
    assert _run([_frame(OP_CLOSE, b"")]) == ([WsEvent("close", b"", None)], None)
    await _session_close(mk, _frame(OP_CLOSE, b"\x03"), 1002)
    await _session_close(mk, _frame(OP_CLOSE, struct.pack("!H", 1005)), 1002)
    # A valid Close is answered with Close echoing its status code, then the transport is closed.
    h = await _session_close(mk, _frame(OP_CLOSE, struct.pack("!H", 4001) + b"bye"), 4001)
    assert h.reasons() == ["peer_close"]
    await _session_close(mk, _frame(OP_CLOSE, b""), 1000)


async def test_nb_ws_25_preauth_ninth_control_frame_1008(mk: Callable[..., Harness]) -> None:
    h = mk()
    await h.open()
    for i in range(8):
        h.feed(_frame(OP_PING, b"p%d" % i) if i % 2 == 0 else _frame(OP_PONG, b"q"))
    await _settle()
    assert h.session.state == "OPEN" and h.pongs(), h.tr.log
    h.feed(_frame(OP_PING, b"ninth"))
    await h.expect_ws_close(1008)
    assert h.reasons() == ["ws_policy"]
    h2 = await _session_close(mk, b"".join(_frame(OP_PING, b"%d" % i) for i in range(9)), 1008)
    assert h2.reasons() == ["ws_policy"]
    # After authentication the pre-auth cap no longer applies.
    h3 = mk()
    await h3.open(authenticate=True)
    h3.feed(b"".join(_frame(OP_PING, b"%d" % i) for i in range(9)))
    await _settle()
    assert h3.session.state == "OPEN" and h3.pongs() == [b"8"]


async def test_nb_ws_26_postauth_ping_rate_1008(mk: Callable[..., Harness]) -> None:
    clock = FakeClock()
    h = mk(clock=clock)
    await h.open(authenticate=True)
    h.feed(b"".join(_frame(OP_PING, b"b%d" % i) for i in range(40)))  # burst of 40 at one instant
    await _settle()
    assert h.session.state == "OPEN"
    h.feed(_frame(OP_PING, b"41st"))
    await h.expect_ws_close(1008)
    assert h.reasons() == ["ws_policy"]
    # Refill at 20/s: one second later exactly 20 more pings pass, the 21st does not.
    h2 = mk(clock=clock)
    await h2.open(authenticate=True)
    h2.feed(b"".join(_frame(OP_PING, b"x") for _ in range(40)))
    clock.advance(1.0)
    for _ in range(20):
        h2.feed(_frame(OP_PING, b"y"))
    await _settle()
    assert h2.session.state == "OPEN"
    h2.feed(_frame(OP_PING, b"z"))
    await h2.expect_ws_close(1008)


async def test_nb_ws_27_fragment_deadline_1008(mk: Callable[..., Harness]) -> None:
    clock = FakeClock()
    h = mk(clock=clock)
    await h.open(authenticate=True)
    h.feed(_frame(OP_BINARY, b"first", fin=False))
    clock.advance(29.0)
    h.srv.tick(clock.mono())
    h.feed(_frame(OP_PONG, b"keepalive?"))  # pong never extends any deadline
    await _settle()
    assert h.session.state == "OPEN"
    clock.advance(2.0)
    h.srv.tick(clock.mono())
    await h.expect_ws_close(1008)
    assert h.reasons() == ["ws_policy"] and h.handler.frames == []
    # The deadline runs from the first fragment of the *current* message, even when it starts in the
    # same read that completes the previous one.
    h2 = mk(clock=clock)
    await h2.open(authenticate=True)
    h2.feed(_frame(OP_BINARY, b"A1", fin=False))
    clock.advance(29.0)
    h2.feed(_frame(OP_CONT, b"A2") + _frame(OP_BINARY, b"B1", fin=False))
    assert h2.handler.frames_of(h2.session) == [b"A1A2"]
    for step in (2.0, 27.5):
        clock.advance(step)
        h2.srv.tick(clock.mono())
        await _settle()
        assert h2.session.state == "OPEN", step
    clock.advance(1.0)
    h2.srv.tick(clock.mono())
    await h2.expect_ws_close(1008)
    # Pre-auth: the unified deadline (accept + auth_timeout_ms = 5 s) applies instead of 30 s.
    h3 = mk(clock=clock)
    await h3.open()
    h3.feed(_frame(OP_TEXT, b"hel", fin=False))
    clock.advance(4.5)
    h3.srv.tick(clock.mono())
    await _settle()
    assert h3.session.state == "OPEN"
    clock.advance(0.6)
    h3.srv.tick(clock.mono())
    await h3.expect_ws_close(1008)
    # Past the deadline but before the next tick, the final fragment arrives: the receive path itself refuses it
    # (1008) and the late message is never delivered.
    h4 = mk(clock=clock)
    await h4.open(authenticate=True)
    h4.feed(_frame(OP_BINARY, b"late-", fin=False))
    clock.advance(30.5)
    h4.feed(_frame(OP_CONT, b"final"))
    await h4.expect_ws_close(1008)
    assert h4.reasons() == ["ws_policy"] and h4.handler.frames_of(h4.session) == []


async def test_nb_ws_28_ping_between_fragments(mk: Callable[..., Harness]) -> None:
    h = mk()
    await h.open()
    h.feed(_frame(OP_BINARY, b"hello ", fin=False) + _frame(OP_PING, b"p1") + _frame(OP_CONT, b"world"))
    await wait_until(lambda: h.pongs() == [b"p1"])
    assert h.handler.frames_of(h.session) == [b"hello world"]
    # Across reads: the pong is sent while the message is still incomplete.
    h.feed(_frame(OP_TEXT, "h€".encode()[:2], fin=False))
    h.feed(_frame(OP_PING, b"p2"))
    await wait_until(lambda: h.pongs() == [b"p1", b"p2"])
    assert h.handler.frames_of(h.session) == [b"hello world"]
    h.feed(_frame(OP_CONT, "h€".encode()[2:3], fin=False), _frame(OP_PONG, b""), _frame(OP_CONT, "h€".encode()[3:]))
    assert h.handler.frames_of(h.session) == [b"hello world", "h€".encode()]
    await _settle()
    assert h.session.state == "OPEN" and h.pongs() == [b"p1", b"p2"]


async def test_nb_ws_29_only_latest_unanswered_ping_answered(mk: Callable[..., Harness]) -> None:
    h = mk()
    await h.open(authenticate=True)
    h.feed(_frame(OP_PING, b"p1") + _frame(OP_PING, b"p2") + _frame(OP_PING, b"p3"))
    await _settle()
    assert h.pongs() == [b"p3"]
    h.feed(_frame(OP_PING, b"p4"))
    await _settle()
    assert h.pongs() == [b"p3", b"p4"]
    h.feed(_frame(OP_PING, b"p5"), _frame(OP_PING, b"p6"))  # separate reads, writer not yet scheduled
    await _settle()
    assert h.pongs() == [b"p3", b"p4", b"p6"]
    assert h.session.state == "OPEN"


@st.composite
def _valid_streams(draw: st.DrawFn) -> tuple[bytes, list[WsEvent]]:
    frames: list[bytes] = []
    expected: list[WsEvent] = []

    def mask() -> bytes:
        return draw(st.binary(min_size=4, max_size=4))

    def control() -> None:
        op = draw(st.sampled_from([OP_PING, OP_PONG]))
        body = draw(st.binary(max_size=125))
        frames.append(_frame(op, body, mask=mask()))
        expected.append(WsEvent("ping" if op == OP_PING else "pong", body))

    for _ in range(draw(st.integers(1, 4))):
        if draw(st.booleans()):
            op, payload = OP_TEXT, draw(st.text(min_size=1, max_size=60)).encode("utf-8")
        else:
            op, payload = OP_BINARY, draw(st.binary(min_size=1, max_size=300))
        nfrag = draw(st.integers(1, min(4, len(payload))))
        cuts = (
            draw(st.lists(st.integers(1, len(payload) - 1), min_size=nfrag - 1, max_size=nfrag - 1, unique=True))
            if nfrag > 1
            else []
        )
        bounds = [0, *sorted(cuts), len(payload)]
        for i in range(nfrag):
            if i and draw(st.booleans()):
                control()
            part = payload[bounds[i] : bounds[i + 1]]
            frames.append(_frame(op if i == 0 else OP_CONT, part, fin=i == nfrag - 1, mask=mask()))
        expected.append(WsEvent("data", payload))
        if draw(st.booleans()):
            control()
    if draw(st.booleans()):
        code = draw(st.sampled_from([1000, 1001, 1008, 3000, 4999]))
        body = struct.pack("!H", code) + draw(st.text(max_size=20)).encode("utf-8")
        frames.append(_frame(OP_CLOSE, body, mask=mask()))
        expected.append(WsEvent("close", body, code))
    return b"".join(frames), expected


@settings(
    max_examples=200,
    deadline=None,
    derandomize=True,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large],
)
@given(sample=_valid_streams(), data=st.data())
def test_nb_ws_30_split_and_mutation_consistency(sample: tuple[bytes, list[WsEvent]], data: st.DataObject) -> None:
    stream, expected = sample
    cuts = data.draw(st.lists(st.integers(0, len(stream)), max_size=24), label="cuts")
    assert _run([stream]) == (expected, None)
    assert _run(_chunks(stream, cuts)) == (expected, None)
    assert _run(_chunks(stream, range(1, len(stream)))) == (expected, None)
    # Mutations: only WsProtocolError may escape (_run lets anything else propagate), with the same outcome
    # however the bytes are split; events seen before an error are a prefix of the byte-at-a-time events.
    muts = data.draw(
        st.lists(st.tuples(st.integers(0, len(stream) - 1), st.integers(1, 255)), min_size=1, max_size=4),
        label="mutations",
    )
    buf = bytearray(stream)
    for pos, x in muts:
        buf[pos] ^= x
    _assert_split_consistent(bytes(buf), cuts, expect_masked=True)
    junk = data.draw(st.binary(max_size=256), label="junk")
    junk_cuts = data.draw(st.lists(st.integers(0, len(junk)), max_size=8), label="junk_cuts")
    for masked in (True, False):
        _assert_split_consistent(junk, junk_cuts, expect_masked=masked)


def _assert_split_consistent(data: bytes, cuts: list[int], *, expect_masked: bool) -> None:
    ev_one, code_one = _run([data], expect_masked=expect_masked)
    ev_split, code_split = _run(_chunks(data, cuts), expect_masked=expect_masked)
    ev_byte, code_byte = _run(_chunks(data, range(1, len(data))), expect_masked=expect_masked)
    assert code_one == code_split == code_byte
    if code_one is None:
        assert ev_one == ev_split == ev_byte
    else:
        assert ev_one == [] and ev_split == ev_byte[: len(ev_split)]


# ------------------------------------------------------------------------------------------ §7.1 (40, 41)


async def test_nb_ws_40_oversized_head_single_read_431(mk: Callable[..., Harness]) -> None:
    big = _padded_request(9000)
    assert big.endswith(b"\r\n\r\n")
    # One read: rejected by the terminator position, never parsed (a POST/missing-Host head is still 431).
    for raw in (big, _padded_request(9000, method="POST"), _padded_request(9000, drop=("Host",))):
        with pytest.raises(HttpReject) as ei:
            UpgradeHeadScanner(8192).feed(raw)
        assert ei.value.status == 431
        h = mk()
        h.feed(raw)
        await h.expect_http_reject(431)

    @settings(max_examples=200, deadline=None, derandomize=True)
    @given(cuts=st.lists(st.integers(0, len(big)), max_size=16))
    def any_split_is_431(cuts: list[int]) -> None:
        chunks = _chunks(big, cuts)
        sc = UpgradeHeadScanner(8192)
        with pytest.raises(HttpReject) as ei:
            for c in chunks:
                assert sc.feed(c) is None
        assert ei.value.status == 431
        h = mk()
        h.feed(*chunks)
        assert h.tr.log == [("write", _error_bytes(431)), ("close", b"")]
        assert h.handler.connected == []

    any_split_is_431()

    # The limit is judged at the *first* terminator: an in-limit head followed by trailing bytes (even ones that
    # contain another terminator and push the total past the limit) is accepted, with the tail preserved.
    head = _padded_request(8000)
    tail = b"\x82\x85trailing\r\n\r\n" * 100

    @settings(max_examples=100, deadline=None, derandomize=True)
    @given(cuts=st.lists(st.integers(0, len(head) + len(tail)), max_size=16))
    def first_terminator_wins(cuts: list[int]) -> None:
        sc = UpgradeHeadScanner(8192)
        got: tuple[bytes, bytes] | None = None
        rest: list[bytes] = []
        for c in _chunks(head + tail, cuts):
            if got is None:
                got = sc.feed(c)
            else:
                rest.append(c)
        assert got is not None and got[0] == head and got[1] + b"".join(rest) == tail

    first_terminator_wins()
    await _settle()


async def test_nb_ws_41_error_responses_never_echo_request_headers(
    mk: Callable[..., Harness], caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    secret = "proxy-" + secrets.token_hex(16)
    tokens: list[str] = [secret]
    accepts: list[str] = []  # derived values: legitimately present in a 101, never in an error response

    def tok() -> str:
        t = secrets.token_hex(12)
        tokens.append(t)
        return t

    def key() -> str:
        k = base64.b64encode(os.urandom(16)).decode("ascii")
        tokens.append(k)
        accepts.append(ws_accept(k))
        return k

    def noisy(
        *, with_secret: bool = True, drop: Sequence[str] = (), extra: Sequence[tuple[str, str]] = (), **kw: Any
    ) -> bytes:
        override = {
            "Host": f"h{tok()}.example:7280",
            "Sec-WebSocket-Key": key(),
            "Sec-WebSocket-Protocol": f"x{tok()}, {SUBPROTOCOL}",
            **kw.pop("override", {}),
        }
        hdrs = [
            ("User-Agent", f"ua/{tok()}"),
            ("Cookie", f"sid={tok()}"),
            ("Authorization", f"Bearer {tok()}"),
            ("X-Request-Id", tok()),
        ]
        if with_secret:
            hdrs.append(("X-QGW-Proxy-Secret", tok()))
        return _request(drop=drop, override=override, extra=[*hdrs, *extra], **kw)

    def via_proxy(*xff: str) -> bytes:
        """Correct proxy secret, then the given X-Forwarded-For headers."""
        return noisy(with_secret=False, extra=[("X-QGW-Proxy-Secret", secret), *(("X-Forwarded-For", v) for v in xff)])

    allowed_origin = f"https://{tok()}.example"
    plain = {"ws": WsSettings(allowed_origins=(allowed_origin,))}
    proxy = {"proxy": ProxySettings(trusted=("127.0.0.1/32",), secret=secret)}
    cases: list[tuple[int, dict[str, Any], bytes]] = [
        (400, plain, noisy(drop=("Sec-WebSocket-Protocol",))),
        (400, plain, noisy(target=f"/qgw?{tok()}=1")),
        (400, plain, noisy(extra=[("Host", f"{tok()}.example")])),
        (400, plain, noisy(extra=[("Content-Length", str(10**15 + secrets.randbelow(10**15)))])),
        (400, plain, noisy(extra=[("Transfer-Encoding", f"chunked, x{tok()}")])),
        (400, plain, noisy(override={"Sec-WebSocket-Key": tok()})),
        (400, plain, noisy(override={"Upgrade": f"u{tok()}"})),
        (400, plain, noisy(drop=("Host",))),
        (400, plain, noisy(extra=[("X-QGW-Proxy-Secret", tok())])),
        (400, plain, noisy(raw_lines=[f" folded-{tok()}"])),
        (400, plain, noisy(extra=[(f"Bad{tok()}@", "v")])),
        (400, plain, noisy(extra=[("X-Bad", f"{tok()}\x01")])),
        (400, plain, noisy(version=f"HTTP/{tok()}")),
        (403, plain, noisy(extra=[("Origin", f"https://{tok()}.evil")])),
        (404, plain, noisy(target=f"/p{tok()}")),
        (405, plain, noisy(method=f"M{tok()}")),
        (426, plain, noisy(override={"Sec-WebSocket-Version": tok()})),
        (431, plain, noisy(extra=[("X-Pad", tok() * 400)])),
        (431, plain, noisy(extra=[(f"X-H{i}", tok()) for i in range(70)])),
        (403, {**proxy, "peer": "10.1.2.3"}, via_proxy("203.0.113.9")),  # untrusted direct peer
        (403, proxy, noisy(extra=[("X-Forwarded-For", "203.0.113.9")])),  # wrong secret
        (400, proxy, via_proxy()),
        (400, proxy, via_proxy(tok())),
        (400, proxy, via_proxy(", ".join(["203.0.113.9"] * 17))),
        (400, proxy, via_proxy("127.0.0.1")),
        (403, {**proxy, "banned": "198.51.100.7"}, via_proxy("198.51.100.7")),
        (503, {**proxy, "occupied": "198.51.100.8"}, via_proxy("198.51.100.8")),
        (101, proxy, via_proxy("203.0.113.9")),
    ]
    outputs: list[bytes] = []
    error_outputs: list[bytes] = []
    metric_keys: set[str] = set()
    for status, kw, raw in cases:
        kw = dict(kw)
        banned, occupied = kw.pop("banned", None), kw.pop("occupied", None)
        if occupied is not None:
            kw["limiter"] = ConnectionLimiter(max_per_ip=1, clock=FakeClock())
            assert not isinstance(kw["limiter"].admit(occupied), str)
        h = mk(**kw)
        if banned is not None:
            for _ in range(10):
                if h.srv.limiter.is_banned(banned):
                    break
                h.srv.limiter.record_auth_failure(banned)
            assert h.srv.limiter.is_banned(banned)
        h.feed(raw)
        if status == 101:
            assert h.http_head().startswith(b"HTTP/1.1 101 ")
        else:
            await h.expect_http_reject(status)
        outputs.append(h.tr.written)
        if status != 101:
            error_outputs.append(h.tr.written)
        metric_keys.update(h.srv.metrics)
    assert len(error_outputs) == len(cases) - 1
    for t in tokens:
        for out in outputs:
            assert t.encode().lower() not in out.lower(), t
        assert t not in caplog.text and all(t not in k for k in metric_keys), t
    for a in accepts:
        assert all(a.encode() not in out for out in error_outputs), a
    for status in _REASONS:
        assert http_error_response(status) == _error_bytes(status)
    # The proxy secret leaves the header table as soon as it is parsed and is excluded from repr().
    head = _request(extra=[("X-QGW-Proxy-Secret", secret), ("X-Other", "v")])
    req = parse_upgrade_head(head)
    assert req.proxy_secret == secret and "x-qgw-proxy-secret" not in req.headers
    assert secret not in repr(req) and secret not in repr(req.headers)
