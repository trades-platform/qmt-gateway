"""RFC 6455 minimal subset for the northbound ``ws``/``wss`` transports (design D4, D8; §3.12).

* Server upgrade parser: bounded by the position of the *first* ``\\r\\n\\r\\n`` (incremental scan rewinding 3
  bytes), strict request line / header grammar, single-valued headers, no request body, exact path, sub-protocol
  ``qgw.nb.v1``, Origin allow-list, no extensions; error responses never echo any request header.
* Frame state machine shared by server (expects masked frames) and client (expects unmasked frames): minimal
  length encoding, RSV/opcode/control-frame rules, non-empty data frames, ≤128 fragments, size checked before
  any allocation, UTF-8 text, close payload validation.
* ``WsPeerSession`` reuses ``TcpPeerSession`` (HI/LO scheduler, budgets, ordered graceful close): only inbound
  bytes (``_on_bytes``), outbound framing (``_wire_bytes``) and the Close trailer differ.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import hashlib
import logging
import os
import re
import struct
from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from typing import Any, cast

from qmt_gateway.clock import Clock
from qmt_gateway.constants import NB_WS_SUBPROTOCOL
from qmt_gateway.errors import ConfigError
from qmt_gateway.transport.limits import ConnectionLimiter
from qmt_gateway.transport.proxy import (
    PROXY_SECRET_HEADER,
    XFF_HEADER,
    XffError,
    effective_client_ip,
    ip_in_cidrs,
    parse_cidrs,
    secret_matches,
)
from qmt_gateway.transport.spi import (
    ClientHandler,
    ClientTransport,
    Endpoint,
    Prio,
    ServerHandler,
    SessionSecurity,
    TransportOptions,
    is_canonical_loopback_literal,
    is_loopback_ip,
)
from qmt_gateway.transport.tcp import TcpPeerSession, TcpServerTransport, _TcpClientProtocol
from qmt_gateway.transport.tls import (
    CB_TYPE_CERT_SHA256,
    ProxyCertHolder,
    build_client_context,
    verify_server_peer,
)

log = logging.getLogger("qmt_gateway.transport.ws")

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
MAX_REQUEST_LINE = 2048
MAX_HEADER_LINES = 64
MAX_RESPONSE_HEAD = 8192
MAX_FRAGMENTS = 128
PREAUTH_MAX_CONTROL_FRAMES = 8
PING_RATE_PER_S = 20.0
PING_BURST = 40.0
FRAGMENT_TIMEOUT_S = 30.0
ALERT_INTERVAL_S = 60.0

OP_CONT = 0x0
OP_TEXT = 0x1
OP_BINARY = 0x2
OP_CLOSE = 0x8
OP_PING = 0x9
OP_PONG = 0xA
_KNOWN_OPCODES = frozenset({OP_CONT, OP_TEXT, OP_BINARY, OP_CLOSE, OP_PING, OP_PONG})

CLOSE_NORMAL = 1000
CLOSE_GOING_AWAY = 1001
CLOSE_PROTOCOL_ERROR = 1002
CLOSE_INVALID_DATA = 1007
CLOSE_POLICY = 1008
CLOSE_TOO_BIG = 1009
CLOSE_INTERNAL = 1011

# Session close reason -> WS close status code (D4, D18).
_REASON_CODES: dict[str, int] = {
    "server_stop": CLOSE_GOING_AWAY,
    "gateway_stop": CLOSE_GOING_AWAY,
    "bad_frame": CLOSE_PROTOCOL_ERROR,
    "auth_fail": CLOSE_POLICY,
    "auth_failed": CLOSE_POLICY,
    "auth_timeout": CLOSE_POLICY,
    "timeout": CLOSE_POLICY,
    "hb_timeout": CLOSE_POLICY,
    "superseded": CLOSE_POLICY,
    "replaced": CLOSE_POLICY,
    "revoked": CLOSE_POLICY,
    "ws_policy": CLOSE_POLICY,
    "event_too_large": CLOSE_TOO_BIG,
    "too_large": CLOSE_TOO_BIG,
    "writer_error": CLOSE_INTERNAL,
    "internal_error": CLOSE_INTERNAL,
}

_HTTP_REASONS = {
    400: "Bad Request",
    403: "Forbidden",
    404: "Not Found",
    405: "Method Not Allowed",
    426: "Upgrade Required",
    431: "Request Header Fields Too Large",
    503: "Service Unavailable",
}
_TOKEN_RE = re.compile(r"^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$")
_SINGLE_VALUE = frozenset(
    {"host", "origin", "upgrade", "sec-websocket-key", "sec-websocket-version", PROXY_SECRET_HEADER}
)
_RESERVED_CLIENT_HEADERS = frozenset({"host", "upgrade", "connection", "content-length", "transfer-encoding", "origin"})


def ws_accept(key: str) -> str:
    """``Sec-WebSocket-Accept`` for a client key (RFC 6455 §4.2.2)."""
    return base64.b64encode(hashlib.sha1((key + WS_GUID).encode("ascii")).digest()).decode("ascii")


def http_error_response(status: int) -> bytes:
    """Fixed-shape error response; never echoes any request header (incl. ``X-QGW-Proxy-Secret``)."""
    extra = "Sec-WebSocket-Version: 13\r\n" if status == 426 else ""
    return (
        f"HTTP/1.1 {status} {_HTTP_REASONS.get(status, 'Error')}\r\n"
        f"Connection: close\r\n{extra}Content-Length: 0\r\n\r\n"
    ).encode("ascii")


@dataclass(frozen=True, slots=True)
class WsSettings:
    allowed_origins: tuple[str, ...] = ()
    max_handshake_bytes: int = 8192
    # Client side: extra request headers (e.g. access tokens); reserved names are rejected at construction.
    extra_headers: tuple[tuple[str, str], ...] = ()


class HttpReject(Exception):
    def __init__(self, status: int, reason: str) -> None:
        super().__init__(f"{status} {reason}")
        self.status = status
        self.reason = reason


class WsProtocolError(Exception):
    def __init__(self, code: int, reason: str) -> None:
        super().__init__(f"{code} {reason}")
        self.code = code
        self.reason = reason


# ------------------------------------------------------------------------------------------ upgrade request


class UpgradeHeadScanner:
    """Accumulates the upgrade head; limit judged by the end of the *first* terminator, however data is split."""

    __slots__ = ("_buf", "_scan_from", "_max")

    def __init__(self, max_bytes: int) -> None:
        self._buf = bytearray()
        self._scan_from = 0
        self._max = max_bytes

    def feed(self, data: bytes) -> tuple[bytes, bytes] | None:
        buf = self._buf
        buf += data
        idx = buf.find(b"\r\n\r\n", max(0, self._scan_from - 3))
        if idx < 0:
            if len(buf) > self._max:
                raise HttpReject(431, "head_too_large")
            self._scan_from = len(buf)
            return None
        end = idx + 4
        if end > self._max:
            raise HttpReject(431, "head_too_large")
        head = bytes(buf[:end])
        tail = bytes(buf[end:])
        buf.clear()
        return head, tail


@dataclass(slots=True)
class UpgradeRequest:
    method: str
    target: str
    headers: dict[str, list[str]]
    proxy_secret: str | None = field(default=None, repr=False)

    def one(self, name: str) -> str | None:
        vals = self.headers.get(name)
        return vals[0] if vals else None

    def xff(self) -> list[str]:
        return list(self.headers.get(XFF_HEADER, ()))


def parse_upgrade_head(head: bytes) -> UpgradeRequest:
    """Grammar-level parse (request line, header table). Semantics are checked by :func:`validate_upgrade`."""
    lines = head[:-4].split(b"\r\n")
    request_line = lines[0]
    if len(request_line) > MAX_REQUEST_LINE:
        raise HttpReject(400, "request_line_too_long")
    try:
        rl = request_line.decode("ascii")
    except UnicodeDecodeError:
        raise HttpReject(400, "request_line") from None
    parts = rl.split(" ")
    if len(parts) != 3 or not all(parts):
        raise HttpReject(400, "request_line")
    method, target, version = parts
    if len(lines) - 1 > MAX_HEADER_LINES:
        raise HttpReject(431, "too_many_headers")
    headers: dict[str, list[str]] = {}
    secret: str | None = None
    for raw in lines[1:]:
        if not raw or raw[:1] in (b" ", b"\t"):
            raise HttpReject(400, "obs_fold")
        name_b, sep, value_b = raw.partition(b":")
        if not sep:
            raise HttpReject(400, "header_syntax")
        try:
            name = name_b.decode("ascii")
        except UnicodeDecodeError:
            raise HttpReject(400, "header_name") from None
        if not _TOKEN_RE.fullmatch(name):
            raise HttpReject(400, "header_name")
        if any(not (0x20 <= b <= 0x7E or b == 0x09) for b in value_b):
            raise HttpReject(400, "header_value")
        value = value_b.decode("ascii").strip(" \t")
        lname = name.lower()
        if lname == PROXY_SECRET_HEADER:
            # Pulled out of the header table immediately: no response/log/metric can ever contain it.
            if secret is not None:
                raise HttpReject(400, "duplicate_header")
            secret = value
            continue
        vals = headers.setdefault(lname, [])
        if lname in _SINGLE_VALUE and vals:
            raise HttpReject(400, "duplicate_header")
        vals.append(value)
    # Version first: a non-HTTP/1.1 request (e.g. the HTTP/2 preface "PRI * HTTP/2.0") is not a WebSocket
    # upgrade at all -> 400, never 405 (D5: h2-only clients on wss get 400).
    if version != "HTTP/1.1":
        raise HttpReject(400, "http_version")
    if method != "GET":
        raise HttpReject(405, "method")
    return UpgradeRequest(method=method, target=target, headers=headers, proxy_secret=secret)


def _tokens(values: Sequence[str]) -> list[str]:
    return [t.strip(" \t").lower() for v in values for t in v.split(",") if t.strip(" \t")]


def validate_upgrade(req: UpgradeRequest, *, path: str, allowed_origins: Sequence[str]) -> str:
    """Semantic checks in D4 order; returns the client key."""
    target = req.target
    if "?" in target or "#" in target:
        raise HttpReject(400, "query")
    if target != path:
        raise HttpReject(404, "path")
    h = req.headers
    if "content-length" in h or "transfer-encoding" in h:
        raise HttpReject(400, "body")
    if not h.get("host"):
        raise HttpReject(400, "host")
    upgrade = req.one("upgrade")
    if upgrade is None or upgrade.lower() != "websocket":
        raise HttpReject(400, "upgrade")
    if "upgrade" not in _tokens(h.get("connection", [])):
        raise HttpReject(400, "connection")
    if req.one("sec-websocket-version") != "13":
        raise HttpReject(426, "version")
    key = req.one("sec-websocket-key") or ""
    try:
        raw_key = base64.b64decode(key.encode("ascii"), validate=True)
    except (binascii.Error, ValueError, UnicodeEncodeError):
        raise HttpReject(400, "key") from None
    if len(raw_key) != 16:
        raise HttpReject(400, "key")
    protocols = [t.strip(" \t") for v in h.get("sec-websocket-protocol", []) for t in v.split(",")]
    if NB_WS_SUBPROTOCOL not in protocols:
        raise HttpReject(400, "subprotocol")
    origin = req.one("origin")
    if origin is not None and origin not in allowed_origins:
        raise HttpReject(403, "origin")
    return key


def upgrade_response(key: str) -> bytes:
    return (
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Accept: {ws_accept(key)}\r\n"
        f"Sec-WebSocket-Protocol: {NB_WS_SUBPROTOCOL}\r\n"
        "\r\n"
    ).encode("ascii")


# ------------------------------------------------------------------------------------------ frames


def _apply_mask(data: bytes, mask: bytes) -> bytes:
    n = len(data)
    if n == 0:
        return b""
    m = (mask * (n // 4 + 1))[:n]
    return (int.from_bytes(data, "big") ^ int.from_bytes(m, "big")).to_bytes(n, "big")


def encode_ws_frame(opcode: int, payload: bytes, *, mask: bytes | None = None, fin: bool = True) -> bytes:
    n = len(payload)
    b0 = (0x80 if fin else 0) | opcode
    mbit = 0x80 if mask is not None else 0
    if n < 126:
        head = struct.pack("!BB", b0, mbit | n)
    elif n < 65536:
        head = struct.pack("!BBH", b0, mbit | 126, n)
    else:
        head = struct.pack("!BBQ", b0, mbit | 127, n)
    if mask is None:
        return head + payload
    return head + mask + _apply_mask(payload, mask)


def close_payload(code: int) -> bytes:
    return struct.pack("!H", code)


def _valid_close_code(code: int) -> bool:
    return code in (1000, 1001, 1002, 1003, 1007, 1008, 1009, 1010, 1011) or 3000 <= code <= 4999


@dataclass(frozen=True, slots=True)
class WsEvent:
    kind: str  # data | ping | pong | close
    payload: bytes = b""
    code: int | None = None


class WsFrameParser:
    """Incremental RFC 6455 frame/message parser (no allocation before the length checks pass)."""

    def __init__(self, *, expect_masked: bool, max_message_bytes: int, max_fragments: int = MAX_FRAGMENTS) -> None:
        self._expect_masked = expect_masked
        self._max_message = max_message_bytes
        self._max_fragments = max_fragments
        self._buf = bytearray()
        self._msg_parts: list[bytes] = []
        self._msg_len = 0
        self._msg_opcode: int | None = None
        self._msg_frags = 0
        self._closed = False

    def set_max_message_bytes(self, n: int) -> None:
        if n <= 0:
            raise ValueError("max_message_bytes must be positive")
        self._max_message = n

    @property
    def in_message(self) -> bool:
        return self._msg_opcode is not None

    @property
    def buffered(self) -> int:
        return len(self._buf) + self._msg_len

    def feed(self, data: bytes) -> list[WsEvent]:
        if self._closed:
            return []
        buf = self._buf
        buf += data
        events: list[WsEvent] = []
        pos = 0
        n = len(buf)
        while not self._closed:
            if n - pos < 2:
                break
            b0 = buf[pos]
            b1 = buf[pos + 1]
            fin = bool(b0 & 0x80)
            if b0 & 0x70:
                raise WsProtocolError(CLOSE_PROTOCOL_ERROR, "rsv")
            opcode = b0 & 0x0F
            if opcode not in _KNOWN_OPCODES:
                raise WsProtocolError(CLOSE_PROTOCOL_ERROR, "opcode")
            masked = bool(b1 & 0x80)
            if masked != self._expect_masked:
                raise WsProtocolError(CLOSE_PROTOCOL_ERROR, "mask")
            ln = b1 & 0x7F
            hdr = 2
            if ln == 126:
                if n - pos < 4:
                    break
                ln = int.from_bytes(buf[pos + 2 : pos + 4], "big")
                hdr = 4
                if ln < 126:
                    raise WsProtocolError(CLOSE_PROTOCOL_ERROR, "non_minimal_length")
            elif ln == 127:
                if n - pos < 10:
                    break
                ln = int.from_bytes(buf[pos + 2 : pos + 10], "big")
                hdr = 10
                if ln >> 63:
                    raise WsProtocolError(CLOSE_PROTOCOL_ERROR, "length_msb")
                if ln < 65536:
                    raise WsProtocolError(CLOSE_PROTOCOL_ERROR, "non_minimal_length")
            is_control = opcode >= 0x8
            if is_control:
                if not fin or ln > 125:
                    raise WsProtocolError(CLOSE_PROTOCOL_ERROR, "control_frame")
            else:
                if ln == 0:
                    raise WsProtocolError(CLOSE_PROTOCOL_ERROR, "empty_data_frame")
                if opcode == OP_CONT:
                    if self._msg_opcode is None:
                        raise WsProtocolError(CLOSE_PROTOCOL_ERROR, "orphan_continuation")
                elif self._msg_opcode is not None:
                    raise WsProtocolError(CLOSE_PROTOCOL_ERROR, "interleaved_message")
                if self._msg_frags + 1 > self._max_fragments:
                    raise WsProtocolError(CLOSE_TOO_BIG, "too_many_fragments")
                if self._msg_len + ln > self._max_message:
                    raise WsProtocolError(CLOSE_TOO_BIG, "message_too_big")
            mlen = 4 if masked else 0
            if n - pos < hdr + mlen + ln:
                break
            start = pos + hdr + mlen
            payload = bytes(buf[start : start + ln])
            if masked:
                payload = _apply_mask(payload, bytes(buf[pos + hdr : start]))
            pos = start + ln
            if is_control:
                events.append(self._control(opcode, payload))
                continue
            if opcode != OP_CONT:
                self._msg_opcode = opcode
            self._msg_parts.append(payload)
            self._msg_len += ln
            self._msg_frags += 1
            if fin:
                msg = self._msg_parts[0] if len(self._msg_parts) == 1 else b"".join(self._msg_parts)
                text = self._msg_opcode == OP_TEXT
                self._msg_parts = []
                self._msg_len = 0
                self._msg_frags = 0
                self._msg_opcode = None
                if text:
                    try:
                        msg.decode("utf-8")
                    except UnicodeDecodeError:
                        raise WsProtocolError(CLOSE_INVALID_DATA, "invalid_utf8") from None
                events.append(WsEvent("data", msg))
        del buf[:pos]
        return events

    def _control(self, opcode: int, payload: bytes) -> WsEvent:
        if opcode == OP_PING:
            return WsEvent("ping", payload)
        if opcode == OP_PONG:
            return WsEvent("pong", payload)
        if len(payload) == 1:
            raise WsProtocolError(CLOSE_PROTOCOL_ERROR, "close_payload")
        code: int | None = None
        if len(payload) >= 2:
            code = int.from_bytes(payload[:2], "big")
            if not _valid_close_code(code):
                raise WsProtocolError(CLOSE_PROTOCOL_ERROR, "close_code")
            try:
                payload[2:].decode("utf-8")
            except UnicodeDecodeError:
                raise WsProtocolError(CLOSE_PROTOCOL_ERROR, "close_reason") from None
        self._closed = True
        return WsEvent("close", payload, code)


# ------------------------------------------------------------------------------------------ server


class WsPeerSession(TcpPeerSession):
    """``UPGRADING → OPEN → CLOSING → CLOSED``; the protocol layer sees the session only after ``101``."""

    graceful_on_error = True

    def __init__(
        self,
        opts: TransportOptions,
        handler: ServerHandler,
        limiter: ConnectionLimiter,
        *,
        server: WsServerTransport,
    ) -> None:
        super().__init__(opts, handler, limiter, server=server)
        self._ws_server = server
        self.state = "UPGRADING"
        self._scanner = UpgradeHeadScanner(server.ws.max_handshake_bytes)
        self._parser = WsFrameParser(expect_masked=True, max_message_bytes=opts.preauth_max_frame_bytes)
        self._pong_slot: bytes | None = None
        self._close_code: int | None = None
        self._preauth_ctrl = 0
        self._ping_tokens = PING_BURST
        self._ping_mono: float | None = None
        self._frag_start: float | None = None
        self._peer_trusted = False

    # ---- admission

    def _admission_key(self, tr: asyncio.Transport) -> tuple[str, bool] | None:
        srv = self._ws_server
        self._peer_trusted = bool(srv.trusted) and ip_in_cidrs(self.remote_ip, srv.trusted)
        return self.remote_ip, self._peer_trusted

    def _on_admitted(self) -> None:
        return None  # stays UPGRADING (registered as pending) until 101

    # ---- inbound

    def _on_bytes(self, data: bytes) -> None:
        if self.state == "UPGRADING":
            try:
                res = self._scanner.feed(data)
            except HttpReject as rej:
                self._reject_upgrade(rej.status, rej.reason)
                return
            if res is not None:
                self._handle_upgrade(*res)
            return
        self._feed_frames(data)

    def _fragment_expired(self, now_mono: float) -> bool:
        """The pending fragmented message passed its deadline (30 s; the pre-auth deadline before auth)."""
        start = self._frag_start
        if start is None:
            return False
        limit = start + FRAGMENT_TIMEOUT_S
        deadline = self._deadline()
        if not self._authenticated and deadline is not None:
            limit = deadline
        return now_mono >= limit

    def _feed_frames(self, data: bytes) -> None:
        # Checked on the receive path too, not only by tick(): bytes that would complete (or continue) an expired
        # message are never parsed, so a late final fragment is never delivered (1008).
        if self._parser.in_message and self._fragment_expired(self._clock.mono()):
            self._ws_fail(CLOSE_POLICY, "ws_policy")
            return
        try:
            events = self._parser.feed(data)
        except WsProtocolError as exc:
            log.debug("ws peer %s protocol error: %s", self.peer_id, exc.reason)
            self._ws_fail(exc.code, "bad_frame")
            return
        if self._parser.in_message:
            # A message completed in this read means the pending one also started in it: restart the clock.
            if self._frag_start is None or any(ev.kind == "data" for ev in events):
                self._frag_start = self._clock.mono()
        else:
            self._frag_start = None
        if events:
            self._inbox.extend(events)
            if not self._dispatch_scheduled:
                self._drain_inbox()

    def _dispatch_item(self, item: Any) -> int:
        ev = cast(WsEvent, item)
        if ev.kind == "data":
            return super()._dispatch_item(ev.payload)
        if ev.kind == "close":
            self._close_code = ev.code if ev.code is not None else CLOSE_NORMAL
            self.close("peer_close")
            return len(ev.payload)
        if not self._authenticated:
            self._preauth_ctrl += 1
            if self._preauth_ctrl > PREAUTH_MAX_CONTROL_FRAMES:
                self._ws_fail(CLOSE_POLICY, "ws_policy")
                return len(ev.payload)
        if ev.kind == "ping":
            if self._authenticated and not self._take_ping_token():
                self._ws_fail(CLOSE_POLICY, "ws_policy")
                return len(ev.payload)
            self._pong_slot = ev.payload  # only the most recent unanswered ping is answered (RFC 6455 §5.5.3)
            self._writer_wake.set()
        return len(ev.payload)

    def _take_ping_token(self) -> bool:
        now = self._clock.mono()
        last = self._ping_mono
        self._ping_mono = now
        if last is not None:
            self._ping_tokens = min(PING_BURST, self._ping_tokens + (now - last) * PING_RATE_PER_S)
        if self._ping_tokens < 1.0:
            return False
        self._ping_tokens -= 1.0
        return True

    def _ws_fail(self, code: int, reason: str) -> None:
        if self._close_code is None:
            self._close_code = code
        self.close(reason)

    # ---- upgrade

    def _handle_upgrade(self, head: bytes, tail: bytes) -> None:
        srv = self._ws_server
        try:
            req = parse_upgrade_head(head)
            key = validate_upgrade(req, path=srv.ep.path, allowed_origins=srv.ws.allowed_origins)
        except HttpReject as rej:
            self._reject_upgrade(rej.status, rej.reason)
            return
        secret, req.proxy_secret = req.proxy_secret, None
        if srv.opts.proxy is not None and not self._proxy_pipeline(req, secret):
            return
        deadline = self._deadline()
        if deadline is not None and self._clock.mono() >= deadline:
            self._upgrade_timeout()
            return
        tr = self._transport
        if tr is None:
            return
        tr.write(upgrade_response(key))
        self.state = "OPEN"
        self._connect_handler()
        if tail and not self._closed:
            self._feed_frames(tail)

    def _proxy_pipeline(self, req: UpgradeRequest, secret: str | None) -> bool:
        srv = self._ws_server
        proxy = srv.opts.proxy
        assert proxy is not None
        if not self._peer_trusted:
            self._reject_upgrade(403, "untrusted_peer", proxy_reason="untrusted_peer")
            return False
        if not secret_matches(secret, proxy.secret):
            srv._proxy_secret_mismatch()
            self._reject_upgrade(403, "secret", proxy_reason="secret")
            return False
        try:
            eff = effective_client_ip(req.xff(), srv.trusted)
        except XffError as exc:
            self._reject_upgrade(400, exc.reason, proxy_reason=exc.reason)
            return False
        ticket = self._ticket
        assert ticket is not None
        res = self._limiter.rebind(ticket, eff)
        if res == "banned":
            self._reject_upgrade(403, "banned", proxy_reason="banned")
            return False
        if res is not None:
            self._reject_upgrade(503, "max_per_source", proxy_reason="max_per_source")
            return False
        cands = srv.proxy_cert_holder.current() if srv.proxy_cert_holder is not None else ()
        base = self.security()
        self._security = replace(
            base,
            effective_ip=eff,
            loopback=is_loopback_ip(eff),
            proxied=True,
            client_cert_sha256=None,
            cb_type=CB_TYPE_CERT_SHA256 if cands else "none",
            cb_candidates=tuple(cands),
            limiter_key=ticket.counted_key,
        )
        return True

    def _reject_upgrade(self, status: int, reason: str, *, proxy_reason: str | None = None) -> None:
        srv = self._ws_server
        srv._count(f"nb_ws_upgrade_fail_total{{status={status}}}")
        if proxy_reason is not None:
            srv._count(f"nb_proxy_reject_total{{reason={proxy_reason}}}")
        log.debug("ws upgrade rejected on %s: %s %s", srv.listener_id, status, reason)
        self._close_upgrading(f"ws_upgrade_{status}", http_error_response(status))

    def _upgrade_timeout(self) -> None:
        self._ws_server._count("nb_ws_upgrade_fail_total{status=timeout}")
        self.record_auth_failure("ws_upgrade_timeout")
        self._close_upgrading("timeout", None)

    def _close_upgrading(self, reason: str, response: bytes | None) -> None:
        if self._closed:
            return
        self._closed = True
        self._close_reason = reason
        self._inbox.clear()
        self._writer_wake.set()
        tr = self._transport
        if tr is None:
            return
        if response is None:
            self._abort_transport()
            return
        try:
            tr.write(response)
            tr.close()
        except Exception:
            self._abort_transport()
            return
        loop = asyncio.get_running_loop()
        self._flush_timer = loop.call_later(self._opts.close_flush_timeout_ms / 1000.0, self._flush_timeout)

    # ---- outbound / close

    def _wire_bytes(self, frame: bytes) -> bytes:
        return encode_ws_frame(OP_BINARY, frame)

    def _next_control(self) -> bytes | None:
        slot = self._pong_slot
        if slot is None or self.state != "OPEN" or self._lost:
            return None
        self._pong_slot = None
        return encode_ws_frame(OP_PONG, slot)

    def _close_trailer(self) -> bytes | None:
        if self.state != "OPEN":
            return None
        self.state = "CLOSING"
        code = self._close_code
        if code is None:
            code = _REASON_CODES.get(self._close_reason, CLOSE_NORMAL)
        return encode_ws_frame(OP_CLOSE, close_payload(code))

    def close(self, reason: str, terminal: bytes | None = None) -> None:
        if self.state == "UPGRADING":
            self._close_upgrading(reason, None)
            return
        super().close(reason, terminal)

    def connection_lost(self, exc: Exception | None) -> None:
        self.state = "CLOSED"
        super().connection_lost(exc)

    def set_max_frame_bytes(self, n: int) -> None:
        self._parser.set_max_message_bytes(n)

    def tick(self, now_mono: float) -> None:
        if self._closed:
            return
        deadline = self._deadline()
        if self.state == "UPGRADING":
            if deadline is not None and now_mono >= deadline:
                self._upgrade_timeout()
            return
        if self._fragment_expired(now_mono):
            self._ws_fail(CLOSE_POLICY, "ws_policy")

    @property
    def close_code(self) -> int | None:
        return self._close_code


class WsServerTransport(TcpServerTransport):
    """``ws://`` (plain, optional same-host proxy pipeline) and ``wss://`` (via ``_TlsAcceptGate``)."""

    def __init__(
        self,
        ep: Endpoint,
        opts: TransportOptions,
        handler: ServerHandler,
        *,
        limiter: ConnectionLimiter | None = None,
        clock: Clock | None = None,
    ) -> None:
        if ep.scheme not in ("ws", "wss"):
            raise ValueError(f"not a WebSocket endpoint: {ep.raw!r}")
        if ep.scheme == "wss" and opts.proxy is not None:
            raise ConfigError("wss:// listeners must not configure proxy")
        super().__init__(ep, opts, handler, limiter=limiter, clock=clock)
        self.ws = opts.ws or WsSettings()
        proxy = opts.proxy
        self.trusted = parse_cidrs(proxy.trusted) if proxy is not None else ()
        self.proxy_cert_holder: ProxyCertHolder | None = None
        if proxy is not None and proxy.cert_files:
            self.proxy_cert_holder = ProxyCertHolder(
                proxy.cert_files, listener=ep.raw, clock=self._clock, reload_timeout_s=proxy.reload_timeout_s
            )
        self._last_secret_alert: float | None = None

    def _new_session(self) -> WsPeerSession:
        return WsPeerSession(self.opts, self.handler, self.limiter, server=self)

    async def start(self) -> None:
        holder = self.proxy_cert_holder
        if holder is not None:
            holder.alert_fn = self.alert_fn
            await holder.load_initial()
        try:
            await super().start()
        except BaseException:
            if holder is not None:
                holder.stop()
            raise

    async def stop(self, grace_s: float = 1.0) -> None:
        await super().stop(grace_s)
        if self.proxy_cert_holder is not None:
            self.proxy_cert_holder.stop()

    def _proxy_secret_mismatch(self) -> None:
        now = self._clock.mono()
        last = self._last_secret_alert
        if last is not None and now - last < ALERT_INTERVAL_S:
            return
        self._last_secret_alert = now
        log.error("northbound proxy secret mismatch on %s (request rejected)", self.listener_id)
        fn = self.alert_fn
        if fn is not None:
            try:
                fn(
                    "NB_PROXY_SECRET_MISMATCH",
                    "ERROR",
                    f"proxy secret mismatch on {self.listener_id}",
                    {"listener": self.listener_id},
                )
            except Exception:
                log.exception("NB_PROXY_SECRET_MISMATCH alert failed")


# ------------------------------------------------------------------------------------------ client


_CLIENT_HEADER_VALUE_RE = re.compile(r"[\t\x20-\x7e]*")


def validate_client_headers(headers: object) -> tuple[tuple[str, str], ...]:
    """Validate client upgrade headers (D4.4/D21): a sequence (never a bare ``str``/``bytes``) of ``(str, str)``
    pairs; token names that are not reserved (``Host``, ``Origin``, ``Sec-WebSocket-*``, ... and
    ``X-QGW-Proxy-Secret``, any case); values of visible ASCII, SP and HTAB only (``^[\\t\\x20-\\x7e]*$``).
    Every error is a ``ConfigError`` naming at most the header name -- a header value is never echoed."""
    if isinstance(headers, (str, bytes, bytearray, memoryview)) or not isinstance(headers, Sequence):
        raise ConfigError("WebSocket headers must be a sequence of (name, value) pairs")
    out: list[tuple[str, str]] = []
    for item in headers:
        if not isinstance(item, tuple) or len(item) != 2:
            raise ConfigError("WebSocket headers must be a sequence of (name, value) pairs")
        name, value = item
        if not isinstance(name, str):
            raise ConfigError("WebSocket header names must be strings")
        lname = name.lower()
        if not _TOKEN_RE.fullmatch(name):
            raise ConfigError(f"invalid WebSocket header name {name!r}")
        if lname in _RESERVED_CLIENT_HEADERS or lname.startswith("sec-websocket-"):
            raise ConfigError(f"WebSocket header {name!r} is reserved")
        if lname == PROXY_SECRET_HEADER:
            raise ConfigError(f"WebSocket header {name!r} is reserved")
        if not isinstance(value, str):
            raise ConfigError(f"WebSocket header {name!r} value must be a string")
        if any(c in value for c in "\r\n\0"):
            raise ConfigError(f"WebSocket header {name!r} value contains CR/LF/NUL")
        if not _CLIENT_HEADER_VALUE_RE.fullmatch(value):
            raise ConfigError(f"WebSocket header {name!r} value must be visible ASCII, SP or HTAB")
        out.append((name, value))
    return tuple(out)


class _WsClientProtocol(_TcpClientProtocol):
    def __init__(self, opts: TransportOptions, handler: ClientHandler) -> None:
        super().__init__(opts, handler)
        self.state = "CONNECTING"
        self._head = bytearray()
        self._expected_accept = ""
        self.handshake: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._parser = WsFrameParser(expect_masked=False, max_message_bytes=opts.max_frame_bytes)
        self._close_sent = False
        self.peer_close_code: int | None = None  # status code of the server's Close frame (SDK D21 evidence)

    def begin_handshake(self, request: bytes, expected_accept: str) -> None:
        self._expected_accept = expected_accept
        self.state = "HANDSHAKE"
        assert self._transport is not None
        self._transport.write(request)

    def _fail_handshake(self, why: str) -> None:
        if not self.handshake.done():
            self.handshake.set_exception(ConnectionError(f"WebSocket handshake failed: {why}"))
        self.abort()

    def data_received(self, data: bytes) -> None:
        if self._closed:
            return
        if self.state == "HANDSHAKE":
            self._head += data
            idx = self._head.find(b"\r\n\r\n")
            if idx < 0:
                if len(self._head) > MAX_RESPONSE_HEAD:
                    self._fail_handshake("response head too large")
                return
            if idx + 4 > MAX_RESPONSE_HEAD:
                self._fail_handshake("response head too large")
                return
            head, tail = bytes(self._head[: idx + 4]), bytes(self._head[idx + 4 :])
            self._head.clear()
            why = self._check_response(head)
            if why is not None:
                self._fail_handshake(why)
                return
            self.state = "OPEN"
            if not self.handshake.done():
                self.handshake.set_result(None)
            data = tail
            if not data:
                return
        if self.state != "OPEN":
            return
        try:
            events = self._parser.feed(data)
        except WsProtocolError as exc:
            self._send_close(exc.code)
            self.close("bad_frame")
            return
        frames: list[bytes] = []
        for ev in events:
            if ev.kind == "data":
                frames.append(ev.payload)
            elif ev.kind == "ping":
                self._write_raw(encode_ws_frame(OP_PONG, ev.payload, mask=os.urandom(4)))
            elif ev.kind == "close":
                self.peer_close_code = ev.code if ev.code is not None else CLOSE_NORMAL
                self._send_close(self.peer_close_code)
                self._deliver_all(frames)
                self.close("peer_close")
                return
        self._deliver_all(frames)

    def _deliver_all(self, frames: list[bytes]) -> None:
        if self._inbox or self._paused:
            self._inbox.extend(frames)
            return
        for i, frame in enumerate(frames):
            if self._closed:
                break
            if self._paused:
                self._inbox.extend(frames[i:])
                break
            self._deliver(frame)

    def _check_response(self, head: bytes) -> str | None:
        try:
            text = head[:-4].decode("ascii")
        except UnicodeDecodeError:
            return "non-ascii response"
        lines = text.split("\r\n")
        parts = lines[0].split(" ", 2)
        if len(parts) < 2 or parts[0] != "HTTP/1.1" or parts[1] != "101":
            return "status is not 101"
        hdrs: dict[str, list[str]] = {}
        for line in lines[1:]:
            name, sep, value = line.partition(":")
            if not sep:
                return "malformed header"
            hdrs.setdefault(name.strip().lower(), []).append(value.strip(" \t"))
        if [v.lower() for v in hdrs.get("upgrade", [])] != ["websocket"]:
            return "bad Upgrade"
        if "upgrade" not in _tokens(hdrs.get("connection", [])):
            return "bad Connection"
        if hdrs.get("sec-websocket-accept") != [self._expected_accept]:
            return "bad Sec-WebSocket-Accept"
        if hdrs.get("sec-websocket-protocol") != [NB_WS_SUBPROTOCOL]:
            return "bad Sec-WebSocket-Protocol"
        if "sec-websocket-extensions" in hdrs:
            return "unexpected extensions"
        return None

    def _write_raw(self, data: bytes) -> None:
        if self._transport is not None and not self._closed:
            self._transport.write(data)

    def _send_close(self, code: int) -> None:
        if self._close_sent or self.state != "OPEN":
            return
        self._close_sent = True
        self._write_raw(encode_ws_frame(OP_CLOSE, close_payload(code), mask=os.urandom(4)))

    def _wire_bytes(self, frame: bytes) -> bytes:
        return encode_ws_frame(OP_BINARY, frame, mask=os.urandom(4))

    def connection_lost(self, exc: Exception | None) -> None:
        if not self.handshake.done():
            self.handshake.set_exception(ConnectionError("connection lost during WebSocket handshake"))
        super().connection_lost(exc)

    def close(self, reason: str) -> None:
        if not self._closed:
            self._send_close(CLOSE_NORMAL)
        super().close(reason)


class WsClientTransport(ClientTransport):
    """``ws://`` (canonical loopback literals only) / ``wss://`` client; TLS checks precede any byte written."""

    def __init__(
        self,
        ep: Endpoint,
        opts: TransportOptions,
        handler: ClientHandler,
        *,
        clock: Clock | None = None,
    ) -> None:
        if ep.scheme not in ("ws", "wss"):
            raise ValueError(f"not a WebSocket endpoint: {ep.raw!r}")
        if ep.scheme == "ws" and not is_canonical_loopback_literal(ep.host):
            raise ConfigError("plaintext ws:// clients may only connect to canonical loopback IP literals")
        self._ep = ep
        self._opts = opts
        self._handler = handler
        self._headers = validate_client_headers((opts.ws or WsSettings()).extra_headers)
        self._ssl_ctx = build_client_context(opts.tls_client, alpn=("http/1.1",)) if ep.scheme == "wss" else None
        self._proto: _WsClientProtocol | None = None
        self._security = SessionSecurity(transport=ep.scheme, loopback=is_loopback_ip(ep.host))

    def build_request(self, key: str) -> bytes:
        ep = self._ep
        lines = [
            f"GET {ep.path} HTTP/1.1",
            f"Host: {ep.url_host}:{ep.port}",
            "Upgrade: websocket",
            "Connection: Upgrade",
            f"Sec-WebSocket-Key: {key}",
            "Sec-WebSocket-Version: 13",
            f"Sec-WebSocket-Protocol: {NB_WS_SUBPROTOCOL}",
        ]
        lines.extend(f"{n}: {v}" for n, v in self._headers)
        return ("\r\n".join(lines) + "\r\n\r\n").encode("ascii")

    async def connect(self, timeout_s: float) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout_s
        kw: dict[str, Any] = {}
        if self._ssl_ctx is not None:
            kw = {"ssl": self._ssl_ctx, "server_hostname": self._ep.host, "ssl_handshake_timeout": timeout_s}
        tr, proto = await asyncio.wait_for(
            loop.create_connection(
                lambda: _WsClientProtocol(self._opts, self._handler), self._ep.host, self._ep.port, **kw
            ),
            timeout=timeout_s,
        )
        assert isinstance(proto, _WsClientProtocol)
        if self._ssl_ctx is not None:
            settings = self._opts.tls_client
            try:
                fp = verify_server_peer(
                    tr.get_extra_info("ssl_object"),
                    pins=settings.pin_sha256 if settings is not None else (),
                    allowed_alpn=("http/1.1", None),
                )
            except ConnectionError:
                proto.abort()
                raise
            sslobj = tr.get_extra_info("ssl_object")
            self._security = SessionSecurity(
                transport="wss",
                encrypted=True,
                loopback=is_loopback_ip(self._ep.host),
                tls_version=sslobj.version(),
                alpn=sslobj.selected_alpn_protocol(),
                cb_type=CB_TYPE_CERT_SHA256,
                cb_candidates=(fp,),
            )
        key = base64.b64encode(os.urandom(16)).decode("ascii")
        proto.begin_handshake(self.build_request(key), ws_accept(key))
        try:
            await asyncio.wait_for(asyncio.shield(proto.handshake), max(0.0, deadline - loop.time()))
        except BaseException:
            proto.abort()
            raise
        self._proto = proto

    def send(self, frame: bytes, prio: Prio = Prio.HI, coalesce_key: str | None = None) -> bool:
        if self._proto is None:
            return False
        return self._proto.send(frame, prio=prio, coalesce_key=coalesce_key)

    def close(self, reason: str) -> None:
        if self._proto is not None:
            self._proto.close(reason)

    def pause_reading(self) -> None:
        if self._proto is not None:
            self._proto.pause_reading()

    def resume_reading(self) -> None:
        if self._proto is not None:
            self._proto.resume_reading()

    def security(self) -> SessionSecurity:
        return self._security

    @property
    def peer_close_code(self) -> int | None:
        """Status code of the Close frame received from the server (``None`` if none was received)."""
        return self._proto.peer_close_code if self._proto is not None else None

    @property
    def closed(self) -> bool:
        return self._proto is None or self._proto._closed
