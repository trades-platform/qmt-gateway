"""TickFlow adapter over a real local TLS server: request shape, field mapping, depth degradation, error mapping."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
import json
import ssl
from typing import Any

import pytest

from qmt_gateway.core.tickflow import QuoteSourceError, SourceErrorKind, TickflowSource
from qmt_gateway.transport import http_json
from qmt_gateway.transport.http_json import HttpsJsonClient
from tests.helpers.pki import PkiMaterial

KEY = "tf-secret-key-0123456789"
TS = 1_764_640_800_000
A, B = "600000.SH", "000001.SZ"

Reply = tuple[int, Any] | bytes
Handler = Callable[[str, str, Any], Reply]


def _quote(sym: str, **over: Any) -> dict[str, Any]:
    return {
        "symbol": sym, "region": "CN", "last_price": 9.72, "prev_close": 9.78, "open": 9.75, "high": 9.8, "low": 0,
        "volume": 426585, "amount": 422430500.0, "timestamp": TS, **over,
    }  # fmt: skip


def _depth(sym: str, **over: Any) -> dict[str, Any]:
    return {
        "symbol": sym, "region": "CN", "timestamp": TS, "bid_prices": [9.71, 9.7], "bid_volumes": [3192, 3870],
        "ask_prices": [0.0], "ask_volumes": [0], **over,
    }  # fmt: skip


@asynccontextmanager
async def _serve(
    pki: PkiMaterial, handler: Handler, *, batch_size: int = 100, timeout_s: float = 3.0
) -> AsyncIterator[tuple[TickflowSource, list[bytes]]]:
    heads: list[bytes] = []

    async def on_conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            heads.append(head)
            method, target, _ = head.split(b"\r\n", 1)[0].decode().split(" ")
            length = next((int(h[15:]) for h in head.lower().split(b"\r\n") if h.startswith(b"content-length:")), 0)
            body = json.loads(await reader.readexactly(length)) if length else None
            reply = handler(method, target, body)
            if isinstance(reply, tuple):
                raw = json.dumps(reply[1]).encode()
                reply = f"HTTP/1.1 {reply[0]} X\r\nContent-Length: {len(raw)}\r\n\r\n".encode() + raw
            writer.write(reply)
            await writer.drain()
        except (OSError, EOFError):
            pass
        finally:
            writer.close()

    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(pki.server_a_cert, pki.server_a_key)
    server = await asyncio.start_server(on_conn, "127.0.0.1", 0, ssl=ctx)
    url = f"https://127.0.0.1:{server.sockets[0].getsockname()[1]}"
    client = HttpsJsonClient(
        url, headers={"x-api-key": KEY}, timeout_s=timeout_s, ssl_context=pki.client_context(alpn=())
    )
    try:
        yield TickflowSource(client, batch_size=batch_size), heads
    finally:
        server.close()


async def test_quotes_and_depth_mapping_with_key_only_in_header(pki: PkiMaterial) -> None:
    def handler(method: str, target: str, body: Any) -> Reply:
        if target == "/v1/quotes":
            assert method == "POST" and body == {"symbols": [A, B]}
            rows = [_quote(A), _quote(B), _quote("600519.SH"), {"symbol": A, "timestamp": "bad"}]
            # Chunked transfer encoding, as commonly produced by API gateways.
            raw = json.dumps({"data": rows}).encode()
            return b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n%x\r\n%s\r\n0\r\n\r\n" % (len(raw), raw)
        assert method == "GET" and target == "/v1/depth/batch?symbols=600000.SH%2C000001.SZ"
        return 200, {"data": {A: _depth(A), B: _depth(B, timestamp=TS - 60_000)}}

    async with _serve(pki, handler) as (src, heads):
        batch = await src.fetch([A, B], with_depth=True)
    assert set(batch.quotes) == {A, B} and batch.error is None and batch.depth_error is None
    q = batch.quotes[A]
    assert (q.source, q.exch_ts_ms, q.last_e4, q.pre_close_e4, q.low_e4) == ("tickflow", TS, 97_200, 97_800, None)
    assert q.amount_e4 == 4_224_305_000_000 and q.volume is None  # unit unverified
    assert q.bid_px_e4 == [97_100, 97_000, 0, 0, 0] and q.bid_vol == [3192, 3870, 0, 0, 0]
    assert q.ask_px_e4 == [0] * 5  # real empty side (limit-up), distinct from unknown
    assert batch.quotes[B].bid_px_e4 == [] and batch.quotes[B].ask_px_e4 == []  # outdated depth
    for head in heads:
        assert f"x-api-key: {KEY}".encode() in head and KEY.encode() not in head.split(b"\r\n", 1)[0]


async def test_missing_depth_permission_keeps_quotes_with_unknown_depth(pki: PkiMaterial) -> None:
    def handler(_m: str, target: str, _b: Any) -> Reply:
        return (200, {"data": [_quote(A)]}) if target == "/v1/quotes" else (403, {"code": "FORBIDDEN", "message": KEY})

    async with _serve(pki, handler) as (src, _heads):
        batch = await src.fetch([A], with_depth=True)
        test = await src.test_connection(A)
    assert batch.quotes[A].bid_px_e4 == [] and batch.quotes[A].ask_vol == []
    assert batch.depth_error is not None and batch.depth_error.kind is SourceErrorKind.PERMISSION
    assert test.quote is not None and test.raw_volume == 426585
    assert test.quote_error is None and test.depth_error is SourceErrorKind.PERMISSION


async def test_errors_are_classified_and_never_carry_the_key(pki: PkiMaterial, monkeypatch: Any) -> None:
    monkeypatch.setattr(http_json, "MAX_RESPONSE_BYTES", 1000)
    location = b"HTTP/1.1 302 Found\r\nLocation: https://evil.example/\r\nContent-Length: 0\r\n\r\n"
    limited = b"HTTP/1.1 429 X\r\nRetry-After: 7\r\nContent-Length: 0\r\n\r\n"
    for reply, kind, retry_after in (
        ((401, {"message": KEY}), SourceErrorKind.AUTH, None),
        ((403, {}), SourceErrorKind.PERMISSION, None),
        (limited, SourceErrorKind.RATE_LIMITED, 7.0),
        ((500, {}), SourceErrorKind.TRANSIENT, None),
        (location, SourceErrorKind.TRANSIENT, None),
        ((200, {"data": "x" * 2000}), SourceErrorKind.TRANSIENT, None),
        ((200, {"data": {}}), SourceErrorKind.TRANSIENT, None),
        (b"garbage\r\n\r\n", SourceErrorKind.TRANSIENT, None),
        (b"", SourceErrorKind.TRANSIENT, None),
    ):
        async with _serve(pki, lambda *_a, r=reply: r) as (src, heads):
            with pytest.raises(QuoteSourceError) as ei:
                await src.fetch([A], with_depth=False)
        assert (ei.value.kind, ei.value.retry_after_s) == (kind, retry_after), reply
        assert KEY not in str(ei.value) and len(heads) == 1, reply

    # Untrusted certificate: refused before anything is sent.
    async with _serve(pki, lambda *_a: (200, {})) as (src, heads):
        src._client._ssl_context = ssl.create_default_context()
        with pytest.raises(QuoteSourceError):
            await src.fetch([A], with_depth=False)
        assert heads == []


async def test_refused_batch_is_split_so_one_bad_symbol_does_not_lose_all(pki: PkiMaterial) -> None:
    def handler(_m: str, _t: str, body: Any) -> Reply:
        if B in body["symbols"]:
            return 400, {"code": "SYMBOL_NOT_FOUND"}
        return 200, {"data": [_quote(s) for s in body["symbols"]]}

    async with _serve(pki, handler) as (src, heads):
        batch = await src.fetch([A, "600519.SH", "601318.SH", B], with_depth=False)
        assert set(batch.quotes) == {A, "600519.SH"} and len(heads) == 3
        with pytest.raises(QuoteSourceError) as ei:
            await src.fetch([B], with_depth=False)
        assert ei.value.kind is SourceErrorKind.BAD_REQUEST
