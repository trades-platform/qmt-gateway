"""TickFlow REST adapter: ``POST /v1/quotes`` plus batched ``GET /v1/depth/batch`` mapped to ``QuoteSnapshot``.

Stateless apart from its connection settings; when to poll, back off or give up is decided by the controller.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Protocol

import msgspec

from qmt_gateway.domain.enums import QuoteLevel
from qmt_gateway.domain.models import QuoteSnapshot
from qmt_gateway.domain.money import float_to_e4
from qmt_gateway.transport.http_json import HttpJsonError, HttpsJsonClient

SOURCE_TICKFLOW = "tickflow"
_DEPTH_BATCH = 50  # symbols travel in the URL
_MAX_CONCURRENT_REQUESTS = 4
_MAX_DEPTH_SKEW_MS = 10_000


class SourceErrorKind(StrEnum):
    AUTH = "auth"
    PERMISSION = "permission"
    RATE_LIMITED = "rate_limited"
    BAD_REQUEST = "bad_request"
    TRANSIENT = "transient"


class QuoteSourceError(Exception):
    def __init__(self, kind: SourceErrorKind, msg: str, *, retry_after_s: float | None = None) -> None:
        super().__init__(msg)
        self.kind = kind
        self.retry_after_s = retry_after_s


@dataclass(frozen=True, slots=True)
class SourceBatch:
    quotes: dict[str, QuoteSnapshot]
    error: QuoteSourceError | None = None  # some quote requests failed while others succeeded
    depth_error: QuoteSourceError | None = None


@dataclass(frozen=True, slots=True)
class ConnectionTestResult:
    latency_ms: int
    quote: QuoteSnapshot | None = None
    raw_volume: int | None = None  # unconverted, for checking the unit against QMT
    quote_error: SourceErrorKind | None = None
    depth_error: SourceErrorKind | None = None


@dataclass(frozen=True, slots=True)
class ProbeRound:
    """One timed quotes request plus an optional timed depth request, sent concurrently as in standby polling."""

    quotes: dict[str, tuple[QuoteSnapshot, int | None]]  # with the unconverted volume
    quote_us: int
    depth_us: int | None
    quote_error: SourceErrorKind | None = None
    depth_error: SourceErrorKind | None = None


class FallbackQuoteSource(Protocol):
    async def fetch(self, symbols: Sequence[str], *, with_depth: bool) -> SourceBatch:
        """Raises ``QuoteSourceError`` when no quote request succeeded."""
        ...

    async def test_connection(self, symbol: str) -> ConnectionTestResult: ...

    async def probe(self, symbols: Sequence[str], *, with_depth: bool) -> ProbeRound: ...


@dataclass(frozen=True, slots=True)
class _Depth:
    ts_ms: int
    bid_px: list[int] = field(default_factory=list)
    bid_vol: list[int] = field(default_factory=list)
    ask_px: list[int] = field(default_factory=list)
    ask_vol: list[int] = field(default_factory=list)


def _chunks(items: Sequence[str], n: int) -> list[Sequence[str]]:
    return [items[i : i + n] for i in range(0, len(items), n)]


def _positive_e4(raw: Any) -> int | None:
    v = float_to_e4(raw)
    return v if v is not None and v > 0 else None


def _levels(raw: Any, *, price: bool) -> list[int]:
    """Five levels padded with 0 (a real "nobody there"); an absent side stays ``[]`` = unknown."""
    if not isinstance(raw, list) or not raw:
        return []
    vals = [(_positive_e4(v) if price else int(v)) or 0 for v in raw[:5]]
    return vals + [0] * (5 - len(vals))


def _parse_quotes(payload: Any, wanted: Iterable[str]) -> dict[str, tuple[QuoteSnapshot, int | None]]:
    rows = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(rows, list):
        raise QuoteSourceError(SourceErrorKind.TRANSIENT, "unexpected quotes response")
    allowed = set(wanted)
    out: dict[str, tuple[QuoteSnapshot, int | None]] = {}
    for row in rows:
        try:
            sym, ts_ms, last = row["symbol"], int(row["timestamp"]), _positive_e4(row["last_price"])
            if sym not in allowed or ts_ms <= 0 or last is None:
                continue
            raw_volume = row.get("volume")
            out[sym] = (
                QuoteSnapshot(
                    symbol=sym,
                    level=QuoteLevel.LEVEL_1.value,
                    exch_ts_ms=ts_ms,
                    recv_us=0,
                    last_e4=last,
                    open_e4=_positive_e4(row.get("open")),
                    high_e4=_positive_e4(row.get("high")),
                    low_e4=_positive_e4(row.get("low")),
                    pre_close_e4=_positive_e4(row.get("prev_close")),
                    # Lots vs. shares is undocumented and unverified against QMT: unknown beats off by 100x.
                    volume=None,
                    amount_e4=float_to_e4(row.get("amount")),
                    bid_px_e4=[],
                    bid_vol=[],
                    ask_px_e4=[],
                    ask_vol=[],
                    stale=False,
                    source=SOURCE_TICKFLOW,
                ),
                int(raw_volume) if raw_volume is not None else None,
            )
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
            continue
    return out


def _parse_depth(payload: Any) -> dict[str, _Depth]:
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, dict):
        raise QuoteSourceError(SourceErrorKind.TRANSIENT, "unexpected depth response")
    out: dict[str, _Depth] = {}
    for sym, d in data.items():
        try:
            out[sym] = _Depth(
                ts_ms=int(d["timestamp"]),
                bid_px=_levels(d["bid_prices"], price=True),
                bid_vol=_levels(d["bid_volumes"], price=False),
                ask_px=_levels(d["ask_prices"], price=True),
                ask_vol=_levels(d["ask_volumes"], price=False),
            )
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
    return out


def _with_depth(q: QuoteSnapshot, d: _Depth | None) -> QuoteSnapshot:
    if d is None or abs(d.ts_ms - q.exch_ts_ms) > _MAX_DEPTH_SKEW_MS:
        return q
    return msgspec.structs.replace(
        q, bid_px_e4=d.bid_px, bid_vol=d.bid_vol, ask_px_e4=d.ask_px, ask_vol=d.ask_vol
    )


_SEVERITY = {
    SourceErrorKind.AUTH: 4,
    SourceErrorKind.PERMISSION: 3,
    SourceErrorKind.RATE_LIMITED: 2,
    SourceErrorKind.TRANSIENT: 1,
    SourceErrorKind.BAD_REQUEST: 0,
}


def _worst(errors: Iterable[QuoteSourceError]) -> QuoteSourceError | None:
    return max(errors, key=lambda e: _SEVERITY[e.kind], default=None)


class TickflowSource:
    def __init__(self, client: HttpsJsonClient, *, batch_size: int) -> None:
        self._client = client
        self._batch_size = batch_size
        self._gate = asyncio.Semaphore(_MAX_CONCURRENT_REQUESTS)

    @classmethod
    def create(cls, base_url: str, api_key: str, *, timeout_s: float, batch_size: int) -> TickflowSource:
        client = HttpsJsonClient(base_url, headers={"x-api-key": api_key}, timeout_s=timeout_s)
        return cls(client, batch_size=batch_size)

    async def _request(self, method: str, path: str, **kw: Any) -> Any:
        try:
            async with self._gate:
                return await self._client.request(method, path, **kw)
        except HttpJsonError as exc:
            kind = {
                401: SourceErrorKind.AUTH,
                403: SourceErrorKind.PERMISSION,
                429: SourceErrorKind.RATE_LIMITED,
                400: SourceErrorKind.BAD_REQUEST,
                404: SourceErrorKind.BAD_REQUEST,
            }.get(exc.status or 0, SourceErrorKind.TRANSIENT)
            raise QuoteSourceError(kind, str(exc), retry_after_s=exc.retry_after_s) from None

    async def _quotes(self, symbols: Sequence[str]) -> dict[str, tuple[QuoteSnapshot, int | None]]:
        payload = await self._request("POST", "/v1/quotes", body={"symbols": list(symbols)})
        return _parse_quotes(payload, symbols)

    async def _depth(self, symbols: Sequence[str]) -> dict[str, _Depth]:
        return _parse_depth(await self._request("GET", "/v1/depth/batch", query={"symbols": ",".join(symbols)}))

    @staticmethod
    async def _gather(calls: Iterable[Any]) -> tuple[list[Mapping[str, Any]], list[QuoteSourceError]]:
        ok: list[Mapping[str, Any]] = []
        errors: list[QuoteSourceError] = []
        for res in await asyncio.gather(*calls, return_exceptions=True):
            if isinstance(res, QuoteSourceError):
                errors.append(res)
            elif isinstance(res, BaseException):
                raise res
            else:
                ok.append(res)
        return ok, errors

    async def _quotes_split_once(self, symbols: Sequence[str]) -> Mapping[str, Any]:
        """A batch refused as invalid is retried as two halves, so one bad symbol costs at most half of it."""
        try:
            return await self._quotes(symbols)
        except QuoteSourceError as exc:
            if exc.kind is not SourceErrorKind.BAD_REQUEST or len(symbols) == 1:
                raise
        mid = len(symbols) // 2
        ok, errors = await self._gather(self._quotes(half) for half in (symbols[:mid], symbols[mid:]))
        if not ok:
            raise errors[0]
        return {k: v for part in ok for k, v in part.items()}

    async def fetch(self, symbols: Sequence[str], *, with_depth: bool) -> SourceBatch:
        async def depth() -> tuple[list[Mapping[str, Any]], list[QuoteSourceError]]:
            if not with_depth:
                return [], []
            return await self._gather(self._depth(c) for c in _chunks(symbols, _DEPTH_BATCH))

        (ok, errors), (depth_ok, depth_errors) = await asyncio.gather(
            self._gather(self._quotes_split_once(c) for c in _chunks(symbols, self._batch_size)), depth()
        )
        error = _worst(errors)
        if not ok and error is not None:
            raise error
        books = {k: v for part in depth_ok for k, v in part.items()}
        return SourceBatch(
            quotes={s: _with_depth(q, books.get(s)) for part in ok for s, (q, _vol) in part.items()},
            error=error,
            depth_error=_worst(depth_errors),
        )

    async def probe(self, symbols: Sequence[str], *, with_depth: bool) -> ProbeRound:
        async def timed(call: Awaitable[dict[str, Any]]) -> tuple[int, dict[str, Any], SourceErrorKind | None]:
            t0 = time.perf_counter_ns()
            data: dict[str, Any] = {}
            error: SourceErrorKind | None = None
            try:
                data = await call
            except QuoteSourceError as exc:
                error = exc.kind
            return (time.perf_counter_ns() - t0) // 1_000, data, error

        if with_depth:
            (quote_us, quotes, quote_error), (depth_us, books, depth_error) = await asyncio.gather(
                timed(self._quotes(symbols)), timed(self._depth(symbols))
            )
            quotes = {s: (_with_depth(q, books.get(s)), vol) for s, (q, vol) in quotes.items()}
            return ProbeRound(quotes, quote_us, depth_us, quote_error, depth_error)
        quote_us, quotes, quote_error = await timed(self._quotes(symbols))
        return ProbeRound(quotes, quote_us, None, quote_error)

    async def test_connection(self, symbol: str) -> ConnectionTestResult:
        res = await self.probe([symbol], with_depth=True)
        quote, raw_volume = res.quotes.get(symbol, (None, None))
        return ConnectionTestResult(
            latency_ms=round(max(res.quote_us, res.depth_us or 0) / 1000),
            quote=quote,
            raw_volume=raw_volume,
            quote_error=res.quote_error,
            depth_error=res.depth_error,
        )


__all__ = [
    "SOURCE_TICKFLOW",
    "ConnectionTestResult",
    "FallbackQuoteSource",
    "ProbeRound",
    "QuoteSourceError",
    "SourceBatch",
    "SourceErrorKind",
    "TickflowSource",
]
