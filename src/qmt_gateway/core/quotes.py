"""Level-1 QuoteHub: LVC, subscription aggregation, source failover, diff sync, and QuoteSink (§9)."""

from __future__ import annotations

import asyncio
import logging
import math
from collections import OrderedDict
from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Iterable
from contextvars import Context
from dataclasses import dataclass, field
from typing import Any, Protocol

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.config import QuotesConfig
from qmt_gateway.constants import (
    E_AGENT_OFFLINE,
    E_INVALID_PARAM,
    E_QUOTE_SOURCE_UNAVAILABLE,
    E_TIMEOUT,
    E_UNSUPPORTED_QUOTE_LEVEL,
    QUOTE_ROW_FORMAT_V1,
)
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.instrument_names import INSTRUMENT, NameSink
from qmt_gateway.domain.enums import QuoteLevel
from qmt_gateway.domain.models import InstrumentDetail, QuoteSnapshot
from qmt_gateway.domain.money import INT64_MAX, float_to_e4
from qmt_gateway.domain.symbols import classify_symbol, normalize_symbol, sanitize_limit_prices
from qmt_gateway.errors import GatewayError
from qmt_gateway.protocol.dto import FullTickRespDTO, QuoteBatchDTO
from qmt_gateway.telemetry import Counter, current_origin, internal_context, merge_origins
import msgspec

log = logging.getLogger("qmt_gateway.core.quotes")

MARKET_DATA_MAX_SYMBOLS: int = 50  # Agent get_market_data accepts 1..50 symbols per call


class AgentQuoteCaller(Protocol):
    """``origin`` overrides the origin of the current context for metrics."""

    def __call__(
        self, agent_id: str, method: str, params: dict[str, Any], /, *, origin: str | None = None
    ) -> Awaitable[dict[str, Any]]: ...


ReadyCheck = Callable[[str], bool]
ActiveSubsGetter = Callable[[str], tuple[set[str], bool]]
AgentCapsGetter = Callable[[str], frozenset[str]]


class ActiveSubsUpdater(Protocol):
    def __call__(
        self,
        agent_id: str,
        *,
        added: Iterable[str] = (),
        removed: Iterable[str] = (),
        whole_active: bool | None = None,
    ) -> None: ...


@dataclass(slots=True)
class LvcEntry:
    quote: QuoteSnapshot
    updated_us: int
    stale: bool = False


@dataclass(frozen=True, slots=True)
class SnapshotEntry:
    quote: QuoteSnapshot | None
    age_ms: int | None
    stale: bool


@dataclass(frozen=True, slots=True)
class SubscribeResult:
    subscribed: list[str]
    source_agent_id: str | None
    # Symbols that went inactive -> active on this call (no owner and not lingering before it).
    newly_subscribed: list[str] = field(default_factory=list)
    # Per-symbol upstream failures reported by the source Agent (`subscribe_quote` result `failed`).
    failed: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class ReleaseResult:
    released: list[str]  # left without owners and unsubscribed upstream now
    deferred: list[str]  # left without owners but no ready source: kept lingering, reclaimed on retry / resync
    retained: list[str]  # still held by other subscribers (only the caller's reference was dropped)


@dataclass(frozen=True, slots=True)
class _UpstreamOutcome:
    """Result of one shared upstream ``0 -> 1`` step (a ``subscribe_quote`` chunk or a whole-market filter update).

    Futures always carry an outcome (never an exception): every waiter re-raises the same ``error`` itself.
    """

    failed: dict[str, str] = field(default_factory=dict)  # per-symbol rejections of the chunk
    reported: frozenset[str] = frozenset()  # keys recorded via ``agent_subs_updater(added=...)``
    error: BaseException | None = None  # whole-step failure
    unknown: bool = False  # upstream state unknown (timeout / link loss / aborted / source changed meanwhile)
    filter_symbols: frozenset[str] | None = None  # whole_market: filter set applied upstream
    # Source epoch the step ran under (None: not tied to a source). A result whose epoch is no longer current came
    # from a replaced source: it never confirms anything for the current one and its waiters re-check (D14).
    epoch: int | None = None


_SOURCE_RECHECK_ROUNDS: int = 3  # subscribe rounds when replies keep coming from a replaced source


def _outcome_unknown(exc: BaseException) -> bool:
    """Timeouts and link losses leave the upstream state unknown; other replies are explicit failures."""
    if isinstance(exc, GatewayError):
        return exc.code in (E_TIMEOUT, E_AGENT_OFFLINE)
    return True


@dataclass(frozen=True, slots=True)
class MarketDataQuery:
    symbols: list[str]
    period: str
    start_time: str = ""
    end_time: str = ""
    count: int = -1
    fields: list[str] | None = None
    dividend_type: str = "none"
    fill_data: bool = True


@dataclass(frozen=True, slots=True)
class MarketDataResult:
    data: dict[str, dict[str, Any]]
    source_agent_id: str


class QuoteSink(Protocol):
    def on_quote(self, snapshot: QuoteSnapshot) -> None: ...
    def drop(self, symbols: Iterable[str]) -> int: ...
    def close(self) -> None: ...


class LatestValueQueue:
    """Per-subscriber coalescing Level-1 quote queue implementing QuoteSink (§9)."""

    def __init__(self, symbols: Iterable[str]) -> None:
        self.symbols: set[str] = set(symbols)
        self._buf: OrderedDict[str, QuoteSnapshot] = OrderedDict()
        self._wake = asyncio.Event()
        self._closed: bool = False
        self.coalesced: int = 0

    def on_quote(self, snapshot: QuoteSnapshot) -> None:
        if self._closed or snapshot.symbol not in self.symbols:
            return
        if snapshot.symbol in self._buf:
            self.coalesced += 1
        self._buf[snapshot.symbol] = snapshot
        self._wake.set()

    def drop(self, symbols: Iterable[str]) -> int:
        n = 0
        for s in symbols:
            self.symbols.discard(s)
            if self._buf.pop(s, None) is not None:
                n += 1
        return n

    def close(self) -> None:
        self._closed = True
        self._wake.set()

    async def get(self) -> QuoteSnapshot | None:
        while True:
            if self._buf:
                _k, snap = self._buf.popitem(last=False)
                return snap
            if self._closed:
                return None
            self._wake.clear()
            await self._wake.wait()


def decode_quote_row_v1(row: list[Any], recv_us: int) -> QuoteSnapshot | None:
    """Decode §12.6 frozen f=1 14-element quote array into QuoteSnapshot (_e4 fixed-point).

    A missing depth side stays ``[]`` (unknown); a 0 level is a real value, e.g. no asks at limit-up.
    """
    if len(row) < 14:
        return None
    sym = str(row[0])
    exch_ts_ms = int(row[1]) if row[1] is not None else 0

    def _px5(seq: Any) -> list[int]:
        if not isinstance(seq, list) or not seq:
            return []
        out = [0, 0, 0, 0, 0]
        for i in range(min(5, len(seq))):
            v = float_to_e4(seq[i])
            out[i] = 0 if v is None else v
        return out

    def _vol5(seq: Any) -> list[int]:
        if not isinstance(seq, list) or not seq:
            return []
        out = [0, 0, 0, 0, 0]
        for i in range(min(5, len(seq))):
            out[i] = int(seq[i]) if seq[i] is not None else 0
        return out

    return QuoteSnapshot(
        symbol=sym,
        level=QuoteLevel.LEVEL_1.value,
        exch_ts_ms=exch_ts_ms,
        recv_us=recv_us,
        last_e4=float_to_e4(row[2]),
        open_e4=float_to_e4(row[3]),
        high_e4=float_to_e4(row[4]),
        low_e4=float_to_e4(row[5]),
        pre_close_e4=float_to_e4(row[6]),
        volume=int(row[7]) if row[7] is not None else None,
        amount_e4=float_to_e4(row[8]),
        bid_px_e4=_px5(row[9]),
        bid_vol=_vol5(row[10]),
        ask_px_e4=_px5(row[11]),
        ask_vol=_vol5(row[12]),
        status=int(row[13]) if row[13] is not None else None,
        stale=False,
    )


_FLOAT_VOLUME_KEYS: tuple[str, ...] = ("FloatVolume", "FloatVolumn")
_TOTAL_VOLUME_KEYS: tuple[str, ...] = ("TotalVolume", "TotalVolumn")


def _share_count(raw: dict[str, Any], keys: tuple[str, ...]) -> int | None:
    """First valid share count (0..INT64_MAX) among QMT spelling variants (official typo FloatVolumn, #6-4)."""
    for key in keys:
        v = raw.get(key)
        if v is None or isinstance(v, bool):
            continue
        iv: int | None = None
        if isinstance(v, int):
            iv = v
        elif isinstance(v, float):
            # Range-check before int(): int(DBL_MAX) would materialize a 309-digit integer.
            if math.isfinite(v) and 0.0 <= v <= float(INT64_MAX):
                iv = int(v)
        elif isinstance(v, str):
            s = v.strip()
            if s.isascii() and s.isdigit() and len(s) <= 19:
                iv = int(s)
        if iv is not None and 0 <= iv <= INT64_MAX:
            return iv
    return None


def parse_instrument_detail(symbol: str, raw: dict[str, Any]) -> InstrumentDetail:
    canonical, _code, exch = normalize_symbol(symbol)
    inst_class = classify_symbol(canonical)
    up_raw = float_to_e4(raw.get("UpStopPrice"))
    down_raw = float_to_e4(raw.get("DownStopPrice"))
    down_ok, up_ok = sanitize_limit_prices(down_raw, up_raw)

    inst_status = raw.get("InstrumentStatus")
    suspended: bool | None = None
    if isinstance(inst_status, int) and not isinstance(inst_status, bool):
        suspended = inst_status != 0
    elif isinstance(raw.get("Suspended"), bool):
        suspended = bool(raw["Suspended"])

    def _date_str(v: Any) -> str | None:
        if v is None:
            return None
        s = str(v).strip()
        return s if (len(s) == 8 and s.isdigit()) else None

    return InstrumentDetail(
        symbol=canonical,
        exchange=exch,
        name=str(raw["InstrumentName"]) if raw.get("InstrumentName") is not None else None,
        instrument_class=inst_class.value,
        price_tick_e4=float_to_e4(raw.get("PriceTick")),
        up_limit_e4=up_ok,
        down_limit_e4=down_ok,
        pre_close_e4=float_to_e4(raw.get("PreClose")),
        float_volume=_share_count(raw, _FLOAT_VOLUME_KEYS),
        total_volume=_share_count(raw, _TOTAL_VOLUME_KEYS),
        open_date=_date_str(raw.get("OpenDate")),
        expire_date=_date_str(raw.get("ExpireDate")),
        suspended=suspended,
        raw=dict(raw),
    )


class QuoteHub:
    """Level-1 LVC, ref-counted subscription aggregation, source failover, and instrument cache (§9)."""

    def __init__(
        self,
        config: QuotesConfig,
        alerts: AlertSink,
        *,
        clock: Clock | None = None,
        name_sink: NameSink | None = None,
        rows_counter: Counter | None = None,
    ) -> None:
        self.config = config
        self.alerts = alerts
        self._name_sink = name_sink
        self._clock = clock or SystemClock()
        self._rows_counter = rows_counter

        self.lvc: dict[str, LvcEntry] = {}
        self._sub_owners: dict[str, set[str]] = {}  # symbol -> set[subscriber_id]
        self._linger_deadlines: dict[str, float] = {}  # symbol -> mono deadline to unsubscribe (debounce: desired)
        # Unowned symbols past debounce (or released immediately) still awaiting an upstream unsubscribe / retry.
        # Never part of _desired_symbols(): a resync must not re-subscribe them.
        self._pending_unsub: dict[str, float] = {}  # symbol -> mono time of the next unsubscribe attempt
        # The three queues below are drained by long-lived tasks or the Ticker, so each entry carries the metrics
        # origin of whoever queued it: here, the last holder of a symbol waiting to be unsubscribed.
        self._release_origin: dict[str, str] = {}
        # Keys the *current* quote source confirmed (subscribe_quote ok and not in `failed`, or covered by a successful
        # whole-market filter update / ready resync). Only these count as subscribed and may linger (§9, D14);
        # `_sub_owners` is holding intent only and never proves an upstream success.
        self._confirmed_upstream: set[str] = set()
        self._upstream_rejected: dict[str, str] = {}  # per-symbol rejections by the current source (never confirmed)
        self._confirm_epoch: int = 0  # bumped whenever the confirmation state is invalidated
        # Shared 0 -> 1 upstream subscriptions in flight, executed by Hub-owned tasks (waiters await via shield).
        self._upstream_inflight: dict[str, asyncio.Future[_UpstreamOutcome]] = {}
        # Source epoch each in-flight subscribe_quote step was launched under: only current-epoch steps are joined.
        self._step_epoch: dict[asyncio.Future[_UpstreamOutcome], int] = {}
        # First-frame LVC prefill: symbols waiting for the single Hub-owned get_full_tick worker (D16: at most one
        # prefill RPC in flight on top of the light/heavy gates).
        self._prefill_pending: dict[str, str] = {}  # symbol -> origin
        self._prefill_task: asyncio.Task[Any] | None = None
        # In-flight symbol -> waiting calls with rollback_failed=False (they keep per-symbol `failed` keys).
        self._legacy_waiters: dict[str, int] = {}
        # whole_market filter updates: serialized by one Hub-owned runner; a request with generation g is served by
        # the first update round whose target generation >= g.
        self._filter_gen: int = 0
        self._filter_waiters: list[tuple[int, asyncio.Future[_UpstreamOutcome], str]] = []  # (gen, step, origin)
        self._filter_task: asyncio.Task[Any] | None = None
        # Serializes source failover / demoted cleanup / diff-sync so they never interleave across awaits.
        self._sync_lock = asyncio.Lock()
        self._sinks: set[QuoteSink] = set()
        self._push_sinks: set[QuoteSink] = set()  # fed only by Agent-pushed rows (never pulled refreshes)
        self._instruments: dict[str, tuple[InstrumentDetail, int]] = {}  # symbol -> (detail, fetched_us)

        self.active_source_agent_id: str | None = None
        # Single LVC writer: the standby source while one is active, else the last selected QMT Agent (kept across
        # its disconnects). `source_epoch` grows whenever the writer changes; `exch_ts_ms` values are comparable only
        # within one epoch because different sources have different clocks.
        self.source_epoch: int = 0
        self._standby_source: str | None = None
        self._qmt_writer_id: str | None = None
        # Last pushed quote per QMT Agent (kept while standby owns the LVC): push health is judged from pushes only,
        # because pulled refreshes would hide a dead push stream.
        self._pushed: dict[str, dict[str, QuoteSnapshot]] = {}
        self._push_progress_mono: dict[str, float] = {}
        self._rpc_caller: AgentQuoteCaller | None = None
        self._is_agent_ready: ReadyCheck | None = None
        self._agent_subs_getter: ActiveSubsGetter | None = None
        self._agent_subs_updater: ActiveSubsUpdater | None = None
        self._agent_caps_getter: AgentCapsGetter | None = None
        self._remote_whole_filter: dict[str, set[str] | None] = {}
        self._bg_tasks: set[asyncio.Task[Any]] = set()
        self.unknown_format_drops: int = 0

        # Static config symbols registered under subscriber "config"
        for sym in config.static_symbols:
            canon, _, _ = normalize_symbol(sym)
            self._sub_owners.setdefault(canon, set()).add("config")

    def bind_agent_bridge(
        self,
        *,
        rpc_caller: AgentQuoteCaller,
        is_agent_ready: ReadyCheck,
        agent_subs_getter: ActiveSubsGetter,
        agent_subs_updater: ActiveSubsUpdater | None = None,
        agent_caps_getter: AgentCapsGetter | None = None,
    ) -> None:
        self._rpc_caller = rpc_caller
        self._is_agent_ready = is_agent_ready
        self._agent_subs_getter = agent_subs_getter
        self._agent_subs_updater = agent_subs_updater
        self._agent_caps_getter = agent_caps_getter

    def _caps_for(self, agent_id: str) -> frozenset[str]:
        if self._agent_caps_getter is None:
            return frozenset()
        return self._agent_caps_getter(agent_id)

    def _spawn(self, coro: Any, name: str, *, context: Context | None = None) -> asyncio.Task[Any]:
        task = asyncio.get_running_loop().create_task(coro, name=name, context=context)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)
        return task

    async def shutdown(self) -> None:
        self._prefill_pending.clear()
        if self._bg_tasks:
            for t in list(self._bg_tasks):
                t.cancel()
            await asyncio.gather(*list(self._bg_tasks), return_exceptions=True)
            self._bg_tasks.clear()
        self._prefill_task = None

    @staticmethod
    def _check_level(level: QuoteLevel | str) -> None:
        lvl = level.value if isinstance(level, QuoteLevel) else str(level)
        if lvl != QuoteLevel.LEVEL_1.value:
            raise GatewayError(
                E_UNSUPPORTED_QUOTE_LEVEL,
                f"quote level {lvl} is not supported in Phase 1 (LEVEL_1 only)",
            )

    def _desired_symbols(self) -> set[str]:
        return {sym for sym, owners in self._sub_owners.items() if owners} | set(self._linger_deadlines.keys())

    def _set_active_source(self, aid: str | None) -> None:
        if aid != self.active_source_agent_id:
            self.active_source_agent_id = aid
            self._invalidate_confirmed()
        if aid is not None and aid != self._qmt_writer_id:
            if self._qmt_writer_id is not None and self._standby_source is None:
                self.source_epoch += 1
            self._qmt_writer_id = aid

    def _invalidate_confirmed(self) -> None:
        """Source changed / lost: nothing counts as subscribed until a resync or a subscribe confirms it again."""
        self._confirmed_upstream.clear()
        self._upstream_rejected.clear()
        self._confirm_epoch += 1

    def _select_source_agent_ex(self) -> tuple[str | None, str | None]:
        """Select active source agent; returns (selected_id, demoted_prev_id_if_switched)."""
        if self._is_agent_ready is None:
            return None, None
        # Stick to current active source while ready (no failback thrashing, §9)
        if self.active_source_agent_id is not None and self._is_agent_ready(self.active_source_agent_id):
            return self.active_source_agent_id, None
        prev = self.active_source_agent_id
        for aid in self.config.source_agents:
            if self._is_agent_ready(aid):
                self._set_active_source(aid)
                if prev is not None and prev != aid:
                    self.alerts.emit(
                        "QUOTE_SOURCE_FAILOVER",
                        msg=f"quote source switched {prev} -> {aid}",
                        data={"old": prev, "new": aid},
                    )
                    return aid, prev
                return aid, None
        self._set_active_source(None)
        return None, prev

    def _select_source_agent(self) -> str | None:
        src, _prev = self._select_source_agent_ex()
        return src

    def peek_source_agent(self) -> str | None:
        """Agent that would serve quotes right now, without switching sources or emitting failover alerts."""
        if self._is_agent_ready is None or self._rpc_caller is None:
            return None
        if self.active_source_agent_id is not None and self._is_agent_ready(self.active_source_agent_id):
            return self.active_source_agent_id
        for aid in self.config.source_agents:
            if self._is_agent_ready(aid):
                return aid
        return None

    def add_sink(self, sink: QuoteSink, *, push_only: bool = False) -> None:
        """Register a QuoteSink; ``push_only`` sinks never see LVC writes from pulled refreshes."""
        (self._push_sinks if push_only else self._sinks).add(sink)

    def remove_sink(self, sink: QuoteSink) -> None:
        self._sinks.discard(sink)
        self._push_sinks.discard(sink)

    def _drop_from_sinks(self, symbols: list[str]) -> None:
        if not symbols:
            return
        for sink in list(self._sinks) + list(self._push_sinks):
            sink.drop(symbols)

    def _mark_lvc_stale(self) -> None:
        for entry in self.lvc.values():
            entry.stale = True
            entry.quote = msgspec.structs.replace(entry.quote, stale=True)

    # ---- Standby source (driven by the fallback controller) ----

    @property
    def standby_source(self) -> str | None:
        """Name of the standby source currently owning the LVC, or ``None`` while QMT does."""
        return self._standby_source

    def begin_standby(self, source: str) -> int:
        """Hand the LVC to standby ``source`` and return the epoch that ``ingest_standby`` must present.

        Until ``end_standby`` QMT rows are ignored, subscriptions are only registered locally, and snapshots are served
        from the LVC. QMT subscriptions, source selection and non-quote RPCs keep working for the recovery probe.
        """
        if not source:
            raise ValueError("standby source name must not be empty")
        if self._standby_source != source:
            self._standby_source = source
            self.source_epoch += 1
            self._mark_lvc_stale()
        return self.source_epoch

    def ingest_standby(self, epoch: int, quotes: Iterable[QuoteSnapshot]) -> int:
        """Write polled standby quotes; returns how many were accepted (0 when ``epoch`` is no longer current)."""
        if self._standby_source is None or epoch != self.source_epoch:
            return 0
        now_us = self._clock.now_us()
        accepted = 0
        for q in quotes:
            snap = msgspec.structs.replace(
                q, recv_us=now_us, stale=False, source=self._standby_source, source_epoch=epoch
            )
            cur = self.lvc.get(snap.symbol)
            if cur is not None and cur.quote.source_epoch == epoch:
                if snap.exch_ts_ms < cur.quote.exch_ts_ms:
                    continue
                if snap == msgspec.structs.replace(cur.quote, recv_us=now_us, stale=False):
                    # Unchanged poll: proves freshness without re-triggering subscribers.
                    self.lvc[snap.symbol] = LvcEntry(quote=snap, updated_us=now_us)
                    accepted += 1
                    continue
            self.lvc[snap.symbol] = LvcEntry(quote=snap, updated_us=now_us)
            accepted += 1
            for sink in list(self._sinks):
                sink.on_quote(snap)
        return accepted

    def end_standby(self, agent_id: str | None = None, rows: list[list[Any]] | None = None) -> None:
        """Return the LVC to QMT, optionally seeding it with ``rows`` pulled from ``agent_id`` beforehand.

        ``agent_id`` (default: the Agent that would serve quotes now) becomes the active source, even if another one was
        active before standby. Everything not covered by ``rows`` is stale until QMT delivers it. Subscriptions are
        synchronized to the active source in the background.
        """
        if self._standby_source is None:
            return
        prev = self.active_source_agent_id
        target = agent_id if agent_id is not None else self.peek_source_agent()
        if target is not None:
            # Switched while standby still owns the LVC, so leaving standby is the only epoch bump.
            self._set_active_source(target)
        self._standby_source = None
        self.source_epoch += 1
        self._mark_lvc_stale()
        if agent_id is not None and rows:
            self.ingest_rows(agent_id, rows, self._clock.now_us(), pulled=True)
        demoted = prev if prev != self.active_source_agent_id else None
        src = self.peek_source_agent()
        if src is not None and (demoted is not None or self._desired_symbols() - self._confirmed_upstream):
            self._spawn(self._resync_after_standby(src, demoted), name="quote-standby-resync")

    def standby_symbols(self, limit: int) -> tuple[list[str], int]:
        """Symbols worth polling, strategy-held ones first, capped at ``limit``; also returns the uncapped count."""

        def rank(sym: str) -> tuple[int, str]:
            owners = self._sub_owners.get(sym, set())
            if any(o.startswith("strategy:") for o in owners):
                return 0, sym
            return (1 if "config" in owners else 2), sym

        desired = sorted(self._desired_symbols(), key=rank)
        return desired[:limit], len(desired)

    def last_pushed(self, agent_id: str) -> dict[str, QuoteSnapshot]:
        return self._pushed.get(agent_id, {})

    def push_progress_mono(self, agent_id: str) -> float | None:
        """Monotonic time at which a push of ``agent_id`` last advanced some symbol's exchange timestamp."""
        return self._push_progress_mono.get(agent_id)

    async def pull_ticks(self, agent_id: str, symbols: list[str]) -> list[list[Any]] | None:
        """Raw ``f=1`` rows straight from ``agent_id`` without touching the LVC; ``None`` if it cannot serve them."""
        if self._rpc_caller is None or "get_full_tick" not in self._caps_for(agent_id):
            return None
        rows: list[list[Any]] = []
        for i in range(0, len(symbols), 500):
            raw = await self._rpc_caller(agent_id, "get_full_tick", {"symbols": symbols[i : i + 500]})
            dto = msgspec.convert(raw, FullTickRespDTO, strict=False)
            if dto.f != QUOTE_ROW_FORMAT_V1:
                return None
            rows.extend(dto.rows or [])
        return rows

    async def peek_ticks(self, symbols: list[str]) -> dict[str, QuoteSnapshot]:
        """Best-effort QMT quotes for display next to another source; never touches the LVC, ``{}`` on any failure."""
        src = self.peek_source_agent()
        if src is None:
            return {}
        try:
            rows = await self.pull_ticks(src, symbols) or []
            snaps = [decode_quote_row_v1(r, self._clock.now_us()) for r in rows]
        except Exception:
            log.debug("get_full_tick(%s) for comparison failed", symbols[:3], exc_info=True)
            return {}
        return {s.symbol: s for s in snaps if s is not None}

    async def switch_away_from(self, agent_id: str, *, exclude: Collection[str] = ()) -> str | None:
        """Fail over from a connected but silent source; returns the new source or ``None`` if there is no other."""
        async with self._sync_lock:
            ready = self._is_agent_ready
            if ready is None or self.active_source_agent_id != agent_id:
                return None
            target = next(
                (a for a in self.config.source_agents if a != agent_id and a not in exclude and ready(a)), None
            )
            if target is None:
                return None
            self._set_active_source(target)
            if self._standby_source is None:
                self._mark_lvc_stale()
            self.alerts.emit(
                "QUOTE_SOURCE_FAILOVER",
                msg=f"quote source switched {agent_id} -> {target} (no quote progress)",
                data={"old": agent_id, "new": target},
            )
            await self._try_sync_locked(target)
            await self._cleanup_demoted_source(agent_id)
            return target

    async def resubscribe(self, agent_id: str) -> None:
        """Drop and re-create the upstream subscriptions of the active source to revive a dead push stream."""
        async with self._sync_lock:
            if self._rpc_caller is None or self.active_source_agent_id != agent_id:
                return
            if self.config.sub_mode == "whole_market":
                self._remote_whole_filter.pop(agent_id, None)
            elif self._agent_subs_getter is not None:
                reported = sorted(self._agent_subs_getter(agent_id)[0])
                for i in range(0, len(reported), 500):
                    chunk = reported[i : i + 500]
                    await self._rpc_caller(agent_id, "unsubscribe_quote", {"symbols": chunk})
                    if self._agent_subs_updater is not None:
                        self._agent_subs_updater(agent_id, removed=chunk)
            self._invalidate_confirmed()
            await self._sync_after_ready_locked(agent_id)

    async def _resync_after_standby(self, agent_id: str, demoted: str | None) -> None:
        async with self._sync_lock:
            await self._try_sync_locked(agent_id)
            if demoted is not None and demoted != self.active_source_agent_id:
                await self._cleanup_demoted_source(demoted)

    async def _try_sync_locked(self, agent_id: str) -> None:
        try:
            await self._sync_after_ready_locked(agent_id)
        except Exception as exc:
            log.warning("quote failover sync to %s failed: %s", agent_id, exc)
            self.alerts.emit(
                "QUOTE_SYNC_FAILED",
                level="WARNING",
                msg=f"quote failover sync to {agent_id} failed: {exc}",
                data={"agent_id": agent_id},
            )

    async def _cleanup_demoted_source(self, old_agent_id: str) -> None:
        """Best-effort clear residual subscriptions on a demoted (e.g. DEGRADED) source agent."""
        if self._rpc_caller is None:
            return
        try:
            if self.config.sub_mode == "whole_market":
                if "whole_quote_release" in self._caps_for(old_agent_id):
                    await self._rpc_caller(
                        old_agent_id,
                        "subscribe_whole_quote",
                        {"codes": [], "filter_symbols": []},
                    )
                    self._remote_whole_filter[old_agent_id] = set()
                    if self._agent_subs_updater is not None:
                        self._agent_subs_updater(old_agent_id, whole_active=False)
                else:
                    await self._rpc_caller(
                        old_agent_id,
                        "subscribe_whole_quote",
                        {"codes": ["SH", "SZ"], "filter_symbols": [], "level": QuoteLevel.LEVEL_1.value},
                    )
                    self._remote_whole_filter[old_agent_id] = set()
                    if self._agent_subs_updater is not None:
                        self._agent_subs_updater(old_agent_id, whole_active=True)
            else:
                reported: set[str] = set()
                if self._agent_subs_getter is not None:
                    reported, _ = self._agent_subs_getter(old_agent_id)
                to_unsub = sorted(reported)
                for i in range(0, len(to_unsub), 500):
                    chunk = to_unsub[i : i + 500]
                    await self._rpc_caller(old_agent_id, "unsubscribe_quote", {"symbols": chunk})
                    if self._agent_subs_updater is not None:
                        self._agent_subs_updater(old_agent_id, removed=chunk)
        except Exception:
            log.debug("best-effort cleanup of demoted quote source %s failed", old_agent_id, exc_info=True)

    def require_source_agent(self) -> str:
        aid = self._select_source_agent()
        if aid is None or self._rpc_caller is None:
            raise GatewayError(E_QUOTE_SOURCE_UNAVAILABLE, "no ready quote source agent available")
        return aid

    def _require_source_agent(self) -> str:
        return self.require_source_agent()

    def _entry_is_stale(self, entry: LvcEntry, now_us: int) -> bool:
        age_ms = max(0, (now_us - entry.updated_us) // 1000)
        return entry.stale or (age_ms > self.config.stale_after_ms)

    def _is_lvc_writer(self, agent_id: str) -> bool:
        """Only the selected QMT Agent writes; before the first selection any source Agent may."""
        return self._standby_source is None and self._qmt_writer_id in (None, agent_id)

    def ingest_rows(
        self,
        agent_id: str,
        rows: list[list[Any]],
        recv_us: int,
        *,
        pulled: bool = False,
    ) -> dict[str, QuoteSnapshot]:
        """Decode f=1 rows, write to LVC with monotonic timestamp guard, and fan out to QuoteSinks (§5.3.5).

        Rows from anyone but the current LVC writer (late replies of a replaced Agent, QMT during standby) are never
        stored nor fanned out. Returns the effective quote per symbol: the LVC one whenever the row was not stored.
        """
        ingested: dict[str, QuoteSnapshot] = {}
        is_writer = self._is_lvc_writer(agent_id)
        for row in rows:
            snap = decode_quote_row_v1(row, recv_us)
            if snap is None:
                continue
            if not pulled:
                pushed = self._pushed.setdefault(agent_id, {})
                prev = pushed.get(snap.symbol)
                if prev is None or snap.exch_ts_ms > prev.exch_ts_ms:
                    pushed[snap.symbol] = snap
                    self._push_progress_mono[agent_id] = self._clock.mono()
            cur = self.lvc.get(snap.symbol)
            if not is_writer:
                ingested[snap.symbol] = cur.quote if cur is not None else snap
                continue
            snap.source_epoch = self.source_epoch
            if cur is not None and cur.quote is not None:
                cur_ts = cur.quote.exch_ts_ms
                same_epoch = cur.quote.source_epoch == self.source_epoch
                if (same_epoch and snap.exch_ts_ms < cur_ts) or (pulled and snap.exch_ts_ms == 0 and cur_ts > 0):
                    ingested[snap.symbol] = cur.quote
                    continue
                if same_epoch and pulled and snap.exch_ts_ms == cur_ts:
                    if not self._entry_is_stale(cur, recv_us):
                        ingested[snap.symbol] = cur.quote
                        continue
                    refreshed = msgspec.structs.replace(cur.quote, recv_us=recv_us, stale=False)
                    self.lvc[snap.symbol] = LvcEntry(quote=refreshed, updated_us=recv_us, stale=False)
                    ingested[snap.symbol] = refreshed
                    continue
            self.lvc[snap.symbol] = LvcEntry(quote=snap, updated_us=recv_us, stale=False)
            ingested[snap.symbol] = snap
            for sink in list(self._sinks):
                sink.on_quote(snap)
            if not pulled:
                for sink in list(self._push_sinks):
                    sink.on_quote(snap)
        return ingested

    def on_quote_batch(self, agent_id: str, batch: QuoteBatchDTO) -> None:
        if batch.f != QUOTE_ROW_FORMAT_V1:
            self.unknown_format_drops += 1
            self.alerts.emit("QUOTE_UNKNOWN_FORMAT", msg=f"dropping quote batch with unknown f={batch.f}")
            return
        recv_us = self._clock.now_us()
        self.ingest_rows(agent_id, batch.rows, recv_us)
        if self._rows_counter is not None:
            self._rows_counter.inc(agent_id, n=len(batch.rows))

    def on_agent_registered(self, agent_id: str) -> None:
        """Reset cached remote whole-market filter state when an agent registers/re-registers."""
        self._remote_whole_filter.pop(agent_id, None)

    async def on_agent_disconnected(self, agent_id: str) -> None:
        self._remote_whole_filter.pop(agent_id, None)
        if self.active_source_agent_id == agent_id:
            self._invalidate_confirmed()
        async with self._sync_lock:
            if self.active_source_agent_id != agent_id:
                return
            self._invalidate_confirmed()
            if self._standby_source is None:
                self._mark_lvc_stale()
            next_src = self._select_source_agent()
            if next_src is not None:
                await self._sync_after_ready_locked(next_src)

    async def on_agent_degraded(self, agent_id: str) -> None:
        """Failover away from a DEGRADED active source agent and diff-sync the backup (Carbon P1-3)."""
        async with self._sync_lock:
            if self.active_source_agent_id != agent_id:
                return
            next_src, _prev = self._select_source_agent_ex()
            if next_src == agent_id:
                return  # recovered before this ran: nothing to demote (the recovery resync realigns)
            if self._standby_source is None:
                self._mark_lvc_stale()
            await self._cleanup_demoted_source(agent_id)
            if next_src is not None:
                await self._try_sync_locked(next_src)

    async def sync_after_ready(self, agent_id: str) -> None:
        """Diff-sync desired subscriptions vs Agent's reported active_quote_subs upon READY (§9)."""
        async with self._sync_lock:
            await self._sync_after_ready_locked(agent_id)

    async def _sync_after_ready_locked(self, agent_id: str) -> None:
        src, prev_demoted = self._select_source_agent_ex()
        if prev_demoted is not None and prev_demoted != src:
            await self._cleanup_demoted_source(prev_demoted)
        if src != agent_id or self._rpc_caller is None:
            return
        desired = self._desired_symbols()
        epoch = self._confirm_epoch
        reported_subs: set[str] = set()
        whole_active = False
        if self._agent_subs_getter is not None:
            reported_subs, whole_active = self._agent_subs_getter(agent_id)

        if self.config.sub_mode == "whole_market":
            # Carbon P1-3: NEVER pass filter_symbols=None (which disables filtering -> 5000+ flood);
            # always pass explicit sorted list ([] when desired is empty) and always sync if remote
            # filter state is unknown or differs from desired.
            known_filter = self._remote_whole_filter.get(agent_id)
            if (not whole_active) or (known_filter != desired):
                cleared = {sym: due for sym, due in self._pending_unsub.items() if sym not in desired}
                await self._rpc_caller(
                    agent_id,
                    "subscribe_whole_quote",
                    {
                        "codes": ["SH", "SZ"],
                        "filter_symbols": sorted(desired),
                        "level": QuoteLevel.LEVEL_1.value,
                    },
                )
                self._remote_whole_filter[agent_id] = set(desired)
                if self._agent_subs_updater is not None:
                    self._agent_subs_updater(agent_id, whole_active=True)
                self._clear_pending(cleared)
            if epoch == self._confirm_epoch:
                self._confirmed_upstream.update(desired & self._desired_symbols())
            return

        # Locally tracked reports may still list keys the source rejected (legacy holders): never confirm those.
        self._confirmed_upstream.update(s for s in reported_subs & desired if s not in self._upstream_rejected)
        to_sub = sorted(desired - reported_subs)
        to_unsub = sorted(reported_subs - desired)
        # Each chunk is re-checked against the live desired set: ownership may change during earlier awaits.
        for i in range(0, len(to_sub), 500):
            desired_now = self._desired_symbols()
            chunk = [sym for sym in to_sub[i : i + 500] if sym in desired_now]
            if not chunk:
                continue
            res = await self._rpc_caller(
                agent_id,
                "subscribe_quote",
                {"symbols": chunk, "period": "tick", "level": QuoteLevel.LEVEL_1.value},
            )
            if self._agent_subs_updater is not None:
                self._agent_subs_updater(agent_id, added=chunk)
            if epoch == self._confirm_epoch:
                chunk_failed = self._reply_failed(res)
                desired_now = self._desired_symbols()
                for sym in chunk:
                    if sym in chunk_failed:
                        self._upstream_rejected[sym] = chunk_failed[sym]
                    elif sym in desired_now:
                        self._confirmed_upstream.add(sym)
                        self._upstream_rejected.pop(sym, None)
        for i in range(0, len(to_unsub), 500):
            desired_now = self._desired_symbols()
            chunk = [
                sym
                for sym in to_unsub[i : i + 500]
                if sym not in desired_now and sym not in self._upstream_inflight
            ]
            if not chunk:
                continue
            pending_at_send = {sym: self._pending_unsub[sym] for sym in chunk if sym in self._pending_unsub}
            await self._rpc_caller(agent_id, "unsubscribe_quote", {"symbols": chunk})
            if self._agent_subs_updater is not None:
                self._agent_subs_updater(agent_id, removed=chunk)
            self._confirmed_upstream.difference_update(chunk)
            self._clear_pending(pending_at_send)

    @staticmethod
    def _reply_failed(res: Any) -> dict[str, str]:
        raw = res.get("failed") if isinstance(res, dict) else None
        if not isinstance(raw, dict):
            return {}
        return {str(k): str(v) for k, v in raw.items()}

    def _clear_pending(self, sent: dict[str, float]) -> None:
        """Drop pending unsubscribes satisfied by an RPC; entries re-queued meanwhile (new deadline) are kept."""
        for sym, due in sent.items():
            if self._pending_unsub.get(sym) == due:
                del self._pending_unsub[sym]
        self._forget_release_origin(sent)

    def _forget_release_origin(self, syms: Iterable[str]) -> None:
        for sym in syms:
            if sym not in self._pending_unsub and sym not in self._linger_deadlines:
                self._release_origin.pop(sym, None)

    async def subscribe(
        self,
        ctx: CallerContext,
        symbols: list[str],
        *,
        level: QuoteLevel = QuoteLevel.LEVEL_1,
        prefill: bool = True,
        rollback_failed: bool = False,
    ) -> SubscribeResult:
        """Hold ``symbols`` for ``ctx.caller_id`` and make sure the current source has them subscribed (§9, D14).

        A symbol counts as subscribed only when the current source confirmed it (``_confirmed_upstream``); otherwise
        the call joins the shared in-flight ``0 -> 1`` upstream step or starts a real one (run by a Hub-owned task, so
        a cancelled caller never cancels it). Whole-call failures (no source, upstream error, cancellation) roll back
        only the owners this call added (``added_by_this_call``), restoring popped linger / pending deadlines.
        ``rollback_failed=True`` also rolls back added symbols in the per-symbol ``failed`` map, keeps them out of
        ``agent_subs_updater(added=)`` and drops every ``failed`` key from ``subscribed`` / ``newly_subscribed``;
        the default keeps them held (legacy Workbench semantics).
        ``prefill=False`` skips the background get_full_tick LVC prefill (caller prefills itself).
        """
        self._check_level(level)
        if not symbols:
            raise GatewayError(E_INVALID_PARAM, "symbols must not be empty")
        canon_syms: list[str] = []
        for s in symbols:
            canon, _, _ = normalize_symbol(s)
            canon_syms.append(canon)
        uniq = list(dict.fromkeys(canon_syms))
        caller = ctx.caller_id

        added: list[str] = []  # added_by_this_call: the caller did not hold these before
        popped_linger: dict[str, float] = {}
        popped_pending: dict[str, float] = {}
        active_before: set[str] = set()  # confirmed or already in flight: no 0 -> 1 attributable to this call
        for sym in uniq:
            owners = self._sub_owners.setdefault(sym, set())
            if caller not in owners:
                owners.add(caller)
                added.append(sym)
            if (dl := self._linger_deadlines.pop(sym, None)) is not None:
                popped_linger[sym] = dl
            # A pending unsubscribe may already have reached the Agent: treat as inactive and re-subscribe.
            if (due := self._pending_unsub.pop(sym, None)) is not None:
                popped_pending[sym] = due
            if sym in self._confirmed_upstream or self._current_inflight(sym) is not None:
                active_before.add(sym)

        if self._standby_source is not None:
            # Holding intent only: the standby poller serves these; QMT gets them on the next resync.
            return SubscribeResult(
                subscribed=canon_syms,
                source_agent_id=None,
                newly_subscribed=[s for s in uniq if s not in active_before],
            )

        src: str | None = None
        waits: dict[str, asyncio.Future[_UpstreamOutcome]] = {}  # symbol -> shared upstream step it depends on
        failed: dict[str, str] = {}
        resynced = False
        try:
            pending = uniq
            for attempt in range(_SOURCE_RECHECK_ROUNDS):
                src, prev_demoted = self._select_source_agent_ex()
                if src is None or self._rpc_caller is None:
                    raise GatewayError(E_QUOTE_SOURCE_UNAVAILABLE, "no ready quote source agent available")
                switched = prev_demoted is not None and prev_demoted != src
                if switched:
                    assert prev_demoted is not None
                    # Source switched (e.g. primary went DEGRADED): full diff-sync on new source + clean old
                    resynced = True
                    async with self._sync_lock:
                        await self._sync_after_ready_locked(src)
                        await self._cleanup_demoted_source(prev_demoted)
                need = [s for s in pending if s not in self._confirmed_upstream]
                round_waits: dict[str, asyncio.Future[_UpstreamOutcome]] = {}
                own_steps: list[asyncio.Future[_UpstreamOutcome]] = []  # upstream steps started this round
                if self.config.sub_mode == "whole_market":
                    if need or (not switched and attempt == 0):
                        step = self._request_filter_update(current_origin())
                        own_steps.append(step)
                        for s in need:
                            round_waits[s] = self._upstream_inflight.setdefault(s, step)
                else:
                    to_launch: list[str] = []
                    for s in need:
                        if switched and s in self._upstream_rejected:
                            # Just rejected by the switch resync: report it instead of asking again.
                            if rollback_failed:
                                failed[s] = self._upstream_rejected[s]
                            continue
                        inflight = self._current_inflight(s)
                        if inflight is not None:
                            round_waits[s] = inflight
                        else:
                            to_launch.append(s)
                    if to_launch:
                        for chunk, step in self._launch_upstream_subscribe(src, to_launch):
                            own_steps.append(step)
                            for s in chunk:
                                round_waits[s] = step
                waits.update(round_waits)
                await self._await_upstream(own_steps, round_waits, keep_failed=not rollback_failed)
                for step in own_steps:
                    if not self._is_stale(step.result()):
                        failed.update(step.result().failed)
                recheck: list[str] = []
                for s, step in round_waits.items():
                    outcome = step.result()
                    if not self._is_stale(outcome):
                        code = outcome.failed.get(s)
                        if code is not None:
                            failed.setdefault(s, code)
                    elif s in self._confirmed_upstream:
                        continue  # the current source confirmed it meanwhile (failover resync)
                    elif s in self._upstream_rejected:
                        failed.setdefault(s, self._upstream_rejected[s])
                    else:
                        recheck.append(s)  # answered by a replaced source: confirm on the current one
                if not recheck:
                    break
                pending = recheck
            else:
                raise GatewayError(E_QUOTE_SOURCE_UNAVAILABLE, "quote source changed while subscribing")
            src = self.active_source_agent_id or src  # stale replies were judged against the current source
        except BaseException:
            self._rollback_owners(caller, added, popped_linger, popped_pending, waits, resynced=resynced)
            raise
        assert src is not None

        subscribed = canon_syms
        newly = [s for s in uniq if s not in active_before]
        if rollback_failed and failed:
            self._rollback_owners(
                caller, [s for s in added if s in failed], popped_linger, popped_pending, waits, resynced=resynced
            )
            subscribed = [s for s in canon_syms if s not in failed]
            newly = [s for s in newly if s not in failed]

        if prefill and self.config.prefill_on_subscribe and "get_full_tick" in self._caps_for(src):
            now_us = self._clock.now_us()
            to_prefill = [
                s
                for s in subscribed
                if (e := self.lvc.get(s)) is None or self._entry_is_stale(e, now_us)
            ]
            if to_prefill:
                self._queue_prefill(to_prefill)

        return SubscribeResult(
            subscribed=subscribed,
            source_agent_id=src,
            newly_subscribed=newly,
            failed=failed,
        )

    def _is_stale(self, outcome: _UpstreamOutcome) -> bool:
        return outcome.epoch is not None and outcome.epoch != self._confirm_epoch

    def _current_inflight(self, sym: str) -> asyncio.Future[_UpstreamOutcome] | None:
        """The in-flight ``subscribe_quote`` step for ``sym`` if it runs against the current source epoch."""
        step = self._upstream_inflight.get(sym)
        if step is None:
            return None
        launched = self._step_epoch.get(step)
        if launched is not None and launched != self._confirm_epoch:
            return None
        return step

    async def _await_upstream(
        self,
        own_steps: list[asyncio.Future[_UpstreamOutcome]],
        waits: dict[str, asyncio.Future[_UpstreamOutcome]],
        *,
        keep_failed: bool,
    ) -> None:
        """Wait (shielded) for every upstream step; the first whole-step error of a current-source step is re-raised
        to this caller (an error of a replaced source is re-checked against the current source instead)."""
        if keep_failed:
            for s in waits:
                self._legacy_waiters[s] = self._legacy_waiters.get(s, 0) + 1
        try:
            for step in dict.fromkeys([*waits.values(), *own_steps]):
                outcome = await asyncio.shield(step)
                if outcome.error is not None and not self._is_stale(outcome):
                    raise outcome.error
        finally:
            if keep_failed:
                for s in waits:
                    left = self._legacy_waiters.get(s, 0) - 1
                    if left > 0:
                        self._legacy_waiters[s] = left
                    else:
                        self._legacy_waiters.pop(s, None)

    def _rollback_owners(
        self,
        caller_id: str,
        syms: list[str],
        popped_linger: dict[str, float],
        popped_pending: dict[str, float],
        waits: dict[str, asyncio.Future[_UpstreamOutcome]],
        *,
        resynced: bool,
    ) -> None:
        """Undo this call's owner registrations; an owner set left empty gets its prior linger / pending back."""
        for sym in syms:
            owners = self._sub_owners.get(sym)
            if owners is None or caller_id not in owners:
                continue  # already released (e.g. release_caller while in flight)
            owners.discard(caller_id)
            if owners:
                continue
            del self._sub_owners[sym]
            if sym not in popped_linger and sym not in popped_pending:
                self._release_origin[sym] = current_origin()
            if sym in popped_linger:
                self._linger_deadlines[sym] = popped_linger[sym]
            elif sym in popped_pending:
                self._enter_pending(sym, popped_pending[sym])
            elif sym in self._confirmed_upstream:
                self._enter_linger(sym, self.config.unsubscribe_linger_s)
            elif sym in self._upstream_inflight:
                pass  # the shared upstream step settles it on completion
            else:
                step = waits.get(sym)
                outcome = step.result() if step is not None and step.done() else None
                if (resynced if outcome is None else outcome.unknown or sym in outcome.reported):
                    self._enter_pending(sym, self._clock.mono())

    def _enter_linger(self, sym: str, linger_s: float) -> None:
        if linger_s > 0:
            self._linger_deadlines[sym] = self._clock.mono() + linger_s
        else:
            self._enter_pending(sym, self._clock.mono())

    def _enter_pending(self, sym: str, due: float) -> None:
        """Queue an idempotent upstream unsubscribe: from now on the key is neither desired nor confirmed."""
        self._confirmed_upstream.discard(sym)
        self._upstream_rejected.pop(sym, None)
        self._pending_unsub[sym] = due

    def _on_last_owner_left(self, sym: str, linger_s: float) -> None:
        """1 -> 0: debounce confirmed keys, let an in-flight step decide, queue anything else for unsubscribe."""
        if sym in self._confirmed_upstream:
            self._enter_linger(sym, linger_s)
        elif sym not in self._upstream_inflight:
            self._enter_pending(sym, self._clock.mono())

    def _settle_upstream(
        self, syms: Iterable[str], step: asyncio.Future[_UpstreamOutcome], outcome: _UpstreamOutcome
    ) -> None:
        """Finish a shared upstream step: clear its in-flight keys, settle the ones nobody holds, wake the waiters."""
        now_m = self._clock.mono()
        for sym in syms:
            if self._upstream_inflight.get(sym) is not step:
                continue
            del self._upstream_inflight[sym]
            if self._sub_owners.get(sym) or sym in self._linger_deadlines or sym in self._pending_unsub:
                continue
            if sym in self._confirmed_upstream:
                self._enter_linger(sym, self.config.unsubscribe_linger_s)
            elif outcome.unknown or sym in outcome.reported:
                self._enter_pending(sym, now_m)
        self._step_epoch.pop(step, None)
        if not step.done():
            step.set_result(outcome)

    def _launch_upstream_subscribe(
        self, src: str, syms: list[str]
    ) -> list[tuple[list[str], asyncio.Future[_UpstreamOutcome]]]:
        loop = asyncio.get_running_loop()
        batches: list[tuple[list[str], asyncio.Future[_UpstreamOutcome]]] = []
        for i in range(0, len(syms), 500):
            chunk = syms[i : i + 500]
            step: asyncio.Future[_UpstreamOutcome] = loop.create_future()
            for sym in chunk:
                self._upstream_inflight[sym] = step
            self._step_epoch[step] = self._confirm_epoch
            batches.append((chunk, step))
        self._spawn(self._run_upstream_subscribe(src, self._confirm_epoch, batches), name="quote-upstream-subscribe")
        return batches

    async def _run_upstream_subscribe(
        self, src: str, epoch: int, batches: list[tuple[list[str], asyncio.Future[_UpstreamOutcome]]]
    ) -> None:
        rpc = self._rpc_caller
        sent = 0
        try:
            for chunk, step in batches:
                assert rpc is not None
                sent += 1
                try:
                    res = await rpc(
                        src,
                        "subscribe_quote",
                        {"symbols": chunk, "period": "tick", "level": QuoteLevel.LEVEL_1.value},
                    )
                except Exception as exc:
                    self._settle_upstream(
                        chunk, step, _UpstreamOutcome(error=exc, unknown=_outcome_unknown(exc), epoch=epoch)
                    )
                    for rest, rest_step in batches[sent:]:  # never sent: nothing to undo upstream
                        self._settle_upstream(rest, rest_step, _UpstreamOutcome(error=exc, epoch=epoch))
                    return
                self._settle_upstream(chunk, step, self._record_subscribe_reply(src, epoch, chunk, res))
        finally:
            for i, (chunk, step) in enumerate(batches):
                if not step.done():
                    aborted = GatewayError(E_QUOTE_SOURCE_UNAVAILABLE, "upstream quote subscription aborted")
                    self._settle_upstream(chunk, step, _UpstreamOutcome(error=aborted, unknown=i < sent, epoch=epoch))

    def _record_subscribe_reply(
        self, src: str, epoch: int, chunk: list[str], res: dict[str, Any]
    ) -> _UpstreamOutcome:
        failed = self._reply_failed(res)
        # Failed keys are reported as added only while a legacy (rollback_failed=False) caller keeps holding them.
        reported = [s for s in chunk if s not in failed or self._legacy_waiters.get(s, 0) > 0]
        if self._agent_subs_updater is not None and reported:
            self._agent_subs_updater(src, added=reported)
        current = epoch == self._confirm_epoch
        if current:
            for sym in chunk:
                if sym in failed:
                    self._upstream_rejected[sym] = failed[sym]
                else:
                    self._confirmed_upstream.add(sym)
                    self._upstream_rejected.pop(sym, None)
        return _UpstreamOutcome(failed=failed, reported=frozenset(reported), unknown=not current, epoch=epoch)

    def _request_filter_update(self, origin: str) -> asyncio.Future[_UpstreamOutcome]:
        """Ask for a whole-market filter update covering everything desired from now on (returns its step)."""
        self._filter_gen += 1
        step: asyncio.Future[_UpstreamOutcome] = asyncio.get_running_loop().create_future()
        self._filter_waiters.append((self._filter_gen, step, origin))
        if self._filter_task is None or self._filter_task.done():
            self._filter_task = self._spawn(
                self._run_filter_updates(), name="quote-filter-update", context=internal_context()
            )
        return step

    async def _run_filter_updates(self) -> None:
        batch: list[asyncio.Future[_UpstreamOutcome]] = []
        try:
            while self._filter_waiters:
                target = self._filter_gen
                due = [w for w in self._filter_waiters if w[0] <= target]
                self._filter_waiters = [w for w in self._filter_waiters if w[0] > target]
                batch = [step for _gen, step, _origin in due]
                outcome = await self._apply_filter_update(set(batch), merge_origins(w[2] for w in due))
                self._settle_filter_batch(batch, outcome)
                batch = []
        finally:
            queued = [step for _gen, step, _origin in self._filter_waiters]
            self._filter_waiters = []
            aborted = GatewayError(E_QUOTE_SOURCE_UNAVAILABLE, "whole-market filter update aborted")
            if batch:
                self._settle_filter_batch(batch, _UpstreamOutcome(error=aborted, unknown=True))
            if queued:
                self._settle_filter_batch(queued, _UpstreamOutcome(error=aborted))

    def _settle_filter_batch(self, batch: list[asyncio.Future[_UpstreamOutcome]], outcome: _UpstreamOutcome) -> None:
        bound: dict[asyncio.Future[_UpstreamOutcome], list[str]] = {}
        batch_set = set(batch)
        for sym, step in self._upstream_inflight.items():
            if step in batch_set:
                bound.setdefault(step, []).append(sym)
        for step in batch:
            self._settle_upstream(bound.get(step, []), step, outcome)

    async def _apply_filter_update(
        self, batch: set[asyncio.Future[_UpstreamOutcome]], origin: str
    ) -> _UpstreamOutcome:
        async with self._sync_lock:
            src, prev_demoted = self._select_source_agent_ex()
            rpc = self._rpc_caller
            if src is None or rpc is None:
                return _UpstreamOutcome(
                    error=GatewayError(E_QUOTE_SOURCE_UNAVAILABLE, "no ready quote source agent available")
                )
            bound = {sym for sym, step in self._upstream_inflight.items() if step in batch}
            epoch = self._confirm_epoch
            try:
                if prev_demoted is not None and prev_demoted != src:
                    # A failover resync moves every held symbol, not just this batch: it stays ``internal``.
                    await self._sync_after_ready_locked(src)
                    await self._cleanup_demoted_source(prev_demoted)
                    return _UpstreamOutcome(
                        filter_symbols=frozenset(self._remote_whole_filter.get(src) or ()), epoch=epoch
                    )
                epoch = self._confirm_epoch
                desired = self._desired_symbols()
                await rpc(
                    src,
                    "subscribe_whole_quote",
                    {
                        "codes": ["SH", "SZ"],
                        "filter_symbols": sorted(desired),
                        "level": QuoteLevel.LEVEL_1.value,
                    },
                    origin=origin,
                )
                self._remote_whole_filter[src] = set(desired)
                if self._agent_subs_updater is not None:
                    self._agent_subs_updater(src, whole_active=True)
            except Exception as exc:
                return _UpstreamOutcome(error=exc, unknown=_outcome_unknown(exc), epoch=epoch)
            current = epoch == self._confirm_epoch
            if current:
                self._confirmed_upstream.update(desired & (self._desired_symbols() | bound))
            return _UpstreamOutcome(filter_symbols=frozenset(desired), unknown=not current, epoch=epoch)

    def _queue_prefill(self, symbols: list[str]) -> None:
        """Queue first-frame prefill; one Hub-owned worker drains the deduplicated set (one RPC in flight max)."""
        origin = current_origin()
        for s in symbols:
            self._prefill_pending[s] = merge_origins((origin, self._prefill_pending.get(s, origin)))
        if self._prefill_task is None or self._prefill_task.done():
            self._prefill_task = self._spawn(self._run_prefill(), name="quote-prefill", context=internal_context())

    def _prefill_wanted(self, sym: str, now_us: int) -> bool:
        if not self._sub_owners.get(sym):
            return False
        entry = self.lvc.get(sym)
        return entry is None or self._entry_is_stale(entry, now_us)

    async def _run_prefill(self) -> None:
        while self._prefill_pending:
            now_us = self._clock.now_us()
            batch: list[str] = []
            origins: set[str] = set()
            for s in list(self._prefill_pending):
                if len(batch) >= 500:
                    break
                origin = self._prefill_pending.pop(s)
                if self._prefill_wanted(s, now_us):
                    batch.append(s)
                    origins.add(origin)
            if not batch:
                continue
            src = self.peek_source_agent()
            rpc = self._rpc_caller
            if src is None or rpc is None or "get_full_tick" not in self._caps_for(src):
                continue
            epoch = self._confirm_epoch
            try:
                raw = await rpc(src, "get_full_tick", {"symbols": batch}, origin=merge_origins(origins))
                dto = msgspec.convert(raw, FullTickRespDTO, strict=False)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.debug("subscribe prefill get_full_tick(%s) failed", batch[:3], exc_info=True)
                continue
            if epoch != self._confirm_epoch or self.active_source_agent_id != src:
                continue  # the source changed meanwhile: its rows must not seed the new source's LVC
            if dto.f == QUOTE_ROW_FORMAT_V1 and dto.rows:
                rows = [r for r in dto.rows if r and self._sub_owners.get(str(r[0]))]
                if rows:
                    self.ingest_rows(src, rows, self._clock.now_us(), pulled=True)

    async def fetch_ticks(self, symbols: list[str]) -> dict[str, QuoteSnapshot]:
        """Actively fetch 5-level snapshots via get_full_tick when supported; fall back to get_snapshot (§5.3.5)."""
        if not symbols:
            raise GatewayError(E_INVALID_PARAM, "symbols must not be empty")
        canon: list[str] = []
        seen: set[str] = set()
        for s in symbols:
            c, _, _ = normalize_symbol(s)
            if c not in seen:
                seen.add(c)
                canon.append(c)

        if self._standby_source is not None:
            snaps = await self.get_snapshot(canon, fallback=True)
            return {s: entry.quote for s, entry in snaps.items() if entry.quote is not None}

        src = self.require_source_agent()
        assert self._rpc_caller is not None
        if "get_full_tick" in self._caps_for(src):
            out: dict[str, QuoteSnapshot] = {}
            for i in range(0, len(canon), 500):
                chunk = canon[i : i + 500]
                raw = await self._rpc_caller(src, "get_full_tick", {"symbols": chunk})
                dto = msgspec.convert(raw, FullTickRespDTO, strict=False)
                if dto.f == QUOTE_ROW_FORMAT_V1 and dto.rows:
                    ingested = self.ingest_rows(src, dto.rows, self._clock.now_us(), pulled=True)
                    out.update(ingested)
            return out

        snaps = await self.get_snapshot(canon, fallback=True)
        return {s: entry.quote for s, entry in snaps.items() if entry.quote is not None}

    def _release_owner(
        self, caller_id: str, canon_syms: list[str], *, linger_s: float
    ) -> tuple[list[str], list[str]]:
        """Drop ``caller_id`` from each symbol's owner set; returns (dropped, orphaned = no owner left).

        Purely local: orphaned upstream-confirmed symbols linger (debounce, still desired) when ``linger_s > 0``;
        never-confirmed ones (and every orphan when ``linger_s <= 0``) go to the pending-unsubscribe queue (not
        desired); symbols whose shared ``0 -> 1`` step is still in flight are settled when that step completes.
        """
        dropped: list[str] = []
        orphaned: list[str] = []
        for sym in canon_syms:
            owners = self._sub_owners.get(sym)
            if owners is not None and caller_id in owners:
                owners.discard(caller_id)
                dropped.append(sym)
                if not owners:
                    self._sub_owners.pop(sym, None)
                    self._release_origin[sym] = current_origin()
                    self._on_last_owner_left(sym, linger_s)
                    orphaned.append(sym)
        return dropped, orphaned

    async def unsubscribe(
        self,
        ctx: CallerContext,
        symbols: list[str],
        *,
        level: QuoteLevel = QuoteLevel.LEVEL_1,
    ) -> list[str]:
        """Local release only: upstream unsubscribes of expired lingers run in ``tick()`` and never fail this call."""
        self._check_level(level)
        canon_syms = [normalize_symbol(s)[0] for s in symbols]
        dropped, orphaned = self._release_owner(
            ctx.caller_id, canon_syms, linger_s=self.config.unsubscribe_linger_s
        )
        # Only symbols left without any owner (1 -> 0, §9) leave local streams; shared ones keep flowing.
        self._drop_from_sinks(orphaned)
        return dropped

    def release_caller(self, caller_id: str) -> list[str]:
        """Synchronously drop every symbol ``caller_id`` holds, subscribed or still in flight (local only).

        In-flight shared upstream steps are not cancelled; a subscribe of this caller still waiting keeps no owner.
        Returns the released symbols.
        """
        held = [sym for sym, owners in self._sub_owners.items() if caller_id in owners]
        dropped, orphaned = self._release_owner(caller_id, held, linger_s=self.config.unsubscribe_linger_s)
        self._drop_from_sinks(orphaned)
        return dropped

    async def release_now(
        self,
        ctx: CallerContext,
        symbols: list[str],
        *,
        level: QuoteLevel = QuoteLevel.LEVEL_1,
    ) -> ReleaseResult:
        """Drop ``ctx``'s ownership and unsubscribe upstream right away (no linger) the symbols left without owners.

        Symbols still held by other subscribers are untouched. Without a ready quote source the unowned symbols stay
        queued for unsubscribe (``deferred``, never re-subscribed by a resync) and are reclaimed by the Ticker retry
        or the post-recovery resync. Upstream RPC failures raise after re-queueing the unsent symbols.
        """
        self._check_level(level)
        canon_syms = [normalize_symbol(s)[0] for s in symbols]
        dropped, orphaned = self._release_owner(ctx.caller_id, canon_syms, linger_s=0.0)
        self._drop_from_sinks(orphaned)
        flushed, deferred = await self._flush_expired_now()
        flushed_set, deferred_set = set(flushed), set(deferred)
        orphan_set = set(orphaned)
        return ReleaseResult(
            released=[s for s in orphaned if s in flushed_set],
            deferred=[s for s in orphaned if s in deferred_set],
            retained=[s for s in dropped if s not in orphan_set],
        )

    def _pop_expired_lingers(self) -> list[str]:
        """Pop due debounce lingers and due pending unsubscribes (disjoint sets).

        Popped lingers leave ``_confirmed_upstream`` right here, before any asynchronous upstream unsubscribe, so a
        re-subscribe from now on always reaches the source again.
        """
        now_m = self._clock.mono()
        expired = [sym for sym, dl in self._linger_deadlines.items() if now_m >= dl]
        for sym in expired:
            self._linger_deadlines.pop(sym, None)
            self._confirmed_upstream.discard(sym)
        due = [sym for sym, at in self._pending_unsub.items() if now_m >= at and sym not in self._linger_deadlines]
        for sym in due:
            self._pending_unsub.pop(sym, None)
        return expired + due

    def tick(self) -> None:
        """Non-blocking Ticker hook (Opus P0-2): computes expired lingers synchronously and spawns RPC task.

        The only path that unsubscribes expired lingers upstream; failures are re-queued and never raised.
        """
        expired = self._pop_expired_lingers()
        if not expired:
            return
        self._spawn(self._flush_expired_guarded(expired), name="quote-linger-flush", context=internal_context())

    def _retry_backoff_s(self) -> float:
        return max(1.0, min(5.0, self.config.unsubscribe_linger_s or 1.0))

    def _requeue_unsent(self, expired: list[str], sent: list[str], *, delay_s: float) -> None:
        """Queue still-unowned, unsent symbols for another unsubscribe attempt (never back into the debounce)."""
        due = self._clock.mono() + max(0.0, delay_s)
        sent_set = set(sent)
        for sym in expired:
            if (
                sym in sent_set
                or self._sub_owners.get(sym)
                or sym in self._linger_deadlines
                or sym in self._pending_unsub
                or sym in self._upstream_inflight
            ):
                continue
            self._enter_pending(sym, due)

    async def _flush_expired_guarded(self, expired: list[str]) -> None:
        sent: list[str] = []
        try:
            has_source = await self._flush_expired_rpc(expired, sent)
        except asyncio.CancelledError:
            self._requeue_unsent(expired, sent, delay_s=0.0)
            raise
        except Exception as exc:
            backoff_s = self._retry_backoff_s()
            self._requeue_unsent(expired, sent, delay_s=backoff_s)
            log.warning("background quote linger flush failed (retry in %.0fs): %s", backoff_s, exc)
            self.alerts.emit(
                "QUOTE_UNSUB_FAILED",
                level="WARNING",
                msg=f"quote linger unsubscribe failed: {exc}",
                data={"count": len(expired) - len(sent), "retry_in_s": backoff_s},
            )
            return
        if not has_source:
            self._requeue_unsent(expired, sent, delay_s=self._retry_backoff_s())

    async def _flush_expired_rpc(self, expired: list[str], sent: list[str]) -> bool:
        """Unsubscribe ``expired`` upstream, appending what was actually sent to ``sent``.

        Returns False when no quote source is ready (nothing sent).
        """
        src = self._select_source_agent()
        if src is None or self._rpc_caller is None:
            return False
        if self.config.sub_mode == "whole_market":
            # Filter shrinks share the serialized filter-update runner with subscribes (monotonic filter_gen).
            outcome = await asyncio.shield(self._request_filter_update(self._merged_release_origin(expired)))
            if outcome.error is not None:
                raise outcome.error
            applied = outcome.filter_symbols or frozenset()
            sent.extend(sym for sym in expired if sym not in applied)
            self._forget_release_origin(sent)
        else:
            for i in range(0, len(expired), 500):
                # Re-check right before each chunk: symbols re-subscribed / re-lingered / re-queued while an earlier
                # chunk was in flight must not be unsubscribed by this (now stale) flush.
                chunk = [
                    sym
                    for sym in expired[i : i + 500]
                    if not self._sub_owners.get(sym)
                    and sym not in self._linger_deadlines
                    and sym not in self._pending_unsub
                    and sym not in self._upstream_inflight
                ]
                if not chunk:
                    continue
                await self._rpc_caller(
                    src, "unsubscribe_quote", {"symbols": chunk}, origin=self._merged_release_origin(chunk)
                )
                if self._agent_subs_updater is not None:
                    self._agent_subs_updater(src, removed=chunk)
                sent.extend(chunk)
                self._forget_release_origin(chunk)
        return True

    def _merged_release_origin(self, syms: Iterable[str]) -> str:
        return merge_origins(self._release_origin.get(sym, "internal") for sym in syms)

    async def _flush_expired_now(self) -> tuple[list[str], list[str]]:
        """Flush due lingers / pending unsubscribes inline; returns (sent upstream, deferred for lack of source)."""
        expired = self._pop_expired_lingers()
        if not expired:
            return [], []
        sent: list[str] = []
        try:
            has_source = await self._flush_expired_rpc(expired, sent)
        except BaseException:
            # Still subscribed upstream: queue the unsent ones so the Ticker retries instead of orphaning them.
            self._requeue_unsent(expired, sent, delay_s=0.0)
            raise
        if not has_source:
            self._requeue_unsent(expired, sent, delay_s=self._retry_backoff_s())
            return [], expired
        return sent, []

    async def flush_expired_lingers(self) -> list[str]:
        sent, _deferred = await self._flush_expired_now()
        return sent

    async def get_snapshot(
        self,
        symbols: list[str],
        *,
        level: QuoteLevel = QuoteLevel.LEVEL_1,
        fallback: bool = False,
    ) -> dict[str, SnapshotEntry]:
        self._check_level(level)
        canon_syms = [normalize_symbol(s)[0] for s in symbols]
        now_us = self._clock.now_us()
        missing: list[str] = []
        need_refresh: list[str] = []
        out: dict[str, SnapshotEntry] = {}

        for sym in canon_syms:
            entry = self.lvc.get(sym)
            if entry is None:
                missing.append(sym)
                need_refresh.append(sym)
                out[sym] = SnapshotEntry(quote=None, age_ms=None, stale=True)
            else:
                age_ms = max(0, (now_us - entry.updated_us) // 1000)
                is_stale = entry.stale or (age_ms > self.config.stale_after_ms)
                out[sym] = SnapshotEntry(quote=entry.quote, age_ms=age_ms, stale=is_stale)
                if is_stale:
                    need_refresh.append(sym)

        if fallback and self._standby_source is not None:
            if canon_syms and len(missing) == len(canon_syms):
                raise GatewayError(E_QUOTE_SOURCE_UNAVAILABLE, "standby quote source has no data for these symbols yet")
            return out

        if fallback and need_refresh:
            src = self.require_source_agent()
            assert self._rpc_caller is not None
            if "get_full_tick" in self._caps_for(src):
                await self.fetch_ticks(need_refresh)
                refreshed_us = self._clock.now_us()
                for sym in need_refresh:
                    entry = self.lvc.get(sym)
                    if entry is not None:
                        age_ms = max(0, (refreshed_us - entry.updated_us) // 1000)
                        is_stale = entry.stale or (age_ms > self.config.stale_after_ms)
                        out[sym] = SnapshotEntry(quote=entry.quote, age_ms=age_ms, stale=is_stale)
                return out

            if not missing:
                return out

            for i in range(0, len(missing), MARKET_DATA_MAX_SYMBOLS):
                chunk = missing[i : i + MARKET_DATA_MAX_SYMBOLS]
                res = await self._rpc_caller(
                    src,
                    "get_market_data",
                    {
                        "symbols": chunk,
                        "period": "tick",
                        "count": 1,
                        "fields": ["time", "lastPrice", "open", "high", "low", "lastClose", "volume", "amount"],
                    },
                )
                self._ingest_market_data_ticks(src, chunk, res.get("data") or {}, out)

        return out

    def _ingest_market_data_ticks(
        self, agent_id: str, symbols: list[str], data_map: dict[str, Any], out: dict[str, SnapshotEntry]
    ) -> None:
        if not self._is_lvc_writer(agent_id):
            return
        fetch_us = self._clock.now_us()
        for sym in symbols:
            tbl = data_map.get(sym)
            if not isinstance(tbl, dict):
                continue
            cols = tbl.get("columns") or []
            rows = tbl.get("rows") or []
            if not rows:
                continue
            row_map = dict(zip(cols, rows[-1]))
            snap = QuoteSnapshot(
                symbol=sym,
                level=QuoteLevel.LEVEL_1.value,
                exch_ts_ms=int(row_map.get("time") or 0),
                recv_us=fetch_us,
                last_e4=float_to_e4(row_map.get("lastPrice", row_map.get("close"))),
                open_e4=float_to_e4(row_map.get("open")),
                high_e4=float_to_e4(row_map.get("high")),
                low_e4=float_to_e4(row_map.get("low")),
                pre_close_e4=float_to_e4(row_map.get("lastClose")),
                volume=int(row_map["volume"]) if row_map.get("volume") is not None else None,
                amount_e4=float_to_e4(row_map.get("amount")),
                bid_px_e4=[],
                bid_vol=[],
                ask_px_e4=[],
                ask_vol=[],
                stale=False,
                source_epoch=self.source_epoch,
            )
            self.lvc[sym] = LvcEntry(quote=snap, updated_us=fetch_us, stale=False)
            out[sym] = SnapshotEntry(quote=snap, age_ms=0, stale=False)

    async def stream_quotes(
        self,
        ctx: CallerContext,
        symbols: list[str],
        *,
        level: QuoteLevel = QuoteLevel.LEVEL_1,
    ) -> AsyncIterator[QuoteSnapshot]:
        self._check_level(level)
        canon_syms = [normalize_symbol(s)[0] for s in symbols]
        sink = LatestValueQueue(canon_syms)
        self._sinks.add(sink)
        await self.subscribe(ctx, canon_syms, level=level)
        try:
            while True:
                snap = await sink.get()
                if snap is None:
                    break
                yield snap
        finally:
            self._sinks.discard(sink)
            sink.close()
            try:
                await self.unsubscribe(ctx, canon_syms, level=level)
            except Exception:
                pass

    def get_cached_quote(self, symbol: str) -> QuoteSnapshot | None:
        entry = self.lvc.get(symbol)
        return entry.quote if entry is not None else None

    def get_cached_instrument(self, symbol: str) -> InstrumentDetail | None:
        pair = self._instruments.get(symbol)
        return pair[0] if pair is not None else None

    def set_instrument_cache(self, detail: InstrumentDetail) -> None:
        self._instruments[detail.symbol] = (detail, self._clock.now_us())

    async def get_instrument_detail(self, symbol: str, *, max_age_s: int = 3600) -> InstrumentDetail:
        canon, _, _ = normalize_symbol(symbol)
        now_us = self._clock.now_us()
        cached = self._instruments.get(canon)
        # max_age_s=0 means "no cache", even within the same clock tick.
        if cached is not None and max_age_s > 0 and (now_us - cached[1]) <= max_age_s * 1_000_000:
            return cached[0]
        src = self._require_source_agent()
        assert self._rpc_caller is not None
        res = await self._rpc_caller(src, "get_instrument_detail", {"symbol": canon})
        detail = parse_instrument_detail(canon, res.get("detail") or {})
        self._instruments[canon] = (detail, self._clock.now_us())
        if self._name_sink is not None:
            self._name_sink(canon, detail.name, INSTRUMENT)
        return detail

    async def get_market_data(self, q: MarketDataQuery) -> MarketDataResult:
        if not q.symbols:
            raise GatewayError(E_INVALID_PARAM, "symbols must not be empty")
        canon_syms = [normalize_symbol(s)[0] for s in q.symbols]
        src = self._require_source_agent()
        assert self._rpc_caller is not None
        params: dict[str, Any] = {
            "symbols": canon_syms,
            "period": q.period,
            "start_time": q.start_time,
            "end_time": q.end_time,
            "count": q.count,
            "dividend_type": q.dividend_type,
            "fill_data": q.fill_data,
        }
        if q.fields is not None:
            params["fields"] = list(q.fields)
        res = await self._rpc_caller(src, "get_market_data", params)
        return MarketDataResult(data=res.get("data") or {}, source_agent_id=src)
