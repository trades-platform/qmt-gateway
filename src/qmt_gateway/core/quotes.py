"""Level-1 QuoteHub: LVC, subscription aggregation, source failover, diff sync, and QuoteSink (§9)."""

from __future__ import annotations

import asyncio
import logging
import math
from collections import OrderedDict
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from dataclasses import dataclass, field
from typing import Any, Protocol

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.config import QuotesConfig
from qmt_gateway.constants import (
    E_INVALID_PARAM,
    E_QUOTE_SOURCE_UNAVAILABLE,
    E_UNSUPPORTED_QUOTE_LEVEL,
    QUOTE_ROW_FORMAT_V1,
)
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.domain.enums import QuoteLevel
from qmt_gateway.domain.models import InstrumentDetail, QuoteSnapshot
from qmt_gateway.domain.money import INT64_MAX, float_to_e4
from qmt_gateway.domain.symbols import classify_symbol, normalize_symbol, sanitize_limit_prices
from qmt_gateway.errors import GatewayError
from qmt_gateway.protocol.dto import FullTickRespDTO, QuoteBatchDTO
import msgspec

log = logging.getLogger("qmt_gateway.core.quotes")

MARKET_DATA_MAX_SYMBOLS: int = 50  # Agent get_market_data accepts 1..50 symbols per call

AgentQuoteCaller = Callable[[str, str, dict[str, Any]], Awaitable[dict[str, Any]]]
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
    """Decode §12.6 frozen f=1 14-element quote array into QuoteSnapshot (_e4 fixed-point)."""
    if len(row) < 14:
        return None
    sym = str(row[0])
    exch_ts_ms = int(row[1]) if row[1] is not None else 0

    def _px5(seq: Any) -> list[int]:
        out = [0, 0, 0, 0, 0]
        if isinstance(seq, list):
            for i in range(min(5, len(seq))):
                v = float_to_e4(seq[i])
                out[i] = 0 if v is None else v
        return out

    def _vol5(seq: Any) -> list[int]:
        out = [0, 0, 0, 0, 0]
        if isinstance(seq, list):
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
    ) -> None:
        self.config = config
        self.alerts = alerts
        self._clock = clock or SystemClock()

        self.lvc: dict[str, LvcEntry] = {}
        self._sub_owners: dict[str, set[str]] = {}  # symbol -> set[subscriber_id]
        self._linger_deadlines: dict[str, float] = {}  # symbol -> mono deadline to unsubscribe (debounce: desired)
        # Unowned symbols past debounce (or released immediately) still awaiting an upstream unsubscribe / retry.
        # Never part of _desired_symbols(): a resync must not re-subscribe them.
        self._pending_unsub: dict[str, float] = {}  # symbol -> mono time of the next unsubscribe attempt
        # Serializes source failover / demoted cleanup / diff-sync so they never interleave across awaits.
        self._sync_lock = asyncio.Lock()
        self._sinks: set[QuoteSink] = set()
        self._push_sinks: set[QuoteSink] = set()  # fed only by Agent-pushed rows (never pulled refreshes)
        self._instruments: dict[str, tuple[InstrumentDetail, int]] = {}  # symbol -> (detail, fetched_us)

        self.active_source_agent_id: str | None = None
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

    def _spawn(self, coro: Any, name: str) -> asyncio.Task[Any]:
        task = asyncio.get_running_loop().create_task(coro, name=name)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)
        return task

    async def shutdown(self) -> None:
        if self._bg_tasks:
            for t in list(self._bg_tasks):
                t.cancel()
            await asyncio.gather(*list(self._bg_tasks), return_exceptions=True)
            self._bg_tasks.clear()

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
                self.active_source_agent_id = aid
                if prev is not None and prev != aid:
                    self.alerts.emit(
                        "QUOTE_SOURCE_FAILOVER",
                        msg=f"quote source switched {prev} -> {aid}",
                        data={"old": prev, "new": aid},
                    )
                    return aid, prev
                return aid, None
        self.active_source_agent_id = None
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
            entry.quote = QuoteSnapshot(
                symbol=entry.quote.symbol,
                level=entry.quote.level,
                exch_ts_ms=entry.quote.exch_ts_ms,
                recv_us=entry.quote.recv_us,
                last_e4=entry.quote.last_e4,
                open_e4=entry.quote.open_e4,
                high_e4=entry.quote.high_e4,
                low_e4=entry.quote.low_e4,
                pre_close_e4=entry.quote.pre_close_e4,
                volume=entry.quote.volume,
                amount_e4=entry.quote.amount_e4,
                bid_px_e4=list(entry.quote.bid_px_e4),
                bid_vol=list(entry.quote.bid_vol),
                ask_px_e4=list(entry.quote.ask_px_e4),
                ask_vol=list(entry.quote.ask_vol),
                status=entry.quote.status,
                stale=True,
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

    def ingest_rows(
        self,
        agent_id: str,
        rows: list[list[Any]],
        recv_us: int,
        *,
        pulled: bool = False,
    ) -> dict[str, QuoteSnapshot]:
        """Decode f=1 rows, write to LVC with monotonic timestamp guard, and fan out to QuoteSinks (§5.3.5)."""
        ingested: dict[str, QuoteSnapshot] = {}
        for row in rows:
            snap = decode_quote_row_v1(row, recv_us)
            if snap is None:
                continue
            cur = self.lvc.get(snap.symbol)
            if cur is not None and cur.quote is not None:
                cur_ts = cur.quote.exch_ts_ms
                if snap.exch_ts_ms < cur_ts or (pulled and snap.exch_ts_ms == 0 and cur_ts > 0):
                    ingested[snap.symbol] = cur.quote
                    continue
                if pulled and snap.exch_ts_ms == cur_ts:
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

    def on_agent_registered(self, agent_id: str) -> None:
        """Reset cached remote whole-market filter state when an agent registers/re-registers."""
        self._remote_whole_filter.pop(agent_id, None)

    async def on_agent_disconnected(self, agent_id: str) -> None:
        self._remote_whole_filter.pop(agent_id, None)
        async with self._sync_lock:
            if self.active_source_agent_id != agent_id:
                return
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
            self._mark_lvc_stale()
            await self._cleanup_demoted_source(agent_id)
            if next_src is not None:
                try:
                    await self._sync_after_ready_locked(next_src)
                except Exception as exc:
                    log.warning("quote failover sync to %s failed: %s", next_src, exc)
                    self.alerts.emit(
                        "QUOTE_SYNC_FAILED",
                        level="WARNING",
                        msg=f"quote failover sync to {next_src} failed: {exc}",
                        data={"agent_id": next_src},
                    )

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
            return

        to_sub = sorted(desired - reported_subs)
        to_unsub = sorted(reported_subs - desired)
        # Each chunk is re-checked against the live desired set: ownership may change during earlier awaits.
        for i in range(0, len(to_sub), 500):
            desired_now = self._desired_symbols()
            chunk = [sym for sym in to_sub[i : i + 500] if sym in desired_now]
            if not chunk:
                continue
            await self._rpc_caller(
                agent_id,
                "subscribe_quote",
                {"symbols": chunk, "period": "tick", "level": QuoteLevel.LEVEL_1.value},
            )
            if self._agent_subs_updater is not None:
                self._agent_subs_updater(agent_id, added=chunk)
        for i in range(0, len(to_unsub), 500):
            desired_now = self._desired_symbols()
            chunk = [sym for sym in to_unsub[i : i + 500] if sym not in desired_now]
            if not chunk:
                continue
            pending_at_send = {sym: self._pending_unsub[sym] for sym in chunk if sym in self._pending_unsub}
            await self._rpc_caller(agent_id, "unsubscribe_quote", {"symbols": chunk})
            if self._agent_subs_updater is not None:
                self._agent_subs_updater(agent_id, removed=chunk)
            self._clear_pending(pending_at_send)

    def _clear_pending(self, sent: dict[str, float]) -> None:
        """Drop pending unsubscribes satisfied by an RPC; entries re-queued meanwhile (new deadline) are kept."""
        for sym, due in sent.items():
            if self._pending_unsub.get(sym) == due:
                del self._pending_unsub[sym]

    async def subscribe(
        self,
        ctx: CallerContext,
        symbols: list[str],
        *,
        level: QuoteLevel = QuoteLevel.LEVEL_1,
        prefill: bool = True,
    ) -> SubscribeResult:
        """``prefill=False`` skips the background get_full_tick LVC prefill (caller prefills itself)."""
        self._check_level(level)
        if not symbols:
            raise GatewayError(E_INVALID_PARAM, "symbols must not be empty")
        canon_syms: list[str] = []
        for s in symbols:
            canon, _, _ = normalize_symbol(s)
            canon_syms.append(canon)

        newly_needed: list[str] = []
        popped_linger: dict[str, float] = {}
        popped_pending: dict[str, float] = {}
        for sym in canon_syms:
            owners = self._sub_owners.setdefault(sym, set())
            was_active = bool(owners) or (sym in self._linger_deadlines)
            owners.add(ctx.caller_id)
            if (dl := self._linger_deadlines.pop(sym, None)) is not None:
                popped_linger[sym] = dl
            # A pending unsubscribe may already have reached the Agent: treat as inactive and re-subscribe.
            if (due := self._pending_unsub.pop(sym, None)) is not None:
                popped_pending[sym] = due
            if not was_active:
                newly_needed.append(sym)

        src, prev_demoted = self._select_source_agent_ex()
        if src is None:
            for sym in canon_syms:
                sym_owners = self._sub_owners.get(sym)
                if sym_owners is not None:
                    sym_owners.discard(ctx.caller_id)
                    if not sym_owners:
                        self._sub_owners.pop(sym, None)
                        if sym in popped_linger:
                            self._linger_deadlines[sym] = popped_linger[sym]
                        elif sym in popped_pending:
                            self._pending_unsub[sym] = popped_pending[sym]
            raise GatewayError(E_QUOTE_SOURCE_UNAVAILABLE, "no ready quote source agent available")

        assert self._rpc_caller is not None
        failed: dict[str, str] = {}
        if prev_demoted is not None and prev_demoted != src:
            # Source switched (e.g. primary went DEGRADED): full diff-sync on new source + clean old (Carbon P1-3)
            async with self._sync_lock:
                await self._sync_after_ready_locked(src)
                await self._cleanup_demoted_source(prev_demoted)
        elif self.config.sub_mode == "whole_market":
            desired = self._desired_symbols()
            await self._rpc_caller(
                src,
                "subscribe_whole_quote",
                {
                    "codes": ["SH", "SZ"],
                    "filter_symbols": sorted(desired),
                    "level": QuoteLevel.LEVEL_1.value,
                },
            )
            self._remote_whole_filter[src] = set(desired)
            if self._agent_subs_updater is not None:
                self._agent_subs_updater(src, whole_active=True)
        elif newly_needed:
            for i in range(0, len(newly_needed), 500):
                chunk = newly_needed[i : i + 500]
                res = await self._rpc_caller(
                    src,
                    "subscribe_quote",
                    {"symbols": chunk, "period": "tick", "level": QuoteLevel.LEVEL_1.value},
                )
                if self._agent_subs_updater is not None:
                    self._agent_subs_updater(src, added=chunk)
                chunk_failed = res.get("failed")
                if isinstance(chunk_failed, dict):
                    failed.update({str(k): str(v) for k, v in chunk_failed.items()})

        if prefill and self.config.prefill_on_subscribe and "get_full_tick" in self._caps_for(src):
            now_us = self._clock.now_us()
            to_prefill = [
                s
                for s in canon_syms
                if (e := self.lvc.get(s)) is None or self._entry_is_stale(e, now_us)
            ]
            if to_prefill:
                self._spawn(self._prefill(src, to_prefill), name="quote-prefill")

        return SubscribeResult(
            subscribed=canon_syms,
            source_agent_id=src,
            newly_subscribed=newly_needed,
            failed=failed,
        )

    async def _prefill(self, src: str, symbols: list[str]) -> None:
        if self._rpc_caller is None:
            return
        try:
            for i in range(0, len(symbols), 500):
                chunk = symbols[i : i + 500]
                raw = await self._rpc_caller(src, "get_full_tick", {"symbols": chunk})
                dto = msgspec.convert(raw, FullTickRespDTO, strict=False)
                if dto.f == QUOTE_ROW_FORMAT_V1 and dto.rows:
                    self.ingest_rows(src, dto.rows, self._clock.now_us(), pulled=True)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.debug("subscribe prefill get_full_tick(%s) failed", symbols[:3], exc_info=True)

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
        self, ctx: CallerContext, canon_syms: list[str], *, linger_s: float
    ) -> tuple[list[str], list[str]]:
        """Drop ``ctx`` from each symbol's owner set; returns (dropped, orphaned = no owner left).

        Orphaned symbols linger (debounce, still desired) when ``linger_s > 0``; otherwise they go straight to the
        pending-unsubscribe queue (not desired).
        """
        dropped: list[str] = []
        orphaned: list[str] = []
        now_m = self._clock.mono()
        for sym in canon_syms:
            owners = self._sub_owners.get(sym)
            if owners is not None and ctx.caller_id in owners:
                owners.discard(ctx.caller_id)
                dropped.append(sym)
                if not owners:
                    self._sub_owners.pop(sym, None)
                    if linger_s > 0:
                        self._linger_deadlines[sym] = now_m + linger_s
                    else:
                        self._pending_unsub[sym] = now_m
                    orphaned.append(sym)
        return dropped, orphaned

    async def unsubscribe(
        self,
        ctx: CallerContext,
        symbols: list[str],
        *,
        level: QuoteLevel = QuoteLevel.LEVEL_1,
    ) -> list[str]:
        self._check_level(level)
        canon_syms = [normalize_symbol(s)[0] for s in symbols]
        dropped, orphaned = self._release_owner(ctx, canon_syms, linger_s=self.config.unsubscribe_linger_s)
        # Only symbols left without any owner (1 -> 0, §9) leave local streams; shared ones keep flowing.
        self._drop_from_sinks(orphaned)
        await self.flush_expired_lingers()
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
        dropped, orphaned = self._release_owner(ctx, canon_syms, linger_s=0.0)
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
        """Pop due debounce lingers and due pending unsubscribes (disjoint sets)."""
        now_m = self._clock.mono()
        expired = [sym for sym, dl in self._linger_deadlines.items() if now_m >= dl]
        for sym in expired:
            self._linger_deadlines.pop(sym, None)
        due = [sym for sym, at in self._pending_unsub.items() if now_m >= at and sym not in self._linger_deadlines]
        for sym in due:
            self._pending_unsub.pop(sym, None)
        return expired + due

    def tick(self) -> None:
        """Non-blocking Ticker hook (Opus P0-2): computes expired lingers synchronously and spawns RPC task."""
        expired = self._pop_expired_lingers()
        if not expired:
            return
        self._spawn(self._flush_expired_guarded(expired), name="quote-linger-flush")

    def _retry_backoff_s(self) -> float:
        return max(1.0, min(5.0, self.config.unsubscribe_linger_s or 1.0))

    def _requeue_unsent(self, expired: list[str], sent: list[str], *, delay_s: float) -> None:
        """Queue still-unowned, unsent symbols for another unsubscribe attempt (never back into the debounce)."""
        due = self._clock.mono() + max(0.0, delay_s)
        sent_set = set(sent)
        for sym in expired:
            if sym in sent_set or self._sub_owners.get(sym) or sym in self._linger_deadlines:
                continue
            self._pending_unsub.setdefault(sym, due)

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
            desired = self._desired_symbols()
            await self._rpc_caller(
                src,
                "subscribe_whole_quote",
                {
                    "codes": ["SH", "SZ"],
                    "filter_symbols": sorted(desired),
                    "level": QuoteLevel.LEVEL_1.value,
                },
            )
            self._remote_whole_filter[src] = set(desired)
            if self._agent_subs_updater is not None:
                self._agent_subs_updater(src, whole_active=True)
            sent.extend(sym for sym in expired if sym not in desired)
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
                ]
                if not chunk:
                    continue
                await self._rpc_caller(src, "unsubscribe_quote", {"symbols": chunk})
                if self._agent_subs_updater is not None:
                    self._agent_subs_updater(src, removed=chunk)
                sent.extend(chunk)
        return True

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
                self._ingest_market_data_ticks(chunk, res.get("data") or {}, out)

        return out

    def _ingest_market_data_ticks(
        self, symbols: list[str], data_map: dict[str, Any], out: dict[str, SnapshotEntry]
    ) -> None:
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
                bid_px_e4=[0, 0, 0, 0, 0],
                bid_vol=[0, 0, 0, 0, 0],
                ask_px_e4=[0, 0, 0, 0, 0],
                ask_vol=[0, 0, 0, 0, 0],
                stale=False,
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
        if cached is not None and (now_us - cached[1]) <= max_age_s * 1_000_000:
            return cached[0]
        src = self._require_source_agent()
        assert self._rpc_caller is not None
        res = await self._rpc_caller(src, "get_instrument_detail", {"symbol": canon})
        detail = parse_instrument_detail(canon, res.get("detail") or {})
        self._instruments[canon] = (detail, self._clock.now_us())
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
