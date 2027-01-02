"""Strategy PnL statistics: prices, end-of-day rows, backfill and read models (derived data only).

Isolation rules, because nothing here may affect trading:
- ledger tables are only read; writes go to the three ``pnl_*`` tables in a transaction of their own.
  ``UnitOfWork`` is not used on purpose: its failed COMMIT puts the whole gateway into SAFE_MODE;
- ``tick``, ``on_eod`` and the fetch task never raise. A failure is logged, alerted at most hourly, and pauses the
  statistics for a minute;
- daily bars are not requested while orders can be placed: the Agent serves them on the thread that places orders.

``pnl_daily`` is a cache of ``strategy_pnl.build_curve``. It is rewritten whenever a late fill or a late price changes
a past day, so sealing a day and backfilling it are the same idempotent operation.

``performance`` chains the same curves into returns (``strategy_stats``). Those series are derived on request, kept in
memory only and never computed by ``tick`` or ``on_eod``. Building them cold blocks the event loop, so one request
builds for ``BUILD_BUDGET_MS`` and reports the rest as ``warming``. ``history`` cuts the same series into days, months
or years; it needs one series per basis and always builds it.
"""

from __future__ import annotations

import datetime
import logging
import sqlite3
from bisect import bisect_left, bisect_right
from collections.abc import Awaitable, Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field, fields
from typing import Any, Literal, get_args

from qmt_gateway.clock import Clock
from qmt_gateway.constants import E_ACCOUNT_NOT_READY, E_INTERNAL, E_INVALID_PARAM, E_NOT_FOUND
from qmt_gateway.core.account_cache import AccountCache
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.calendar import TradingCalendar, _normalize_date_str
from qmt_gateway.core.credit_snapshot import safe_js_int
from qmt_gateway.core.quotes import QuoteHub
from qmt_gateway.core.strategy_pnl import (
    Curve,
    DailyRow,
    Holdings,
    JournalRow,
    OwnerBook,
    PosFlow,
    Price,
    TradingDays,
    build_curve,
    flows_after,
    market_value,
    shift_day,
)
from qmt_gateway.core.strategy_registry import StrategyRegistry
from qmt_gateway.core.strategy_stats import (
    METHOD,
    Basis,
    Bucket,
    FlowPrice,
    Key,
    Ledger,
    LedgerNow,
    LedgerState,
    Leg,
    Live,
    Pairing,
    Period,
    Rates,
    Series,
    Window,
    build_series,
    combined_rev,
    external_legs,
    ledger_hash,
    ledger_state,
    list_breaks,
    make_buckets,
    make_ledger,
    make_rates,
    measure_window,
    member_hash,
    merge_buckets,
    nav_base,
    normalize_range,
    page_buckets,
    pair_legs,
    rate_status,
    window_start,
)
from qmt_gateway.domain.models import QuoteSnapshot
from qmt_gateway.domain.money import float_to_e4
from qmt_gateway.errors import GatewayError
from qmt_gateway.storage.db import Database

log = logging.getLogger("qmt_gateway.core.pnl")

FetchDays = Callable[[str, str], Awaitable[list[Any]]]
FetchBars = Callable[[list[str], str, str], Awaitable[Mapping[str, Any]]]

LOAD_ROWS_PER_TICK = 5_000
LOAD_ROWS_PER_REQUEST = 50_000
FLOW_SCAN_S = 5.0
MAINTAIN_S = 60.0
FLOW_LIVE_MAX_AGE_US = 120 * 1_000_000  # older than this, a transfer can no longer be priced with the current quote
BROKER_FRESH_US = 180 * 1_000_000
CLOSE_TIME = datetime.time(15, 0)
CLOSE_GRACE_US = 60 * 1_000_000
FETCH_RETRY_S = 300.0
FETCH_GIVE_UP_S = 3600.0  # a close the broker does not have is asked for again after this
BARS_PER_CALL = 20
FAILURE_PAUSE_S = 60.0
FAILURE_ALERT_S = 3600.0
DEFAULT_DAILY_RANGE_DAYS = 366
MAX_DAILY_ROWS = 1_000
MAX_FLOW_ROWS = 500
BUILD_BUDGET_MS = 50.0  # time one request may spend on building series that are not cached
AD_HOC_SERIES = 16  # series of ad-hoc selections kept, per selection and basis
WINDOWS_PER_SERIES = 8
PAGE_LIMITS: Mapping[Period, int] = {"day": 1_000, "month": 240, "year": 50}

METRICS = ("today", "month", "year", "total")
WINDOWS = ("all", "ytd", "1y", "90d", "30d")
BASES: tuple[Basis, ...] = ("cash", "credit_limit")

_NOTES: Mapping[str, str] = {
    "ledger": "收益按策略分账账本计算，手续费按账户费率估算，不是券商实收。",
    "capital": "资金划拨、持仓划拨和人工调整算本金进出，不算收益；持仓按划转当时的市价计。",
    "credit": "两融账户的权益是「剩余买入额度 + 持仓市值」，不是净资产；收益未扣除融资利息。",
    "ex_rights": "除权除息要录入公司行为后才会计入；录入前，除权日会显示偏低的收益。",
}


@dataclass(slots=True)
class _Metric:
    value: int | None = None
    estimated: bool = False
    since_limited: bool = False  # counts from ``since_day`` because earlier history cannot be priced


@dataclass(slots=True)
class _LedgerView:
    account_id: str
    basis: str
    as_of_day: str | None
    since_day: str | None = None
    equity_e4: int | None = None
    mv_e4: int | None = None
    price_estimated: bool = False  # of the current holdings alone
    metrics: dict[str, _Metric] = field(default_factory=lambda: {m: _Metric() for m in METRICS})
    reasons: list[str] = field(default_factory=list)
    missing: list[str] = field(default_factory=list)
    ex_rights: list[str] = field(default_factory=list)


class _TransferIndex:
    """External rows by transfer request and by day, derived from ``OwnerBook.external`` alone: drop it to rebuild."""

    def __init__(self) -> None:
        self._groups: dict[tuple[str, str, str | None], dict[int, JournalRow]] = {}
        self._taken: dict[Key, int] = {}  # how many rows of each book are in the index
        self._by_day: dict[Key, tuple[list[str], list[JournalRow]]] = {}

    def update(self, books: Mapping[Key, OwnerBook]) -> None:
        for key, book in books.items():
            taken = self._taken.get(key, 0)
            if taken == len(book.external):
                continue
            for r in book.external[taken:]:
                if r.kind != "TRANSFER" or r.request_id is None:
                    continue
                if r.cash_delta_e4:
                    self._groups.setdefault((r.account_id, r.request_id, None), {})[r.jid] = r
                if r.symbol is not None and r.qty_delta:
                    self._groups.setdefault((r.account_id, r.request_id, r.symbol), {})[r.jid] = r
            rows = sorted(book.external, key=lambda r: (r.trading_day, r.jid))
            self._by_day[key] = [r.trading_day for r in rows], rows
            self._taken[key] = len(rows)

    def after(self, key: Key, day: str) -> list[JournalRow]:
        """Rows of one ledger dated later than ``day``."""
        days, rows = self._by_day.get(key, ([], []))
        return rows[bisect_right(days, day) :]

    def both_sides(self, legs: Iterable[Leg]) -> list[JournalRow]:
        """Every row that shares a transfer with one of ``legs``, whether or not its ledger belongs to the scope."""
        found: dict[int, JournalRow] = {}
        for leg in legs:
            if leg.kind == "TRANSFER" and leg.request_id is not None:
                found.update(self._groups.get((leg.key[0], leg.request_id, leg.symbol), {}))
        return list(found.values())


class _Failed(Exception):
    """Something this series depends on failed. It has been logged where it happened."""


class _TransferIndexFailed(_Failed):
    """The index is rebuilt by the next request."""


@dataclass(slots=True)
class _Slot:
    """One cached series. ``series`` is None when this version could not be computed: trying again would not help."""

    version: Any
    series: Series | None
    windows: dict[tuple[str | None, str], Window] = field(default_factory=dict)


@dataclass(slots=True)
class _Facts:
    state: LedgerState
    reason: str | None  # why the state is unknown
    version: Any


@dataclass(slots=True)
class _Request:
    """One clock reading, and everything that is computed once per request."""

    now_us: int
    today: str
    closed_date: str = ""
    window_from: str | None = None
    window_to: str = ""
    budgeted: bool = True  # False: build whatever is asked for
    keys: dict[str, list[Key]] | None = None  # ledgers by strategy
    views: dict[Key, _LedgerView] = field(default_factory=dict)
    facts: dict[Key, _Facts] = field(default_factory=dict)
    ledgers: dict[Key, Ledger] = field(default_factory=dict)
    used: set[Any] = field(default_factory=set)  # slots asked for
    index_ready: bool = False
    index_failed: bool = False
    builds: int = 0
    build_ms: float = 0.0
    warming: bool = False


@dataclass(slots=True)
class _Part:
    """The ledgers of a scope on one basis. One that cannot be valued leaves out its strategy, for the whole window."""

    basis: Basis
    included: list[Key] = field(default_factory=list)
    left_out: list[dict[str, str]] = field(default_factory=list)


@dataclass(slots=True)
class _Rated:
    series: Series
    rates: Rates
    status: str
    reasons: list[str]


class StrategyPnlService:
    def __init__(
        self,
        db: Database,
        registry: StrategyRegistry,
        cache: AccountCache,
        quotes: QuoteHub,
        calendar: TradingCalendar,
        alerts: AlertSink,
        *,
        clock: Clock,
    ) -> None:
        self._db = db
        self._registry = registry
        self._cache = cache
        self._quotes = quotes
        self._calendar = calendar
        self._alerts = alerts
        self._clock = clock
        self._fetch_days: FetchDays | None = None
        self._fetch_bars: FetchBars | None = None
        self._spawn: Callable[[Any, str], Any] | None = None

        self.days = TradingDays(calendar.is_trading_day, lambda: calendar.revision)
        self._books: dict[Key, OwnerBook] = {}
        self._last_jid = 0
        self._loaded = False  # price tables read
        self._caught_up = False  # journal read to its end at least once
        self._marks: dict[tuple[str, str], tuple[int, str]] = {}  # (day, symbol) -> (close, source)
        self._last_mark: dict[str, str] = {}  # symbol -> latest marked day
        self._flow_marks: dict[int, Price] = {}
        self._unmarked: dict[int, tuple[str, PosFlow]] = {}  # jid -> (account_id, flow)
        self._asked: dict[tuple[str, str], float] = {}  # closes the broker was asked for -> mono
        self._price_version = 0
        self._curves: dict[Key, tuple[Any, Curve]] = {}
        self._persisted: dict[Key, Any] = {}

        self._request: _Request | None = None  # set while ``performance`` or ``history`` runs
        self._index = _TransferIndex()
        self._slots: dict[Any, _Slot] = {}  # by ("sid" | "group", name, basis)
        self._ad_hoc: dict[Any, _Slot] = {}  # by (ledgers, basis), least recently used first

        self._next_flow_scan = 0.0
        self._next_maintain = 0.0
        self._next_days_fetch = 0.0
        self._next_bars_fetch = 0.0
        self._fetching = False
        self._paused_until = 0.0
        self._last_failure_alert = -FAILURE_ALERT_S

    def bind_agent_bridge(
        self, *, fetch_days: FetchDays, fetch_bars: FetchBars, spawn: Callable[[Any, str], Any]
    ) -> None:
        self._fetch_days = fetch_days
        self._fetch_bars = fetch_bars
        self._spawn = spawn

    # ------------------------------------------------------------------ clock

    def _now_us(self) -> int:
        """The only way to read the time here: a request that froze it must not see two different moments."""
        return self._request.now_us if self._request is not None else self._clock.now_us()

    def _local(self, us: int) -> datetime.datetime:
        return datetime.datetime.fromtimestamp(us / 1_000_000, tz=self._clock.tz)

    def _today(self) -> str:
        return self._request.today if self._request is not None else self._clock.trading_day()

    @contextmanager
    def _frozen(self) -> Iterator[_Request]:
        now_us = self._clock.now_us()
        self._request = req = _Request(now_us, self._local(now_us).strftime("%Y%m%d"))
        try:
            req.closed_date = self._last_closed_day()
            yield req
        finally:
            self._request = None

    # ------------------------------------------------------------------ entry points that never raise

    def tick(self) -> None:
        now_m = self._clock.mono()
        if now_m < self._paused_until:
            return
        try:
            if not self._caught_up:
                self._pump(LOAD_ROWS_PER_TICK)
                return
            if now_m >= self._next_flow_scan:
                self._next_flow_scan = now_m + FLOW_SCAN_S
                if self._pump(LOAD_ROWS_PER_TICK):
                    self._mark_flows()
            if now_m >= self._next_maintain:
                self._next_maintain = now_m + MAINTAIN_S
                self._maintain()
                self._schedule_fetch()
        except Exception as exc:
            self._note_failure("tick", exc)

    def on_eod(self) -> None:
        """Store today's closes and rows after EOD reconciliation, so that the backup that follows has them."""
        if self._db.in_tx:
            return
        try:
            while not self._read_journal(LOAD_ROWS_PER_REQUEST):
                pass
            self._mark_flows()
            self._maintain()
        except Exception as exc:
            self._note_failure("eod", exc)

    def _note_failure(self, where: str, exc: Exception) -> None:
        log.exception("strategy pnl %s failed", where)
        now_m = self._clock.mono()
        self._paused_until = now_m + FAILURE_PAUSE_S
        if now_m - self._last_failure_alert >= FAILURE_ALERT_S:
            self._last_failure_alert = now_m
            self._alerts.emit(
                "STRATEGY_PNL_FAILED",
                level="WARNING",
                msg=f"策略收益统计出错，已暂停并自动重试，不影响交易：{type(exc).__name__}: {exc}",
                data={"where": where},
            )

    # ------------------------------------------------------------------ journal and price state

    def _pump(self, limit: int) -> bool:
        """Read new committed journal rows; True once the end has been reached."""
        return False if self._db.in_tx else self._read_journal(limit)

    def _read_journal(self, limit: int) -> bool:
        """The journal is append-only, so everything up to ``_last_jid`` stays valid."""
        if not self._loaded:
            self._load_prices()
        rows = self._db.conn.execute(
            "SELECT jid, account_id, owner, trading_day, kind, symbol, qty_delta, cash_delta_e4, request_id, ts_us "
            "FROM alloc_journal WHERE jid > ? ORDER BY jid LIMIT ?",
            (self._last_jid, limit),
        ).fetchall()
        for r in rows:
            row = JournalRow(
                jid=int(r[0]),
                account_id=str(r[1]),
                sid=str(r[2]),
                trading_day=str(r[3]),
                kind=str(r[4]),
                symbol=str(r[5]) if r[5] is not None else None,
                qty_delta=int(r[6]),
                cash_delta_e4=int(r[7]),
                request_id=str(r[8]) if r[8] is not None else None,
                ts_us=int(r[9]),
            )
            flow = self._books.setdefault((row.account_id, row.sid), OwnerBook()).add(row)
            if flow is not None and flow.jid not in self._flow_marks:
                self._unmarked[flow.jid] = (row.account_id, flow)
            self._last_jid = row.jid
        if len(rows) < limit:
            self._caught_up = True
            return True
        return False

    def _load_prices(self) -> None:
        conn = self._db.conn
        for day, sym, px, src in conn.execute("SELECT trading_day, symbol, close_e4, source FROM pnl_marks"):
            self._remember_mark(str(day), str(sym), int(px), str(src))
        for jid, px, est in conn.execute("SELECT jid, price_e4, estimated FROM pnl_flow_marks"):
            self._flow_marks[int(jid)] = Price(int(px), bool(est))
        # Closes and rows are only ever stored for confirmed trading days, so they still prove them while offline.
        self.days.add_known_open(d for d, _s in self._marks)
        self.days.add_known_open(str(r[0]) for r in conn.execute("SELECT DISTINCT trading_day FROM pnl_daily"))
        self._loaded = True

    def _remember_mark(self, day: str, symbol: str, close_e4: int, source: str) -> None:
        self._marks[(day, symbol)] = (close_e4, source)
        self._last_mark[symbol] = max(day, self._last_mark.get(symbol, day))

    @contextmanager
    def _tx(self) -> Iterator[sqlite3.Connection | None]:
        """Own transaction, see the module docstring. Yields None when nothing may be written now."""
        if self._db.in_tx or self._db.safe_mode:
            yield None
            return
        conn = self._db.conn
        self._db.in_tx = True
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.execute("COMMIT")
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            self._db.in_tx = False

    # ------------------------------------------------------------------ days

    def _close_us(self, day: str) -> int:
        d = datetime.date(int(day[:4]), int(day[4:6]), int(day[6:8]))
        return int(datetime.datetime.combine(d, CLOSE_TIME, tzinfo=self._clock.tz).timestamp() * 1_000_000)

    def _is_closed(self, day: str) -> bool:
        return self._now_us() >= self._close_us(day) + CLOSE_GRACE_US

    def _last_closed_day(self) -> str:
        """Latest date whose session is over. A date, not necessarily a trading day."""
        today = self._today()
        return today if self._is_closed(today) else shift_day(today, -1)

    def _as_of_day(self, account_id: str) -> str | None:
        """The trading day "today" stands for: the latest one, or yesterday's until the ledger has rolled over."""
        today = self._today()
        day = self.days.last_on_or_before(today)
        if day is None or day != today:
            return day
        aa = self._registry.generation.alloc_accounts.get(account_id)
        prev = self.days.prev(day)
        now = self._local(self._now_us())
        if aa is not None and aa.account_day == prev and self._calendar.market_phase(now) == "PRE_OPEN":
            return prev
        return day

    # ------------------------------------------------------------------ prices

    def _quote(self, symbol: str) -> tuple[QuoteSnapshot, bool] | None:
        entry = self._quotes.lvc.get(symbol)
        if entry is None or entry.quote is None:
            return None
        return entry.quote, not self._quotes._entry_is_stale(entry, self._now_us())

    def _quote_day(self, q: QuoteSnapshot) -> str:
        return datetime.datetime.fromtimestamp(q.exch_ts_ms / 1000, tz=self._clock.tz).strftime("%Y%m%d")

    def _live_price(self, account_id: str, symbol: str, as_of: str | None) -> Price | None:
        """Fresh quote, then the broker's own position price, then an older quote."""
        got = self._quote(symbol)
        quote = got[0] if got is not None and (got[0].last_e4 or 0) > 0 else None
        if quote is not None and got is not None and got[1]:
            return Price(int(quote.last_e4 or 0))
        # Once the session is over an observation made after the close is final, however old it is.
        final_us = self._close_us(as_of) if as_of is not None and self._is_closed(as_of) else None
        broker = self._cache.position_price(account_id, symbol)
        if broker is not None:
            px, obs_us = broker
            fresh = self._now_us() - obs_us <= BROKER_FRESH_US
            return Price(px, estimated=not (fresh or (final_us is not None and obs_us >= final_us)))
        if quote is not None:
            return Price(int(quote.last_e4 or 0), estimated=final_us is None or quote.exch_ts_ms * 1000 < final_us)
        return None

    def _price_now(self, account_id: str, symbol: str, as_of: str | None) -> Price | None:
        if as_of is not None and self._is_closed(as_of) and (as_of, symbol) in self._marks:
            return self._close(as_of, symbol)
        live = self._live_price(account_id, symbol, as_of)
        if live is not None:
            return live
        day = self._last_mark.get(symbol)
        return Price(self._marks[(day, symbol)][0], estimated=day != as_of) if day is not None else None

    def _close(self, day: str, symbol: str) -> Price | None:
        mark = self._marks.get((day, symbol))
        return Price(mark[0], estimated=mark[1] == "BROKER") if mark is not None else None

    def _flow_day_close(self, f: PosFlow) -> Price | None:
        day = self.days.last_on_or_before(f.trading_day)
        px = self._close(day, f.symbol) if day is not None else None
        return Price(px.price_e4, estimated=True) if px is not None else None

    def _stored_flow_price(self, f: PosFlow) -> Price | None:
        return self._flow_marks.get(f.jid) or self._flow_day_close(f)

    def _given_up(self, f: PosFlow) -> bool:
        day = self.days.last_on_or_before(f.trading_day)
        return day is not None and (day, f.symbol) in self._asked

    # ------------------------------------------------------------------ transfer prices

    def _is_replayed(self, request_id: str | None) -> bool:
        if request_id is None:
            return False
        row = self._db.conn.execute(
            "SELECT 1 FROM restore_items WHERE kind = 'OP' AND item_key = ? LIMIT 1", (request_id,)
        ).fetchone()
        return row is not None

    def _mark_flows(self) -> None:
        """Store the market price of every share transfer that has none yet.

        Both sides of a transfer between strategies share one request id and must get one price, otherwise the pair
        would create or destroy PnL.
        """
        if not self._unmarked:
            return
        groups: dict[tuple[str, str, str], list[PosFlow]] = {}
        for acc, f in self._unmarked.values():
            groups.setdefault((acc, f.request_id or f"jid:{f.jid}", f.symbol), []).append(f)
        now_us = self._now_us()
        found: list[tuple[PosFlow, Price]] = []
        for (acc, _rid, sym), flows in groups.items():
            px: Price | None = None
            f0 = flows[0]
            if now_us - f0.ts_us <= FLOW_LIVE_MAX_AGE_US and not self._is_replayed(f0.request_id):
                live = self._price_now(acc, sym, self._as_of_day(acc))
                px = live if live is not None and not live.estimated else None
            if px is None:
                px = self._flow_day_close(f0)
            if px is not None:
                found.extend((f, px) for f in flows)
        if not found:
            return
        with self._tx() as conn:
            if conn is None:
                return
            conn.executemany(
                "INSERT OR IGNORE INTO pnl_flow_marks(jid, price_e4, mv_e4, estimated, updated_us) "
                "VALUES(?, ?, ?, ?, ?)",
                [(f.jid, p.price_e4, f.qty * p.price_e4, int(p.estimated), now_us) for f, p in found],
            )
        for f, p in found:
            self._flow_marks[f.jid] = p
            del self._unmarked[f.jid]
        # Today's transfers are in no end-of-day row yet; recomputing all of them during trading would be wasted.
        if any(f.trading_day <= self._last_closed_day() for f, _p in found):
            self._price_version += 1

    # ------------------------------------------------------------------ closes and end-of-day rows

    def _maintain(self) -> None:
        self._capture_closes()
        self._persist_rows()

    def _store_closes(self, closes: Iterable[tuple[str, str, int, str]]) -> None:
        rows = [c for c in closes if self._marks.get((c[0], c[1]), (0, "BROKER"))[1] == "BROKER"]
        if not rows:
            return
        now_us = self._now_us()
        with self._tx() as conn:
            if conn is None:
                return
            conn.executemany(
                "INSERT INTO pnl_marks(trading_day, symbol, close_e4, source, updated_us) VALUES(?, ?, ?, ?, ?) "
                "ON CONFLICT(trading_day, symbol) DO UPDATE SET "
                "close_e4 = excluded.close_e4, source = excluded.source, updated_us = excluded.updated_us",
                [(*c, now_us) for c in rows],
            )
        for c in rows:
            self._remember_mark(*c)
        self.days.add_known_open(c[0] for c in rows)
        self._price_version += 1

    def _capture_closes(self) -> None:
        """After the close, keep today's closing prices of everything held or traded today."""
        today = self._today()
        if self.days.is_trading(today) is not True or not self._is_closed(today):
            return
        close_us = self._close_us(today)
        out: dict[str, tuple[str, str, int, str]] = {}
        for (acc, _sid), book in self._books.items():
            act = book.days.get(today)
            for sym in set(book.now.qty) | (set(act.qty) if act is not None else set()):
                if (today, sym) in self._marks or out.get(sym, ("", "", 0, ""))[3] == "QUOTE":
                    continue
                got = self._quote(sym)
                if got is not None and (got[0].last_e4 or 0) > 0 and got[0].exch_ts_ms * 1000 >= close_us:
                    out[sym] = (today, sym, int(got[0].last_e4 or 0), "QUOTE")
                    continue
                broker = self._cache.position_price(acc, sym)
                if broker is not None and broker[1] >= close_us:
                    out[sym] = (today, sym, broker[0], "BROKER")
        self._store_closes(out.values())

    def _versioned_curve(self, key: Key) -> tuple[Any, Curve]:
        """The curve and everything it depends on; equal versions mean equal curves."""
        book = self._books[key]
        last = self._last_closed_day()
        first = book.first_day
        days, complete = self.days.between(first, last) if first is not None else ([], True)
        # Read after the calendar has been asked, which is what brings its version up to date.
        version = (last, self.days.version, complete, len(days), book.jid_upto(last), self._price_version)
        cached = self._curves.get(key)
        if cached is None or cached[0] != version:
            curve = build_curve(
                book,
                days,
                close=self._close,
                flow_price=self._stored_flow_price,
                given_up=self._given_up,
            )
            cached = self._curves[key] = (version, curve)
        return cached

    def _curve(self, key: Key) -> Curve:
        return self._versioned_curve(key)[1]

    def _persist_rows(self) -> None:
        """Bring ``pnl_daily`` in line with the recomputed curves (idempotent; one transaction, no await)."""
        accounts = self._registry.generation.alloc_accounts
        now_us = self._now_us()
        with self._tx() as conn:
            if conn is None:
                return
            self._read_journal(LOAD_ROWS_PER_REQUEST)
            done: dict[Key, Any] = {}
            for key, book in self._books.items():
                acc, sid = key
                aa = accounts.get(acc)
                account_day = aa.account_day if aa is not None else "99999999"
                curve_version, curve = self._versioned_curve(key)
                version = (curve_version, account_day)
                if self._persisted.get(key) == version:
                    continue
                done[key] = version
                want = {
                    d: (
                        r.equity_e4,
                        r.cash_e4,
                        r.mv_e4,
                        r.cum_flow_e4,
                        r.cum_pnl_e4,
                        r.inflow_e4,
                        r.outflow_e4,
                        r.jid_upto,
                        "EST" if r.estimated else "OK",
                        int(d < account_day),
                    )
                    for d, r in curve.rows.items()
                    if self._worth_storing(book, r)
                }
                have = {
                    str(r[0]): tuple(r)[1:]
                    for r in conn.execute(
                        "SELECT trading_day, equity_e4, cash_e4, mv_e4, cum_flow_e4, cum_pnl_e4, inflow_e4, "
                        "outflow_e4, jid_upto, quality, finalized FROM pnl_daily WHERE account_id = ? AND sid = ?",
                        key,
                    )
                }
                conn.executemany(
                    "INSERT OR REPLACE INTO pnl_daily(account_id, sid, trading_day, equity_e4, cash_e4, mv_e4, "
                    "cum_flow_e4, cum_pnl_e4, inflow_e4, outflow_e4, jid_upto, quality, finalized, updated_us) "
                    "VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    [(acc, sid, d, *v, now_us) for d, v in want.items() if have.get(d) != v],
                )
                conn.executemany(
                    "DELETE FROM pnl_daily WHERE account_id = ? AND sid = ? AND trading_day = ?",
                    [(acc, sid, d) for d in have if d not in want],
                )
        self._persisted.update(done)

    @staticmethod
    def _worth_storing(book: OwnerBook, r: DailyRow) -> bool:
        """An emptied ledger stays constant; do not add a row for every day after its last activity."""
        return r.equity_e4 != 0 or r.mv_e4 != 0 or r.trading_day <= max(book.days)

    # ------------------------------------------------------------------ history from the broker

    def _needed_closes(self) -> set[tuple[str, str]]:
        last = self._last_closed_day()
        need: set[tuple[str, str]] = set()
        for key in self._books:
            need |= self._curve(key).missing_closes
        for _acc, f in self._unmarked.values():
            day = self.days.last_on_or_before(f.trading_day)
            if day is not None and day <= last:
                need.add((day, f.symbol))
        recent = shift_day(last, -30)
        need |= {k for k, (_px, src) in self._marks.items() if src == "BROKER" and k[0] >= recent}
        now_m = self._clock.mono()
        return {k for k in need if now_m - self._asked.get(k, -FETCH_GIVE_UP_S) >= FETCH_GIVE_UP_S}

    def _days_to_fetch(self) -> tuple[str, str] | None:
        """Range covering every ledger and the end of last year, when some date in it is still unknown."""
        if not self._books:
            return None
        today = self._today()
        first = min([b.first_day or today for b in self._books.values()] + [f"{int(today[:4]) - 1}1231"])
        first = max(first, shift_day(today, -3600))
        if self.days.between(first, today)[1]:
            return None
        return shift_day(first, -20), today

    def _may_fetch_bars(self) -> bool:
        return self.days.is_trading(self._today()) is False or not self._calendar.is_in_order_window()

    def _schedule_fetch(self) -> None:
        if self._fetching or self._spawn is None:
            return
        now_m = self._clock.mono()
        want_days = now_m >= self._next_days_fetch and self._days_to_fetch() is not None
        want_bars = now_m >= self._next_bars_fetch and self._may_fetch_bars() and bool(self._needed_closes())
        if want_days or want_bars:
            self._fetching = True
            self._spawn(self.fetch_history(), "strategy-pnl-history")

    async def fetch_history(self) -> None:
        """Fetch missing trading days and closes. Prices are collected first; storing them does not await."""
        try:
            await self._fetch_history()
        except Exception as exc:
            self._note_failure("history", exc)
        finally:
            self._fetching = False

    async def _fetch_history(self) -> None:
        now_m = self._clock.mono()
        span = self._days_to_fetch()
        if span is not None and self._fetch_days is not None and now_m >= self._next_days_fetch:
            self._next_days_fetch = now_m + FETCH_RETRY_S
            try:
                raw = await self._fetch_days(*span)
            except Exception as exc:
                log.info("strategy pnl: trading days unavailable: %s", exc)
            else:
                self.days.add_fetched(d for x in raw if (d := _normalize_date_str(x)) is not None)
                self._next_days_fetch = now_m + FETCH_GIVE_UP_S
        need = self._needed_closes()
        if not need or self._fetch_bars is None or now_m < self._next_bars_fetch or not self._may_fetch_bars():
            return
        symbols = sorted({s for _d, s in need})
        for i in range(0, len(symbols), BARS_PER_CALL):
            chunk = symbols[i : i + BARS_PER_CALL]
            wanted = {k for k in need if k[1] in chunk}
            try:
                data = await self._fetch_bars(chunk, min(d for d, _s in wanted), max(d for d, _s in wanted))
            except Exception as exc:
                log.info("strategy pnl: daily bars unavailable: %s", exc)
                self._next_bars_fetch = now_m + FETCH_RETRY_S
                break
            got = {(day, sym): px for sym in chunk for day, px in parse_daily_closes(data.get(sym)).items()}
            self._store_closes((*k, got[k], "BAR1D") for k in wanted if k in got)
            asked_m = self._clock.mono()
            self._asked.update((k, asked_m) for k in wanted)
            self._price_version += 1
        self._mark_flows()
        self._persist_rows()

    # ------------------------------------------------------------------ read models

    def _gap_reason(self, curve: Curve) -> str:
        """Whether missing history may still arrive or the broker has been asked and does not have it."""
        pairs = set(curve.missing_closes)
        for f in curve.unpriced_flows:
            pairs.add((self.days.last_on_or_before(f.trading_day) or "", f.symbol))
        return "history_gap" if pairs and all(p in self._asked for p in pairs) else "backfilling"

    def _flow_price_now(self, account_id: str, f: PosFlow, as_of: str | None) -> Price | None:
        px = self._stored_flow_price(f)
        if px is None and f.trading_day > self._last_closed_day():
            live = self._live_price(account_id, f.symbol, as_of)
            px = Price(live.price_e4, estimated=True) if live is not None else None
        return px

    def _basis(self, account_id: str) -> Basis:
        aa = self._registry.generation.alloc_accounts.get(account_id)
        return "credit_limit" if aa is not None and aa.account_type == "CREDIT" else "cash"

    def _ledger_view(self, key: Key) -> _LedgerView:
        if self._request is None:
            return self._value_ledger(key)
        v = self._request.views.get(key)
        if v is None:
            v = self._request.views[key] = self._value_ledger(key)
        return v

    def _value_ledger(self, key: Key) -> _LedgerView:
        acc, _sid = key
        as_of = self._as_of_day(acc)
        v = _LedgerView(acc, self._basis(acc), as_of)
        book = self._books.get(key)
        if book is None or book.first_day is None:
            v.equity_e4 = v.mv_e4 = 0
            v.metrics = {m: _Metric(0) for m in METRICS}
            return v
        curve = self._curve(key)
        v.since_day = curve.rebased_day or book.first_day

        held = market_value(book.now.qty, lambda s: self._price_now(acc, s, as_of))
        if not held.ok:
            v.missing = sorted(held.missing)
            v.reasons.append("no_price")
            return v
        equity = v.equity_e4 = book.now.cash_e4 + held.value_e4
        v.mv_e4, v.price_estimated = held.value_e4, held.estimated

        def flow_price(f: PosFlow) -> Price | None:
            return self._flow_price_now(acc, f, as_of)

        base = curve.last
        flows = flows_after(book, base.trading_day if base is not None else "", flow_price)
        total = v.metrics["total"]
        if flows.unpriced:
            v.reasons.append(self._gap_reason(curve))
        else:
            total.value = equity - (base.cum_flow_e4 if base is not None else 0) - flows.net_e4
            total.estimated = held.estimated or flows.estimated or curve.flows_estimated
            total.since_limited = curve.rebased_day is not None
        if as_of is None:
            v.reasons.append("calendar_unknown")
            return v

        for name, start in (("today", as_of), ("month", as_of[:6] + "01"), ("year", as_of[:4] + "0101")):
            anchor = self.days.prev(start)
            if book.first_day >= start or (anchor is not None and book.first_day > anchor):
                v.metrics[name] = _Metric(total.value, total.estimated, total.since_limited)
                continue
            if anchor is None:
                v.reasons.append("calendar_unknown")
                continue
            m = self._since_anchor(acc, book, anchor, equity, flow_price, as_of if name == "today" else None)
            if m is not None:
                m.estimated = m.estimated or held.estimated
                v.metrics[name] = m
            elif curve.rebased_day is not None and curve.rebased_day >= anchor:
                v.metrics[name] = _Metric(total.value, total.estimated, True)
            else:
                v.reasons.append(self._gap_reason(curve))
        v.ex_rights = self._suspected_ex_rights(book, as_of)
        if v.ex_rights:
            v.metrics["today"].estimated = True
        return v

    def _since_anchor(
        self,
        account_id: str,
        book: OwnerBook,
        anchor: str,
        equity_now_e4: int,
        flow_price: Callable[[PosFlow], Price | None],
        quote_day: str | None,
    ) -> _Metric | None:
        """PnL since the close of ``anchor``.

        ``quote_day`` lets a missing close be replaced by the previous close in that day's quote. That one is adjusted
        on ex-rights days, so the result is an estimate and the price is never stored as a close.
        """
        then: Holdings = book.at(anchor)

        def anchor_price(sym: str) -> Price | None:
            px = self._close(anchor, sym)
            if px is None and quote_day is not None:
                got = self._quote(sym)
                if got is not None and (got[0].pre_close_e4 or 0) > 0 and self._quote_day(got[0]) == quote_day:
                    px = Price(int(got[0].pre_close_e4 or 0), estimated=True)
            return px

        mv = market_value(then.qty, anchor_price)
        flows = flows_after(book, anchor, flow_price)
        if not mv.ok or flows.unpriced:
            return None
        value = equity_now_e4 - (then.cash_e4 + mv.value_e4) - flows.net_e4
        return _Metric(value, estimated=mv.estimated or flows.estimated)

    def _suspected_ex_rights(self, book: OwnerBook, as_of: str) -> list[str]:
        """Held symbols whose previous close was adjusted today while no corporate action has been recorded."""
        prev = self.days.prev(as_of)
        if prev is None:
            return []
        act = book.days.get(as_of)
        recorded = act.corp_action_symbols if act is not None else set()
        out = []
        for sym in book.at(prev).qty:
            got = self._quote(sym)
            mark = self._close(prev, sym)
            if sym in recorded or got is None or mark is None or self._quote_day(got[0]) != as_of:
                continue
            if (got[0].pre_close_e4 or 0) > 0 and got[0].pre_close_e4 != mark.price_e4:
                out.append(sym)
        return sorted(out)

    def _ledgers_by_sid(self) -> dict[str, list[Key]]:
        keys = set(self._books)
        for acc, aa in self._registry.generation.alloc_accounts.items():
            if aa.state != "DISABLED":
                keys.update((acc, sid) for sid in aa.owners)
        out: dict[str, list[Key]] = {}
        for key in sorted(keys):
            out.setdefault(key[1], []).append(key)
        return out

    def _keys_of(self, sid: str) -> list[Key]:
        if self._request is not None and self._request.keys is not None:
            return self._request.keys.get(sid, [])
        accounts = self._registry.generation.alloc_accounts
        keys = {k for k in self._books if k[1] == sid}
        keys |= {(acc, sid) for acc, aa in accounts.items() if aa.state != "DISABLED" and sid in aa.owners}
        return sorted(keys)

    def _item(self, sid: str) -> dict[str, Any]:
        keys = self._keys_of(sid)
        if not keys:
            return _render_item(sid, [], status="not_tracked", reasons=[self._untracked_reason(sid)])
        return _render_item(sid, [self._ledger_view(k) for k in keys])

    def _untracked_reason(self, sid: str) -> str:
        return self._simulated(sid) or "not_shared"

    def _simulated(self, sid: str) -> str | None:
        """The mode of a strategy that does not trade for real."""
        snap = self._registry.generation.strategies.get(sid)
        cfg = (snap.effective_config or snap.current_config) if snap is not None else None
        return cfg.mode if cfg is not None and cfg.mode in ("paper", "observe") else None

    def _ready(self) -> bool:
        return self._pump(LOAD_ROWS_PER_REQUEST)

    def _ready_or_failed(self) -> bool:
        """Still loading and failing to load are different answers."""
        try:
            return self._ready()
        except Exception as exc:
            log.exception("strategy pnl: reading the ledger failed")
            raise GatewayError(
                E_INTERNAL, "PnL statistics could not be read", data={"reason": "pnl_read_failed"}
            ) from exc

    def overview(self) -> dict[str, Any]:
        """PnL of every strategy. One failing strategy becomes ``unavailable`` without hiding the others."""
        items = self._items(self._ready())
        totals: dict[str, Any] = {}
        for m in METRICS:
            totals[f"{m}_e4"], totals[f"{m}_excluded_sids"] = _sum_metric(items, m)
        return {"ts_us": self._now_us(), "items": items, "totals": totals}

    def _items(self, ready: bool) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        for sid in sorted(self._registry.generation.strategies):
            if not ready:
                items.append(_render_item(sid, [], status="unavailable", reasons=["initializing"]))
                continue
            try:
                items.append(self._item(sid))
            except Exception:
                log.exception("strategy pnl of %s failed", sid)
                items.append(_render_item(sid, [], status="unavailable", reasons=["internal_error"]))
        return items

    def daily(
        self,
        sid: str,
        *,
        from_day: str | None = None,
        to_day: str | None = None,
        account_id: str | None = None,
    ) -> dict[str, Any]:
        if sid not in self._registry.generation.strategies:
            raise GatewayError(E_NOT_FOUND, f"strategy {sid!r} not found")
        to = check_day(to_day, "to") or self._today()
        frm = check_day(from_day, "from") or shift_day(to, -DEFAULT_DAILY_RANGE_DAYS)
        if frm > to:
            raise GatewayError(E_INVALID_PARAM, "from must not be later than to", data={"field": "from"})
        if not self._ready():
            raise _still_loading()
        keys = [k for k in self._keys_of(sid) if account_id is None or k[0] == account_id]
        if account_id is not None and not keys:
            raise _no_ledger_on(sid, account_id)
        summary = _render_item(sid, [self._ledger_view(k) for k in keys]) if keys else self._item(sid)
        rows = self._daily_rows(keys, frm, to)
        flows, flows_truncated = self._external_flows(keys, frm, to)
        codes = ["ledger", "capital", "ex_rights"]
        if summary["basis"] != "cash":
            codes.insert(2, "credit")
        return {
            "ts_us": self._now_us(),
            "sid": sid,
            "from": frm,
            "to": to,
            "summary": summary,
            "rows": rows[-MAX_DAILY_ROWS:],
            "rows_truncated": len(rows) > MAX_DAILY_ROWS,
            "flows": flows,
            "flows_truncated": flows_truncated,
            "notes": [{"code": c, "text": _NOTES[c]} for c in codes] if keys else [],
        }

    def _daily_rows(self, keys: list[Key], frm: str, to: str) -> list[dict[str, Any]]:
        """End-of-day series summed over accounts. The PnL of a day is null unless the exact day before is known."""
        ledgers = [
            (self._curve(k), self._books[k].first_day or "", self._registry.generation.alloc_accounts.get(k[0]))
            for k in keys
            if k in self._books
        ]
        if not ledgers:
            return []
        first = min(f for _c, f, _aa in ledgers)
        out: list[dict[str, Any]] = []
        for day in self.days.between(max(frm, first), min(to, self._last_closed_day()))[0]:
            prev = self.days.prev(day)
            rows: list[DailyRow] = []
            pnl: int | None = 0
            complete = True
            finalized = True
            for curve, first_day, aa in ledgers:
                start = curve.rebased_day or first_day
                if day < start:
                    continue
                r = curve.rows.get(day)
                if r is None:
                    complete = False
                    pnl = None
                    continue
                rows.append(r)
                finalized = finalized and (aa is None or day < aa.account_day)
                before = curve.rows.get(prev) if prev is not None else None
                if before is None and not (day == curve.rebased_day or (prev is not None and prev < start)):
                    # The first trading day of a ledger may follow its first row by a weekend.
                    pnl = None
                elif pnl is not None:
                    pnl += r.cum_pnl_e4 - (before.cum_pnl_e4 if before is not None else 0)
            if not rows and complete:
                continue

            def total(name: str, rows: list[DailyRow] = rows, complete: bool = complete) -> int | None:
                return safe_js_int(sum(getattr(r, name) for r in rows)) if complete else None

            out.append(
                {
                    "trading_day": day,
                    "pnl_e4": safe_js_int(pnl),
                    "cum_pnl_e4": total("cum_pnl_e4"),
                    "equity_e4": total("equity_e4"),
                    "cash_e4": total("cash_e4"),
                    "mv_e4": total("mv_e4"),
                    "inflow_e4": total("inflow_e4"),
                    "outflow_e4": total("outflow_e4"),
                    "quality": None if not complete else ("EST" if any(r.estimated for r in rows) else "OK"),
                    "finalized": complete and finalized,
                }
            )
        return out

    def _external_flows(self, keys: list[Key], frm: str, to: str) -> tuple[list[dict[str, Any]], bool]:
        """Capital moved in and out, newest first."""
        out: list[dict[str, Any]] = []
        for acc, sid in keys:
            for r in self._db.conn.execute(
                "SELECT jid, trading_day, kind, symbol, qty_delta, cash_delta_e4, request_id, note, ts_us "
                "FROM alloc_journal WHERE account_id = ? AND owner = ? AND kind IN ('TRANSFER','ADJUST') "
                "AND trading_day BETWEEN ? AND ? AND (qty_delta <> 0 OR cash_delta_e4 <> 0) "
                "ORDER BY jid DESC LIMIT ?",
                (acc, sid, frm, to, MAX_FLOW_ROWS + 1),
            ):
                jid, day, kind, sym, qty, cash, rid, note, ts_us = r
                px: Price | None = None
                if sym is not None and qty:
                    f = PosFlow(int(jid), str(day), str(sym), int(qty), rid, int(ts_us))
                    px = self._flow_price_now(acc, f, self._as_of_day(acc))
                needs_price = sym is not None and qty != 0
                out.append(
                    {
                        "jid": int(jid),
                        "account_id": acc,
                        "trading_day": day,
                        "ts_us": int(ts_us),
                        "kind": kind,
                        "symbol": sym,
                        "qty": int(qty),
                        "cash_e4": safe_js_int(int(cash)),
                        "price_e4": px.price_e4 if px is not None else None,
                        "amount_e4": (
                            None
                            if needs_price and px is None
                            else safe_js_int(int(cash) + (int(qty) * px.price_e4 if px is not None else 0))
                        ),
                        "estimated": px is not None and px.estimated,
                        "request_id": rid,
                        "note": note,
                    }
                )
        out.sort(key=lambda x: -x["jid"])
        return out[:MAX_FLOW_ROWS], len(out) > MAX_FLOW_ROWS

    # ------------------------------------------------------------------ performance

    def performance(
        self,
        *,
        window: str = "all",
        groups: Mapping[str, Iterable[str]],
        selected: Iterable[str] | None = None,
        not_running: Iterable[str] = (),
    ) -> dict[str, Any]:
        """Returns and drawdowns of every strategy, of each group in ``groups`` and of ``selected``.

        The caller decides who belongs to a group, who is ``not_running`` (reported when capital is left there) and
        passes registered strategies only. Runs without awaiting, at one reading of the clock. Whatever fails, is
        excluded or is still to be built says so itself and hides nothing else.
        """
        if window not in WINDOWS:
            raise GatewayError(E_INVALID_PARAM, f"window must be one of {WINDOWS}", data={"field": "window"})
        with self._frozen() as req:
            ready = self._ready_or_failed()
            req.window_from, req.window_to = window_start(window, req.today), req.today
            if ready:
                req.keys = self._ledgers_by_sid()
            items = self._items(ready)
            pnl = {it["sid"]: it for it in items}
            # Groups first: their figures are what the list shows on top, and the budget may not last for everything.
            out_groups: dict[str, Any] = {
                name: self._group(req, window, name, sids, pnl, ready) for name, sids in groups.items()
            }
            out_groups["selected"] = (
                self._group(req, window, None, selected, pnl, ready) if selected is not None else None
            )
            out_items = []
            for it in items:
                sid = it["sid"]
                perf = self._perf(req, window, "sid", sid, [sid])[0] if ready else _no_perf("initializing")
                out_items.append({"sid": sid, "pnl": it, "mv_e4": self._market_value(req, sid, ready), "perf": perf})
            if ready:
                self._slots = {k: slot for k, slot in self._slots.items() if k in req.used}
            return {
                "ts_us": req.now_us,
                "gen_id": self._registry.generation.gen_id,
                "method": METHOD,
                "membership_policy": "current_snapshot",
                "window": window,
                "today": req.today,
                "closed_date": req.closed_date,
                "closed_through": self.days.last_on_or_before(req.closed_date),
                "warming": req.warming,
                "items": out_items,
                "groups": out_groups,
                "not_running_with_capital": self._capital_left(req, not_running, pnl, ready),
            }

    def _market_value(self, req: _Request, sid: str, ready: bool) -> int | None:
        keys = self._keys_of(sid) if ready else []
        values = [v.mv_e4 for k in keys if (v := req.views.get(k)) is not None and v.mv_e4 is not None]
        return safe_js_int(sum(values)) if keys and len(values) == len(keys) else None

    def _views_by_sid(
        self, req: _Request, sids: Iterable[str], ready: bool
    ) -> dict[str, list[_LedgerView | None]] | None:
        return {sid: [req.views.get(k) for k in self._keys_of(sid)] for sid in sids} if ready else None

    def _capital_left(
        self, req: _Request, members: Iterable[str], pnl: Mapping[str, dict[str, Any]], ready: bool
    ) -> dict[str, Any]:
        """Who in ``members`` still holds capital. A ledger without a value, or still loading, is not taken for zero."""
        sids = sorted(set(members))
        views = self._views_by_sid(req, sids, ready)
        funded: list[str] = []
        unknown: list[str] = []
        untracked: list[str] = []
        for sid in sids:
            own = views[sid] if views is not None else [None]
            if not own:
                untracked.append(sid)
            elif any(v is None or v.equity_e4 is None for v in own):
                unknown.append(sid)
            elif any(v is not None and (v.equity_e4 or v.mv_e4) for v in own):
                funded.append(sid)
        by_basis = self._group_pnl([pnl[sid] for sid in sids], views)["by_basis"]
        return {
            "sids": funded,
            "unknown_sids": unknown,
            "untracked_sids": untracked,
            "by_basis": {b: {n: part[n] for n in ("equity_e4", "mv_e4")} for b, part in by_basis.items()},
        }

    def _group(
        self,
        req: _Request,
        window: str,
        name: str | None,
        members: Iterable[str],
        pnl: Mapping[str, dict[str, Any]],
        ready: bool,
    ) -> dict[str, Any]:
        sids = sorted(set(members))
        perf, excluded = (
            self._perf(req, window, "group", name, sids) if ready else (_no_perf("initializing"), [])
        )
        views = self._views_by_sid(req, sids, ready)
        return {
            "sids": sids,
            "untracked_sids": [sid for sid, own in views.items() if not own] if views is not None else [],
            "excluded": excluded,
            "member_hash": member_hash(sids),
            "pnl": self._group_pnl([pnl[sid] for sid in sids], views),
            "perf": perf,
        }

    def _group_pnl(
        self, items: Sequence[dict[str, Any]], views: Mapping[str, Sequence[_LedgerView | None]] | None
    ) -> dict[str, Any]:
        """Amounts of a group. ``views`` is None while the ledger is loading: then nothing is known, not even zero."""
        out: dict[str, Any] = {}
        for m in METRICS:
            total, out[f"{m}_excluded_sids"] = _sum_metric(items, m)
            out[f"{m}_e4"] = safe_js_int(total)
        out["estimated"] = [m for m in METRICS if any(m in it["estimated"] for it in items)]
        as_of_days = {v.as_of_day for own in (views or {}).values() for v in own if v is not None}
        out["mixed_as_of_day"] = len(as_of_days) > 1
        out["as_of_day"] = as_of_days.pop() if len(as_of_days) == 1 else None
        out["by_basis"] = {}
        for basis in BASES:
            part: dict[str, Any] = {}
            out["by_basis"][basis] = part
            for name in ("equity_e4", "mv_e4"):
                known: list[int] = []
                unknown: list[str] = [it["sid"] for it in items] if views is None else []
                for sid, own in (views or {}).items():
                    # Without a view the basis comes from the account, so the strategy is missing where it belongs.
                    of_basis = [v for k, v in zip(self._keys_of(sid), own, strict=True) if self._basis(k[0]) == basis]
                    values = [getattr(v, name) for v in of_basis if v is not None]
                    if len(values) < len(of_basis) or None in values:
                        unknown.append(sid)
                    else:
                        known += values
                part[name] = safe_js_int(sum(known)) if known or not unknown else None
                part[name.replace("_e4", "_excluded_sids")] = unknown
        return out

    def _perf(
        self, req: _Request, window: str, kind: str, name: str | None, sids: Sequence[str]
    ) -> tuple[dict[str, Any], list[dict[str, str]]]:
        """(Perf, excluded members) of one strategy or group. Never raises."""
        try:
            return self._perf_of(req, window, kind, name, sids)
        except Exception:
            log.exception("strategy performance of %s failed", name or sids)
            return _no_perf("internal_error"), []

    def _perf_of(
        self, req: _Request, window: str, kind: str, name: str | None, sids: Sequence[str]
    ) -> tuple[dict[str, Any], list[dict[str, str]]]:
        if not sids:
            return _no_perf("empty"), []
        keys = {sid: self._keys_of(sid) for sid in sids}
        if not any(keys.values()):
            return _no_perf(*sorted({self._untracked_reason(sid) for sid in sids}), status="not_tracked"), []
        parts: dict[str, dict[str, Any]] = {}
        excluded: list[dict[str, str]] = []
        for part in self._by_basis(keys):
            basis, included = part.basis, part.included
            excluded += part.left_out
            if not included:
                parts[basis] = self._basis_perf("unavailable", _all_left_out(kind, part), included)
                continue
            try:
                parts[basis] = self._rate(req, window, kind, name, part)
            except _Failed:
                parts[basis] = self._basis_perf("unavailable", ["internal_error"], included)
            except Exception:
                log.exception("strategy performance of %s (%s) failed", name or sids, basis)
                parts[basis] = self._basis_perf("unavailable", ["internal_error"], included)
        if len(parts) == 1:
            ((only, perf),) = parts.items()
            return {**perf, "basis": only, "by_basis": None}, excluded
        reasons_of = {r for p in parts.values() for r in p["reasons"]}
        perf = _no_perf(*sorted({*reasons_of, "mixed_basis"}), status=_worst(p["status"] for p in parts.values()))
        return {**perf, "basis": "mixed", "by_basis": parts}, excluded

    def _by_basis(self, keys: Mapping[str, Sequence[Key]]) -> list[_Part]:
        """Ledgers by strategy, split by basis. A basis without any ledger has no part."""
        out = []
        for basis in BASES:
            part = _Part(basis)
            for sid in sorted(keys):
                own = [k for k in keys[sid] if self._basis(k[0]) == basis]
                unknown = next((f for f in map(self._facts, own) if f.state == "unknown"), None)
                if unknown is None:
                    part.included += own
                else:
                    part.left_out.append({"sid": sid, "basis": basis, "reason": unknown.reason or "backfilling"})
            if part.included or part.left_out:
                part.included.sort()
                out.append(part)
        return out

    def _coverage(self, keys: Sequence[Key], series_rev: str | None) -> dict[str, Any]:
        return {
            "sids": sorted({sid for _acc, sid in keys}),
            "ledger_count": len(keys),
            "ledger_hash": ledger_hash(Ledger(k, self._basis(k[0]), "zero") for k in keys),
            "series_rev": series_rev,
        }

    def _basis_perf(
        self,
        status: str,
        reasons: list[str],
        keys: Sequence[Key],
        *,
        rates: dict[str, Any] | None = None,
        series_rev: str | None = None,
    ) -> dict[str, Any]:
        return {"status": status, "reasons": reasons, "coverage": self._coverage(keys, series_rev), "rates": rates}

    def _rated(self, req: _Request, kind: str, name: str | None, part: _Part) -> _Rated | None:
        """None when the time of this request is used up."""
        got = self._series(req, kind, name, part.basis, part.included)
        if got is None:
            return None
        series, measured = got
        now, pairing = self._now(req, series, part.included)
        rates = make_rates(series, now, measured, pairing=pairing)
        return _Rated(series, rates, *rate_status(rates, members_excluded=bool(part.left_out)))

    def _rate(self, req: _Request, window: str, kind: str, name: str | None, part: _Part) -> dict[str, Any]:
        keys = part.included
        rated = self._rated(req, kind, name, part)
        if rated is None:
            req.warming = True
            return self._basis_perf("unavailable", ["warming"], keys)
        series, rates = rated.series, rated.rates
        accounts = self._registry.generation.alloc_accounts
        last = series.days[-1] if series.days else None
        if last is not None and any(
            (aa := accounts.get(k[0])) is not None and last >= aa.account_day
            for k in keys
            if self._facts(k).state == "normal"
        ):
            rates.flags.append("not_finalized")
        if any(self._simulated(sid) for _acc, sid in keys):
            rates.flags.append("legacy_ledger")
        return self._basis_perf(
            rated.status, rated.reasons, keys, rates=_render_rates(rates, window), series_rev=series.series_rev
        )

    def _facts(self, key: Key) -> _Facts:
        req = self._request
        assert req is not None
        got = req.facts.get(key)
        if got is not None:
            return got
        book = self._books.get(key)
        first = book.first_day if book is not None else None
        if first is None:
            got = _Facts("zero", None, None)
        else:
            version, curve = self._versioned_curve(key)
            state, reason = ledger_state(first, curve, calendar=self.days, closed_date=req.closed_date)
            if state == "unknown" and reason is None:
                reason = self._gap_reason(curve)
            got = _Facts(state, reason, (first, version))
        req.facts[key] = got
        return got

    def _series(
        self, req: _Request, kind: str, name: str | None, basis: Basis, keys: list[Key]
    ) -> tuple[Series, Window] | None:
        """The closing series of ``keys`` and the requested window; None when the time of this request is used up.

        Strategies and named groups own one slot each, so polling them in a fixed order always hits. Only ad-hoc
        selections (``name`` is None) compete for space.
        """
        version = (req.closed_date, self.days.version, METHOD, [(k, self._facts(k).version) for k in keys])
        slots = self._slots if name is not None else self._ad_hoc
        where: Any = (kind, name, basis) if name is not None else (tuple(keys), basis)
        req.used.add(where)
        slot = slots.get(where)
        wanted = (req.window_from, req.window_to)
        fresh = slot is not None and slot.version == version
        if slot is None or not fresh or (slot.series is not None and wanted not in slot.windows):
            # Measuring a window walks through every day, so it is paid from the same budget.
            if req.budgeted and req.builds and req.build_ms >= BUILD_BUDGET_MS:
                return None
            started = self._clock.mono()
            try:
                if slot is None or not fresh:
                    slot = slots[where] = _Slot(version, self._build(req, basis, keys))
                if slot.series is not None:
                    if len(slot.windows) >= WINDOWS_PER_SERIES:
                        slot.windows.clear()
                    slot.windows[wanted] = measure_window(slot.series, *wanted)
            finally:
                req.builds += 1
                req.build_ms += (self._clock.mono() - started) * 1000
        if name is None:
            slots[where] = slots.pop(where)
            while len(slots) > AD_HOC_SERIES:
                del slots[next(iter(slots))]
        if slot.series is None:
            raise _Failed
        return slot.series, slot.windows[wanted]

    def _build(self, req: _Request, basis: Basis, keys: list[Key]) -> Series | None:
        try:
            ledgers = []
            for k in keys:
                if k not in req.ledgers:
                    book = self._books.get(k)
                    req.ledgers[k] = make_ledger(
                        k,
                        basis,
                        book,
                        self._curve(k) if book is not None else None,
                        calendar=self.days,
                        closed_date=req.closed_date,
                        price=self._stored_flow_price,
                    )
                ledgers.append(req.ledgers[k])
            pairing = self._pair(req, [leg for x in ledgers for leg in x.legs], lambda _acc: self._stored_flow_price)
            return build_series(ledgers, calendar=self.days, closed_date=req.closed_date, pairing=pairing)
        except _TransferIndexFailed:
            raise
        except Exception:
            log.exception("building the performance series of %d ledgers failed", len(keys))
            return None

    @contextmanager
    def _transfers(self, req: _Request) -> Iterator[_TransferIndex]:
        """The index, up to date. Any failure drops it, so that the next request starts from an empty one."""
        if req.index_failed:
            raise _TransferIndexFailed
        try:
            if not req.index_ready:
                self._index.update(self._books)
                req.index_ready = True
            yield self._index
        except Exception as exc:
            log.exception("the index of transfers failed and will be rebuilt")
            self._index = _TransferIndex()
            req.index_failed = True
            raise _TransferIndexFailed from exc

    def _pair(self, req: _Request, legs: Sequence[Leg], price_on: Callable[[str], FlowPrice]) -> Pairing:
        if not legs:
            return Pairing()
        with self._transfers(req) as index:
            rows = index.both_sides(legs)
        return pair_legs(leg for r in rows for leg in external_legs((r,), price_on(r.account_id)))

    def _now(self, req: _Request, series: Series, keys: list[Key]) -> tuple[list[LedgerNow], Pairing]:
        """Current valuation of every ledger, and how the transfers since the last close pair up."""
        views = [self._ledger_view(k) for k in keys]
        as_of_days = {v.as_of_day for v in views}
        as_of = as_of_days.pop() if len(as_of_days) == 1 else None
        legs: dict[Key, tuple[Leg, ...]] = {}

        def price_on(acc: str) -> FlowPrice:
            return lambda f: self._flow_price_now(acc, f, as_of)

        if as_of is not None and as_of > req.closed_date:  # otherwise there is no live step
            after = series.days[-1] if series.days else ""
            with self._transfers(req) as index:
                rows = {k: index.after(k, after) for k in keys}
            legs = {k: external_legs(own, price_on(k[0])) for k, own in rows.items() if own}
        now = [
            LedgerNow(
                as_of_day=v.as_of_day,
                equity_e4=v.equity_e4 if v.metrics["total"].value is not None else None,
                cum_pnl_e4=v.metrics["total"].value or 0,
                mv_e4=v.mv_e4 or 0,
                estimated=v.price_estimated,
                suspected_ex_rights=bool(v.ex_rights),
                reason=v.reasons[0] if v.reasons else None,
                legs=legs.get(k, ()),
            )
            for k, v in zip(keys, views, strict=True)
        ]
        return now, self._pair(req, [leg for own in legs.values() for leg in own], price_on)


    # ------------------------------------------------------------------ history

    def history(
        self,
        *,
        kind: Literal["strategy", "group"],
        key: str,
        members: Iterable[str],
        period: str = "day",
        from_day: str | None = None,
        to_day: str | None = None,
        page_to: str | None = None,
        basis: str | None = None,
        account_id: str | None = None,
    ) -> dict[str, Any]:
        """Days, months or years of one strategy or group, with the performance of the whole range.

        ``page_to`` only selects the page: range, breaks and coverage always describe the whole request. Pages belong
        together only while (ledger_hash, series_rev, normalized from, normalized to) stay the same. The client has to
        check that, because nothing is remembered between two requests.
        """
        if kind == "strategy" and key not in self._registry.generation.strategies:
            raise GatewayError(E_NOT_FOUND, f"strategy {key!r} not found")
        unit: Period | None = next((p for p in PAGE_LIMITS if p == period), None)
        if unit is None:
            raise GatewayError(E_INVALID_PARAM, f"period must be one of {get_args(Period)}", data={"field": "period"})
        if basis is not None and basis not in BASES:
            raise GatewayError(E_INVALID_PARAM, f"basis must be one of {BASES}", data={"field": "basis"})
        with self._frozen() as req:
            to = _history_day(to_day, "to") or req.today
            if from_day == "all" or (not from_day and unit != "day"):
                frm = None
            else:
                frm = _history_day(from_day, "from") or shift_day(to, -DEFAULT_DAILY_RANGE_DAYS)
            if frm is not None and frm > to:
                raise GatewayError(E_INVALID_PARAM, "from must not be later than to", data={"field": "from"})
            cursor = check_day(page_to, "page_to")
            if not self._ready_or_failed():
                raise _still_loading()
            req.keys = self._ledgers_by_sid()
            req.budgeted = False
            req.window_from, req.window_to = normalize_range(unit, frm, to, req.closed_date)
            sids = sorted(set(members))
            keys = {sid: [k for k in self._keys_of(sid) if account_id in (None, k[0])] for sid in sids}
            if account_id is not None and not any(keys.values()):
                raise _no_ledger_on(key, account_id)
            parts = self._by_basis(keys)
            if basis is not None and sids and basis not in [p.basis for p in parts]:
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"there is no ledger on basis {basis!r}",
                    data={
                        "field": "basis", "reason": "basis_unavailable", "basis_available": [p.basis for p in parts],
                    },
                )  # fmt: skip
            used = [p for p in parts if basis in (None, p.basis)]
            head = {
                "ts_us": req.now_us,
                "gen_id": self._registry.generation.gen_id,
                "method": METHOD,
                "target": {
                    "kind": kind,
                    "key": key,
                    "account_id": account_id,
                    "membership_policy": "current_snapshot",
                    "sids": sids,
                    "untracked_sids": [sid for sid, own in keys.items() if not own],
                    "excluded": [x for p in used for x in p.left_out],
                    "member_hash": member_hash(sids),
                },
                "basis_available": [p.basis for p in parts] if any(p.included for p in parts) else [],
                "period": unit,
                "request": {"from": frm or "all", "to": to, "page_to": cursor},
                "normalized": {"from": req.window_from, "to": req.window_to},
                "closed_date": req.closed_date,
                "closed_through": self.days.last_on_or_before(req.closed_date),
            }
            if not sids:
                return {**head, **_no_history("unavailable", ["empty"])}
            if not used:
                return {**head, **_no_history("not_tracked", sorted({self._untracked_reason(sid) for sid in sids}))}
            if not any(p.included for p in used):
                reasons = sorted({r for p in used for r in _all_left_out(kind, p)})
                return {**head, **_no_history("unavailable", reasons)}
            try:
                return {**head, **self._history_of(req, kind, key, unit, to, cursor, used)}
            except _Failed:
                pass
            except Exception:
                log.exception("strategy performance history of %s failed", key)
            failed = {
                **_no_history("unavailable", ["internal_error"]),
                "basis": used[0].basis if len(used) == 1 else "mixed",
                "coverage": self._coverage([k for p in used for k in p.included], None),
            }
            return {**head, **failed}

    def _history_of(
        self,
        req: _Request,
        kind: str,
        key: str,
        period: Period,
        to: str,
        cursor: str | None,
        used: Sequence[_Part],
    ) -> dict[str, Any]:
        rated: list[_Rated] = []
        for p in used:
            if not p.included:
                continue
            # The slots of ``performance``, so that neither keeps a second copy nor evicts what the other needs.
            if kind == "group":
                got = self._rated(req, "group", key if key != "selected" else None, p)
            else:
                whole = sum(self._basis(acc) == p.basis for acc, _sid in self._keys_of(key)) == len(p.included)
                got = self._rated(req, "sid", key if whole else None, p)
            assert got is not None  # no budget, no warming
            rated.append(got)
        series = [x.series for x in rated]
        covered = [k for p in used for k in p.included]
        frm, last = req.window_from, req.window_to
        out: dict[str, Any] = {}
        if len(used) == 1:
            (one,) = rated
            rates, s = one.rates, one.series
            every = make_buckets(s, period, frm, last)
            live = rates.live if rates.as_of_day is not None and to >= rates.as_of_day else None
            out = {
                "status": one.status,
                "reasons": one.reasons,
                "basis": used[0].basis,
                "coverage": self._coverage(covered, s.series_rev),
                "series_start": (
                    {"day": s.start_day, "kind": "rebased" if s.rebased else "inception"} if s.start_day else None
                ),
                "live_state": rates.live_state,
                "live_reason": rates.live_reason,
                "breaks": [_plain(b, [f.name for f in fields(b)]) for b in list_breaks(s, frm, last)],
                "live": _plain(live, _LIVE_FIELDS) if live is not None else None,
                "range": {"key": "custom", **_plain(rates.window, _WINDOW_FIELDS)},
            }
        else:
            every = merge_buckets(series, period, frm, last)
            states = [x.status for x in rated] + ["unavailable" for p in used if not p.included]
            reasons = {r for x in rated for r in x.reasons} | {r for p in used for r in _all_left_out(kind, p)}
            out = {
                **_no_history(_worst(states), sorted({*reasons, "mixed_basis"})),
                "basis": "mixed",
                "coverage": self._coverage(covered, combined_rev(series)),
                "live_reason": "mixed_basis",
            }
        page, older = page_buckets(every, cursor, PAGE_LIMITS[period])
        if page:
            base = nav_base(series[0], page[0]) if len(used) == 1 else None
            out["page"] = {
                "from": page[0].start,
                "to": min(page[-1].end, last),
                "nav_base": {"day": base.first_day, "kind": base.kind} if base is not None else None,
            }
        else:
            out["page"] = None
        unsealed = self._unsealed_days(req, covered)
        out["buckets"] = [_render_bucket(b, unsealed, mixed=len(used) > 1) for b in page]
        out["truncated"], out["next_page_to"] = older is not None, older
        return out

    def _unsealed_days(self, req: _Request, keys: Iterable[Key]) -> list[str]:
        """Closed sessions that the account of some ledger has not rolled over yet, in ascending order."""
        found: set[str] = set()
        for k in keys:
            aa, book = self._registry.generation.alloc_accounts.get(k[0]), self._books.get(k)
            if aa is not None and book is not None and book.first_day is not None:
                found.update(self.days.between(max(aa.account_day, book.first_day), req.closed_date)[0])
        return sorted(found)


def _still_loading() -> GatewayError:
    return GatewayError(E_ACCOUNT_NOT_READY, "PnL statistics are still loading", data={"reason": "pnl_initializing"})


def _no_ledger_on(sid: str, account_id: str) -> GatewayError:
    return GatewayError(
        E_NOT_FOUND, f"strategy {sid!r} has no ledger on {account_id!r}", data={"field": "account_id"}
    )


def _history_day(raw: str | None, name: str) -> str | None:
    day = check_day(raw, name)
    if day is not None and day < "19000101":  # date arithmetic must not leave the calendar
        raise GatewayError(E_INVALID_PARAM, f"{name} is out of range", data={"field": name})
    return day


def check_day(raw: str | None, name: str) -> str | None:
    if raw is None or raw == "":
        return None
    try:
        if len(raw) != 8 or not raw.isascii() or not raw.isdigit():
            raise ValueError(raw)
        datetime.date(int(raw[:4]), int(raw[4:6]), int(raw[6:8]))
    except ValueError:
        raise GatewayError(E_INVALID_PARAM, f"{name} must be YYYYMMDD", data={"field": name}) from None
    return raw


def parse_daily_closes(table: Any) -> dict[str, int]:
    """``{day: close_e4}`` from one Agent bar table ``{columns, index, rows}``; unusable rows are skipped."""
    if not isinstance(table, dict):
        return {}
    cols = [str(c) for c in table.get("columns") or []]
    index = list(table.get("index") or [])
    if "close" not in cols:
        return {}
    close_i = cols.index("close")
    time_i = cols.index("time") if "time" in cols else None
    out: dict[str, int] = {}
    for i, row in enumerate(table.get("rows") or []):
        if not isinstance(row, (list, tuple)) or close_i >= len(row):
            continue
        raw_day = index[i] if i < len(index) else None
        day = _normalize_date_str(raw_day[:8] if isinstance(raw_day, str) and len(raw_day) == 14 else raw_day)
        if day is None and time_i is not None and time_i < len(row):
            raw_t = row[time_i]
            day = _normalize_date_str(int(raw_t) if isinstance(raw_t, float) and raw_t == raw_t else raw_t)
        px = float_to_e4(row[close_i]) if isinstance(row[close_i], (int, float)) else None
        if day is not None and px is not None and px > 0:
            out[day] = px
    return out


def _render_item(
    sid: str,
    views: list[_LedgerView],
    *,
    status: str | None = None,
    reasons: Iterable[str] = (),
) -> dict[str, Any]:
    """Sum one strategy over its accounts. A figure that is unknown on one account is unknown for the strategy."""
    out: dict[str, Any] = {"sid": sid, "status": status}
    estimated: list[str] = []
    since_limited: list[str] = []
    mixed_days = len({v.as_of_day for v in views}) > 1
    for m in METRICS:
        parts = [v.metrics[m] for v in views]
        values = [p.value for p in parts if p.value is not None]
        out[f"{m}_e4"] = safe_js_int(sum(values)) if parts and len(values) == len(parts) else None
        if out[f"{m}_e4"] is None:
            continue
        if any(p.estimated for p in parts) or (m == "today" and mixed_days):
            estimated.append(m)
        if any(p.since_limited for p in parts):
            since_limited.append(m)
    if status is None:
        known = [m for m in METRICS if out[f"{m}_e4"] is not None]
        if not known:
            out["status"] = "unavailable"
        elif len(known) < len(METRICS):
            out["status"] = "partial"
        else:
            out["status"] = "estimated" if estimated else "ok"
    equities = [v.equity_e4 for v in views if v.equity_e4 is not None]
    bases = {v.basis for v in views}
    out["reasons"] = list(dict.fromkeys([*reasons, *(r for v in views for r in v.reasons)]))
    out["missing_symbols"] = sorted({s for v in views for s in v.missing})
    out["ex_rights_symbols"] = sorted({s for v in views for s in v.ex_rights})
    out["estimated"] = estimated
    out["since_limited"] = since_limited
    out["as_of_day"] = min((v.as_of_day for v in views if v.as_of_day is not None), default=None)
    out["since_day"] = min((v.since_day for v in views if v.since_day is not None), default=None)
    out["equity_e4"] = safe_js_int(sum(equities)) if views and len(equities) == len(views) else None
    out["basis"] = (bases.pop() if len(bases) == 1 else "mixed") if bases else None
    if len(views) > 1:
        out["accounts"] = [{"account_id": v.account_id, **_account_part(sid, v)} for v in views]
    else:
        out["accounts"] = [{"account_id": v.account_id} for v in views]
    return out


def _account_part(sid: str, view: _LedgerView) -> dict[str, Any]:
    part = _render_item(sid, [view])
    del part["sid"], part["accounts"]
    return part


def _sum_metric(items: Iterable[dict[str, Any]], metric: str) -> tuple[int | None, list[str]]:
    """Sum over the strategies that have the figure, and those that are missing in it."""
    items = list(items)
    known = [it[f"{metric}_e4"] for it in items if it[f"{metric}_e4"] is not None]
    missing = [it["sid"] for it in items if it[f"{metric}_e4"] is None and it["status"] != "not_tracked"]
    return (sum(known) if known else None), missing


def _no_perf(*reasons: str, status: str = "unavailable") -> dict[str, Any]:
    return {
        "status": status, "reasons": list(reasons), "basis": None, "coverage": None, "rates": None, "by_basis": None,
    }  # fmt: skip


def _all_left_out(kind: str, part: _Part) -> list[str]:
    """Why a basis has no series; empty when it has one."""
    if part.included:
        return []
    return ["members_excluded"] if kind == "group" else [x["reason"] for x in part.left_out]


def _no_history(status: str, reasons: list[str]) -> dict[str, Any]:
    return {
        "status": status, "reasons": reasons, "basis": None, "coverage": None, "page": None, "series_start": None,
        "live_state": "unavailable", "live_reason": reasons[0], "buckets": [], "breaks": [], "truncated": False,
        "next_page_to": None, "live": None, "range": None,
    }  # fmt: skip


def _worst(statuses: Iterable[str]) -> str:
    """Two bases in one; a part without capital says nothing about the other one."""
    found = set(statuses)
    return next((x for x in ("unavailable", "partial", "estimated", "ok") if x in found), "no_capital")


_WINDOW_FIELDS = tuple(f.name for f in fields(Window) if f.name != "factor")
_RATES_FIELDS = tuple(f.name for f in fields(Rates) if f.name not in ("defects", "live", "window"))
_LIVE_FIELDS = tuple(f.name for f in fields(Live))
_BUCKET_FIELDS = tuple(f.name for f in fields(Bucket) if f.name not in ("start", "end", "factor"))


def _plain(obj: object, names: Iterable[str]) -> dict[str, Any]:
    """A dict that shares no list with ``obj``, which may be cached."""
    values = ((n, getattr(obj, n)) for n in names)
    return {n: list(v) if isinstance(v, list) else v for n, v in values}


def _render_bucket(b: Bucket, unsealed: Sequence[str], *, mixed: bool) -> dict[str, Any]:
    i = bisect_left(unsealed, b.start)
    out = {**_plain(b, _BUCKET_FIELDS), "finalized": i == len(unsealed) or unsealed[i] > b.end}
    return {**out, "days": None} if mixed else out


def _render_rates(rates: Rates, window: str) -> dict[str, Any]:
    return {
        **_plain(rates, _RATES_FIELDS),
        "live": _plain(rates.live, _LIVE_FIELDS) if rates.live is not None else None,
        "window": {"key": window, **_plain(rates.window, _WINDOW_FIELDS)},
    }
