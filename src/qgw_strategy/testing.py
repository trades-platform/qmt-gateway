"""Deterministic offline ``FakeBroker``, live-quote in-process ``PaperBroker``, and state stores (R§6.1, B7).

Depends ONLY on ``qgw_strategy.api`` (and ``_money``) + stdlib — zero ``qmt_gateway`` imports.
"""

from __future__ import annotations

import datetime
import json
import math
import os
import sys
import time
import uuid
from collections import deque
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

import msgspec

from qgw_strategy import _money
from qgw_strategy.api import (
    MAX_BARS_BATCH_SYMBOLS,
    MAX_QUERY_CIDS,
    AccountSnapshot,
    AssetView,
    Bar,
    BrokerAdapter,
    Context,
    CorporateActionView,
    DividendType,
    FreezeView,
    InstrumentView,
    MarketPhase,
    NotLive,
    OrderNotSent,
    OrderOutcomeUnknown,
    OrderQueryResult,
    OrderRef,
    OrderRejected,
    OrderView,
    PositionView,
    QueryFailed,
    QuoteView,
    RiskPausedError,
    SessionGeneration,
    Side,
    StartSnapshot,
    StateStore,
    StrategyLogger,
    StrategyMode,
    TimerCallback,
    UnprovenView,
)

# ------------------------------------------------------------------ State stores


class InMemoryStateStore:
    """In-memory ``StateStore`` for unit tests."""

    def __init__(self, initial: Mapping[str, Any] | None = None) -> None:
        self._data: dict[str, Any] = dict(initial) if initial else {}
        self.save_count: int = 0

    @property
    def data(self) -> dict[str, Any]:
        return self._data

    def get(self, key: str, default: Any = None) -> Any:
        return self._data.get(key, default)

    def set(self, key: str, value: Any) -> None:
        self._data[key] = value

    def save(self) -> None:
        self.save_count += 1


class JsonFileStateStore:
    """Atomic ``state.json`` store (``tmp -> fsync -> os.replace``)."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self._data: dict[str, Any] = {}
        if self.path.is_file():
            raw = self.path.read_text(encoding="utf-8")
            if raw.strip():
                obj = json.loads(raw)
                if isinstance(obj, dict):
                    self._data = obj

    @property
    def data(self) -> dict[str, Any]:
        return self._data

    def get(self, key: str, default: Any = None) -> Any:
        return self._data.get(key, default)

    def set(self, key: str, value: Any) -> None:
        self._data[key] = value

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        raw = (json.dumps(self._data, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n").encode(
            "utf-8"
        )
        tmp = self.path.parent / f".state.{os.getpid()}.{time.monotonic_ns()}.tmp"
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
        if sys.platform == "win32":
            flags |= os.O_BINARY
        fd = os.open(tmp, flags, 0o600)
        try:
            os.write(fd, raw)
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, self.path)


class NullLogger:
    """Silent ``StrategyLogger`` recording messages for offline tests."""

    def __init__(self) -> None:
        self.records: list[tuple[str, str, dict[str, Any]]] = []

    def debug(self, msg: str, **fields: Any) -> None:
        self.records.append(("DEBUG", msg, dict(fields)))

    def info(self, msg: str, **fields: Any) -> None:
        self.records.append(("INFO", msg, dict(fields)))

    def warning(self, msg: str, **fields: Any) -> None:
        self.records.append(("WARNING", msg, dict(fields)))

    def error(self, msg: str, **fields: Any) -> None:
        self.records.append(("ERROR", msg, dict(fields)))


# ------------------------------------------------------------------ Simulated ledger and FakeBroker (offline tests)


def _day_of(ts_us: int) -> str:
    tz = datetime.timezone(datetime.timedelta(hours=8))
    return datetime.datetime.fromtimestamp(ts_us / 1_000_000.0, tz=tz).strftime("%Y%m%d")


def _bare_instrument(symbol: str) -> InstrumentView:
    return InstrumentView(symbol=symbol, exchange=symbol.split(".")[-1] if "." in symbol else "SH")


@dataclass(slots=True)
class _SimPos:
    total_qty: int = 0
    sellable_qty: int = 0
    cost_e4: int = 0


@dataclass(slots=True)
class _SimOrder:
    order_uid: int
    account: str
    cid: str
    symbol: str
    side: Side
    qty: int
    price_e4: int
    state: str
    filled_qty: int = 0
    filled_amount_e4: int = 0
    broker_order_id: str | None = None
    created_us: int = 0
    updated_us: int = 0

    @property
    def is_terminal(self) -> bool:
        return self.state in ("FILLED", "CANCELLED", "REJECTED", "EXPIRED")

    @property
    def ref(self) -> OrderRef:
        return OrderRef(account=self.account, cid=self.cid, order_uid=self.order_uid)

    def to_view(self) -> OrderView:
        return OrderView(
            order_uid=self.order_uid,
            account=self.account,
            cid=self.cid,
            symbol=self.symbol,
            side=self.side,
            qty=self.qty,
            price=_money.e4_to_yuan(self.price_e4),
            state=self.state,
            filled_qty=self.filled_qty,
            filled_amount=_money.e4_to_yuan(self.filled_amount_e4),
            broker_order_id=self.broker_order_id,
            created_us=self.created_us,
            updated_us=self.updated_us,
        )


class _SimBroker(BrokerAdapter):
    """In-memory ledger, order lifecycle and order queries shared by ``FakeBroker`` and ``PaperBroker``."""

    _order_id_prefix = "sim"

    def __init__(
        self, *, accounts: Sequence[str], initial_cash: float, commission_bp: int, stamp_tax_bp: int, seq_epoch: str
    ) -> None:
        initial_cash_e4 = _money.yuan_to_e4(initial_cash, allow_zero=True)
        self._accounts = tuple(accounts)
        self._live = True
        self._commission_bp = commission_bp
        self._stamp_tax_bp = stamp_tax_bp
        self._next_uid = 1
        self._cash: dict[str, int] = {a: initial_cash_e4 for a in self._accounts}
        self._pos: dict[tuple[str, str], _SimPos] = {}
        self._orders: dict[int, _SimOrder] = {}
        self._by_cid: dict[str, int] = {}
        self._quotes: dict[str, QuoteView] = {}
        self._ready: dict[str, bool] = {a: True for a in self._accounts}
        self._frozen: dict[str, tuple[FreezeView, ...]] = {}
        self._unproven: dict[str, tuple[UnprovenView, ...]] = {}
        self._watermark: dict[str, int] = {a: 0 for a in self._accounts}  # order events only
        self._version: dict[str, int] = {a: 0 for a in self._accounts}  # any ledger change
        self._generation = SessionGeneration(seq_epoch=seq_epoch, takeover_id="sim", round=1)
        self._trading_day = ""
        self.on_order_cb: Callable[[OrderView], Awaitable[None] | None] | None = None

    # ---- hooks

    def _now(self) -> int:
        raise NotImplementedError

    async def _before_read(self, method: str) -> None:
        return None

    async def _before_cid_read(self, account: str, cids: Sequence[str]) -> None:
        return None

    # ---- ledger

    @property
    def live(self) -> bool:
        return self._live

    def set_live(self, val: bool) -> None:
        self._live = val

    def _fee_e4(self, side: Side, amount_e4: int) -> int:
        comm = (amount_e4 * self._commission_bp) // 10_000
        tax = (amount_e4 * self._stamp_tax_bp) // 10_000 if side == "SELL" else 0
        return comm + tax

    def _open(self, account: str | None = None) -> list[_SimOrder]:
        return [
            o
            for _uid, o in sorted(self._orders.items())
            if not o.is_terminal and (account is None or o.account == account)
        ]

    def _reserved_buy_e4(self, account: str) -> int:
        total = 0
        for o in self._open(account):
            if o.side == "BUY":
                amt = (o.qty - o.filled_qty) * o.price_e4
                total += amt + self._fee_e4("BUY", amt)
        return total

    def _reserved_sell_qty(self, account: str, symbol: str) -> int:
        return sum(o.qty - o.filled_qty for o in self._open(account) if o.symbol == symbol and o.side == "SELL")

    def rollover_t_plus_1(self) -> None:
        """Promote all holdings to sellable (T+1)."""
        for (account, _sym), p in self._pos.items():
            if p.sellable_qty != p.total_qty:
                p.sellable_qty = p.total_qty
                self._version[account] = self._version.get(account, 0) + 1

    def _touch(self, o: _SimOrder) -> None:
        o.updated_us = self._now()
        self._watermark[o.account] += 1
        self._version[o.account] += 1

    async def _report(self, view: OrderView) -> None:
        if self.on_order_cb is not None:
            r = self.on_order_cb(view)
            if r is not None:
                await r

    def _check_order(self, account: str, qty: int, price: float) -> int:
        if account not in self._cash:
            raise OrderRejected("E_FORBIDDEN", f"unknown account {account}")
        if isinstance(qty, bool) or qty <= 0:
            raise OrderRejected("E_INVALID_PARAM", "qty must be positive")
        try:
            return _money.yuan_to_e4(price)
        except ValueError as exc:
            raise OrderRejected("E_INVALID_PARAM", str(exc)) from None

    def _admit(self, account: str, symbol: str, side: Side, qty: int, price_e4: int) -> None:
        if side == "BUY":
            amt = price_e4 * qty
            if self._cash[account] - self._reserved_buy_e4(account) < amt + self._fee_e4("BUY", amt):
                raise OrderRejected("E_ALLOC_CASH", "insufficient cash")
        else:
            p = self._pos.get((account, symbol))
            sellable = p.sellable_qty if p is not None else 0
            if sellable - self._reserved_sell_qty(account, symbol) < qty:
                raise OrderRejected("E_ALLOC_QTY", "insufficient sellable qty")

    def _register(self, account: str, cid: str, symbol: str, side: Side, qty: int, price_e4: int) -> _SimOrder:
        uid = self._next_uid
        self._next_uid += 1
        o = _SimOrder(
            order_uid=uid,
            account=account,
            cid=cid,
            symbol=symbol,
            side=side,
            qty=qty,
            price_e4=price_e4,
            state="ACCEPTED",
            broker_order_id=f"{self._order_id_prefix}-{uid}",
            created_us=self._now(),
        )
        self._orders[uid] = o
        self._by_cid[cid] = uid
        self._touch(o)
        return o

    def _book_fill(self, o: _SimOrder, qty: int, px_e4: int) -> None:
        amt = px_e4 * qty
        fee = self._fee_e4(o.side, amt)
        pos = self._pos.setdefault((o.account, o.symbol), _SimPos())
        if o.side == "BUY":
            self._cash[o.account] -= amt + fee
            pos.total_qty += qty
            pos.cost_e4 += amt + fee  # T+1: sellable unchanged until rollover
        else:
            self._cash[o.account] += amt - fee
            old_total = pos.total_qty
            pos.total_qty -= qty
            pos.sellable_qty -= qty
            if pos.total_qty <= 0:
                pos.cost_e4 = 0
            elif old_total > 0:
                pos.cost_e4 -= (pos.cost_e4 * qty) // old_total
        o.filled_qty += qty
        o.filled_amount_e4 += amt

    async def _fill(self, o: _SimOrder, qty: int, px_e4: int) -> OrderView:
        self._book_fill(o, qty, px_e4)
        o.state = "FILLED" if o.filled_qty >= o.qty else "PARTIALLY_FILLED"
        self._touch(o)
        view = o.to_view()
        await self._report(view)
        return view

    async def _cancel_order(self, o: _SimOrder) -> None:
        o.state = "CANCELLED"
        self._touch(o)
        await self._report(o.to_view())

    async def _roll_day(self, new_day: str) -> list[OrderView]:
        """Expire open orders, drop yesterday's quotes, then make holdings sellable; returns the expired orders.

        Reports go out only once the new day is in place, so a callback can neither see a half-rolled ledger nor
        match a new order against yesterday's quotes.
        """
        if not new_day or new_day <= self._trading_day:
            return []
        self._trading_day = new_day
        expired: list[OrderView] = []
        for o in self._open():
            o.state = "EXPIRED"
            self._touch(o)
            expired.append(o.to_view())
        self._quotes.clear()
        self.rollover_t_plus_1()
        for view in expired:
            await self._report(view)
        return expired

    # ---- queries

    def _require_account(self, account: str) -> None:
        if account not in self._cash:
            raise QueryFailed("E_FORBIDDEN", f"unknown account {account}")

    def _order_result(self, account: str, orders: Sequence[_SimOrder]) -> OrderQueryResult:
        return OrderQueryResult(
            account=account, orders=tuple(o.to_view() for o in orders), watermark=self._watermark[account]
        )

    def _position_views(self, account: str) -> list[PositionView]:
        out: list[PositionView] = []
        for (acc, sym), p in sorted(self._pos.items()):
            if acc != account or (p.total_qty == 0 and p.sellable_qty == 0):
                continue
            res_sell = self._reserved_sell_qty(acc, sym)
            out.append(
                PositionView(
                    account=acc,
                    symbol=sym,
                    total_qty=p.total_qty,
                    sellable_qty=p.sellable_qty,
                    reserved_sell_qty=res_sell,
                    free_sellable_qty=p.sellable_qty - res_sell,
                    cost=_money.e4_to_yuan(p.cost_e4),
                    cost_price=_money.e4_to_yuan(p.cost_e4 // p.total_qty) if p.total_qty > 0 else None,
                )
            )
        return out

    def _asset_view(self, account: str) -> AssetView:
        cash = self._cash.get(account, 0)
        res_buy = self._reserved_buy_e4(account)
        return AssetView(
            account=account,
            cash=_money.e4_to_yuan(cash),
            reserved_cash=_money.e4_to_yuan(res_buy),
            free_cash=_money.e4_to_yuan(cash - res_buy),
            owner_version=self._version.get(account, 0),
            ready=self._ready.get(account, True),
            ts_us=self._now(),
        )

    async def open_orders(self, account: str | None = None) -> list[OrderView]:
        await self._before_read("open_orders")
        return [o.to_view() for o in self._open(account)]

    async def positions(self, account: str) -> list[PositionView]:
        await self._before_read("positions")
        return self._position_views(account)

    async def asset(self, account: str) -> AssetView:
        await self._before_read("asset")
        return self._asset_view(account)

    async def query_open_orders(self, account: str) -> OrderQueryResult:
        await self._before_read("query_open_orders")
        self._require_account(account)
        return self._order_result(account, self._open(account))

    async def query_orders_by_cids(self, account: str, cids: Sequence[str]) -> OrderQueryResult:
        if not 1 <= len(cids) <= MAX_QUERY_CIDS:
            raise ValueError(f"query_orders_by_cids needs 1 to {MAX_QUERY_CIDS} cids, got {len(cids)}")
        await self._before_read("query_orders_by_cids")
        self._require_account(account)
        await self._before_cid_read(account, cids)
        wanted = set(cids)
        return self._order_result(
            account, [o for _uid, o in sorted(self._orders.items()) if o.account == account and o.cid in wanted]
        )

    async def has_order_history(self, account: str) -> bool:
        await self._before_read("has_order_history")
        self._require_account(account)
        return any(o.account == account for o in self._orders.values())

    async def account_snapshot(self, account: str) -> AccountSnapshot:
        await self._before_read("account_snapshot")
        self._require_account(account)
        asset = self._asset_view(account)
        return AccountSnapshot(
            account=account,
            asset=asset,
            positions=tuple(self._position_views(account)),
            unproven=self._unproven.get(account, ()),
            frozen=self._frozen.get(account, ()),
            trading_day=self._trading_day,
            ready=asset.ready,
            not_ready_reason=None if asset.ready else "not_ready",
            watermark=self._watermark[account],
            version=self._version[account],
            ts_us=asset.ts_us,
        )

    def session_generation(self) -> SessionGeneration:
        return self._generation

    def _renew_generation(self) -> None:
        g = self._generation
        self._generation = SessionGeneration(seq_epoch=g.seq_epoch, takeover_id=g.takeover_id, round=g.round + 1)


PlaceFault = Literal["not_sent", "timeout_lost", "timeout_accepted", "timeout_late"]
CancelFault = Literal["rejected", "timeout_lost", "timeout_accepted"]


@dataclass(slots=True)
class _LateOrder:
    queries_left: int
    account: str
    symbol: str
    side: Side
    qty: int
    price_e4: int


class FakeBroker(_SimBroker):
    """Deterministic in-memory broker for QMT-free strategy unit tests (R§6.1).

    Order reports reach the strategy through ``on_order_cb`` inside the call that caused them. The trading day only
    changes through ``start_trading_day``.
    """

    def __init__(
        self,
        *,
        accounts: Sequence[str] = ("acc_sim",),
        initial_cash: float = 100_000.0,
        commission_bp: int = 3,
        stamp_tax_bp: int = 5,
        auto_fill: bool = True,
        now_us: int = 1_766_370_000_000_000,
    ) -> None:
        super().__init__(
            accounts=accounts,
            initial_cash=initial_cash,
            commission_bp=commission_bp,
            stamp_tax_bp=stamp_tax_bp,
            seq_epoch="sim",
        )
        self._now_us = now_us
        self._trading_day = _day_of(now_us)
        self._auto_fill = auto_fill
        self._bars: dict[tuple[str, str, str], list[Bar]] = {}
        self._instruments: dict[str, InstrumentView] = {}
        self._corporate_actions: dict[str, list[CorporateActionView]] = {}
        self._trading_dates: list[str] = []
        self._order_history: dict[str, bool] = {}
        self._subscribed: set[str] = set()
        self._resync_pending = False
        self._place_faults: deque[tuple[PlaceFault, int]] = deque()
        self._cancel_faults: deque[CancelFault] = deque()
        self._late: dict[str, _LateOrder] = {}
        self._query_faults: list[tuple[str, frozenset[str]]] = []
        self._query_actions: dict[str, deque[Callable[[], Awaitable[Any] | None]]] = {}
        self.inject_error: Exception | None = None  # raised by every place() until cleared, e.g. RiskPausedError
        self.watermark_available = True  # False: order queries return no watermark
        self.placed_orders: list[OrderView] = []
        self.cancelled_uids: list[int] = []
        self.on_quote_cb: Callable[[QuoteView], Awaitable[None] | None] | None = None

    # ---- data

    @property
    def live(self) -> bool:
        return self._live and not self._resync_pending

    def _now(self) -> int:
        return self._now_us

    def set_now_us(self, ts_us: int) -> None:
        self._now_us = ts_us

    def advance_us(self, delta_us: int) -> None:
        self._now_us += delta_us

    def set_position(self, account: str, symbol: str, *, total_qty: int, sellable_qty: int, cost: float = 0.0) -> None:
        """Overwrite a holding without any fill: the account version changes, the order watermark does not."""
        cost_e4 = _money.yuan_to_e4(cost, allow_zero=True)
        self._pos[(account, symbol)] = _SimPos(total_qty=total_qty, sellable_qty=sellable_qty, cost_e4=cost_e4)
        self._version[account] = self._version.get(account, 0) + 1

    def set_quote(self, quote: QuoteView) -> None:
        self._quotes[quote.symbol] = quote

    async def push_quote(self, quote: QuoteView) -> None:
        """Store ``quote`` and deliver it to ``on_quote_cb`` if the strategy subscribed to its symbol."""
        self.set_quote(quote)
        if quote.symbol in self._subscribed and self.on_quote_cb is not None:
            r = self.on_quote_cb(quote)
            if r is not None:
                await r

    def set_bars(
        self, symbol: str, period: str, bars: Sequence[Bar], *, dividend_type: DividendType = "none"
    ) -> None:
        self._bars[(symbol, period, dividend_type)] = list(bars)

    def set_instrument(self, inst: InstrumentView) -> None:
        self._instruments[inst.symbol] = inst

    def set_corporate_actions(self, symbol: str, actions: Sequence[CorporateActionView]) -> None:
        self._corporate_actions[symbol] = sorted(actions, key=lambda a: a.ex_day)

    def set_trading_dates(self, days: Sequence[str]) -> None:
        self._trading_dates = sorted(days)

    async def start_trading_day(self, day: str) -> list[OrderView]:
        """Move to a later trading day: open orders expire and are reported, then holdings become sellable."""
        return await self._roll_day(day)

    def set_ready(self, account: str, ready: bool) -> None:
        self._ready[account] = ready

    def set_order_history(self, account: str, exists: bool) -> None:
        """Override ``has_order_history``, e.g. to simulate a strategy that lost its state."""
        self._order_history[account] = exists

    def set_unproven(self, account: str, items: Sequence[UnprovenView]) -> None:
        self._unproven[account] = tuple(items)
        self._version[account] += 1

    def set_frozen(self, account: str, items: Sequence[FreezeView]) -> None:
        """Freeze symbol sides; matching orders are rejected with ``E_ALLOC_FROZEN``."""
        self._frozen[account] = tuple(items)
        self._version[account] += 1

    def set_watermark(self, account: str, value: int) -> None:
        self._watermark[account] = value

    def set_generation(self, generation: SessionGeneration) -> None:
        self._generation = generation

    def request_resync(self) -> None:
        """Refuse orders until the test calls ``complete_resync``."""
        self._resync_pending = True

    @property
    def resync_pending(self) -> bool:
        return self._resync_pending

    def complete_resync(self) -> None:
        self._resync_pending = False
        self._renew_generation()

    # ---- faults

    def fail_next_place(self, kind: PlaceFault, *, after_queries: int = 3) -> None:
        """Queue a fault for one ``place()``.

        ``not_sent`` raises ``OrderNotSent``; the others raise ``OrderOutcomeUnknown`` while the order was never
        received (``timeout_lost``), was accepted (``timeout_accepted``), or arrives only at the
        ``after_queries``-th ``query_orders_by_cids`` naming it (``timeout_late``).
        """
        self._place_faults.append((kind, after_queries))

    def fail_next_cancel(self, kind: CancelFault) -> None:
        """Queue a fault for one ``cancel()``; only ``timeout_accepted`` still cancels the order."""
        self._cancel_faults.append(kind)

    def fail_next_query(self, *methods: str, code: str = "E_TIMEOUT") -> None:
        """Queue one ``QueryFailed``; the first query among ``methods`` (default: any query) raises it."""
        self._query_faults.append((code, frozenset(methods)))

    def before_next_query(self, method: str, action: Callable[[], Awaitable[Any] | None]) -> None:
        """Run ``action`` right before the next ``method`` query, e.g. a fill between two reads."""
        self._query_actions.setdefault(method, deque()).append(action)

    async def _before_read(self, method: str) -> None:
        actions = self._query_actions.get(method)
        if actions:
            r = actions.popleft()()
            if r is not None:
                await r
        for i, (code, methods) in enumerate(self._query_faults):
            if not methods or method in methods:
                del self._query_faults[i]
                raise QueryFailed(code, f"injected failure in {method}")

    async def _before_cid_read(self, account: str, cids: Sequence[str]) -> None:
        for cid in dict.fromkeys(cids):
            late = self._late.get(cid)
            if late is None or late.account != account:
                continue
            late.queries_left -= 1
            if late.queries_left <= 0:
                del self._late[cid]
                await self._accept(late.account, cid, late.symbol, late.side, late.qty, late.price_e4)

    # ---- orders

    async def _accept(self, account: str, cid: str, symbol: str, side: Side, qty: int, price_e4: int) -> _SimOrder:
        o = self._register(account, cid, symbol, side, qty, price_e4)
        self.placed_orders.append(o.to_view())
        if self._auto_fill:
            await self._fill(o, o.qty, price_e4)
        return o

    async def place(
        self,
        account: str,
        symbol: str,
        side: Side,
        qty: int,
        *,
        price: float,
        cid: str | None = None,
    ) -> OrderRef:
        if not self.live:
            raise NotLive("broker is not live")
        if self.inject_error is not None:
            raise self.inject_error
        price_e4 = self._check_order(account, qty, price)
        c = cid or uuid.uuid4().hex
        fault, after_queries = self._place_faults.popleft() if self._place_faults else (None, 0)
        if fault == "not_sent":
            raise OrderNotSent("injected: intent not persisted", cid=c)
        if fault == "timeout_lost":
            raise OrderOutcomeUnknown("E_TIMEOUT", "injected: request lost", cid=c)
        if c in self._by_cid:
            return self._orders[self._by_cid[c]].ref
        if any(f.symbol == symbol and f.side == side for f in self._frozen.get(account, ())):
            raise OrderRejected("E_ALLOC_FROZEN", f"{symbol} {side} is frozen")
        self._admit(account, symbol, side, qty, price_e4)
        if fault == "timeout_late":
            self._late[c] = _LateOrder(after_queries, account, symbol, side, qty, price_e4)
            raise OrderOutcomeUnknown("E_TIMEOUT", "injected: order arrives late", cid=c)
        o = await self._accept(account, c, symbol, side, qty, price_e4)
        if fault == "timeout_accepted":
            raise OrderOutcomeUnknown("E_TIMEOUT", "injected: response lost", cid=c)
        return o.ref

    async def fill_order(
        self, order_uid: int, *, qty: int | None = None, fill_price: float | None = None
    ) -> OrderView:
        """Fill ``qty`` shares (default: all that remain) of an open order."""
        o = self._orders[order_uid]
        if o.is_terminal:
            return o.to_view()
        remaining = o.qty - o.filled_qty
        fill_qty = remaining if qty is None else qty
        if not 1 <= fill_qty <= remaining:
            raise ValueError(f"fill qty must be within 1..{remaining}, got {fill_qty}")
        return await self._fill(o, fill_qty, _money.yuan_to_e4(fill_price) if fill_price is not None else o.price_e4)

    async def late_fill(self, order_uid: int, qty: int, *, fill_price: float | None = None) -> OrderView:
        """Fault: a terminal order gains fills afterwards. ``qty`` may overfill it; the state stays terminal."""
        o = self._orders[order_uid]
        if not o.is_terminal or qty <= 0:
            raise ValueError("late_fill needs a terminal order and a positive qty")
        self._book_fill(o, qty, _money.yuan_to_e4(fill_price) if fill_price is not None else o.price_e4)
        self._touch(o)
        view = o.to_view()
        await self._report(view)
        return view

    async def revive_order(self, order_uid: int) -> OrderView:
        """Fault: a terminal order becomes open again."""
        o = self._orders[order_uid]
        if not o.is_terminal:
            raise ValueError("revive_order needs a terminal order")
        o.state = "PARTIALLY_FILLED" if o.filled_qty else "ACCEPTED"
        self._touch(o)
        view = o.to_view()
        await self._report(view)
        return view

    async def cancel(self, ref: OrderRef) -> None:
        fault = self._cancel_faults.popleft() if self._cancel_faults else None
        if fault == "rejected":
            raise OrderRejected("E_QMT_CANCEL_FAILED", "injected: cancel rejected")
        if fault == "timeout_lost":
            raise OrderOutcomeUnknown("E_TIMEOUT", "injected: cancel lost", cid=ref.cid)
        o = self._orders.get(ref.order_uid)
        if o is not None and not o.is_terminal:
            self.cancelled_uids.append(o.order_uid)
            await self._cancel_order(o)
        if fault == "timeout_accepted":
            raise OrderOutcomeUnknown("E_TIMEOUT", "injected: cancel response lost", cid=ref.cid)

    # ---- queries

    def _asset_view(self, account: str) -> AssetView:
        # Reported reservations have always excluded fees here; admission does count them.
        view = super()._asset_view(account)
        cash = self._cash.get(account, 0)
        res_buy = sum((o.qty - o.filled_qty) * o.price_e4 for o in self._open(account) if o.side == "BUY")
        return msgspec.structs.replace(
            view, reserved_cash=_money.e4_to_yuan(res_buy), free_cash=_money.e4_to_yuan(cash - res_buy)
        )

    def _order_result(self, account: str, orders: Sequence[_SimOrder]) -> OrderQueryResult:
        res = super()._order_result(account, orders)
        return res if self.watermark_available else msgspec.structs.replace(res, watermark=None)

    async def has_order_history(self, account: str) -> bool:
        exists = await super().has_order_history(account)
        return self._order_history.get(account, exists)

    def _bars_of(self, symbol: str, period: str, count: int, dividend_type: DividendType) -> list[Bar]:
        rows = self._bars.get((symbol, period, dividend_type), [])
        return list(rows[-count:]) if count > 0 else list(rows)

    async def bars(
        self, symbol: str, period: str, count: int, *, dividend_type: DividendType = "none"
    ) -> list[Bar]:
        await self._before_read("bars")
        return self._bars_of(symbol, period, count, dividend_type)

    async def bars_batch(
        self, symbols: Sequence[str], period: str, count: int, *, dividend_type: DividendType = "none"
    ) -> dict[str, list[Bar]]:
        if len(symbols) > MAX_BARS_BATCH_SYMBOLS:
            raise ValueError(f"bars_batch supports at most {MAX_BARS_BATCH_SYMBOLS} symbols")
        await self._before_read("bars_batch")
        return {sym: self._bars_of(sym, period, count, dividend_type) for sym in symbols}

    async def instrument(self, symbol: str, *, fresh: bool = False) -> InstrumentView:
        await self._before_read("instrument")
        return self._instruments.get(symbol) or _bare_instrument(symbol)

    async def corporate_actions(self, symbol: str, *, start_day: str, end_day: str) -> list[CorporateActionView]:
        await self._before_read("corporate_actions")
        return [a for a in self._corporate_actions.get(symbol, []) if start_day <= a.ex_day <= end_day]

    async def trading_dates(self, start_day: str, end_day: str) -> list[str]:
        await self._before_read("trading_dates")
        return [d for d in self._trading_dates if start_day <= d <= end_day]

    def trading_day(self) -> str:
        return self._trading_day

    def account_ready(self, account: str) -> bool:
        return self._ready.get(account, False)

    async def subscribe(self, symbols: Sequence[str]) -> None:
        self._subscribed.update(symbols)

    async def unsubscribe(self, symbols: Sequence[str]) -> None:
        for s in symbols:
            self._subscribed.discard(s)


# ------------------------------------------------------------------ PaperBroker (live L1 quotes, simulated fills)


class PaperBroker(_SimBroker):
    """In-process paper broker backed by a read-only Gateway market-data delegate (``can_trade=False``, §6.1).

    Matches limit orders against live L1 ``bid1``/``ask1`` (falling back to ``last_price`` when L1 book is
    absent), enforcing T+1, fees, and limit-up (no ask1 -> no fill) / limit-down (no bid1 -> no fill).
    A touched order always fills completely, which is optimistic. Orders are valid for the trading day only.
    NEVER sends any order or cancel to the real Gateway!
    """

    _order_id_prefix = "paper"

    def __init__(
        self,
        *,
        accounts: Sequence[str],
        initial_cash: float = 100_000.0,
        subscribe_fn: Callable[[Sequence[str]], Awaitable[None]] | None = None,
        unsubscribe_fn: Callable[[Sequence[str]], Awaitable[None]] | None = None,
        bars_batch_fn: Callable[..., Awaitable[dict[str, list[Bar]]]] | None = None,
        instrument_fn: Callable[..., Awaitable[InstrumentView]] | None = None,
        corporate_actions_fn: Callable[..., Awaitable[list[CorporateActionView]]] | None = None,
        trading_dates_fn: Callable[[str, str], Awaitable[list[str]]] | None = None,
        now_us_fn: Callable[[], int] | None = None,
        trading_day_fn: Callable[[], str] | None = None,
        on_order_cb: Callable[[OrderView], Awaitable[None] | None] | None = None,
        on_resync_cb: Callable[[str, int, str], None] | None = None,
        commission_bp: int = 3,
        stamp_tax_bp: int = 5,
    ) -> None:
        # The paper ledger starts empty in every process, so each instance is a data epoch of its own.
        super().__init__(
            accounts=accounts,
            initial_cash=initial_cash,
            commission_bp=commission_bp,
            stamp_tax_bp=stamp_tax_bp,
            seq_epoch=f"paper-{uuid.uuid4().hex}",
        )
        self._subscribe_fn = subscribe_fn
        self._unsubscribe_fn = unsubscribe_fn
        self._bars_batch_fn = bars_batch_fn
        self._instrument_fn = instrument_fn
        self._corporate_actions_fn = corporate_actions_fn
        self._trading_dates_fn = trading_dates_fn
        self._now_us_fn = now_us_fn or (lambda: int(time.time() * 1_000_000))
        self._trading_day_fn = trading_day_fn
        self.on_order_cb = on_order_cb
        self._on_resync_cb = on_resync_cb
        self._trading_day = self._current_trading_day()

    def _now(self) -> int:
        return self._now_us_fn()

    def _current_trading_day(self) -> str:
        if self._trading_day_fn is not None:
            d = self._trading_day_fn()
            if d:
                return d
        return _day_of(self._now_us_fn())

    async def on_trading_day(self, new_day: str) -> None:
        """Roll over to ``new_day`` if it is later than the current one."""
        await self._roll_day(new_day)

    async def _maybe_rollover(self) -> None:
        await self._roll_day(self._current_trading_day())

    async def _before_read(self, method: str) -> None:
        await self._maybe_rollover()

    async def on_quote(self, quote: QuoteView) -> list[OrderView]:
        """Feed a live L1 quote and match any resting paper limit orders for ``quote.symbol``."""
        await self._maybe_rollover()
        self._quotes[quote.symbol] = quote
        filled_now: list[OrderView] = []
        for o in self._open():
            if o.is_terminal or o.symbol != quote.symbol:
                continue
            exec_px = self._match_price_e4(o, quote)
            if exec_px is not None:
                filled_now.append(await self._fill(o, o.qty - o.filled_qty, exec_px))
        return filled_now

    @staticmethod
    def _match_price_e4(o: _SimOrder, q: QuoteView) -> int | None:
        if o.side == "BUY":
            # Limit-up (ask1 absent/0 while bid1 present) -> no sellers, cannot fill (§6.1)
            if q.ask1 is not None:
                if not math.isfinite(q.ask1) or q.ask1 <= 0:
                    return None
                ask1_e4 = _money.yuan_to_e4(q.ask1)
                return ask1_e4 if o.price_e4 >= ask1_e4 else None
            if q.bid1 is not None and math.isfinite(q.bid1) and q.bid1 > 0:
                return None  # bid1 exists but ask1 is None -> limit-up
            if not math.isfinite(q.last_price) or q.last_price <= 0:
                return None
            last_e4 = _money.yuan_to_e4(q.last_price)
            return last_e4 if o.price_e4 >= last_e4 else None
        else:
            if q.bid1 is not None:
                if not math.isfinite(q.bid1) or q.bid1 <= 0:
                    return None
                bid1_e4 = _money.yuan_to_e4(q.bid1)
                return bid1_e4 if o.price_e4 <= bid1_e4 else None
            if q.ask1 is not None and math.isfinite(q.ask1) and q.ask1 > 0:
                return None  # ask1 exists but bid1 is None -> limit-down
            if not math.isfinite(q.last_price) or q.last_price <= 0:
                return None
            last_e4 = _money.yuan_to_e4(q.last_price)
            return last_e4 if o.price_e4 <= last_e4 else None

    async def place(
        self,
        account: str,
        symbol: str,
        side: Side,
        qty: int,
        *,
        price: float,
        cid: str | None = None,
    ) -> OrderRef:
        await self._maybe_rollover()
        if not self._live:
            raise NotLive("paper broker is not live")
        price_e4 = self._check_order(account, qty, price)
        c = cid or uuid.uuid4().hex
        if c in self._by_cid:
            return self._orders[self._by_cid[c]].ref
        self._admit(account, symbol, side, qty, price_e4)
        o = self._register(account, c, symbol, side, qty, price_e4)
        # Attempt immediate match if we already have an L1 quote for symbol
        q = self._quotes.get(symbol)
        if q is not None:
            exec_px = self._match_price_e4(o, q)
            if exec_px is not None:
                await self._fill(o, o.qty, exec_px)
        return o.ref

    async def cancel(self, ref: OrderRef) -> None:
        await self._maybe_rollover()
        o = self._orders.get(ref.order_uid)
        if o is not None and not o.is_terminal:
            await self._cancel_order(o)

    def request_resync(self) -> None:
        """There is no gateway takeover to wait for, so the new round starts at once."""
        self._renew_generation()
        if self._on_resync_cb is not None:
            for account in self._accounts:
                self._on_resync_cb(account, self._watermark[account] + 1, "requested")

    async def bars(
        self, symbol: str, period: str, count: int, *, dividend_type: DividendType = "none"
    ) -> list[Bar]:
        res = await self.bars_batch([symbol], period, count, dividend_type=dividend_type)
        return res.get(symbol, [])

    async def bars_batch(
        self, symbols: Sequence[str], period: str, count: int, *, dividend_type: DividendType = "none"
    ) -> dict[str, list[Bar]]:
        if len(symbols) > MAX_BARS_BATCH_SYMBOLS:
            raise ValueError(f"bars_batch supports at most {MAX_BARS_BATCH_SYMBOLS} symbols")
        if self._bars_batch_fn is None:
            return {s: [] for s in symbols}
        if dividend_type == "none":
            return await self._bars_batch_fn(symbols, period, count)
        return await self._bars_batch_fn(symbols, period, count, dividend_type=dividend_type)

    async def instrument(self, symbol: str, *, fresh: bool = False) -> InstrumentView:
        if self._instrument_fn is not None:
            return await (self._instrument_fn(symbol, fresh=True) if fresh else self._instrument_fn(symbol))
        return _bare_instrument(symbol)

    async def corporate_actions(self, symbol: str, *, start_day: str, end_day: str) -> list[CorporateActionView]:
        if self._corporate_actions_fn is None:
            raise NotImplementedError("PaperBroker has no corporate_actions source")
        return await self._corporate_actions_fn(symbol, start_day=start_day, end_day=end_day)

    async def trading_dates(self, start_day: str, end_day: str) -> list[str]:
        if self._trading_dates_fn is None:
            raise NotImplementedError("PaperBroker has no trading_dates source")
        return await self._trading_dates_fn(start_day, end_day)

    def trading_day(self) -> str:
        return max(self._trading_day, self._current_trading_day())

    def account_ready(self, account: str) -> bool:
        return account in self._cash and self._live

    async def subscribe(self, symbols: Sequence[str]) -> None:
        if self._subscribe_fn is not None:
            await self._subscribe_fn(symbols)

    async def unsubscribe(self, symbols: Sequence[str]) -> None:
        if self._unsubscribe_fn is not None:
            await self._unsubscribe_fn(symbols)

    async def build_start_snapshot(self, *, restored: bool) -> StartSnapshot:
        assets = {a: await self.asset(a) for a in self._accounts}
        positions = {a: tuple(await self.positions(a)) for a in self._accounts}
        orders = tuple(await self.open_orders())
        return StartSnapshot(
            mode="paper",
            accounts=self._accounts,
            orders=orders,
            positions=positions,
            assets=assets,
            restored=restored,
            ts_us=self._now_us_fn(),
        )


# ------------------------------------------------------------------ TestContext (offline unit test helper)


@dataclass
class TestContext:
    """Minimal ``Context`` implementation for offline strategy unit tests with ``FakeBroker``."""

    strategy_id: str
    params: Any
    broker: FakeBroker
    mode: StrategyMode = "live"
    accounts: tuple[str, ...] = ("acc_sim",)
    state: StateStore = field(default_factory=InMemoryStateStore)
    log: StrategyLogger = field(default_factory=NullLogger)
    trading_day_flag: bool | None = True
    phase: MarketPhase = "CONTINUOUS"
    timers: list[tuple[float, str, TimerCallback | None, float, bool]] = field(default_factory=list)

    def now_us(self) -> int:
        return self.broker._now_us

    def is_trading_day(self) -> bool | None:
        return self.trading_day_flag

    def market_phase(self) -> MarketPhase:
        return self.phase

    def call_every(
        self,
        seconds: float,
        name: str,
        fn: TimerCallback | None = None,
        *,
        jitter_s: float = 0.0,
        non_trading_day: bool = False,
    ) -> None:
        self.timers.append((seconds, name, fn, jitter_s, non_trading_day))


def make_test_context(
    strategy_id: str,
    params: Any,
    broker: FakeBroker,
    *,
    mode: StrategyMode = "live",
) -> Context:
    return TestContext(
        strategy_id=strategy_id,
        params=params,
        broker=broker,
        mode=mode,
        accounts=broker._accounts,
    )


__all__ = [
    "FakeBroker",
    "InMemoryStateStore",
    "JsonFileStateStore",
    "NullLogger",
    "PaperBroker",
    "RiskPausedError",
    "TestContext",
    "make_test_context",
]
