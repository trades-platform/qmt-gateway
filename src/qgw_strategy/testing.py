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
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from qgw_strategy import _money
from qgw_strategy.api import (
    MAX_BARS_BATCH_SYMBOLS,
    AssetView,
    Bar,
    BrokerAdapter,
    Context,
    DividendType,
    InstrumentView,
    MarketPhase,
    NotLive,
    OrderRef,
    OrderRejected,
    OrderView,
    PositionView,
    QuoteView,
    RiskPausedError,
    Side,
    StartSnapshot,
    StateStore,
    StrategyLogger,
    StrategyMode,
    TimerCallback,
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


# ------------------------------------------------------------------ FakeBroker (deterministic offline unit tests)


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


class FakeBroker(BrokerAdapter):
    """Deterministic in-memory broker for QMT-free strategy unit tests (R§6.1)."""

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
        initial_cash_e4 = _money.yuan_to_e4(initial_cash, allow_zero=True)
        self._accounts = tuple(accounts)
        self._live = True
        self._now_us = now_us
        self._auto_fill = auto_fill
        self._commission_bp = commission_bp
        self._stamp_tax_bp = stamp_tax_bp
        self._next_uid = 1
        self._cash: dict[str, int] = {a: initial_cash_e4 for a in self._accounts}
        self._pos: dict[tuple[str, str], _SimPos] = {}
        self._orders: dict[int, _SimOrder] = {}
        self._by_cid: dict[str, int] = {}
        self._quotes: dict[str, QuoteView] = {}
        self._bars: dict[tuple[str, str], list[Bar]] = {}
        self._instruments: dict[str, InstrumentView] = {}
        self._subscribed: set[str] = set()
        self._ready: dict[str, bool] = {a: True for a in self._accounts}
        self.inject_error: Exception | None = None
        self.placed_orders: list[OrderView] = []
        self.cancelled_uids: list[int] = []
        self.on_order_cb: Callable[[OrderView], Awaitable[None] | None] | None = None

    @property
    def live(self) -> bool:
        return self._live

    def set_live(self, val: bool) -> None:
        self._live = val

    def set_now_us(self, ts_us: int) -> None:
        self._now_us = ts_us

    def advance_us(self, delta_us: int) -> None:
        self._now_us += delta_us

    def set_position(self, account: str, symbol: str, *, total_qty: int, sellable_qty: int, cost: float = 0.0) -> None:
        cost_e4 = _money.yuan_to_e4(cost, allow_zero=True)
        self._pos[(account, symbol)] = _SimPos(total_qty=total_qty, sellable_qty=sellable_qty, cost_e4=cost_e4)

    def set_quote(self, quote: QuoteView) -> None:
        self._quotes[quote.symbol] = quote

    def set_bars(self, symbol: str, period: str, bars: Sequence[Bar]) -> None:
        self._bars[(symbol, period)] = list(bars)

    def set_instrument(self, inst: InstrumentView) -> None:
        self._instruments[inst.symbol] = inst

    def rollover_t_plus_1(self) -> None:
        """Promote all holdings to sellable (simulate next trading day)."""
        for p in self._pos.values():
            p.sellable_qty = p.total_qty

    def _fee_e4(self, side: Side, amount_e4: int) -> int:
        comm = (amount_e4 * self._commission_bp) // 10_000
        tax = (amount_e4 * self._stamp_tax_bp) // 10_000 if side == "SELL" else 0
        return comm + tax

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
        if not self._live:
            raise NotLive("broker is not live")
        if self.inject_error is not None:
            raise self.inject_error
        if account not in self._cash:
            raise OrderRejected("E_FORBIDDEN", f"unknown account {account}")
        if isinstance(qty, bool) or qty <= 0:
            raise OrderRejected("E_INVALID_PARAM", "qty must be positive")
        try:
            price_e4 = _money.yuan_to_e4(price)
        except ValueError as exc:
            raise OrderRejected("E_INVALID_PARAM", str(exc)) from None
        c = cid or uuid.uuid4().hex
        if c in self._by_cid:
            ex = self._orders[self._by_cid[c]]
            return ex.ref

        amount_e4 = price_e4 * qty
        fee_e4 = self._fee_e4(side, amount_e4)
        if side == "BUY":
            if self._cash[account] < amount_e4 + fee_e4:
                raise OrderRejected("E_ALLOC_CASH", "insufficient cash")
        else:
            p = self._pos.get((account, symbol))
            avail = p.sellable_qty if p is not None else 0
            if avail < qty:
                raise OrderRejected("E_ALLOC_QTY", "insufficient sellable qty")

        uid = self._next_uid
        self._next_uid += 1
        sim_ord = _SimOrder(
            order_uid=uid,
            account=account,
            cid=c,
            symbol=symbol,
            side=side,
            qty=qty,
            price_e4=price_e4,
            state="ACCEPTED",
            broker_order_id=f"sim-{uid}",
            created_us=self._now_us,
            updated_us=self._now_us,
        )
        self._orders[uid] = sim_ord
        self._by_cid[c] = uid
        self.placed_orders.append(sim_ord.to_view())

        if self._auto_fill:
            await self._fill_order_e4(uid, price_e4)
        return sim_ord.ref

    async def fill_order(self, order_uid: int, *, fill_price: float | None = None) -> OrderView:
        o = self._orders[order_uid]
        if o.is_terminal:
            return o.to_view()
        px_e4 = _money.yuan_to_e4(fill_price) if fill_price is not None else o.price_e4
        return await self._fill_order_e4(order_uid, px_e4)

    async def _fill_order_e4(self, order_uid: int, px_e4: int) -> OrderView:
        o = self._orders[order_uid]
        if o.is_terminal:
            return o.to_view()
        amt = px_e4 * o.qty
        fee = self._fee_e4(o.side, amt)
        pos = self._pos.setdefault((o.account, o.symbol), _SimPos())
        if o.side == "BUY":
            self._cash[o.account] -= amt + fee
            pos.total_qty += o.qty
            pos.cost_e4 += amt + fee  # T+1: sellable unchanged until rollover
        else:
            self._cash[o.account] += amt - fee
            old_total = pos.total_qty
            pos.total_qty -= o.qty
            pos.sellable_qty -= o.qty
            if pos.total_qty <= 0:
                pos.cost_e4 = 0
            elif old_total > 0:
                pos.cost_e4 -= (pos.cost_e4 * o.qty) // old_total
        o.state = "FILLED"
        o.filled_qty = o.qty
        o.filled_amount_e4 = amt
        o.updated_us = self._now_us
        filled = o.to_view()
        if self.on_order_cb is not None:
            r = self.on_order_cb(filled)
            if r is not None:
                await r
        return filled

    async def cancel(self, ref: OrderRef) -> None:
        o = self._orders.get(ref.order_uid)
        if o is None or o.is_terminal:
            return
        self.cancelled_uids.append(o.order_uid)
        o.state = "CANCELLED"
        o.updated_us = self._now_us

    async def open_orders(self, account: str | None = None) -> list[OrderView]:
        return [
            o.to_view()
            for o in sorted(self._orders.values(), key=lambda x: x.order_uid)
            if not o.is_terminal and (account is None or o.account == account)
        ]

    async def positions(self, account: str) -> list[PositionView]:
        out: list[PositionView] = []
        for (acc, sym), p in sorted(self._pos.items()):
            if acc != account or (p.total_qty == 0 and p.sellable_qty == 0):
                continue
            res_sell = sum(
                o.qty - o.filled_qty
                for o in self._orders.values()
                if not o.is_terminal and o.account == acc and o.symbol == sym and o.side == "SELL"
            )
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

    async def asset(self, account: str) -> AssetView:
        cash = self._cash.get(account, 0)
        res_buy = sum(
            (o.qty - o.filled_qty) * o.price_e4
            for o in self._orders.values()
            if not o.is_terminal and o.account == account and o.side == "BUY"
        )
        return AssetView(
            account=account,
            cash=_money.e4_to_yuan(cash),
            reserved_cash=_money.e4_to_yuan(res_buy),
            free_cash=_money.e4_to_yuan(cash - res_buy),
            ready=self._ready.get(account, True),
            ts_us=self._now_us,
        )

    async def bars(
        self, symbol: str, period: str, count: int, *, dividend_type: DividendType = "none"
    ) -> list[Bar]:
        if dividend_type != "none":
            raise NotImplementedError("FakeBroker has no adjusted bars")
        rows = self._bars.get((symbol, period), [])
        return list(rows[-count:]) if count > 0 else list(rows)

    async def bars_batch(
        self, symbols: Sequence[str], period: str, count: int, *, dividend_type: DividendType = "none"
    ) -> dict[str, list[Bar]]:
        if len(symbols) > MAX_BARS_BATCH_SYMBOLS:
            raise ValueError(f"bars_batch supports at most {MAX_BARS_BATCH_SYMBOLS} symbols")
        return {sym: await self.bars(sym, period, count, dividend_type=dividend_type) for sym in symbols}

    async def instrument(self, symbol: str, *, fresh: bool = False) -> InstrumentView:
        if symbol in self._instruments:
            return self._instruments[symbol]
        exch = symbol.split(".")[-1] if "." in symbol else "SH"
        return InstrumentView(symbol=symbol, exchange=exch, price_tick=0.01)

    def account_ready(self, account: str) -> bool:
        return self._ready.get(account, False)

    async def subscribe(self, symbols: Sequence[str]) -> None:
        self._subscribed.update(symbols)

    async def unsubscribe(self, symbols: Sequence[str]) -> None:
        for s in symbols:
            self._subscribed.discard(s)


# ------------------------------------------------------------------ PaperBroker (live L1 quotes, simulated fills)


class PaperBroker(BrokerAdapter):
    """In-process paper broker backed by a read-only Gateway market-data delegate (``can_trade=False``, §6.1).

    Matches limit orders against live L1 ``bid1``/``ask1`` (falling back to ``last_price`` when L1 book is
    absent), enforcing T+1, fees, and limit-up (no ask1 -> no fill) / limit-down (no bid1 -> no fill).
    NEVER sends any order or cancel to the real Gateway!
    """

    def __init__(
        self,
        *,
        accounts: Sequence[str],
        initial_cash: float = 100_000.0,
        subscribe_fn: Callable[[Sequence[str]], Awaitable[None]] | None = None,
        unsubscribe_fn: Callable[[Sequence[str]], Awaitable[None]] | None = None,
        bars_batch_fn: Callable[..., Awaitable[dict[str, list[Bar]]]] | None = None,
        instrument_fn: Callable[..., Awaitable[InstrumentView]] | None = None,
        now_us_fn: Callable[[], int] | None = None,
        trading_day_fn: Callable[[], str] | None = None,
        on_order_cb: Callable[[OrderView], Awaitable[None] | None] | None = None,
        commission_bp: int = 3,
        stamp_tax_bp: int = 5,
    ) -> None:
        initial_cash_e4 = _money.yuan_to_e4(initial_cash, allow_zero=True)
        self._accounts = tuple(accounts)
        self._live = True
        self._subscribe_fn = subscribe_fn
        self._unsubscribe_fn = unsubscribe_fn
        self._bars_batch_fn = bars_batch_fn
        self._instrument_fn = instrument_fn
        self._now_us_fn = now_us_fn or (lambda: int(time.time() * 1_000_000))
        self._trading_day_fn = trading_day_fn
        self._on_order_cb = on_order_cb
        self._commission_bp = commission_bp
        self._stamp_tax_bp = stamp_tax_bp
        self._next_uid = 1
        self._cash: dict[str, int] = {a: initial_cash_e4 for a in self._accounts}
        self._pos: dict[tuple[str, str], _SimPos] = {}
        self._orders: dict[int, _SimOrder] = {}
        self._by_cid: dict[str, int] = {}
        self._quotes: dict[str, QuoteView] = {}
        self._trading_day: str = self._current_trading_day()

    def _current_trading_day(self) -> str:
        if self._trading_day_fn is not None:
            d = self._trading_day_fn()
            if d:
                return d
        tz = datetime.timezone(datetime.timedelta(hours=8))
        return datetime.datetime.fromtimestamp(self._now_us_fn() / 1_000_000.0, tz=tz).strftime("%Y%m%d")

    def rollover_t_plus_1(self) -> None:
        """Promote all holdings to sellable on trading-day rollover (B7-04)."""
        for p in self._pos.values():
            p.sellable_qty = p.total_qty

    def on_trading_day(self, new_day: str) -> None:
        """Advance paper trading day and roll T+1 sellable quantities whenever ``new_day > current``."""
        if new_day and new_day > self._trading_day:
            self.rollover_t_plus_1()
            self._trading_day = new_day

    def _maybe_rollover(self) -> None:
        cur = self._current_trading_day()
        if cur > self._trading_day:
            self.rollover_t_plus_1()
            self._trading_day = cur

    @property
    def live(self) -> bool:
        return self._live

    def set_live(self, val: bool) -> None:
        self._live = val

    def _fee_e4(self, side: Side, amount_e4: int) -> int:
        comm = (amount_e4 * self._commission_bp) // 10_000
        tax = (amount_e4 * self._stamp_tax_bp) // 10_000 if side == "SELL" else 0
        return comm + tax

    def _reserved_buy_e4(self, account: str) -> int:
        total = 0
        for o in self._orders.values():
            if not o.is_terminal and o.account == account and o.side == "BUY":
                rem = o.qty - o.filled_qty
                amt = rem * o.price_e4
                total += amt + self._fee_e4("BUY", amt)
        return total

    def _reserved_sell_qty(self, account: str, symbol: str) -> int:
        return sum(
            o.qty - o.filled_qty
            for o in self._orders.values()
            if not o.is_terminal and o.account == account and o.symbol == symbol and o.side == "SELL"
        )

    async def on_quote(self, quote: QuoteView) -> list[OrderView]:
        """Feed a live L1 quote and match any resting paper limit orders for ``quote.symbol``."""
        self._maybe_rollover()
        self._quotes[quote.symbol] = quote
        filled_now: list[OrderView] = []
        for uid, o in sorted(self._orders.items()):
            if o.is_terminal or o.symbol != quote.symbol:
                continue
            exec_px = self._match_price_e4(o, quote)
            if exec_px is None:
                continue
            filled = await self._execute_fill(uid, exec_px)
            filled_now.append(filled)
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

    async def _execute_fill(self, order_uid: int, fill_px_e4: int) -> OrderView:
        o = self._orders[order_uid]
        now_us = self._now_us_fn()
        amt = fill_px_e4 * o.qty
        fee = self._fee_e4(o.side, amt)
        pos = self._pos.setdefault((o.account, o.symbol), _SimPos())
        if o.side == "BUY":
            self._cash[o.account] -= amt + fee
            pos.total_qty += o.qty
            pos.cost_e4 += amt + fee  # T+1: sellable unchanged today
        else:
            self._cash[o.account] += amt - fee
            old_t = pos.total_qty
            pos.total_qty -= o.qty
            pos.sellable_qty -= o.qty
            if pos.total_qty <= 0:
                pos.cost_e4 = 0
            elif old_t > 0:
                pos.cost_e4 -= (pos.cost_e4 * o.qty) // old_t
        o.state = "FILLED"
        o.filled_qty = o.qty
        o.filled_amount_e4 = amt
        o.updated_us = now_us
        filled = o.to_view()
        if self._on_order_cb is not None:
            r = self._on_order_cb(filled)
            if r is not None:
                await r
        return filled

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
        self._maybe_rollover()
        if not self._live:
            raise NotLive("paper broker is not live")
        if account not in self._cash:
            raise OrderRejected("E_FORBIDDEN", f"unknown paper account {account}")
        if isinstance(qty, bool) or qty <= 0:
            raise OrderRejected("E_INVALID_PARAM", "qty must be positive")
        try:
            price_e4 = _money.yuan_to_e4(price)
        except ValueError as exc:
            raise OrderRejected("E_INVALID_PARAM", str(exc)) from None
        c = cid or uuid.uuid4().hex
        if c in self._by_cid:
            return self._orders[self._by_cid[c]].ref

        amt = price_e4 * qty
        fee = self._fee_e4(side, amt)
        if side == "BUY":
            free_cash = self._cash[account] - self._reserved_buy_e4(account)
            if free_cash < amt + fee:
                raise OrderRejected("E_ALLOC_CASH", "insufficient paper cash")
        else:
            p = self._pos.get((account, symbol))
            free_sell = (p.sellable_qty if p is not None else 0) - self._reserved_sell_qty(account, symbol)
            if free_sell < qty:
                raise OrderRejected("E_ALLOC_QTY", "insufficient paper sellable qty")

        now_us = self._now_us_fn()
        uid = self._next_uid
        self._next_uid += 1
        sim_ord = _SimOrder(
            order_uid=uid,
            account=account,
            cid=c,
            symbol=symbol,
            side=side,
            qty=qty,
            price_e4=price_e4,
            state="ACCEPTED",
            broker_order_id=f"paper-{uid}",
            created_us=now_us,
            updated_us=now_us,
        )
        self._orders[uid] = sim_ord
        self._by_cid[c] = uid
        # Attempt immediate match if we already have an L1 quote for symbol
        q = self._quotes.get(symbol)
        if q is not None:
            exec_px = self._match_price_e4(sim_ord, q)
            if exec_px is not None:
                await self._execute_fill(uid, exec_px)
        return sim_ord.ref

    async def cancel(self, ref: OrderRef) -> None:
        o = self._orders.get(ref.order_uid)
        if o is None or o.is_terminal:
            return
        o.state = "CANCELLED"
        o.updated_us = self._now_us_fn()

    async def open_orders(self, account: str | None = None) -> list[OrderView]:
        return [
            o.to_view()
            for o in sorted(self._orders.values(), key=lambda x: x.order_uid)
            if not o.is_terminal and (account is None or o.account == account)
        ]

    async def positions(self, account: str) -> list[PositionView]:
        self._maybe_rollover()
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

    async def asset(self, account: str) -> AssetView:
        cash = self._cash.get(account, 0)
        res_buy = self._reserved_buy_e4(account)
        return AssetView(
            account=account,
            cash=_money.e4_to_yuan(cash),
            reserved_cash=_money.e4_to_yuan(res_buy),
            free_cash=_money.e4_to_yuan(cash - res_buy),
            ready=True,
            ts_us=self._now_us_fn(),
        )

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
        exch = symbol.split(".")[-1] if "." in symbol else "SH"
        return InstrumentView(symbol=symbol, exchange=exch, price_tick=0.01)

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
