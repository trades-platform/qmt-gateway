"""Deterministic offline ``FakeBroker``, live-quote in-process ``PaperBroker``, and state stores (R§6.1, B7).

Depends ONLY on ``qgw_strategy.api`` (and ``config``) + stdlib — zero ``qmt_gateway`` imports.
"""

from __future__ import annotations

import datetime
import json
import os
import sys
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from qgw_strategy.api import (
    MAX_BARS_BATCH_SYMBOLS,
    AssetView,
    Bar,
    BrokerAdapter,
    Context,
    ExecRequest,
    InstrumentView,
    MarketPhase,
    NotLive,
    OrderRef,
    OrderRejected,
    OrderView,
    ParentOrderView,
    ParentRef,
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
from qgw_strategy.exec.engine import ExecConfig, ExecutionManager, OnParentCallback
from qgw_strategy.exec.rules import default_tick_e4_for_symbol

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


class FakeBroker(BrokerAdapter):
    """Deterministic in-memory broker for QMT-free strategy unit tests (R§6.1)."""

    def __init__(
        self,
        *,
        accounts: Sequence[str] = ("acc_sim",),
        initial_cash_e4: int = 1_000_000_000,
        commission_bp: int = 3,
        stamp_tax_bp: int = 5,
        auto_fill: bool = True,
        defer_cancel: bool = False,
        now_us: int = 1_766_370_000_000_000,
    ) -> None:
        self._accounts = tuple(accounts)
        self._live = True
        self._now_us = now_us
        self._auto_fill = auto_fill
        self._defer_cancel = defer_cancel
        self._commission_bp = commission_bp
        self._stamp_tax_bp = stamp_tax_bp
        self._next_uid = 1
        self._cash: dict[str, int] = {a: initial_cash_e4 for a in self._accounts}
        self._pos: dict[tuple[str, str], _SimPos] = {}
        self._orders: dict[int, OrderView] = {}
        self._by_cid: dict[str, int] = {}
        self._quotes: dict[str, QuoteView] = {}
        self._bars: dict[tuple[str, str], list[Bar]] = {}
        self._instruments: dict[str, InstrumentView] = {}
        self._subscribed: set[str] = set()
        self._ready: dict[str, bool] = {a: True for a in self._accounts}
        self.inject_error: Exception | None = None
        self.inject_cancel_error: Exception | None = None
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

    def set_position(self, account: str, symbol: str, *, total_qty: int, sellable_qty: int, cost_e4: int = 0) -> None:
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
        price_e4: int,
        *,
        cid: str | None = None,
    ) -> OrderRef:
        if not self._live:
            raise NotLive("broker is not live")
        if self.inject_error is not None:
            raise self.inject_error
        if account not in self._cash:
            raise OrderRejected("E_FORBIDDEN", f"unknown account {account}")
        if qty <= 0 or price_e4 <= 0:
            raise OrderRejected("E_INVALID_PARAM", "qty and price_e4 must be positive")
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
        ov = OrderView(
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
        self._orders[uid] = ov
        self._by_cid[c] = uid
        self.placed_orders.append(ov)

        if self._auto_fill:
            await self.fill_order(uid, fill_price_e4=price_e4)
        return ov.ref

    def _apply_fill_delta(self, o: OrderView, delta_qty: int, fill_price_e4: int) -> int:
        if delta_qty <= 0:
            return 0
        amt = fill_price_e4 * delta_qty
        fee = self._fee_e4(o.side, amt)
        pos = self._pos.setdefault((o.account, o.symbol), _SimPos())
        if o.side == "BUY":
            self._cash[o.account] -= amt + fee
            pos.total_qty += delta_qty
            pos.cost_e4 += amt + fee  # T+1: sellable unchanged until rollover
        else:
            self._cash[o.account] += amt - fee
            old_total = pos.total_qty
            pos.total_qty -= delta_qty
            pos.sellable_qty -= delta_qty
            if pos.total_qty <= 0:
                pos.cost_e4 = 0
            elif old_total > 0:
                pos.cost_e4 -= (pos.cost_e4 * delta_qty) // old_total
        return amt

    async def _emit_order(self, ov: OrderView) -> None:
        if self.on_order_cb is not None:
            r = self.on_order_cb(ov)
            if r is not None:
                await r

    async def fill_order(self, order_uid: int, *, fill_price_e4: int | None = None) -> OrderView:
        o = self._orders[order_uid]
        if o.is_terminal:
            return o
        px = fill_price_e4 if fill_price_e4 is not None else o.price_e4
        delta = max(0, o.qty - o.filled_qty)
        add_amt = self._apply_fill_delta(o, delta, px)
        filled = OrderView(
            order_uid=o.order_uid,
            account=o.account,
            cid=o.cid,
            symbol=o.symbol,
            side=o.side,
            qty=o.qty,
            price_e4=o.price_e4,
            state="FILLED",
            filled_qty=o.qty,
            filled_amount_e4=o.filled_amount_e4 + add_amt,
            unproven_qty=0,
            broker_order_id=o.broker_order_id,
            created_us=o.created_us,
            updated_us=self._now_us,
        )
        self._orders[order_uid] = filled
        await self._emit_order(filled)
        return filled

    async def partial_fill(
        self,
        order_uid: int,
        fill_qty: int,
        *,
        fill_price_e4: int | None = None,
        unproven_qty: int = 0,
    ) -> OrderView:
        """Apply an incremental fill to an open order and emit ``PARTIALLY_FILLED`` or ``FILLED``."""
        o = self._orders[order_uid]
        if o.is_terminal:
            return o
        rem = max(0, o.qty - o.filled_qty)
        delta = min(max(0, fill_qty), rem)
        px = fill_price_e4 if fill_price_e4 is not None else o.price_e4
        add_amt = self._apply_fill_delta(o, delta, px)
        new_filled = o.filled_qty + delta
        new_state = "FILLED" if new_filled >= o.qty else "PARTIALLY_FILLED"
        updated = OrderView(
            order_uid=o.order_uid,
            account=o.account,
            cid=o.cid,
            symbol=o.symbol,
            side=o.side,
            qty=o.qty,
            price_e4=o.price_e4,
            state=new_state,
            filled_qty=new_filled,
            filled_amount_e4=o.filled_amount_e4 + add_amt,
            unproven_qty=0 if new_state == "FILLED" else unproven_qty,
            broker_order_id=o.broker_order_id,
            created_us=o.created_us,
            updated_us=self._now_us,
        )
        self._orders[order_uid] = updated
        await self._emit_order(updated)
        return updated

    async def complete_cancel(
        self,
        order_uid: int,
        *,
        extra_fill_qty: int = 0,
        fill_price_e4: int | None = None,
        unproven_qty: int = 0,
    ) -> OrderView:
        """Finalize a ``CANCEL_PENDING`` order (optionally with a race fill during cancel and/or ``unproven_qty``)."""
        o = self._orders[order_uid]
        rem = max(0, o.qty - o.filled_qty)
        delta = min(max(0, extra_fill_qty), rem)
        px = fill_price_e4 if fill_price_e4 is not None else o.price_e4
        add_amt = self._apply_fill_delta(o, delta, px)
        new_filled = o.filled_qty + delta
        new_state = "FILLED" if new_filled >= o.qty else "CANCELLED"
        updated = OrderView(
            order_uid=o.order_uid,
            account=o.account,
            cid=o.cid,
            symbol=o.symbol,
            side=o.side,
            qty=o.qty,
            price_e4=o.price_e4,
            state=new_state,
            filled_qty=new_filled,
            filled_amount_e4=o.filled_amount_e4 + add_amt,
            unproven_qty=0 if new_state == "FILLED" else unproven_qty,
            broker_order_id=o.broker_order_id,
            created_us=o.created_us,
            updated_us=self._now_us,
        )
        self._orders[order_uid] = updated
        await self._emit_order(updated)
        return updated

    async def settle_unproven(
        self,
        order_uid: int,
        *,
        extra_fill_qty: int = 0,
        fill_price_e4: int | None = None,
    ) -> OrderView:
        """Resolve a terminal order's ``unproven_qty`` to 0 (optionally reporting late fill shares)."""
        return await self.complete_cancel(
            order_uid,
            extra_fill_qty=extra_fill_qty,
            fill_price_e4=fill_price_e4,
            unproven_qty=0,
        )

    async def external_cancel(self, order_uid: int, *, unproven_qty: int = 0) -> OrderView:
        """Simulate a broker/gateway-initiated cancel NOT requested by ``ExecutionManager``."""
        return await self.complete_cancel(order_uid, unproven_qty=unproven_qty)

    async def cancel(self, ref: OrderRef) -> None:
        if not self._live:
            raise NotLive("broker is not live")
        if self.inject_cancel_error is not None:
            raise self.inject_cancel_error
        o = self._orders.get(ref.order_uid)
        if o is None or o.is_terminal:
            return
        self.cancelled_uids.append(o.order_uid)
        next_state = "CANCEL_PENDING" if self._defer_cancel else "CANCELLED"
        updated = OrderView(
            order_uid=o.order_uid,
            account=o.account,
            cid=o.cid,
            symbol=o.symbol,
            side=o.side,
            qty=o.qty,
            price_e4=o.price_e4,
            state=next_state,
            filled_qty=o.filled_qty,
            filled_amount_e4=o.filled_amount_e4,
            unproven_qty=o.unproven_qty,
            broker_order_id=o.broker_order_id,
            created_us=o.created_us,
            updated_us=self._now_us,
        )
        self._orders[o.order_uid] = updated
        await self._emit_order(updated)

    async def open_orders(self, account: str | None = None) -> list[OrderView]:
        return [
            o
            for o in sorted(self._orders.values(), key=lambda x: x.order_uid)
            if not o.is_terminal and (account is None or o.account == account)
        ]

    async def query_orders_by_cids(self, cids: Sequence[str]) -> list[OrderView]:
        """Return orders of any state (open or terminal) matching ``cids``."""
        out: list[OrderView] = []
        for cid in cids:
            uid = self._by_cid.get(cid)
            if uid is not None and uid in self._orders:
                out.append(self._orders[uid])
        return out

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
                    cost_e4=p.cost_e4,
                    cost_price_e4=(p.cost_e4 // p.total_qty) if p.total_qty > 0 else None,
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
            cash_e4=cash,
            reserved_cash_e4=res_buy,
            free_cash_e4=cash - res_buy,
            ready=self._ready.get(account, True),
            ts_us=self._now_us,
        )

    async def bars(self, symbol: str, period: str, count: int) -> list[Bar]:
        rows = self._bars.get((symbol, period), [])
        return list(rows[-count:]) if count > 0 else list(rows)

    async def bars_batch(self, symbols: Sequence[str], period: str, count: int) -> dict[str, list[Bar]]:
        if len(symbols) > MAX_BARS_BATCH_SYMBOLS:
            raise ValueError(f"bars_batch supports at most {MAX_BARS_BATCH_SYMBOLS} symbols")
        return {sym: await self.bars(sym, period, count) for sym in symbols}

    async def instrument(self, symbol: str) -> InstrumentView:
        if symbol in self._instruments:
            return self._instruments[symbol]
        exch = symbol.split(".")[-1] if "." in symbol else "SH"
        return InstrumentView(symbol=symbol, exchange=exch, price_tick_e4=default_tick_e4_for_symbol(symbol))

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

    Matches limit orders against live L1 ``bid1``/``ask1`` (falling back to ``last_price_e4`` when L1 book is
    absent), enforcing T+1, fees, and limit-up (no ask1 -> no fill) / limit-down (no bid1 -> no fill).
    NEVER sends any order or cancel to the real Gateway!
    """

    def __init__(
        self,
        *,
        accounts: Sequence[str],
        initial_cash_e4: int = 1_000_000_000,
        subscribe_fn: Callable[[Sequence[str]], Awaitable[None]] | None = None,
        unsubscribe_fn: Callable[[Sequence[str]], Awaitable[None]] | None = None,
        bars_batch_fn: Callable[[Sequence[str], str, int], Awaitable[dict[str, list[Bar]]]] | None = None,
        instrument_fn: Callable[[str], Awaitable[InstrumentView]] | None = None,
        now_us_fn: Callable[[], int] | None = None,
        trading_day_fn: Callable[[], str] | None = None,
        on_order_cb: Callable[[OrderView], Awaitable[None] | None] | None = None,
        commission_bp: int = 3,
        stamp_tax_bp: int = 5,
    ) -> None:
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
        self._orders: dict[int, OrderView] = {}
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
    def _match_price_e4(o: OrderView, q: QuoteView) -> int | None:
        if o.side == "BUY":
            # Limit-up (ask1 absent/0 while bid1 present) -> no sellers, cannot fill (§6.1)
            if q.ask1_e4 is not None:
                if q.ask1_e4 <= 0:
                    return None
                return q.ask1_e4 if o.price_e4 >= q.ask1_e4 else None
            if q.bid1_e4 is not None and q.bid1_e4 > 0:
                return None  # bid1 exists but ask1 is None -> limit-up
            return q.last_price_e4 if (q.last_price_e4 > 0 and o.price_e4 >= q.last_price_e4) else None
        else:
            if q.bid1_e4 is not None:
                if q.bid1_e4 <= 0:
                    return None
                return q.bid1_e4 if o.price_e4 <= q.bid1_e4 else None
            if q.ask1_e4 is not None and q.ask1_e4 > 0:
                return None  # ask1 exists but bid1 is None -> limit-down
            return q.last_price_e4 if (q.last_price_e4 > 0 and o.price_e4 <= q.last_price_e4) else None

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
        filled = OrderView(
            order_uid=o.order_uid,
            account=o.account,
            cid=o.cid,
            symbol=o.symbol,
            side=o.side,
            qty=o.qty,
            price_e4=o.price_e4,
            state="FILLED",
            filled_qty=o.qty,
            filled_amount_e4=amt,
            broker_order_id=o.broker_order_id,
            created_us=o.created_us,
            updated_us=now_us,
        )
        self._orders[order_uid] = filled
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
        price_e4: int,
        *,
        cid: str | None = None,
    ) -> OrderRef:
        self._maybe_rollover()
        if not self._live:
            raise NotLive("paper broker is not live")
        if account not in self._cash:
            raise OrderRejected("E_FORBIDDEN", f"unknown paper account {account}")
        if qty <= 0 or price_e4 <= 0:
            raise OrderRejected("E_INVALID_PARAM", "qty and price_e4 must be positive")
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
        ov = OrderView(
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
        self._orders[uid] = ov
        self._by_cid[c] = uid
        # Attempt immediate match if we already have an L1 quote for symbol
        q = self._quotes.get(symbol)
        if q is not None:
            exec_px = self._match_price_e4(ov, q)
            if exec_px is not None:
                await self._execute_fill(uid, exec_px)
        return ov.ref

    async def cancel(self, ref: OrderRef) -> None:
        o = self._orders.get(ref.order_uid)
        if o is None or o.is_terminal:
            return
        cancelled = OrderView(
            order_uid=o.order_uid,
            account=o.account,
            cid=o.cid,
            symbol=o.symbol,
            side=o.side,
            qty=o.qty,
            price_e4=o.price_e4,
            state="CANCELLED",
            filled_qty=o.filled_qty,
            filled_amount_e4=o.filled_amount_e4,
            broker_order_id=o.broker_order_id,
            created_us=o.created_us,
            updated_us=self._now_us_fn(),
        )
        self._orders[o.order_uid] = cancelled
        if self._on_order_cb is not None:
            r = self._on_order_cb(cancelled)
            if r is not None:
                await r

    async def open_orders(self, account: str | None = None) -> list[OrderView]:
        return [
            o
            for o in sorted(self._orders.values(), key=lambda x: x.order_uid)
            if not o.is_terminal and (account is None or o.account == account)
        ]

    async def query_orders_by_cids(self, cids: Sequence[str]) -> list[OrderView]:
        """Return paper orders of any state (open or terminal) matching ``cids``."""
        out: list[OrderView] = []
        for cid in cids:
            uid = self._by_cid.get(cid)
            if uid is not None and uid in self._orders:
                out.append(self._orders[uid])
        return out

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
                    cost_e4=p.cost_e4,
                    cost_price_e4=(p.cost_e4 // p.total_qty) if p.total_qty > 0 else None,
                )
            )
        return out

    async def asset(self, account: str) -> AssetView:
        cash = self._cash.get(account, 0)
        res_buy = self._reserved_buy_e4(account)
        return AssetView(
            account=account,
            cash_e4=cash,
            reserved_cash_e4=res_buy,
            free_cash_e4=cash - res_buy,
            ready=True,
            ts_us=self._now_us_fn(),
        )

    async def bars(self, symbol: str, period: str, count: int) -> list[Bar]:
        res = await self.bars_batch([symbol], period, count)
        return res.get(symbol, [])

    async def bars_batch(self, symbols: Sequence[str], period: str, count: int) -> dict[str, list[Bar]]:
        if len(symbols) > MAX_BARS_BATCH_SYMBOLS:
            raise ValueError(f"bars_batch supports at most {MAX_BARS_BATCH_SYMBOLS} symbols")
        if self._bars_batch_fn is None:
            return {s: [] for s in symbols}
        return await self._bars_batch_fn(symbols, period, count)

    async def instrument(self, symbol: str) -> InstrumentView:
        if self._instrument_fn is not None:
            return await self._instrument_fn(symbol)
        exch = symbol.split(".")[-1] if "." in symbol else "SH"
        return InstrumentView(symbol=symbol, exchange=exch, price_tick_e4=default_tick_e4_for_symbol(symbol))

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

    __test__ = False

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
    exec_config: ExecConfig | None = None
    on_parent_cb: OnParentCallback | None = None
    exec_manager: ExecutionManager | None = None

    def __post_init__(self) -> None:
        if self.exec_manager is None:
            self.exec_manager = ExecutionManager(
                broker=self.broker,
                config=self.exec_config,
                now_us_fn=self.now_us,
                market_phase_fn=self.market_phase,
                log=self.log,
                on_parent_cb=self.on_parent_cb,
                query_orders_by_cids_fn=self.broker.query_orders_by_cids,
            )
            prev_cb = self.broker.on_order_cb
            mgr = self.exec_manager

            async def _chained_order_cb(ov: OrderView) -> None:
                await mgr.on_order(ov)
                if prev_cb is not None:
                    r = prev_cb(ov)
                    if r is not None:
                        await r

            self.broker.on_order_cb = _chained_order_cb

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

    async def execute(self, req: ExecRequest) -> ParentRef:
        assert self.exec_manager is not None
        return await self.exec_manager.execute(req)

    async def cancel_parent(self, ref: ParentRef, reason: str = "strategy") -> None:
        assert self.exec_manager is not None
        await self.exec_manager.cancel_parent(ref, reason=reason)

    def parents(self, *, active_only: bool = True) -> tuple[ParentOrderView, ...]:
        assert self.exec_manager is not None
        return self.exec_manager.parents(active_only=active_only)


def make_test_context(
    strategy_id: str,
    params: Any,
    broker: FakeBroker,
    *,
    mode: StrategyMode = "live",
    exec_config: ExecConfig | None = None,
    on_parent_cb: OnParentCallback | None = None,
) -> Context:
    return TestContext(
        strategy_id=strategy_id,
        params=params,
        broker=broker,
        mode=mode,
        accounts=broker._accounts,
        exec_config=exec_config,
        on_parent_cb=on_parent_cb,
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
