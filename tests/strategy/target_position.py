"""Test-only strategy without any grid: holds a fixed amount of money in one symbol, bought or sold at one price.

It exists to show that ``strategies._common`` serves a strategy that knows nothing about grids.
"""

from __future__ import annotations

import uuid
from fractions import Fraction
from typing import Any

from qgw_strategy.api import Context, OrderView, Params, QuoteView, Side, StartSnapshot, Strategy
from strategies._common.desk import Desk, Fill, Round
from strategies._common.exright import ExRightStatus, ExRightTracker, MergeAck
from strategies._common.ticks import LOT, exact, floor_lot, order_ticks, to_yuan

STATE_KEY = "target"


class TargetPosition(Strategy):
    class Params(Params):
        account: str
        symbol: str
        target_yuan: float
        price: float
        merge_ack_day: str = ""
        merge_ack_qty: int | None = None

    async def on_start(self, ctx: Context, snapshot: StartSnapshot) -> None:
        self.params: TargetPosition.Params = ctx.params
        p = self.params
        own = ctx.state.get(STATE_KEY)
        if own is None:
            own = {"v": 1, "run": uuid.uuid4().hex[:8], "price": list(exact(p.price).as_integer_ratio()), "net": {}}
            ctx.state.set(STATE_KEY, own)
        self.own: dict[str, Any] = own
        self.quote: QuoteView | None = None
        self.exright = ExRightTracker(ctx.state)
        self.desk = Desk(
            ctx,
            account=p.account,
            symbol=p.symbol,
            prefix=f"tp-{own['run']}",
            on_fill=lambda fill: self._on_fill(ctx, fill),
            on_drift=lambda shares, day: self._on_drift(p.symbol, shares, day),
        )
        self.round = Round(False)
        self.status: ExRightStatus | None = None
        await ctx.broker.subscribe([p.symbol])

    async def on_quote(self, ctx: Context, quote: QuoteView) -> None:
        self.quote = quote
        await self.step(ctx)

    async def on_order(self, ctx: Context, order: OrderView) -> None:
        await self.step(ctx)

    async def on_resync(self, ctx: Context, account: str, next_seq: int, reason: str) -> None:
        await self.step(ctx)

    @property
    def price(self) -> Fraction:
        return Fraction(*self.own["price"])

    def _on_fill(self, ctx: Context, fill: Fill) -> None:
        """Books shares under the purpose they were ordered for, to prove that the binding comes back."""
        purpose, signed = fill.binding["purpose"], fill.qty if fill.side == "BUY" else -fill.qty
        self.own = {**self.own, "net": {**self.own["net"], purpose: self.own["net"].get(purpose, 0) + signed}}
        ctx.state.set(STATE_KEY, self.own)

    def _on_drift(self, symbol: str, shares: int, day: str) -> None:
        self.exright.absorb(symbol, shares, day)

    async def step(self, ctx: Context) -> None:
        p, desk = self.params, self.desk
        self.round = await desk.reconcile()
        instrument = await ctx.broker.instrument(p.symbol)
        if not self.round.ready or self.round.snapshot is None or self.quote is None or not instrument.price_tick:
            return
        self.status = await self.exright.check(
            ctx.broker,
            p.symbol,
            quote=self.quote,
            tick=instrument.price_tick,
            snapshot=self.round.snapshot,
            book_qty=desk.book_qty,
            ack=MergeAck(p.merge_ack_day, p.merge_ack_qty),
        )
        if self.status.ratio is not None:
            self.own = {**self.own, "price": list((self.price * self.status.ratio).as_integer_ratio())}
            ctx.state.set(STATE_KEY, self.own)
            self.exright.mark_applied(p.symbol, self.status.ratio)
            self.status = self.exright.status(p.symbol, ctx.broker.trading_day())
        ctx.state.save()
        if self.status.trading == "wait":
            await desk.cancel_all()
            return

        # Shares that are due but not in the ledger yet are already owned.
        missing = floor_lot(exact(p.target_yuan) / self.price) - desk.book_qty - (self.status.pending_shares or 0)
        side: Side = "BUY" if missing > 0 else "SELL"
        for order in desk.orders:
            if order.side != side or abs(missing) < LOT:
                await desk.cancel(order.cid)
        if desk.orders or abs(missing) < LOT or (side == "BUY" and self.status.trading == "no_buy"):
            return
        await desk.place(
            side,
            floor_lot(abs(missing)),
            to_yuan(order_ticks(side, self.price, instrument.price_tick), instrument.price_tick),
            tick=instrument.price_tick,
            instrument=instrument,
            last_price=self.quote.last_price,
            binding={"purpose": "enter" if side == "BUY" else "exit"},
        )
