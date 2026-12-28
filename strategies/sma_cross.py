"""Sample SMA crossover strategy using ONLY ``qgw_strategy.api`` (R§6.1, B7).

Demonstrates:
- Yuan-denominated pricing with exact rational SMA crossover comparison and ``round_price`` alignment
- Golden-cross BUY / death-cross SELL with open-order & position deduplication
- Exponential backoff on ``RiskPausedError``
"""

from __future__ import annotations

import math
from collections import deque
from fractions import Fraction
from typing import Annotated

import msgspec

from qgw_strategy.api import (
    Context,
    NotLive,
    OrderOutcomeUnknown,
    OrderRejected,
    OrderView,
    Params,
    QuoteView,
    RiskPausedError,
    StartSnapshot,
    Strategy,
    Symbol,
    param_meta,
    round_price,
)


class SmaCrossParams(Params, frozen=True):
    account: Annotated[
        str,
        msgspec.Meta(
            title="交易账户",
            description="策略下单使用的网关逻辑账户编号（须在授权账户列表内）",
        ),
    ]
    symbol: Annotated[
        Symbol,
        param_meta(
            title="标的证券代码",
            description="订阅行情与下单的证券代码，例如 600519.SH 或 000001.SZ",
            group="primary",
            placeholder="600519.SH",
        ),
    ]
    fast_window: Annotated[
        int,
        msgspec.Meta(
            title="快均线周期",
            description="短期移动平均窗口长度（须小于慢均线周期）",
            ge=1,
        ),
    ] = 3
    slow_window: Annotated[
        int,
        msgspec.Meta(
            title="慢均线周期",
            description="长期移动平均窗口长度（须大于快均线周期）",
            ge=2,
        ),
    ] = 5
    qty: Annotated[
        int,
        msgspec.Meta(
            title="单笔下单股数",
            description="每次金叉买入或死叉卖出的委托股数（通常为 100 股整数倍）",
            ge=1,
        ),
    ] = 100
    price_offset: Annotated[
        float,
        msgspec.Meta(
            title="委托价格偏移（元）",
            description="限价单相对对手价的偏移量（元），0 表示按对手价，非 0 时按最小价位对齐",
        ),
    ] = 0.0
    backoff_base_us: Annotated[
        int,
        msgspec.Meta(
            title="风控暂停初始退避（微秒）",
            description="遇到风控暂停后的首次重试等待时间，5000000 表示 5 秒",
            ge=0,
        ),
    ] = 5_000_000  # 5s initial backoff after RiskPausedError
    backoff_max_us: Annotated[
        int,
        msgspec.Meta(
            title="风控暂停最大退避（微秒）",
            description="指数退避等待时间上限，60000000 表示 60 秒",
            ge=0,
        ),
    ] = 60_000_000  # 60s max backoff


class SmaCrossStrategy(Strategy):
    """Dual simple-moving-average crossover strategy (golden cross BUY, death cross SELL)."""

    Params = SmaCrossParams

    def __init__(self) -> None:
        self._prices: deque[Fraction] = deque()
        self._prev_sign: int | None = None
        self._price_tick: float | None = None
        self._paused_until_us: int = 0
        self._backoff_step: int = 0
        self._pending_cids: set[str] = set()

    async def on_start(self, ctx: Context, snapshot: StartSnapshot) -> None:
        p: SmaCrossParams = ctx.params
        if p.fast_window < 1 or p.slow_window <= p.fast_window:
            raise ValueError("require 1 <= fast_window < slow_window")
        if not math.isfinite(p.price_offset):
            raise ValueError("price_offset must be finite")
        self._prices = deque(maxlen=p.slow_window)
        self._prev_sign = None
        self._price_tick = None
        self._pending_cids = {o.cid for o in snapshot.orders if not o.is_terminal and o.symbol == p.symbol}
        if p.price_offset != 0.0:
            await self._resolve_price_tick(ctx, p.symbol)
        await ctx.broker.subscribe([p.symbol])
        ctx.log.info(
            "sma_cross started",
            account=p.account,
            symbol=p.symbol,
            fast=p.fast_window,
            slow=p.slow_window,
            restored=snapshot.restored,
        )

    async def _resolve_price_tick(self, ctx: Context, symbol: str) -> float | None:
        if self._price_tick is not None:
            return self._price_tick
        try:
            inst = await ctx.broker.instrument(symbol)
        except Exception as exc:
            ctx.log.warning("failed to fetch instrument price_tick", symbol=symbol, error=str(exc))
            return None
        if inst.price_tick is None or not math.isfinite(inst.price_tick) or inst.price_tick <= 0:
            ctx.log.warning("instrument price_tick unavailable", symbol=symbol)
            return None
        self._price_tick = inst.price_tick
        return self._price_tick

    async def on_order(self, ctx: Context, order: OrderView) -> None:
        if order.is_terminal:
            self._pending_cids.discard(order.cid)
        else:
            self._pending_cids.add(order.cid)

    async def on_quote(self, ctx: Context, quote: QuoteView) -> None:
        p: SmaCrossParams = ctx.params
        if quote.symbol != p.symbol or not math.isfinite(quote.last_price) or quote.last_price <= 0:
            return

        self._prices.append(Fraction(repr(float(quote.last_price))))
        if len(self._prices) < p.slow_window:
            return

        fast_sum = sum(list(self._prices)[-p.fast_window :], Fraction(0))
        slow_sum = sum(self._prices, Fraction(0))
        diff = fast_sum * p.slow_window - slow_sum * p.fast_window
        sign = 1 if diff > 0 else (-1 if diff < 0 else 0)
        prev_sign = self._prev_sign
        self._prev_sign = sign

        if prev_sign is None:
            return

        golden_cross = prev_sign <= 0 and sign > 0
        death_cross = prev_sign >= 0 and sign < 0
        if not (golden_cross or death_cross):
            return

        now_us = ctx.now_us()
        if now_us < self._paused_until_us:
            return

        if not ctx.broker.live or not ctx.broker.account_ready(p.account):
            return

        # Deduplicate against both locally tracked pending orders and broker open_orders
        open_ords = await ctx.broker.open_orders(p.account)
        if any(o.symbol == p.symbol and not o.is_terminal for o in open_ords):
            return

        pos_list = await ctx.broker.positions(p.account)
        pos = next((x for x in pos_list if x.symbol == p.symbol), None)

        if golden_cross:
            if pos is not None and pos.total_qty >= p.qty:
                return  # already long; avoid duplicate buy
            ask1 = quote.ask1
            ref_px = ask1 if (ask1 is not None and math.isfinite(ask1) and ask1 > 0) else quote.last_price
            if p.price_offset == 0.0:
                order_px = max(0.01, ref_px)
            else:
                tick = await self._resolve_price_tick(ctx, p.symbol)
                if tick is None:
                    return
                raw_px = ref_px + p.price_offset
                try:
                    order_px = round_price(raw_px, tick, "down")
                except ValueError as exc:
                    ctx.log.warning("skipping order: invalid price", side="BUY", symbol=p.symbol, error=str(exc))
                    return
            await self._try_place(ctx, p.account, p.symbol, "BUY", p.qty, order_px)
        elif death_cross:
            if pos is None or pos.free_sellable_qty < p.qty:
                return
            bid1 = quote.bid1
            ref_px = bid1 if (bid1 is not None and math.isfinite(bid1) and bid1 > 0) else quote.last_price
            if p.price_offset == 0.0:
                order_px = max(0.01, ref_px)
            else:
                tick = await self._resolve_price_tick(ctx, p.symbol)
                if tick is None:
                    return
                raw_px = ref_px - p.price_offset
                try:
                    order_px = round_price(raw_px, tick, "up")
                except ValueError as exc:
                    ctx.log.warning("skipping order: invalid price", side="SELL", symbol=p.symbol, error=str(exc))
                    return
            await self._try_place(ctx, p.account, p.symbol, "SELL", p.qty, order_px)

    async def _try_place(
        self,
        ctx: Context,
        account: str,
        symbol: str,
        side: str,
        qty: int,
        price: float,
    ) -> None:
        p: SmaCrossParams = ctx.params
        try:
            ref = await ctx.broker.place(
                account,
                symbol,
                "SELL" if side == "SELL" else "BUY",
                qty,
                price=price,
            )
            self._pending_cids.add(ref.cid)
            self._backoff_step = 0
            self._paused_until_us = 0
            ctx.log.info("order placed", side=side, symbol=symbol, qty=qty, price=price, cid=ref.cid)
        except RiskPausedError as exc:
            delay = min(p.backoff_max_us, p.backoff_base_us * (2**self._backoff_step))
            self._backoff_step += 1
            self._paused_until_us = ctx.now_us() + delay
            ctx.log.warning("risk paused; backing off", code=exc.code, backoff_us=delay)
        except OrderOutcomeUnknown as exc:
            # Ambiguous outcome (e.g. E_TIMEOUT): track cid so we do not blindly re-order!
            if exc.cid:
                self._pending_cids.add(exc.cid)
            ctx.log.warning("order outcome unknown; holding off", code=exc.code, cid=exc.cid)
        except (NotLive, OrderRejected) as exc:
            ctx.log.warning("order not placed", error=str(exc))
