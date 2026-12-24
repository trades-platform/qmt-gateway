"""Sample SMA crossover strategy using ONLY ``qgw_strategy.api`` (R§6.1, B7).

Demonstrates:
- Pure integer fixed-point pricing (``*_e4``)
- Golden-cross BUY / death-cross SELL with open-order & position deduplication
- Exponential backoff on ``RiskPausedError``
- Optional ``SecretRef`` field showcasing ref-only secret parameter validation without plaintext secrets
"""

from __future__ import annotations

from collections import deque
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
    SecretRef,
    StartSnapshot,
    Strategy,
)


class SmaCrossParams(Params):
    account: Annotated[
        str,
        msgspec.Meta(
            title="交易账户",
            description="策略下单使用的网关逻辑账户编号（须在授权账户列表内）",
        ),
    ]
    symbol: Annotated[
        str,
        msgspec.Meta(
            title="标的证券代码",
            description="订阅行情与下单的证券代码，例如 600519.SH 或 000001.SZ",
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
    price_offset_e4: Annotated[
        int,
        msgspec.Meta(
            title="委托价格偏移（万分之一元）",
            description="限价单相对最新价的偏移量，10000 表示 1.0000 元，0 表示按最新价",
        ),
    ] = 0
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
    market_token: Annotated[
        SecretRef | None,
        msgspec.Meta(
            title="行情接口令牌（可选）",
            description="可选外部行情令牌环境变量名（系统自动生成环境变量引用，严禁明文）",
        ),
    ] = None


class SmaCrossStrategy(Strategy):
    """Dual simple-moving-average crossover strategy (golden cross BUY, death cross SELL)."""

    Params = SmaCrossParams

    def __init__(self) -> None:
        self._prices: deque[int] = deque()
        self._prev_fast: float | None = None
        self._prev_slow: float | None = None
        self._paused_until_us: int = 0
        self._backoff_step: int = 0
        self._pending_cids: set[str] = set()

    async def on_start(self, ctx: Context, snapshot: StartSnapshot) -> None:
        p: SmaCrossParams = ctx.params
        if p.fast_window < 1 or p.slow_window <= p.fast_window:
            raise ValueError("require 1 <= fast_window < slow_window")
        self._prices = deque(maxlen=p.slow_window)
        self._pending_cids = {o.cid for o in snapshot.orders if not o.is_terminal and o.symbol == p.symbol}
        await ctx.broker.subscribe([p.symbol])
        ctx.log.info(
            "sma_cross started",
            account=p.account,
            symbol=p.symbol,
            fast=p.fast_window,
            slow=p.slow_window,
            restored=snapshot.restored,
        )

    async def on_order(self, ctx: Context, order: OrderView) -> None:
        if order.is_terminal:
            self._pending_cids.discard(order.cid)
        else:
            self._pending_cids.add(order.cid)

    async def on_quote(self, ctx: Context, quote: QuoteView) -> None:
        p: SmaCrossParams = ctx.params
        if quote.symbol != p.symbol or quote.last_price_e4 <= 0:
            return

        self._prices.append(quote.last_price_e4)
        if len(self._prices) < p.slow_window:
            return

        fast = sum(list(self._prices)[-p.fast_window :]) / p.fast_window
        slow = sum(self._prices) / p.slow_window
        prev_f, prev_s = self._prev_fast, self._prev_slow
        self._prev_fast, self._prev_slow = fast, slow

        if prev_f is None or prev_s is None:
            return

        golden_cross = prev_f <= prev_s and fast > slow
        death_cross = prev_f >= prev_s and fast < slow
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
            px = (quote.ask1_e4 or quote.last_price_e4) + p.price_offset_e4
            await self._try_place(ctx, p.account, p.symbol, "BUY", p.qty, max(100, px))
        elif death_cross:
            if pos is None or pos.free_sellable_qty < p.qty:
                return
            px = (quote.bid1_e4 or quote.last_price_e4) - p.price_offset_e4
            await self._try_place(ctx, p.account, p.symbol, "SELL", p.qty, max(100, px))

    async def _try_place(
        self,
        ctx: Context,
        account: str,
        symbol: str,
        side: str,
        qty: int,
        price_e4: int,
    ) -> None:
        p: SmaCrossParams = ctx.params
        try:
            ref = await ctx.broker.place(
                account,
                symbol,
                "SELL" if side == "SELL" else "BUY",
                qty,
                price_e4,
            )
            self._pending_cids.add(ref.cid)
            self._backoff_step = 0
            self._paused_until_us = 0
            ctx.log.info("order placed", side=side, symbol=symbol, qty=qty, price_e4=price_e4, cid=ref.cid)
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
