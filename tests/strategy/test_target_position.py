"""``strategies._common`` used by a strategy that has no grid: orders, unknown outcomes, a split and a merge."""

from __future__ import annotations

import datetime
import json
import os
import subprocess
import sys
from typing import Any

from qgw_strategy.api import Bar, CorporateActionView, InstrumentView, OrderView, QuoteView, StartSnapshot
from qgw_strategy.testing import FakeBroker, InMemoryStateStore, make_test_context
from tests.strategy.target_position import TargetPosition

ACC = "acc_sim"
SYM = "510300.SH"
DAYS = ["20261222", "20261223", "20261224", "20261225"]
S = 1_000_000


def _ts(day: str, hour: int) -> int:
    tz = datetime.timezone(datetime.timedelta(hours=8))
    at = datetime.datetime.strptime(day, "%Y%m%d").replace(hour=hour, tzinfo=tz)
    return int(at.timestamp()) * S


class _Run:
    """The strategy on a day with an ordinary open; ``restart`` keeps only the saved state."""

    def __init__(self, held: int = 0) -> None:
        self.day = "20261223"
        self.broker = FakeBroker(auto_fill=False, now_us=_ts(self.day, 10))
        self.broker.set_trading_dates(DAYS)
        self.hold(held)
        self.market("20261222", 4.0, 4.0)
        self.state = InMemoryStateStore()

    def hold(self, qty: int) -> None:
        self.broker.set_position(ACC, SYM, total_qty=qty, sellable_qty=qty)

    def market(self, prev_day: str, prev_close: float, pre_close: float) -> None:
        bar = Bar(symbol=SYM, period="1d", ts_us=_ts(prev_day, 15), open=1, high=1, low=1, close=prev_close)
        self.broker.set_bars(SYM, "1d", [bar])
        self.broker.set_instrument(
            InstrumentView(
                symbol=SYM,
                exchange="SH",
                price_tick=0.001,
                pre_close=pre_close,
                up_limit=round(pre_close * 1.1, 3),
                down_limit=round(pre_close * 0.9, 3),
            )
        )
        self.quote = QuoteView(symbol=SYM, last_price=pre_close, pre_close=pre_close, exch_ts_us=_ts(self.day, 10))

    async def start(self, **params: Any) -> None:
        self.state = InMemoryStateStore(json.loads(json.dumps(self.state.data)))
        p = TargetPosition.Params(account=ACC, symbol=SYM, target_yuan=4000.0, price=4.0, **params)
        self.ctx: Any = make_test_context("tp", p, self.broker)
        self.ctx.state = self.state
        self.strategy = TargetPosition()
        self.broker.on_order_cb = lambda order: self.strategy.on_order(self.ctx, order)
        self.broker.on_quote_cb = lambda quote: self.strategy.on_quote(self.ctx, quote)
        await self.strategy.on_start(
            self.ctx,
            StartSnapshot(mode="live", accounts=(ACC,), orders=(), positions={}, assets={}, restored=False, ts_us=0),
        )
        await self.tick()

    async def tick(self) -> None:
        await self.broker.push_quote(self.quote)

    async def next_day(self, prev_close: float, pre_close: float) -> None:
        prev_day, self.day = self.day, DAYS[DAYS.index(self.day) + 1]
        await self.broker.start_trading_day(self.day)
        self.broker.set_now_us(_ts(self.day, 10))
        self.market(prev_day, prev_close, pre_close)

    @property
    def net(self) -> dict[str, int]:
        net: dict[str, int] = self.state.get("target")["net"]
        return net

    @property
    def orders(self) -> list[OrderView]:
        return self.broker.placed_orders


async def test_orders_are_settled_by_the_fills_reported_for_them() -> None:
    run = _Run()
    await run.start()
    assert [(o.side, o.qty, o.price) for o in run.orders] == [("BUY", 1000, 4.0)]
    uid = run.orders[0].order_uid
    await run.broker.fill_order(uid, qty=300)
    await run.broker.cancel(run.orders[0].ref)
    await run.tick()
    assert run.net == {"enter": 300}
    assert [(o.side, o.qty) for o in run.orders[1:]] == [("BUY", 700)]
    await run.broker.fill_order(run.orders[1].order_uid)
    await run.broker.late_fill(uid, 200)
    await run.start()
    assert run.net == {"enter": 1200} and run.strategy.desk.book_qty == 1200
    assert len(run.orders) == 2  # nothing more to buy, and today's shares cannot be sold


async def test_order_that_never_arrived_is_replaced_only_after_a_new_takeover() -> None:
    run = _Run()
    run.broker.fail_next_place("timeout_lost")
    await run.start()
    run.broker.advance_us(30 * S)
    await run.tick()
    assert run.orders == [] and run.broker.resync_pending
    run.broker.complete_resync()
    await run.strategy.on_resync(run.ctx, ACC, 1, "requested")
    assert [(o.side, o.qty) for o in run.orders] == [("BUY", 1000)]
    assert run.orders[0].cid.endswith("-2")


async def test_split_halves_the_price_and_counts_the_shares_due() -> None:
    run = _Run(held=1000)
    await run.start()
    assert run.orders == []
    await run.next_day(4.0, 2.0)
    run.broker.set_corporate_actions(SYM, [CorporateActionView(symbol=SYM, ex_day=run.day, bonus_ratio=1.0)])
    await run.tick()
    status = run.strategy.status
    assert run.strategy.price == 2 and status is not None
    assert (status.pending_shares, status.trading) == (1000, "open")
    assert run.orders == []  # 2000 shares wanted, 1000 held and 1000 due

    run.hold(2000)
    await run.tick()
    status = run.strategy.status
    assert status is not None and status.pending_shares == 0
    await run.start()
    assert run.strategy.price == 2 and run.orders == []


async def test_merge_stops_trading_until_the_ledger_equals_the_confirmed_holding() -> None:
    run = _Run(held=500)
    await run.start()
    assert [(o.side, o.qty) for o in run.orders] == [("BUY", 500)]
    await run.next_day(4.0, 8.0)
    await run.tick()
    status = run.strategy.status
    assert run.strategy.price == 4 and status is not None and status.trading == "wait"
    run.hold(250)
    await run.tick()
    assert run.strategy.price == 4 and len(run.orders) == 1

    await run.start(merge_ack_day=run.day, merge_ack_qty=250)
    status = run.strategy.status
    assert run.strategy.price == 8 and status is not None and status.trading == "open"
    assert [(o.side, o.qty, o.price) for o in run.orders[1:]] == [("BUY", 200, 8.0)]


def test_none_of_it_imports_the_grid() -> None:
    code = (
        "import sys, tests.strategy.target_position\n"
        "print([m for m in sys.modules if m.startswith('strategies.') and not m.startswith('strategies._common')])"
    )
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)}
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True, env=env)
    assert out.stdout.strip() == "[]"
