"""``GridStrategy``: start and rebuild, base, quoting, limits, recovery and ex-right events on ``FakeBroker``."""

from __future__ import annotations

import datetime
import json
from pathlib import Path
from typing import Any

import msgspec
import pytest

from qgw_strategy.api import Bar, CorporateActionView, FreezeView, InstrumentView, QuoteView, StartSnapshot
from qgw_strategy.config import describe_strategies
from qgw_strategy.testing import FakeBroker, InMemoryStateStore, NullLogger, make_test_context
from strategies._grid.ladder import MICRO
from strategies.grid import DAY_KEY, GRID_KEY, HALT_KEY, GridParams, GridStrategy

ACC = "acc_sim"
SYM = "510300.SH"
DAYS = [f"202612{d:02d}" for d in (18, 21, 22, 23, 24, 25, 28, 29)]
S = 1_000_000


def _ts(day: str, hour: int) -> int:
    tz = datetime.timezone(datetime.timedelta(hours=8))
    at = datetime.datetime.strptime(day, "%Y%m%d").replace(hour=hour, tzinfo=tz)
    return int(at.timestamp()) * S


class _Rig:
    """The strategy at 10:00 on an ordinary day at 4.000 yuan; ``start`` again restarts it from its saved state."""

    def __init__(
        self, held: int = 0, *, sellable: int | None = None, cash: float = 100_000, mode: Any = "live"
    ) -> None:
        self.day = "20261223"
        self.broker = FakeBroker(auto_fill=False, initial_cash=cash, now_us=_ts(self.day, 10))
        self.broker.set_trading_dates(DAYS)
        self.mode = mode
        self.log = NullLogger()
        self.state = InMemoryStateStore()
        self.phase = "CONTINUOUS"
        if held:
            self.hold(held, sellable)
        self.market(4.0, 4.0)
        self.quote_at(4.0)

    def hold(self, qty: int, sellable: int | None = None) -> None:
        self.broker.set_position(ACC, SYM, total_qty=qty, sellable_qty=qty if sellable is None else sellable)

    def market(self, prev_close: float, pre_close: float, *, tick: float | None = 0.001) -> None:
        """Yesterday's close and today's previous close, equal on a day without an event."""
        self.pre_close = pre_close
        before = [d for d in DAYS if d < self.day]
        bars = [Bar(symbol=SYM, period="1d", ts_us=_ts(d, 15), open=1, high=1, low=1, close=prev_close) for d in before]
        self.broker.set_bars(SYM, "1d", bars)
        self.broker.set_bars(SYM, "1d", bars, dividend_type="front_ratio")
        self.instrument(tick)

    def instrument(self, tick: float | None = 0.001) -> None:
        self.broker.set_instrument(
            InstrumentView(
                symbol=SYM,
                exchange="SH",
                price_tick=tick,
                pre_close=self.pre_close,
                up_limit=round(self.pre_close * 1.1, 3),
                down_limit=round(self.pre_close * 0.9, 3),
            )
        )

    def quote_at(self, last: float, *, bid: float | None = -1, ask: float | None = -1, exch: bool = True) -> None:
        self.quote = QuoteView(
            symbol=SYM,
            last_price=last,
            bid1=round(last - 0.001, 3) if bid == -1 else bid,
            ask1=round(last + 0.001, 3) if ask == -1 else ask,
            pre_close=self.pre_close,
            ts_us=self.broker._now_us,
            exch_ts_us=self.broker._now_us if exch else None,
        )

    async def start(self, **params: Any) -> None:
        defaults: dict[str, Any] = {"capital_yuan": 100_000.0, "base_mode": "adopt", "keep_pct": 0, "cooldown_s": 0}
        self.params = {**getattr(self, "params", defaults), **params}
        self.state = InMemoryStateStore(json.loads(json.dumps(self.state.data)))
        p = GridParams(account=ACC, symbol=SYM, **self.params)
        self.ctx: Any = make_test_context("grid", p, self.broker, mode=self.mode)
        self.ctx.state, self.ctx.log, self.ctx.phase = self.state, self.log, self.phase
        self.strategy = GridStrategy()
        self.broker.on_order_cb = lambda order: self.strategy.on_order(self.ctx, order)
        self.broker.on_quote_cb = lambda quote: self.strategy.on_quote(self.ctx, quote)
        snapshot = StartSnapshot(
            mode=self.mode, accounts=(ACC,), orders=(), positions={}, assets={}, restored=False, ts_us=0
        )
        await self.strategy.on_start(self.ctx, snapshot)
        await self.run()

    async def run(self, last: float | None = None, *, rounds: int = 3, **kw: Any) -> None:
        """A quote and a few timer rounds, enough to cancel, confirm and replace."""
        self.ctx.phase = self.phase
        if last is not None:
            self.quote_at(last, **kw)
        for _ in range(rounds):
            self.broker.advance_us(2 * S)
            await self.broker.push_quote(self.quote)
            await self.strategy.on_timer(self.ctx, "grid")

    async def next_day(self, prev_close: float, pre_close: float, last: float | None = None) -> None:
        self.day = DAYS[DAYS.index(self.day) + 1]
        await self.broker.start_trading_day(self.day)
        self.broker.set_now_us(_ts(self.day, 10))
        self.market(prev_close, pre_close)
        self.quote_at(pre_close if last is None else last)

    def orders(self) -> dict[str, tuple[int, float]]:
        return {o.side: (o.qty, o.to_view().price) for o in self.broker._open(ACC)}

    async def fill(self, side: str, qty: int | None = None, *, cancel: bool = False) -> None:
        order = next(o for o in self.broker._open(ACC) if o.side == side)
        await self.broker.fill_order(order.order_uid, qty=qty)
        if cancel:
            await self.broker.cancel(order.ref)

    @property
    def grid(self) -> dict[str, Any]:
        grid: dict[str, Any] = self.state.data[GRID_KEY]
        return grid

    @property
    def x(self) -> float:
        return float(self.grid["x"] / MICRO)

    @property
    def anchor(self) -> float:
        num, den = self.grid["anchor"]
        return float(num / den)

    def held(self) -> int:
        return self.broker._pos[(ACC, SYM)].total_qty if (ACC, SYM) in self.broker._pos else 0

    def logged(self, text: str) -> list[dict[str, Any]]:
        return [fields for _level, msg, fields in self.log.records if text in msg]


# ------------------------------------------------------------------ parameters, resuming, rebuilding


async def test_configuration_errors_are_raised_before_anything_is_touched() -> None:
    cases: list[tuple[dict[str, Any], str]] = [
        ({"keep_pct": None}, "keep_pct"),
        ({"keep_pct": 80}, "keep_pct"),
        ({"base_mode": "buy", "base_pct": 80}, "base_pct"),
        ({"capital_yuan": 20_000.0, "anchor_price": 6.0}, "less than one lot"),
        ({"capital_yuan": 6000.0}, "costs to buy and sell"),
        ({"grid_bp": 5}, "costs to buy and sell"),
        ({"grid_bp": 30, "anchor_price": 0.3, "price_tick": 0.001}, "one tick"),
        ({"merge_ack_day": "2026-12-23"}, "merge_ack_day"),
        ({"capital_yuan": float("inf")}, "finite"),
    ]
    for params, text in cases:
        rig = _Rig(3000)
        await rig.broker.place(ACC, SYM, "BUY", 100, price=3.9)
        with pytest.raises(ValueError, match=text):
            await rig.start(**params)
        assert len(rig.broker._open(ACC)) == 1 and rig.state.data == {}, params


async def test_changed_shape_needs_a_higher_reset_seq_and_rebuilds_under_new_ids() -> None:
    rig = _Rig(10_000)
    await rig.start()
    await rig.run(3.9)
    assert list(rig.orders()) == ["BUY"]
    for params, text in (
        ({"grid_bp": 250}, "grid_bp changed; raise reset_seq above 0"),
        ({"symbol": "510500.SH"}, "use a new strategy"),
    ):
        bad = GridParams(**{"account": ACC, "symbol": SYM, **rig.params, **params})
        ctx: Any = make_test_context("grid", bad, rig.broker)
        ctx.state = rig.state
        with pytest.raises(ValueError, match=text):
            await GridStrategy().on_start(ctx, None)  # type: ignore[arg-type]
    assert len(rig.broker._open(ACC)) == 1

    await rig.start(post_band_bp=150)  # not part of the shape
    old = [o.cid for o in rig.broker.placed_orders]
    await rig.start(grid_bp=250, reset_seq=1)
    assert rig.anchor == 3.9 and rig.x == 0
    await rig.run(3.81)
    new = [o.cid for o in rig.broker.placed_orders][len(old) :]
    assert new and all(o.split("-")[1] == rig.grid["run"] for o in new)
    assert all(rig.broker._orders[rig.broker._by_cid[c]].is_terminal for c in old) and not set(old) & set(new)
    with pytest.raises(ValueError, match="went back"):
        await rig.start(reset_seq=0)


async def test_halt_survives_restarts_until_reset_seq_is_raised() -> None:
    rig = _Rig(10_000)
    await rig.start()
    await rig.run(3.9)
    await rig.fill("BUY", 100, cancel=True)
    await rig.run()
    await rig.broker.revive_order(1)
    await rig.run()
    assert rig.grid["phase"] == "halted" and rig.state.data[HALT_KEY]["reason"] == "order_integrity"
    assert rig.orders() == {} and "halted" in rig.strategy.waiting
    await rig.start()
    await rig.run(3.88)
    assert rig.orders() == {} and rig.grid["phase"] == "halted"

    rig.broker._orders[1].state = "CANCELLED"
    await rig.start(reset_seq=1, anchor_price=4.0)
    assert rig.grid["phase"] == "running" and rig.state.data[HALT_KEY] is None and rig.orders()


async def test_observe_mode_computes_but_changes_nothing() -> None:
    fresh = _Rig(3000, mode="observe")
    await fresh.start(base_mode="buy", keep_pct=5)
    await fresh.run(4.13)
    assert fresh.state.data == {} and fresh.broker.placed_orders == []
    lines = fresh.logged("grid lines")[0]
    assert lines["buy_lines"][0] == [-1, 3.883, 1200] and lines["sell_lines"][0] == [1, 4.12, 1200]
    assert (len(lines["buy_lines"]), len(lines["sell_lines"]), lines["keep_shares"]) == (11, 25, 1250)
    assert fresh.logged("would place BUY 2000 at 4.001") and fresh.logged("would place SELL 1200 at 4.129")

    rig = _Rig(10_000)
    await rig.start()
    await rig.run(3.9)
    before = json.dumps(rig.state.data)
    rig.mode = "observe"
    await rig.start()
    await rig.run(3.8)
    assert json.dumps(rig.state.data) == before and len(rig.orders()) == 1 and len(rig.broker.placed_orders) == 1


def test_only_the_grid_entry_is_listed() -> None:
    found = describe_strategies()
    assert found["errors"] == {}
    grid = [e for e in found["strategies"].values() if "grid" in e["entry"] or "_common" in e["entry"]]
    assert [(e["entry"], e["two_sided_orders"]) for e in grid] == [("strategies.grid:GridStrategy", True)]


def test_documented_parameters_match_the_code() -> None:
    doc = (Path(__file__).parents[2] / "doc" / "strategy-runtime.md").read_text(encoding="utf-8")
    table = doc.split("### 6.3 ")[1].split("#### 参数")[1].split("#### ")[0]
    rows = [[cell.strip() for cell in line.strip("|").split("|")] for line in table.splitlines() if "| `" in line]
    documented = {name.strip("`"): default for name, _research, default, *_rest in rows}
    in_code = {}
    for field in msgspec.structs.fields(GridParams):
        value = "必填" if field.required else field.default
        in_code[field.name] = "空" if value in (None, "") else f"{value:g}" if isinstance(value, float) else str(value)
    assert documented == in_code


# ------------------------------------------------------------------ price tick and base


async def test_price_tick_comes_from_the_instrument_then_the_parameter_and_is_never_guessed() -> None:
    rig = _Rig(10_000)
    rig.instrument(tick=None)
    await rig.start()
    assert rig.orders() == {} and "price_tick" in rig.strategy.waiting and rig.grid["anchor"] is None
    rig.instrument(tick=0.001)
    await rig.run(3.9)
    assert rig.grid["anchor"] is None  # asked again once a minute
    rig.broker.advance_us(60 * S)
    await rig.run(3.9)
    assert rig.anchor == 3.9 and rig.strategy.waiting == ""

    await rig.run(3.8)
    assert rig.orders()
    rig.instrument(tick=None)
    await rig.start()
    assert rig.orders() == {}  # what is already out is pulled while waiting

    rig = _Rig(10_000)
    rig.instrument(tick=None)
    await rig.start(price_tick=0.001)
    await rig.run(3.9)
    assert rig.orders() == {"BUY": (1200, 3.883)}

    rig = _Rig(10_000)
    await rig.start(price_tick=0.01)
    await rig.run(3.9)
    assert rig.orders() == {"BUY": (1200, 3.883)} and rig.logged("not the parameter 0.01")


async def test_adopted_holding_becomes_the_inventory_without_an_order() -> None:
    rig = _Rig(3000)
    await rig.start()
    assert rig.broker.placed_orders == [] and (rig.grid["phase"], rig.grid["start_qty"]) == ("running", 3000)
    assert rig.grid["down"] == 12  # (75 - 12) / 5
    heavy = _Rig(15_000)
    await heavy.start()
    assert heavy.grid["down"] == 3


async def test_base_is_bought_up_to_the_difference_before_the_grid_starts() -> None:
    rig = _Rig(2000)
    await rig.start(base_mode="buy")
    assert rig.grid["down"] == 11 and rig.orders() == {"BUY": (3000, 4.001)}
    await rig.run(3.88)
    assert list(rig.orders()) == ["BUY"] and rig.grid["phase"] == "building"
    await rig.fill("BUY", 100, cancel=True)
    await rig.run(3.88)
    assert rig.orders() == {"BUY": (2900, 3.881)}
    await rig.fill("BUY")
    await rig.run()
    assert rig.held() == 5000 and rig.x == 0 and rig.grid["phase"] == "running"
    assert rig.orders() == {"BUY": (1200, 3.881)}  # the first rung, already crossed

    left_behind = _Rig()
    await left_behind.start(base_mode="buy")
    await left_behind.run(4.05, rounds=1)
    assert left_behind.orders() == {"BUY": (5000, 4.001)}
    left_behind.broker.advance_us(60 * S)
    await left_behind.run(4.05)
    assert left_behind.orders() == {"BUY": (5000, 4.051)}


async def test_base_stops_a_rung_above_the_anchor() -> None:
    rig = _Rig()
    await rig.start(base_mode="buy")
    await rig.fill("BUY", 2000)
    await rig.broker.start_trading_day("20261224")  # shares can be sold from now on
    rig.day = "20261224"
    rig.broker.set_now_us(_ts(rig.day, 10))
    rig.market(4.0, 4.0)
    rig.quote_at(4.13)
    await rig.run()
    assert rig.held() == 2000 and rig.grid["phase"] == "running"
    assert rig.orders() == {"SELL": (1200, 4.129)}
    assert rig.logged("fewer base shares")[0]["missing"] == 3000


async def test_base_stays_stopped_when_the_price_falls_back_before_the_cancel_is_confirmed() -> None:
    rig = _Rig()
    await rig.start(base_mode="buy")
    await rig.fill("BUY", 2000)
    rig.broker.fail_next_cancel("timeout_lost")
    await rig.run(4.13)
    assert rig.orders() == {"BUY": (5000, 4.001)} and rig.grid["phase"] == "building"
    rig.quote_at(4.0)
    await rig.start()  # the decision outlives a restart
    await rig.run()
    assert rig.held() == 2000 and rig.orders() == {} and rig.grid["phase"] == "running"
    assert rig.logged("fewer base shares")[0]["missing"] == 3000


async def test_base_order_is_replaced_when_a_late_fill_makes_it_too_large() -> None:
    # Sized by the difference still missing in the first two cases, by the position limit in the third.
    for base_pct, last, first, second, third in (
        (20, 4.0, 5000, 4900, 4700),
        (75, 4.0, 18_700, 18_600, 18_400),
        (75, 4.05, 18_500, 18_400, 18_200),
    ):
        rig = _Rig()
        await rig.start(base_mode="buy", base_pct=base_pct, anchor_price=4.0)
        await rig.run(last)
        rig.broker.advance_us(60 * S)
        await rig.run()
        assert rig.orders()["BUY"][0] == first, last
        await rig.fill("BUY", 100, cancel=True)
        old = max(o.order_uid for o in rig.broker._orders.values() if o.filled_qty)
        await rig.run()
        assert rig.orders()["BUY"][0] == second, last
        await rig.fill("BUY", 50)
        await rig.run()
        assert len(rig.broker._open(ACC)) == 1 and rig.orders()["BUY"][0] == second, last  # its own fills are no reason
        await rig.broker.late_fill(old, 100)
        await rig.run()
        assert rig.orders()["BUY"][0] == third and rig.held() == 250, last


# ------------------------------------------------------------------ quoting


async def test_lines_are_quoted_only_when_near_and_then_left_alone() -> None:
    rig = _Rig(10_000)
    await rig.start()
    assert rig.orders() == {}
    await rig.run(3.95)
    assert rig.orders() == {"BUY": (1200, 3.883)}
    await rig.run(4.06)
    assert rig.orders() == {"BUY": (1200, 3.883), "SELL": (1200, 4.12)}
    uids = [o.order_uid for o in rig.broker._open(ACC)]
    await rig.fill("BUY", 400)
    await rig.run()
    assert [o.order_uid for o in rig.broker._open(ACC)] == uids and rig.x == 0
    await rig.fill("BUY")
    await rig.run(3.95)
    assert rig.x == -1 and rig.orders() == {"SELL": (1200, 4.0)}  # one rung down, the old sell is replaced


async def test_remainder_below_a_lot_is_dropped_once_no_order_is_open() -> None:
    rig = _Rig(10_000)
    await rig.start(anchor_price=4.0, capital_yuan=78_000.0)  # 1000 shares a rung down, 900 at the anchor
    await rig.run(3.9)
    await rig.fill("BUY", 100, cancel=True)
    await rig.run(4.06)
    assert rig.x == 0 and rig.orders() == {"BUY": (1000, 3.883), "SELL": (900, 4.12)}
    assert rig.logged("remainder below a lot")


async def test_unusable_quotes_send_nothing() -> None:
    rig = _Rig(10_000)
    await rig.start()
    fresh, day_ago = rig.quote, 24 * 3600 * S
    for quote in (
        msgspec.structs.replace(fresh, last_price=3.8, ask1=3.8, stale=True),
        msgspec.structs.replace(fresh, last_price=3.8, ask1=3.8, exch_ts_us=(fresh.exch_ts_us or 0) - day_ago),
        msgspec.structs.replace(fresh, last_price=0.0),
    ):
        rig.quote = quote
        await rig.start()
        assert rig.orders() == {} and rig.strategy.waiting == "no current quote"


async def test_limit_prices_are_read_again_after_the_days_check() -> None:
    rig = _Rig(10_000)
    await rig.start()
    await rig.next_day(4.0, 4.0, last=4.1)
    right = rig.broker._instruments[SYM]
    rig.broker.set_instrument(msgspec.structs.replace(right, up_limit=4.05))  # still yesterday's
    rig.broker.before_next_query("instrument", lambda: None)
    rig.broker.before_next_query("instrument", lambda: rig.broker.set_instrument(right))
    await rig.run()
    assert rig.orders() == {"SELL": (1200, 4.12)}


async def test_crossed_lines_trade_at_the_opposite_quote_and_an_empty_side_is_not_a_price() -> None:
    gap = _Rig(10_000)
    await gap.start()
    await gap.run(3.8)
    assert gap.orders() == {"BUY": (1200, 3.801)}

    limit_up = _Rig(10_000)
    await limit_up.start()
    await limit_up.run(4.1, ask=0)
    assert limit_up.orders() == {"SELL": (1200, 4.12)} and limit_up.grid["phase"] == "running"

    for bid in (0.0, None):
        no_bids = _Rig(10_000)
        await no_bids.start()
        await no_bids.run(4.2, bid=bid)
        assert no_bids.orders() == {}
        await no_bids.run(4.2)
        assert no_bids.orders() == {"SELL": (1200, 4.199)}


async def test_band_zero_never_has_two_orders_and_turns_around_only_after_the_first_ended() -> None:
    rig = _Rig(10_000)
    most = 0

    def watch(_view: Any) -> Any:
        nonlocal most
        most = max(most, len(rig.broker._open(ACC)))
        return rig.strategy.on_order(rig.ctx, _view)

    await rig.start(post_band_bp=0)
    rig.broker.on_order_cb = watch
    await rig.run(3.9)
    assert rig.orders() == {}
    await rig.run(3.88)
    assert rig.orders() == {"BUY": (1200, 3.881)}
    await rig.fill("BUY", 600)
    rig.broker.fail_next_cancel("timeout_lost")
    await rig.run(4.13)
    assert list(rig.orders()) == ["BUY"]
    rig.broker.advance_us(30 * S)
    await rig.run()
    assert rig.x == -0.5 and rig.orders() == {"SELL": (600, 4.129)} and most == 1


# ------------------------------------------------------------------ limits


async def test_sells_respect_sellable_shares_and_the_floor() -> None:
    today = _Rig(1000, sellable=0)
    await today.start()
    await today.run(4.13)
    assert today.orders() == {}
    today.hold(1000)
    await today.run()
    assert today.orders() == {"SELL": (1000, 4.129)}

    floor = _Rig(3000)
    await floor.start(keep_pct=10)
    await floor.run(4.13)
    assert floor.orders() == {"SELL": (500, 4.129)}

    frozen = _Rig(3000)
    frozen.broker.set_frozen(ACC, [FreezeView(symbol=SYM, side="SELL", reason="ops")])
    await frozen.start()
    await frozen.run(4.06)
    assert frozen.orders() == {}


async def test_buys_respect_cash_and_the_position_limit_with_shares_due() -> None:
    poor = _Rig(3000, cash=2500)
    await poor.start()
    await poor.run(3.9)
    assert poor.orders() == {"BUY": (600, 3.883)}

    full = _Rig(10_000)
    await full.start()
    full.hold(18_600)  # 72.5% of the capital, one more rung would pass 75%
    await full.run(3.9)
    assert full.orders() == {}
    await full.run(4.1)
    assert list(full.orders()) == ["SELL"]

    # A split whose shares are not in the ledger yet: they count although only half of the holding shows.
    split = _Rig(5000)
    await split.start()
    split.hold(18_600)
    await split.run()
    split.broker.set_corporate_actions(SYM, [CorporateActionView(symbol=SYM, ex_day="20261224", bonus_ratio=1.0)])
    await split.next_day(4.0, 2.0, last=1.96)
    await split.run()
    assert split.anchor == 2 and split.orders() == {} and split.logged("position limit reached")
    split.hold(37_200, 18_600)
    await split.run()
    assert split.orders() == {}


async def test_buy_order_is_replaced_when_a_late_fill_would_carry_it_past_the_lowest_rung() -> None:
    rig = _Rig(17_000)
    await rig.start()
    assert rig.grid["down"] == 1
    await rig.run(3.8)
    first = rig.broker._open(ACC)[0]
    await rig.broker.cancel(first.ref)
    await rig.run()
    assert rig.orders() == {"BUY": (1200, 3.801)}
    await rig.broker.late_fill(first.order_uid, 600)
    await rig.run()
    assert rig.x == -0.5 and rig.orders() == {"BUY": (600, 3.801)}
    await rig.fill("BUY")
    await rig.run()
    assert rig.x == -1 and rig.orders() == {}


async def test_order_leading_back_into_the_grid_is_kept_even_if_it_falls_short() -> None:
    rig = _Rig(17_000, sellable=300)
    await rig.start()
    await rig.run(3.8)
    first = rig.broker._open(ACC)[0]
    await rig.broker.cancel(first.ref)
    await rig.run()
    await rig.fill("BUY")
    await rig.broker.late_fill(first.order_uid, 600)
    await rig.run(3.9)
    assert rig.x == -1.5 and rig.grid["down"] == 1
    assert rig.orders() == {"SELL": (300, 3.899)}  # filled up, it only gets back to -1.25
    placed = len(rig.broker.placed_orders)
    for _ in range(5):
        rig.broker.advance_us(31 * S)
        await rig.run()
    assert len(rig.broker.placed_orders) == placed and rig.broker.cancelled_uids == [first.order_uid]
    await rig.fill("SELL")
    await rig.run()
    assert rig.x == -1.25


async def test_cooldown_and_daily_limit_count_the_distance_travelled() -> None:
    rig = _Rig(15_000)
    await rig.start(cooldown_s=60, max_pos_pct=100)
    await rig.run(3.88)
    await rig.fill("BUY")
    await rig.run(3.76)
    assert rig.orders() == {} and rig.x == -1
    rig.broker.advance_us(60 * S)
    await rig.run()
    assert rig.orders() == {"BUY": (1300, 3.761)}

    halves = _Rig(15_000)
    await halves.start(grid_bp=100, max_pos_pct=100)
    for i in range(6):  # six orders of half a rung each are three rungs
        await halves.run(round(4 / 1.01 ** (i // 2 + 1) - 0.003, 3))
        if i % 2 == 0:
            await halves.fill("BUY", 600, cancel=True)
        else:
            await halves.fill("BUY")
    await halves.run(3.843)
    assert halves.x == -3 and halves.state.data[DAY_KEY]["moved"] == {"BUY": 3 * MICRO}
    await halves.fill("BUY")
    await halves.run(3.8)
    assert halves.x == -4 and halves.orders() == {} and halves.logged("daily rung limit reached")
    await halves.start()
    assert "BUY" not in halves.orders()
    await halves.next_day(3.8, 3.8)
    await halves.run()
    assert "BUY" in halves.orders()


async def test_nothing_is_sent_outside_continuous_trading_and_orders_stay() -> None:
    rig = _Rig(10_000)
    await rig.start()
    await rig.run(3.9)
    rig.phase = "MIDDAY_BREAK"
    await rig.run(4.1)
    assert list(rig.orders()) == ["BUY"]
    rig.phase = "CONTINUOUS"
    await rig.run()
    assert sorted(rig.orders()) == ["BUY", "SELL"]


# ------------------------------------------------------------------ lost state, restarts


async def test_lost_state_halts_only_a_live_strategy_with_past_orders() -> None:
    for mode, history, halted in (("live", True, True), ("live", False, False), ("paper", True, False)):
        rig = _Rig(10_000, mode=mode)
        await rig.broker.place(ACC, SYM, "BUY", 100, price=3.0, cid="from-before")
        rig.broker.set_order_history(ACC, history)
        await rig.start()
        assert (rig.grid["phase"] == "halted") is halted, (mode, history)
        assert rig.broker._open(ACC) == [] or not halted
        if halted:
            assert rig.state.data[HALT_KEY]["reason"] == "state_missing" and "raise reset_seq" in rig.strategy.waiting
            run = rig.grid["run"]
            await rig.start(reset_seq=1)
            assert rig.grid["phase"] == "running" and rig.grid["run"] != run

    rig = _Rig(10_000)
    rig.broker.set_order_history(ACC, True)
    rig.broker.fail_next_query("has_order_history")
    rig.broker.fail_next_query("has_order_history")
    state = rig.state
    await rig.start()
    assert rig.grid["phase"] == "halted" and state.data == {}
    assert rig.logged("past orders could not be looked up")


async def test_restart_and_reconnect_settle_what_happened_meanwhile() -> None:
    rig = _Rig(10_000)
    await rig.start()
    await rig.run(3.9)
    order = rig.broker._open(ACC)[0]
    await rig.run(4.06)
    rig.broker.on_order_cb = None  # the process is gone: both legs trade before anyone looks
    await rig.broker.fill_order(order.order_uid, qty=300)
    await rig.broker.cancel(order.ref)
    await rig.fill("SELL")
    rig.broker.complete_resync()
    await rig.start()
    assert rig.x == 0.75 and rig.grid["phase"] == "running"

    await rig.run(4.06)
    assert rig.orders() == {"BUY": (900, 4.0), "SELL": (300, 4.12)}
    rig.broker.request_resync()
    sent = len(rig.broker.placed_orders)
    await rig.run(4.1)
    assert len(rig.broker.placed_orders) == sent and "not live" in rig.strategy.waiting
    rig.broker.complete_resync()
    await rig.strategy.on_resync(rig.ctx, ACC, 1, "requested")
    await rig.run()
    assert rig.orders() and rig.strategy.waiting == ""
    assert len({o.cid for o in rig.broker.placed_orders}) == len(rig.broker.placed_orders)


async def test_nothing_is_sent_while_the_grid_cannot_be_saved() -> None:
    rig = _Rig(10_000)
    await rig.start()
    await rig.next_day(4.0, 3.9)
    rig.broker.set_corporate_actions(SYM, [CorporateActionView(symbol=SYM, ex_day=rig.day, cash_per_share=0.1)])
    save, failures = rig.state.save, [0]

    def failing() -> None:
        failures[0] += 1
        raise OSError("disk full")

    rig.state.save = failing  # type: ignore[method-assign]
    await rig.run(3.79)
    assert failures[0] and rig.broker.placed_orders == []
    rig.state.save = save  # type: ignore[method-assign]
    await rig.run()
    assert rig.anchor == 3.9 and "BUY" in rig.orders()


# ------------------------------------------------------------------ ex-right events


async def test_drops_only_move_the_anchor_and_trading_goes_on() -> None:
    for pre_close, action, due in (
        (3.9, {"cash_per_share": 0.1}, 0),
        (3.077, {"bonus_ratio": 0.3}, 3000),
        (2.0, {"bonus_ratio": 1.0}, 10_000),
        (0.8, {"transfer_ratio": 4.0}, 40_000),
    ):
        rig = _Rig(10_000)
        await rig.start(keep_pct=5, max_pos_pct=100)
        await rig.run(3.88)
        await rig.fill("BUY")
        await rig.run()
        held = rig.held()
        due = due * held // 10_000
        await rig.next_day(4.0, pre_close)
        rig.broker.set_corporate_actions(SYM, [CorporateActionView(symbol=SYM, ex_day=rig.day, **action)])
        await rig.run()
        assert rig.anchor == pytest.approx(pre_close) and rig.x == -1, action
        assert rig.logged("anchor rescaled")[0]["keep_shares"] == -(-5000 * 1000 // round(pre_close * 1000)), action
        placed = len(rig.broker.placed_orders)
        assert placed > 1 and list(rig.orders()) == ["SELL"], action  # quoting around the new prices the same day

        rig.hold(held + due, held)
        await rig.run()
        assert len(rig.broker.placed_orders) == placed and rig.x == -1, action  # the credit triggers nothing
        await rig.start()
        assert rig.anchor == pytest.approx(pre_close) and rig.grid["phase"] == "running", action


async def test_split_without_a_record_holds_back_buys_only() -> None:
    rig = _Rig(10_000)
    await rig.start()
    await rig.next_day(4.0, 2.0, last=1.95)
    await rig.run()
    assert rig.anchor == 2 and rig.orders() == {} and rig.logged("shares due are undetermined")
    await rig.run(2.05)
    assert list(rig.orders()) == ["SELL"]
    await rig.next_day(2.0, 2.0, last=1.95)
    rig.broker.set_corporate_actions(SYM, [CorporateActionView(symbol=SYM, ex_day="20261224", bonus_ratio=1.0)])
    await rig.run()
    assert list(rig.orders()) == ["BUY"] and rig.anchor == 2


async def test_failed_look_up_of_shares_due_is_repeated_the_same_day() -> None:
    rig = _Rig(10_000)
    await rig.start()
    await rig.next_day(4.0, 3.9, last=3.75)
    rig.broker.set_corporate_actions(SYM, [CorporateActionView(symbol=SYM, ex_day=rig.day, cash_per_share=0.1)])
    rig.broker.fail_next_query("corporate_actions")
    await rig.run()
    assert rig.anchor == 3.9 and rig.orders() == {} and rig.logged("shares due are undetermined")
    rig.broker.advance_us(60 * S)
    await rig.run()
    assert rig.orders() == {"BUY": (1300, 3.751)}


async def test_merge_waits_for_the_confirmed_holding_and_then_goes_on() -> None:
    async def merged(held: int, pre_close: float = 8.0) -> _Rig:
        rig = _Rig(held)
        await rig.start()
        if held:
            await rig.run(3.95)
        await rig.next_day(4.0, pre_close)
        await rig.run()
        return rig

    async def after(rig: _Rig, held: int, **ack: Any) -> bool:
        rig.hold(held)
        await rig.start(merge_ack_day=rig.day, **ack)
        assert rig.grid["phase"] == "running"
        return rig.strategy.waiting == ""

    rig = await merged(10_000)
    assert rig.anchor == 4 and rig.orders() == {} and "first adjust the ledger" in rig.strategy.waiting
    for held in (4900, 5100):
        assert not await after(rig, held, merge_ack_qty=5000)
    assert not await after(rig, 5000, merge_ack_qty=None)
    rig.broker.set_frozen(ACC, [FreezeView(symbol=SYM, side="SELL", reason="merge")])
    assert not await after(rig, 5000, merge_ack_qty=5000)
    rig.broker.set_frozen(ACC, [])
    assert await after(rig, 5000, merge_ack_qty=5000) and rig.anchor == 8 and rig.x == 0
    await rig.start()
    assert rig.anchor == 8
    await rig.run(8.2)
    assert rig.orders() == {"SELL": (600, 8.24)}

    cashed_out = await merged(300)
    assert await after(cashed_out, 0, merge_ack_qty=0) and cashed_out.anchor == 8

    small = await merged(10_500, 4.2)
    assert small.anchor == 4 and small.orders() == {}
    assert await after(small, 10_000, merge_ack_qty=10_000) and small.anchor == pytest.approx(4.2)

    empty = await merged(0)
    assert empty.strategy.waiting == "" and empty.anchor == 8


async def test_missing_evidence_waits_without_halting_or_moving_the_anchor() -> None:
    rig = _Rig(10_000)
    await rig.start()
    await rig.next_day(3.9, 3.9)
    rig.quote_at(3.9, exch=False)
    await rig.run()
    assert "exchange time" in rig.strategy.waiting and rig.orders() == {}
    rig.broker.set_bars(SYM, "1d", [])
    await rig.run(3.9)
    assert "no daily bar" in rig.strategy.waiting and rig.orders() == {}
    assert len([1 for level, msg, _f in rig.log.records if level == "ERROR" and "ex-right" in msg]) == 1
    rig.market(3.9, 3.9)
    await rig.run()
    assert rig.orders() == {}  # retried once a minute
    rig.broker.advance_us(60 * S)
    await rig.run()
    assert rig.orders() == {"BUY": (1200, 3.883)} and rig.anchor == 4


async def test_shares_credited_while_rebuilding_are_not_counted_twice() -> None:
    rig = _Rig(5000)
    await rig.start()
    await rig.next_day(4.0, 2.0)
    rig.broker.set_corporate_actions(SYM, [CorporateActionView(symbol=SYM, ex_day=rig.day, bonus_ratio=1.0)])
    await rig.run()
    pending = rig.strategy._tracker.status(SYM, rig.day)
    assert pending.pending_shares == 5000
    rig.hold(10_000)
    await rig.start(reset_seq=1)
    assert rig.anchor == 2 and rig.strategy._tracker.status(SYM, rig.day).pending_shares == 0
