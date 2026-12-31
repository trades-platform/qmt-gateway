"""The grid's rules against the research engine's recorded actions, and each deliberate difference (design D14).

``tests/fixtures/grid/equal_ratio.json`` holds what ``EqualRatioGrid`` did on synthetic paths; its exporter, source
commit and parameters are next to it.
"""

from __future__ import annotations

import json
from fractions import Fraction
from pathlib import Path
from typing import Any

from qgw_strategy.api import QuoteView, Side
from strategies._common.ticks import exact, floor_lot, to_yuan
from strategies._grid.ladder import MICRO, Ladder, down_rungs
from strategies.grid import GridParams, leg_price

DATA = json.loads((Path(__file__).parents[1] / "fixtures" / "grid" / "equal_ratio.json").read_text(encoding="utf-8"))
TICK = 0.001


def _path(name: str) -> tuple[list[float], list[dict[str, Any]], list[dict[str, Any]], Ladder]:
    """Closes, the first base order that filled, the grid orders, and our grid with the same parameters."""
    path = DATA["paths"][name]
    grid, actions = path["params"]["grid"], path["actions"]
    base = next(a for a in actions if a["kind"] == "init" and a["filled"])
    ladder = Ladder(
        anchor=exact(path["closes"][base["bar"]]),  # theirs re-anchors with every attempt to buy the base
        grid_bp=round(grid["step_pct"] * 10_000),
        rung_amount=exact(path["params"]["capital"]) * exact(grid["step_weight"]),
        down=grid["max_grids"],
        up=grid["max_grids"],
    )
    return path["closes"], [base], [a for a in actions if a["kind"] != "init"], ladder


def _side(action: dict[str, Any]) -> Side:
    return "BUY" if action["kind"] == "buy" else "SELL"


def _target(action: dict[str, Any]) -> int:
    return int(action["k"]) + (-1 if action["kind"] == "buy" else 1)


def _replay(closes: list[float], first: int, ladder: Ladder, split_at: int = -1) -> list[tuple[int, Side, int]]:
    """Trade every crossing on closing prices, one order per bar, each filled in full: ``(bar, side, target)``."""
    out: list[tuple[int, Side, int]] = []
    x = 0
    for bar in range(first, len(closes)):
        if bar == split_at:
            ladder = ladder.scaled(Fraction(1, 2))
        price = exact(closes[bar])
        for side, sign in (("BUY", 1), ("SELL", -1)):
            leg = ladder.plan(side, x)  # type: ignore[arg-type]
            if leg is not None and (ladder.line(leg.target) - price) * sign >= 0:
                x += leg.moved(leg.full)
                out.append((bar, side, leg.target))  # type: ignore[arg-type]
                break
    return out


def test_same_crossings_give_the_same_actions() -> None:
    assert DATA["commit"] == "5d8c1c28d95dfc3d9e38dc474c930e8411335379"
    for name in ("swings", "partial"):
        closes, base, actions, ladder = _path(name)
        ours = _replay(closes, base[0]["bar"] + 1, ladder)
        assert ours == [(a["bar"], _side(a), _target(a)) for a in actions], name
        assert len({side for _bar, side, _target in ours}) == 2 and len(ours) >= 4, name


def test_difference_1_resting_at_the_line_instead_of_the_next_close() -> None:
    closes, _base, actions, ladder = _path("swings")
    past_the_line = 0
    for a in actions:
        side, line = _side(a), ladder.line_ticks(_side(a), _target(a), TICK)
        close = closes[a["bar"]]
        price = leg_price(side, line, QuoteView(symbol="S", last_price=close, bid1=close, ask1=close), TICK, 200)
        assert price is not None and to_yuan(price, TICK) == close  # already crossed: taken at the opposite quote
        assert price <= line if side == "BUY" else price >= line
        assert a["fill_price"] == closes[a["bar"] + 1]
        beyond = exact(a["fill_price"]) - ladder.line(_target(a))
        past_the_line += beyond > 0 if side == "BUY" else beyond < 0
    assert past_the_line  # theirs may trade on the wrong side of the line, ours never does
    near = QuoteView(symbol="S", last_price=3.95, bid1=3.949, ask1=3.951)
    assert leg_price("BUY", ladder.line_ticks("BUY", -1, TICK), near, TICK, 200) == 3883  # waits there beforehand


def test_differences_2_and_3_fixed_capital_and_shares_from_the_line() -> None:
    closes, _base, actions, ladder = _path("swings")
    capital = exact(DATA["paths"]["swings"]["params"]["capital"])
    assert ladder.rung_amount == capital * GridParams(
        account="a", symbol="510300.SH", capital_yuan=float(capital), base_mode="buy"
    ).rung_pct / 100
    differing = 0
    for a in actions:
        close = exact(closes[a["bar"]])
        assert a["requested"] == floor_lot(ladder.rung_amount / close)  # theirs: from the triggering close
        ours = ladder.rung_qty(_target(a))
        assert ours == floor_lot(ladder.rung_amount / ladder.line(_target(a)))  # ours: from the line
        differing += ours != a["requested"]
    assert differing


def test_difference_4_partial_fills_move_in_proportion() -> None:
    _closes, _base, actions, ladder = _path("partial")
    cut = [(a, b) for a, b in zip(actions, actions[1:], strict=False) if a["filled"] < a["requested"]]
    assert cut
    for a, following in cut:
        assert following["k"] == _target(a)  # theirs: any fill is a whole rung
        leg = ladder.plan(_side(a), a["k"] * MICRO)
        assert leg is not None and 0 < abs(leg.moved(min(a["filled"], leg.full - 100))) < MICRO


def test_difference_5_static_rungs_instead_of_a_limit_on_current_equity() -> None:
    closes, _base, actions, ladder = _path("capped")
    grid = DATA["paths"]["capped"]["params"]["grid"]
    full = [a for a in actions if a["filled"] == floor_lot(ladder.rung_amount / exact(closes[a["bar"]]))]
    # Theirs squeezes in ever smaller orders, each of them another whole rung.
    assert len(full) == 4 and len(actions) == 7 and DATA["paths"]["capped"]["last_k"] == -7
    down = down_rungs(grid["max_grids"], round(grid["max_weight"] * 100), round(grid["w0"] * 100), 5)
    ours = _replay(closes, 1, Ladder(ladder.anchor, ladder.grid_bp, ladder.rung_amount, down, ladder.up))
    assert [target for _bar, _side_, target in ours] == [-1, -2, -3, -4] == [_target(a) for a in full]


def test_difference_6_cooldown_and_daily_limit_instead_of_one_rung_per_bar() -> None:
    _closes, _base, actions, _ladder = _path("swings")
    bars = [a["bar"] for a in actions]
    assert len(set(bars)) == len(bars)
    per_day: dict[tuple[int, str], int] = {}
    for a in actions:
        key = (a["bar"] // DATA["bars_per_day"], a["kind"])
        per_day[key] = per_day.get(key, 0) + 1
    params = GridParams(account="a", symbol="510300.SH", capital_yuan=1e6, base_mode="buy")
    assert max(per_day.values()) > params.max_rungs_per_day and params.cooldown_s > 0  # ours would have stopped


def test_difference_7_base_is_a_number_of_shares_at_the_anchor() -> None:
    path = DATA["paths"]["partial"]
    orders = [a for a in path["actions"] if a["kind"] == "init"]
    closes, base, _actions, _ladder = _path("partial")
    target = floor_lot(exact(path["params"]["capital"]) * exact(path["params"]["grid"]["w0"]) / exact(closes[0]))
    assert target == 50_000
    # Theirs re-weighs at the current price on every attempt and settles for whatever filled first.
    assert len(orders) > 1 and orders[-1]["requested"] > target > base[0]["filled"] > 0


def test_difference_8_scaling_the_anchor_equals_trading_on_adjusted_prices() -> None:
    closes, base, actions, ladder = _path("swings")
    middle = len(closes) // 2
    # The same market as an unadjusted series: a 1:2 split doubles every price before it.
    unadjusted = [float(exact(c) * 2) if bar < middle else c for bar, c in enumerate(closes)]
    ours = _replay(unadjusted, base[0]["bar"] + 1, ladder.scaled(Fraction(2)), split_at=middle)
    assert ours == [(a["bar"], _side(a), _target(a)) for a in actions]
