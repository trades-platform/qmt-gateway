"""Tick/lot arithmetic and the grid coordinate model: planning, settlement, remainders and bounds."""

from __future__ import annotations

import random
from fractions import Fraction

import msgspec
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from strategies._common.ticks import exact, fee_reserve, floor_lot, order_ticks, to_ticks, to_yuan
from strategies._grid.ladder import MICRO, Binding, Ladder, adopted_pct, coordinate, down_rungs


def _ladder(anchor: float = 4.0, amount: int = 5000, *, bp: int = 300, down: int = 11, up: int = 25) -> Ladder:
    return Ladder(anchor=exact(anchor), grid_bp=bp, rung_amount=Fraction(amount), down=down, up=up)


def test_ticks_round_against_the_order_and_convert_back_exactly() -> None:
    for tick, buy, sell in ((0.001, 3.987, 3.988), (0.01, 3.98, 3.99)):
        assert to_yuan(order_ticks("BUY", 3.9876, tick), tick) == buy
        assert to_yuan(order_ticks("SELL", 3.9876, tick), tick) == sell
        for n in (1, 3, 1268, 99_999):
            price = to_yuan(n, tick)
            assert to_ticks(price, tick, "down") == to_ticks(price, tick, "up") == n, f"tick={tick} n={n}"
    with pytest.raises(ValueError):
        order_ticks("BUY", 0.004, 0.01)
    assert [floor_lot(q) for q in (99, 100, 1299, Fraction(2999, 10))] == [0, 100, 1200, 200]
    assert (fee_reserve(5000.0), fee_reserve(100_000.0), fee_reserve(33_334.0)) == (5.0, 30.0, 10.01)


def test_rungs_are_fixed_amounts_and_bounds_follow_the_position_limit() -> None:
    grid = _ladder(amount=50_000)
    assert (grid.rung_qty(0), grid.rung_qty(1)) == (12_500, 12_100)
    assert (down_rungs(25, 75, 20, 5), down_rungs(25, 75, 0, 1), down_rungs(25, 75, 75, 5)) == (11, 25, 0)
    held = adopted_pct(15_000, exact(4.0), Fraction(100_000), 75)
    assert held == 60 and down_rungs(25, 75, held, 5) == 3
    assert adopted_pct(50_000, exact(4.0), Fraction(100_000), 75) == 75

    at_bottom, at_top = -11 * MICRO, 25 * MICRO
    assert grid.plan("BUY", at_bottom) is None and grid.plan("SELL", at_bottom) is not None
    assert grid.plan("SELL", at_top) is None and grid.plan("BUY", at_top) is not None

    halved = grid.scaled(Fraction(1, 2))
    assert halved.line(-3) == grid.line(-3) / 2 and halved.rung_qty(0) == 25_000


def test_settlement_is_proportional_and_exact_when_full() -> None:
    grid = _ladder()
    buy, sell = grid.plan("BUY", 0), grid.plan("SELL", 0)
    assert buy is not None and sell is not None
    assert (buy.target, buy.full, sell.target, sell.full) == (-1, 1200, 1, 1200)
    assert coordinate(0, [(buy, buy.full)]) == -MICRO
    assert coordinate(0, [(Binding(target=-1, base=0, full=500), 100)]) == -200_000
    # Same shares held, different rungs: sold a rung up and bought back, against a small partial buy.
    assert coordinate(0, [(buy, 1200), (sell, 1200)]) == 0
    for bad in (-1, 1201):
        with pytest.raises(ValueError):
            buy.moved(bad)


def test_remainders_below_a_lot_are_snapped_or_absorbed() -> None:
    grid = _ladder(amount=3900)  # 1000 shares a rung down, 900 at the anchor
    x = coordinate(0, [(Binding(target=-1, base=0, full=1000), 100)])
    assert x == -100_000 and grid.snap(x) == 0
    assert grid.snap(-300_000) == -300_000  # worth a sell order of its own

    # 12/13 of the way down, the rest is 92 shares, and the sell leg in flight rules out snapping.
    grid = _ladder()
    x = round(-12 / 13 * MICRO)
    leg = grid.plan("BUY", x)
    assert leg is not None and (leg.target, leg.full) == (-2, grid.rung_qty(-2))
    assert coordinate(x, [(leg, leg.full)]) == -2 * MICRO
    assert _ladder(down=1).plan("BUY", x) is None


def test_a_whole_lot_is_never_lost_to_rounding() -> None:
    grid = _ladder(amount=1200)  # 300 shares per rung; a third of a rung has no exact micro-rung value
    x = coordinate(0, [(Binding(target=-1, base=0, full=300), 100)])
    assert x == -333_333 and grid.snap(x) == x
    sell = grid.plan("SELL", x)
    assert sell is not None and (sell.target, sell.full) == (0, 100)

    grid = _ladder()  # several partial fills in a row, each cut off by up to a micro-rung
    x = coordinate(0, [(Binding(target=-1, base=0, full=1200), 200)])
    again = grid.plan("BUY", x)
    assert again is not None
    x += again.moved(200)
    sell = grid.plan("SELL", x)
    assert sell is not None and (sell.target, sell.full) == (0, 400)

    for lots in range(2, 60):  # one lot done, or one lot left, out of every rung size
        grid = Ladder(anchor=Fraction(1), grid_bp=1, rung_amount=Fraction(lots * 100 + 50), down=5, up=5)
        full = grid.rung_qty(-1)
        for filled, side, target in ((100, "SELL", 0), (full - 100, "BUY", -1)):
            x = coordinate(0, [(Binding(target=-1, base=0, full=full), filled)])
            leg = grid.plan(side, x)  # type: ignore[arg-type]
            assert grid.snap(x) == x and leg is not None, f"{filled}/{full}"
            assert (leg.target, leg.full) == (target, 100), f"{filled}/{full}"


def test_a_remainder_just_below_a_lot_is_not_rounded_up_on_large_rungs() -> None:
    grid = _ladder(amount=80_000, bp=100)  # 20200 shares a rung down, 20000 at the anchor
    x = coordinate(0, [(Binding(target=-1, base=0, full=20_200), 100)])
    assert x == -4950 and grid.snap(x) == 0  # 100 bought is worth 99.0099 at the anchor
    sell = grid.plan("SELL", x)
    assert sell is not None and (sell.target, sell.full) == (1, grid.rung_qty(1))


@settings(max_examples=300, deadline=None)
@given(
    seed=st.integers(0, 2**32 - 1),
    anchor=st.sampled_from((0.8, 1.268, 4.0, 13.7, 38.5)),
    bp=st.sampled_from((100, 250, 300, 350)),
    amount=st.sampled_from((1000, 5000, 20_000)),
    down=st.integers(1, 12),
    tick=st.sampled_from((0.001, 0.01)),
)
def test_random_fills_keep_the_grid_consistent(
    seed: int, anchor: float, bp: int, amount: int, down: int, tick: float
) -> None:
    grid = _ladder(anchor, amount, bp=bp, down=down, up=6)
    if grid.rung_qty(grid.up) < 100:
        return
    rng = random.Random(seed)
    x_base = 0
    live: dict[str, list[tuple[Binding, int]]] = {}  # side -> [(binding, filled)]
    settled: list[tuple[Binding, list[int]]] = []  # binding, cumulative fills as observed, since the last snap
    start = 0

    def _finish(side: str, filled: int) -> int:
        binding, _seen = live.pop(side)[0]
        settled[[b is binding for b, _ in settled].index(True)][1].append(filled)
        return binding.moved(filled)

    for _ in range(60):
        # Any order whose target no longer matches the plan is cancelled, possibly after more fills.
        for side in sorted(live):
            leg, (binding, filled) = grid.plan(side, x_base), live[side][0]  # type: ignore[arg-type]
            if leg is None or leg.target != binding.target:
                x_base += _finish(side, rng.choice((filled, rng.randint(filled, binding.full))))
        if not live:
            snapped = grid.snap(x_base)
            if snapped != x_base:
                x_base, start, settled = snapped, snapped, []
        for side in ("BUY", "SELL"):
            if side in live:
                continue
            leg = grid.plan(side, x_base)  # type: ignore[arg-type]
            if leg is None:
                edge = -grid.down * MICRO if side == "BUY" else grid.up * MICRO
                assert x_base == edge or live, f"{side} is stuck at {x_base}"
                assert abs(edge - x_base) < MICRO
                continue
            assert 100 <= leg.full <= grid.rung_qty(leg.target)
            live[side] = [(leg, 0)]
            settled.append((leg, [0]))
        if len(live) == 2:
            buy, sell = live["BUY"][0][0], live["SELL"][0][0]
            if buy.base == sell.base:
                assert grid.line_ticks("BUY", buy.target, tick) < grid.line_ticks("SELL", sell.target, tick)
        if live:
            side = rng.choice(sorted(live))
            binding, filled = live[side][0]
            filled = rng.choice((binding.full, rng.randint(filled, binding.full)))
            if filled == binding.full or rng.random() < 0.3:
                x_base += _finish(side, filled)
            else:
                settled[[b is binding for b, _ in settled].index(True)][1].append(filled)
                live[side] = [(binding, filled)]
        x = coordinate(x_base, [leg[0] for leg in live.values()])
        assert -grid.down * MICRO <= x <= grid.up * MICRO

        # The same fills give the same coordinate seen one by one, shuffled, all at once, or across a restart.
        one_by_one = start + sum(b.moved(n) - b.moved(p) for b, seen in settled for p, n in zip(seen, seen[1:]))
        totals = [(b, seen[-1]) for b, seen in settled]
        rng.shuffle(totals)
        cut = rng.randint(0, len(totals))
        merged = coordinate(start, totals[:cut])
        restored = [(msgspec.convert(msgspec.to_builtins(b), Binding), n) for b, n in totals[cut:]]
        assert x == one_by_one == coordinate(start, totals) == coordinate(merged, restored)
