"""Geometric grid arithmetic: lines, rung sizes, planning and settlement. Pure functions, no I/O.

The position on the grid is a coordinate: 0 is the anchor, -1 one rung below. It is kept as an integer number of
micro-rungs and moves only through fills, never derived from the shares held.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from fractions import Fraction

import msgspec

from qgw_strategy.api import Side
from strategies._common.ticks import LOT, floor_lot, order_ticks

MICRO = 1_000_000
# Shares. Partly filled orders each leave the coordinate up to a micro-rung short of the exact fraction, so a remainder
# of whole lots converts back to slightly less. Kept far below a share: a remainder just under a lot is not a lot.
_ROUNDING = Fraction(1, 10)


class Binding(msgspec.Struct, frozen=True, kw_only=True):
    """What one order means to the grid, fixed before it is sent."""

    target: int  # rung reached once ``full`` shares are filled
    base: int  # coordinate it was planned from, in micro-rungs
    full: int  # planned shares; the order itself may be smaller

    def moved(self, filled: int) -> int:
        """Coordinate change after ``filled`` cumulative shares; exactly ``target - base`` once full.

        Depends on nothing but this order's own total, so contributions add up in any order.
        """
        if not 0 <= filled <= self.full:
            raise ValueError(f"filled {filled} is outside 0..{self.full}")
        distance = self.target * MICRO - self.base
        step = abs(distance) * filled // self.full
        return step if distance >= 0 else -step


def coordinate(x_base: int, fills: Iterable[tuple[Binding, int]]) -> int:
    """Settled coordinate plus the contribution of every order not merged into it yet."""
    return x_base + sum(binding.moved(filled) for binding, filled in fills)


def adopted_pct(qty: int, anchor: Fraction, capital: Fraction, max_pos_pct: int) -> Fraction:
    """Share of the capital an adopted holding takes up at the anchor price, in percent."""
    return min(Fraction(max_pos_pct), qty * anchor * 100 / capital)


def down_rungs(max_rungs: int, max_pos_pct: int, base_pct: int | Fraction, rung_pct: int) -> int:
    """How many rungs may be bought below the anchor before the position limit is reached."""
    return max(0, min(max_rungs, int((max_pos_pct - base_pct) // rung_pct)))


@dataclass(frozen=True, slots=True)
class Ladder:
    anchor: Fraction
    grid_bp: int
    rung_amount: Fraction
    down: int  # lowest reachable rung is -down
    up: int

    def line(self, j: int) -> Fraction:
        return self.anchor * Fraction(10_000 + self.grid_bp, 10_000) ** j

    def line_ticks(self, side: Side, j: int, tick: float) -> int:
        return order_ticks(side, self.line(j), tick)

    def rung_qty(self, j: int) -> int:
        """Shares of one rung. Depends on the line only, not on the price an order is sent at."""
        return floor_lot(self.rung_amount / self.line(j))

    def _lots(self, distance: int, j: int) -> int:
        """Whole-lot shares worth ``distance`` micro-rungs of rung ``j``."""
        qty = self.rung_qty(j)
        slack = max(_ROUNDING, Fraction(qty, MICRO))  # one micro-rung is more than that on very large rungs
        return min(qty, floor_lot(Fraction(distance * qty, MICRO) + slack))

    def scaled(self, ratio: Fraction) -> Ladder:
        """The same grid after an ex-right price ratio; coordinates stay valid."""
        return Ladder(self.anchor * ratio, self.grid_bp, self.rung_amount, self.down, self.up)

    def plan(self, side: Side, x: int) -> Binding | None:
        """Next order of ``side`` from settled coordinate ``x``, or None when that side has nothing to do.

        A remainder worth less than a lot cannot be ordered by itself, so the target moves one rung further and
        that order absorbs it. It still trades only one rung's worth of shares.
        """
        step = -1 if side == "BUY" else 1
        target = -(-x // MICRO) - 1 if side == "BUY" else x // MICRO + 1
        distance = abs(target * MICRO - x)
        if not -self.down <= target <= self.up:
            return None
        full = self._lots(distance, target)
        if full < LOT and distance < MICRO:
            target += step
            if not -self.down <= target <= self.up:
                return None
            full = self.rung_qty(target)
        return Binding(target=target, base=x, full=full) if full >= LOT else None

    def snap(self, x: int) -> int:
        """Drop a remainder worth less than a lot to the nearest rung. Only valid with no order in flight."""
        nearest = (x + MICRO // 2) // MICRO
        return nearest * MICRO if self._lots(abs(nearest * MICRO - x), nearest) < LOT else x
