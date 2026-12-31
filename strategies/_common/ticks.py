"""Exact price, tick and lot arithmetic. Prices are yuan; a tick count is an integer multiple of the price tick."""

from __future__ import annotations

import math
from fractions import Fraction
from typing import Literal

from qgw_strategy.api import Side, round_price

LOT = 100
# Above the usual commission plus transfer fee; brokers charge at least 5 yuan per order.
FEE_RATE_BP = 3
MIN_FEE_YUAN = 5.0


def exact(value: float | int) -> Fraction:
    """The decimal number a price displays as, free of binary float noise."""
    return Fraction(repr(float(value)))


def to_ticks(price: float | Fraction, tick: float, direction: Literal["down", "up"]) -> int:
    """Price as a tick count, rounded in ``direction``; raises ``ValueError`` if nothing positive is left."""
    return int(exact(round_price(float(price), tick, direction)) / exact(tick))


def order_ticks(side: Side, price: float | Fraction, tick: float) -> int:
    """Order price in ticks: never pays more than ``price`` on a buy, never asks less on a sell."""
    return to_ticks(price, tick, "down" if side == "BUY" else "up")


def to_yuan(ticks: int, tick: float) -> float:
    return round_price(float(ticks * exact(tick)), tick, "down")


def floor_lot(qty: int | Fraction) -> int:
    return max(0, int(qty // LOT) * LOT)


def fee_reserve(amount: float, *, rate_bp: int = FEE_RATE_BP, min_fee: float = MIN_FEE_YUAN) -> float:
    """Cash to keep aside for the fee of a buy worth ``amount``, rounded up to the cent."""
    if amount <= 0:
        return 0.0
    fee = max(exact(amount) * rate_bp / 10_000, exact(min_fee))
    return math.ceil(fee * 100) / 100
