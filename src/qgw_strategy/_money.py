"""Internal yuan <-> fixed-point (1e-4 yuan) conversion and tick alignment (D3, D4, D8).

Pure stdlib only; avoids context-dependent ``Decimal`` arithmetic so strategy-side
``decimal.getcontext()`` precision or trap changes never alter price conversions.
Only ``round_price`` is re-exported through ``qgw_strategy.api``.
"""

from __future__ import annotations

import math
from decimal import Decimal
from typing import Any, Literal

_SCALE = 10_000
_INT64_MAX = (1 << 63) - 1
_NOISE_INV = 1_000  # 0.001 in 1e-4 yuan units == 1e-7 yuan


def _to_scaled_ratio(value: object, *, label: str) -> tuple[int, int]:
    """Return exact integer ratio ``(a, d)`` for ``value * 10_000`` without context-dependent Decimal ops."""
    if isinstance(value, bool):
        raise ValueError(f"{label} must be a finite number")
    if isinstance(value, int):
        return int(value) * _SCALE, 1
    if isinstance(value, float):
        fv = float(value)
        if not math.isfinite(fv):
            raise ValueError(f"{label} must be a finite number")
        num, den = Decimal(repr(fv)).as_integer_ratio()
        return num * _SCALE, den
    raise ValueError(f"{label} must be a finite number")


def _round_half_away(a: int, d: int) -> int:
    if a >= 0:
        return (2 * a + d) // (2 * d)
    return -((2 * (-a) + d) // (2 * d))


def _yuan_to_e4(value: object, *, allow_zero: bool, label: str) -> int:
    a, d = _to_scaled_ratio(value, label=label)
    if a < 0:
        raise ValueError(f"{label} must be non-negative" if allow_zero else f"{label} must be positive")
    if a == 0:
        if allow_zero:
            return 0
        raise ValueError(f"{label} must be positive")
    if a > _INT64_MAX * d:
        raise ValueError(f"{label} exceeds supported range")
    n = _round_half_away(a, d)
    if abs(a - n * d) * _NOISE_INV > d:
        raise ValueError(f"{label} has more than 4 decimal places")
    if n == 0:
        raise ValueError(f"{label} is too small to represent at 4 decimal places")
    return n


def yuan_to_e4(value: float | int, *, allow_zero: bool = False) -> int:
    """Convert yuan (up to 4 decimal places, allowing <=1e-7 yuan float noise) to internal int64."""
    return _yuan_to_e4(value, allow_zero=allow_zero, label="price")


def e4_to_yuan(value: int) -> float:
    """Convert internal fixed-point integer to yuan."""
    return value / _SCALE


def observed_yuan(raw: Any) -> float:
    """Normalize a raw bar price/amount observation to yuan rounded to 4 decimal places; never raises."""
    if raw is None or isinstance(raw, bool):
        return 0.0
    try:
        fv = float(raw)
    except (TypeError, ValueError, OverflowError):
        return 0.0
    if not math.isfinite(fv):
        return 0.0
    num, den = Decimal(repr(fv)).as_integer_ratio()
    return _round_half_away(num * _SCALE, den) / _SCALE


def round_price(price: float, tick: float, direction: Literal["down", "up"]) -> float:
    """Align ``price`` (yuan) to an integer multiple of ``tick`` (yuan) in the given direction."""
    if direction not in ("down", "up"):
        raise ValueError("direction must be 'down' or 'up'")
    tick_e4 = _yuan_to_e4(tick, allow_zero=False, label="tick")
    a, d = _to_scaled_ratio(price, label="price")
    if a <= 0:
        raise ValueError("price must be positive")
    if a > _INT64_MAX * d:
        raise ValueError("price exceeds supported range")
    n = _round_half_away(a, d)
    if n == 0:
        raise ValueError("price is too small to represent at 4 decimal places")
    if abs(a - n * d) * _NOISE_INV <= d:
        a, d = n, 1
    denom = d * tick_e4
    ticks = a // denom if direction == "down" else -(-a // denom)
    if ticks <= 0:
        raise ValueError("aligned price must be positive")
    aligned_e4 = ticks * tick_e4
    if aligned_e4 > _INT64_MAX:
        raise ValueError("aligned price exceeds supported range")
    return e4_to_yuan(aligned_e4)


__all__ = ["e4_to_yuan", "observed_yuan", "round_price", "yuan_to_e4"]
