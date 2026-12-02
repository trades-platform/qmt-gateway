"""Fixed-point int64 money/price arithmetic (1 yuan = 10_000 e4 units, §6.2)."""

from __future__ import annotations

import math
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

from qmt_gateway.constants import E_INVALID_PARAM
from qmt_gateway.errors import GatewayError

E4: int = 10_000
_DEC_E4 = Decimal(E4)
_DEC_ONE = Decimal("1")
MAX_VALID_LIMIT_PRICE_E4: int = 1_000_000 * E4
INT64_MIN: int = -(1 << 63)
INT64_MAX: int = (1 << 63) - 1


def to_e4(value: str | Decimal) -> int:
    """Convert an exact decimal string or Decimal (<=4 fractional digits) to int64 _e4."""
    if isinstance(value, bool) or not isinstance(value, (str, Decimal)):
        raise GatewayError(E_INVALID_PARAM, f"expected decimal string or Decimal, got {type(value).__name__}")
    try:
        dec = Decimal(value.strip()) if isinstance(value, str) else value
    except InvalidOperation as exc:
        raise GatewayError(E_INVALID_PARAM, f"invalid decimal value: {value!r}") from exc
    if not dec.is_finite():
        raise GatewayError(E_INVALID_PARAM, f"non-finite decimal value: {value!r}")
    normalized = dec.normalize()
    exponent = normalized.as_tuple().exponent
    if isinstance(exponent, int) and exponent < -4:
        raise GatewayError(E_INVALID_PARAM, f"decimal precision exceeds 4 places: {value!r}")
    scaled = dec * _DEC_E4
    result = int(scaled.to_integral_value(rounding=ROUND_HALF_UP))
    if result < INT64_MIN or result > INT64_MAX:
        raise GatewayError(E_INVALID_PARAM, f"e4 value out of int64 range: {value!r}")
    return result


def float_to_e4(value: float | int | None) -> int | None:
    """Convert an Agent boundary float/int observation to int64 _e4 using shortest repr + ROUND_HALF_UP."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        res = value * E4
        if res < INT64_MIN or res > INT64_MAX:
            return None
        return res
    if not math.isfinite(value):
        return None
    dec = Decimal(repr(float(value))) * _DEC_E4
    res = int(dec.to_integral_value(rounding=ROUND_HALF_UP))
    if res < INT64_MIN or res > INT64_MAX:
        return None
    return res


def e4_to_float(value_e4: int) -> float:
    """Convert int64 _e4 to float64 at the Agent passorder boundary."""
    return value_e4 / 10_000.0


def notional_e4(price_e4: int, qty: int) -> int:
    """Exact integer notional in _e4."""
    return price_e4 * qty


def avg_price_e4(amount_e4: int, qty: int) -> int | None:
    """Integer half-up average price in _e4 for qty > 0."""
    if qty <= 0:
        return None
    if amount_e4 >= 0:
        return (2 * amount_e4 + qty) // (2 * qty)
    return -((2 * (-amount_e4) + qty) // (2 * qty))


def is_tick_aligned(price_e4: int, tick_e4: int) -> bool:
    """Exact integer tick alignment check."""
    return tick_e4 > 0 and (price_e4 % tick_e4) == 0


def apply_slippage_buy_e4(price_e4: int, slippage_bp: int) -> int:
    """ceil(price_e4 * (10000 + bp) / 10000)."""
    return (price_e4 * (10_000 + slippage_bp) + 9_999) // 10_000


def apply_slippage_sell_e4(price_e4: int, slippage_bp: int) -> int:
    """floor(price_e4 * (10000 - bp) / 10000)."""
    return (price_e4 * (10_000 - slippage_bp)) // 10_000


def ratio_str_to_bp(value: str | Decimal) -> int:
    """Convert ratio decimal string (e.g. '1.6' -> 16000 bp) to basis points."""
    return to_e4(value)


def float_ratio_to_bp(value: float | int | None, scale: float = 1.0) -> int | None:
    """Convert broker maintenance ratio float with scale to basis points (2.35 -> 23500)."""
    if value is None or isinstance(value, bool):
        return None
    fv = float(value)
    if not math.isfinite(fv):
        return None
    dec = Decimal(repr(fv)) * Decimal(repr(float(scale))) * _DEC_E4
    return int(dec.to_integral_value(rounding=ROUND_HALF_UP))
