"""Fixed-point int64 money/price arithmetic (1 yuan = 10_000 e4 units, §6.2)."""

from __future__ import annotations

import math
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

from qmt_gateway.constants import E_INVALID_PARAM
from qmt_gateway.errors import GatewayError

E4: int = 10_000
E8: int = 100_000_000
_DEC_E4 = Decimal(E4)
_DEC_E8 = Decimal(E8)
_DEC_ONE = Decimal("1")
MAX_VALID_LIMIT_PRICE_E4: int = 1_000_000 * E4
INT64_MIN: int = -(1 << 63)
INT64_MAX: int = (1 << 63) - 1
_DEC_INT64_MIN = Decimal(INT64_MIN)
_DEC_INT64_MAX = Decimal(INT64_MAX)


def _dec_to_int64(dec: Decimal) -> int | None:
    """ROUND_HALF_UP a finite Decimal into int64; range-checked as Decimal so DBL_MAX never builds a 313-digit int."""
    q = dec.to_integral_value(rounding=ROUND_HALF_UP)
    if q < _DEC_INT64_MIN or q > _DEC_INT64_MAX:
        return None
    return int(q)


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
    return _dec_to_int64(Decimal(repr(float(value))) * _DEC_E4)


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
    try:
        fscale = float(scale)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(fscale):
        return None
    if isinstance(value, int):
        dec_v = Decimal(value)
    else:
        try:
            fv = float(value)
        except (TypeError, ValueError, OverflowError):
            return None
        if not math.isfinite(fv):
            return None
        dec_v = Decimal(repr(fv))
    return _dec_to_int64(dec_v * Decimal(repr(fscale)) * _DEC_E4)


def float_to_e8(value: float | int | None) -> int | None:
    """Convert float/int dimensionless factor to int64 _e8 (value * 10^8, ROUND_HALF_UP, §5.3.3)."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        res = value * E8
        if res < INT64_MIN or res > INT64_MAX:
            return None
        return res
    if not math.isfinite(value):
        return None
    return _dec_to_int64(Decimal(repr(float(value))) * _DEC_E8)


def ratio_bp(delta_e4: int, base_e4: int) -> int | None:
    """Compute round-half-away-from-zero basis points: round(delta_e4 * 10000 / base_e4); base_e4<=0 -> None."""
    if base_e4 <= 0:
        return None
    n = delta_e4 * 10_000
    q, r = divmod(abs(n), base_e4)
    if 2 * r >= base_e4:
        q += 1
    return -q if n < 0 else q


def conv_value_e4(
    face_value_e4: int | None,
    underlying_last_e4: int | None,
    conv_price_e4: int | None,
) -> int | None:
    """Pure integer rounded convertible bond conversion value in _e4; any input None or <=0 -> None (D-26)."""
    if face_value_e4 is None or underlying_last_e4 is None or conv_price_e4 is None:
        return None
    if face_value_e4 <= 0 or underlying_last_e4 <= 0 or conv_price_e4 <= 0:
        return None
    return (2 * face_value_e4 * underlying_last_e4 + conv_price_e4) // (2 * conv_price_e4)
