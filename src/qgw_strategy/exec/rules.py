"""A-share microstructure rules (I3 & I9) aligned with ``qmt_gateway.domain.symbols``.

Zero ``qmt_gateway`` imports so ``qgw_strategy.exec`` respects all ``import-linter`` contracts.
"""

from __future__ import annotations

import datetime
import re
from collections.abc import Mapping
from typing import Literal

import msgspec

from qgw_strategy.api import InstrumentView, MarketPhase, Side
from qgw_strategy.exec.api import ExecValidationError

InstrumentClass = Literal["MAIN", "GEM", "ETF", "STAR", "CB"]

SYMBOL_RE = re.compile(r"^(\d{6})\.(SH|SZ)$")
MAX_VALID_LIMIT_PRICE_E4 = 1_000_000 * 10_000
CST_TZ = datetime.timezone(datetime.timedelta(hours=8))

CLOSE_NO_CANCEL_START_MIN = 14 * 60 + 57  # 14:57 CST
CLOSE_NO_CANCEL_END_MIN = 15 * 60  # 15:00 CST


class InstrumentRules(msgspec.Struct, frozen=True):
    """Per-InstrumentClass order quantity, step, and default tick rules (doc §4.1 I9)."""

    inst_class: InstrumentClass
    min_buy_qty: int
    buy_step: int
    default_tick_e4: int
    allow_sell_odd_lot: bool = True


INSTRUMENT_RULES: dict[InstrumentClass, InstrumentRules] = {
    "MAIN": InstrumentRules(inst_class="MAIN", min_buy_qty=100, buy_step=100, default_tick_e4=100),
    "GEM": InstrumentRules(inst_class="GEM", min_buy_qty=100, buy_step=100, default_tick_e4=100),
    "ETF": InstrumentRules(inst_class="ETF", min_buy_qty=100, buy_step=100, default_tick_e4=10),
    "STAR": InstrumentRules(inst_class="STAR", min_buy_qty=200, buy_step=1, default_tick_e4=100),
    "CB": InstrumentRules(inst_class="CB", min_buy_qty=10, buy_step=10, default_tick_e4=10),
}


def parse_symbol(symbol: str) -> tuple[str, str]:
    """Validate and split canonical ``DDDDDD.(SH|SZ)`` symbol."""
    s = symbol.strip().upper()
    m = SYMBOL_RE.match(s)
    if m is None:
        raise ExecValidationError(f"invalid symbol: {symbol!r}")
    return m.group(1), m.group(2)


def classify_symbol(
    symbol: str,
    overrides: Mapping[str, InstrumentClass] | None = None,
) -> InstrumentClass:
    """Classify A-share/ETF/CB symbol into MAIN/GEM/ETF/STAR/CB."""
    code, exch = parse_symbol(symbol)
    canonical = f"{code}.{exch}"
    if overrides and canonical in overrides:
        return overrides[canonical]
    if exch == "SH":
        if code.startswith(("688", "689")):
            return "STAR"
        if code.startswith(("51", "56", "58")):
            return "ETF"
        if code.startswith(("110", "111", "113", "118")):
            return "CB"
        return "MAIN"
    # SZ
    if code.startswith(("300", "301")):
        return "GEM"
    if code.startswith("159"):
        return "ETF"
    if code.startswith(("123", "127", "128")):
        return "CB"
    return "MAIN"


def instrument_rules(
    symbol: str,
    overrides: Mapping[str, InstrumentClass] | None = None,
) -> InstrumentRules:
    """Return ``InstrumentRules`` for ``symbol``."""
    return INSTRUMENT_RULES[classify_symbol(symbol, overrides=overrides)]


def default_tick_e4_for_symbol(symbol: str) -> int:
    """Return default tick in ``_e4`` for a valid symbol, falling back to 100 on unknown format."""
    try:
        return instrument_rules(symbol).default_tick_e4
    except ExecValidationError:
        return 100


def effective_tick_e4(instrument: InstrumentView, rules: InstrumentRules) -> int:
    """Compute effective price tick in ``_e4`` respecting ETF/CB 0.001 precision."""
    if instrument.price_tick_e4 <= 0:
        return rules.default_tick_e4
    if rules.inst_class in ("ETF", "CB"):
        return min(instrument.price_tick_e4, rules.default_tick_e4)
    return instrument.price_tick_e4


def normalize_instrument(instrument: InstrumentView, rules: InstrumentRules) -> InstrumentView:
    """Return an ``InstrumentView`` with effective tick normalized for its ``InstrumentClass``."""
    tick = effective_tick_e4(instrument, rules)
    if tick == instrument.price_tick_e4:
        return instrument
    return InstrumentView(
        symbol=instrument.symbol,
        exchange=instrument.exchange,
        name=instrument.name,
        price_tick_e4=tick,
        up_limit_e4=instrument.up_limit_e4,
        down_limit_e4=instrument.down_limit_e4,
        pre_close_e4=instrument.pre_close_e4,
        suspended=instrument.suspended,
    )


def validate_request_qty(rules: InstrumentRules, side: Side, qty: int) -> None:
    """Validate parent ``ExecRequest.qty`` per I9 (sell-only odd lot; strict buy min_qty/step)."""
    if type(qty) is not int or qty <= 0:
        raise ExecValidationError(f"qty must be a positive integer, got {qty!r}")
    if side == "SELL":
        return
    if qty < rules.min_buy_qty:
        raise ExecValidationError(
            f"{rules.inst_class} BUY qty {qty} < min_buy_qty {rules.min_buy_qty} (odd lot allowed on SELL only)"
        )
    if (qty - rules.min_buy_qty) % rules.buy_step != 0:
        raise ExecValidationError(
            f"{rules.inst_class} BUY qty {qty} violates buy_step={rules.buy_step} from min_buy_qty={rules.min_buy_qty}"
        )


def align_child_qty(
    rules: InstrumentRules,
    side: Side,
    requested_qty: int | None,
    remaining_qty: int,
) -> tuple[int, str | None]:
    """Align a child order quantity under I1 + I9.

    Returns ``(aligned_qty, reason)``:
    - For BUY: returns ``(0, "below_min_buy_qty")`` if ``remaining_qty < rules.min_buy_qty``;
      otherwise floors ``min(requested_qty, remaining_qty)`` to ``min_buy_qty + k * buy_step``.
    - For SELL: if ``remaining_qty < rules.min_buy_qty`` (odd lot), ALWAYS emits the full
      ``remaining_qty`` in one sweep (never splits or drops odd lots). If ``requested_qty`` is
      omitted or covers ``remaining_qty``, emits ``remaining_qty``; otherwise aligns partial
      slices down to a round lot so odd lots are preserved intact for the final sweep.
    """
    if remaining_qty <= 0:
        return 0, "no_remaining_qty"

    if side == "BUY":
        if remaining_qty < rules.min_buy_qty:
            return 0, "below_min_buy_qty"
        target = remaining_qty if requested_qty is None else min(requested_qty, remaining_qty)
        if target < rules.min_buy_qty:
            return 0, "slice_below_min_buy_qty"
        aligned = rules.min_buy_qty + ((target - rules.min_buy_qty) // rules.buy_step) * rules.buy_step
        return aligned, None

    # SELL: odd lot must be swept completely in one order
    if remaining_qty < rules.min_buy_qty:
        return remaining_qty, None
    if requested_qty is None or requested_qty >= remaining_qty:
        return remaining_qty, None
    if requested_qty < rules.min_buy_qty:
        return 0, "partial_sell_odd_lot_forbidden"
    aligned = rules.min_buy_qty + ((requested_qty - rules.min_buy_qty) // rules.buy_step) * rules.buy_step
    return aligned, None


def sanitize_limit_prices(
    down_limit_e4: int | None,
    up_limit_e4: int | None,
) -> tuple[int | None, int | None]:
    """Validate price cage sanity (``0 < down < up < MAX_VALID_LIMIT_PRICE_E4``)."""
    if (
        down_limit_e4 is not None
        and up_limit_e4 is not None
        and 0 < down_limit_e4 < up_limit_e4 < MAX_VALID_LIMIT_PRICE_E4
    ):
        return down_limit_e4, up_limit_e4
    return None, None


def clamp_and_round_price(
    side: Side,
    raw_price_e4: int,
    *,
    instrument: InstrumentView,
    rules: InstrumentRules,
    limit_price_e4: int | None = None,
    ref_price_e4: int | None = None,
    max_slippage_bp: int | None = None,
) -> tuple[int | None, str | None]:
    """Enforce I3: suspended check, protection limit, slippage cap, price cage, and directional tick rounding.

    - BUY rounds DOWN to ``tick`` and satisfies ``px <= limit_price_e4``, ``px <= slip_cap``, ``down <= px <= up``.
    - SELL rounds UP to ``tick`` and satisfies ``px >= limit_price_e4``, ``px >= slip_floor``, ``down <= px <= up``.
    """
    if instrument.suspended:
        return None, "instrument_suspended"
    if raw_price_e4 <= 0:
        return None, "invalid_price"

    tick = effective_tick_e4(instrument, rules)
    down, up = sanitize_limit_prices(instrument.down_limit_e4, instrument.up_limit_e4)

    if side == "BUY":
        lower = down if down is not None else tick
        upper_caps: list[int] = []
        if up is not None:
            upper_caps.append(up)
        if limit_price_e4 is not None:
            upper_caps.append(limit_price_e4)
        if ref_price_e4 is not None and ref_price_e4 > 0 and max_slippage_bp is not None:
            upper_caps.append((ref_price_e4 * (10_000 + max_slippage_bp)) // 10_000)
        upper = min(upper_caps) if upper_caps else None

        if upper is not None and upper < lower:
            return None, "price_bounds_infeasible"

        px = raw_price_e4
        if upper is not None and px > upper:
            px = upper
        if px < lower:
            px = lower

        px = (px // tick) * tick
        if px < lower:
            px = ((lower + tick - 1) // tick) * tick
        if px <= 0 or (upper is not None and px > upper):
            return None, "price_bounds_infeasible"
        return px, None

    # SELL
    lower_floors: list[int] = [tick]
    if down is not None:
        lower_floors.append(down)
    if limit_price_e4 is not None:
        lower_floors.append(limit_price_e4)
    if ref_price_e4 is not None and ref_price_e4 > 0 and max_slippage_bp is not None:
        slip_floor = (ref_price_e4 * max(0, 10_000 - max_slippage_bp) + 9_999) // 10_000
        lower_floors.append(max(tick, slip_floor))
    lower = max(lower_floors)
    upper = up

    if upper is not None and lower > upper:
        return None, "price_bounds_infeasible"

    px = raw_price_e4
    if px < lower:
        px = lower
    if upper is not None and px > upper:
        px = upper

    px = ((px + tick - 1) // tick) * tick
    if upper is not None and px > upper:
        px = (upper // tick) * tick
    if px <= 0 or px < lower:
        return None, "price_bounds_infeasible"
    return px, None


def cst_datetime(now_us: int) -> datetime.datetime:
    """Convert epoch microseconds to Asia/Shanghai (UTC+8) datetime."""
    return datetime.datetime.fromtimestamp(now_us / 1_000_000.0, tz=CST_TZ)


def trading_day_from_us(now_us: int) -> str:
    """Return ``YYYYMMDD`` trading date in CST (UTC+8)."""
    return cst_datetime(now_us).strftime("%Y%m%d")


def is_close_no_cancel_window(now_us: int, phase: MarketPhase) -> bool:
    """Return ``True`` during the closing call auction no-cancel window (14:57–15:00 CST)."""
    if phase != "NO_CANCEL":
        return False
    dt = cst_datetime(now_us)
    mins = dt.hour * 60 + dt.minute
    return CLOSE_NO_CANCEL_START_MIN <= mins < CLOSE_NO_CANCEL_END_MIN


def is_morning_no_cancel_window(now_us: int, phase: MarketPhase) -> bool:
    """Return ``True`` during morning ``NO_CANCEL`` (e.g. 09:20–09:25 CST) or ``CALL_AUCTION``."""
    if phase == "CALL_AUCTION":
        return True
    if phase == "NO_CANCEL":
        return not is_close_no_cancel_window(now_us, phase)
    return False


__all__ = [
    "CLOSE_NO_CANCEL_END_MIN",
    "CLOSE_NO_CANCEL_START_MIN",
    "CST_TZ",
    "INSTRUMENT_RULES",
    "InstrumentClass",
    "InstrumentRules",
    "MAX_VALID_LIMIT_PRICE_E4",
    "SYMBOL_RE",
    "align_child_qty",
    "clamp_and_round_price",
    "classify_symbol",
    "cst_datetime",
    "default_tick_e4_for_symbol",
    "effective_tick_e4",
    "instrument_rules",
    "is_close_no_cancel_window",
    "is_morning_no_cancel_window",
    "normalize_instrument",
    "parse_symbol",
    "sanitize_limit_prices",
    "trading_day_from_us",
    "validate_request_qty",
]
