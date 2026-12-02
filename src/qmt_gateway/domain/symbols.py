"""Symbol validation, instrument classification, lot rules, and price limit sanity (§6.5)."""

from __future__ import annotations

import re
from collections.abc import Mapping

from qmt_gateway.constants import E_INVALID_PARAM
from qmt_gateway.domain.enums import InstrumentClass
from qmt_gateway.domain.money import MAX_VALID_LIMIT_PRICE_E4
from qmt_gateway.errors import GatewayError

SYMBOL_RE = re.compile(r"^(\d{6})\.(SH|SZ)$")
DIRECT_REPAY_SYMBOL_RE = re.compile(r"^[0-9A-Za-z._]{0,16}$")

_EXCHANGE_ALIASES: dict[str, str] = {
    "SH": "SH",
    "SSE": "SH",
    "SZ": "SZ",
    "SZSE": "SZ",
}


def normalize_exchange(raw: str | None) -> str | None:
    if not raw:
        return None
    return _EXCHANGE_ALIASES.get(raw.strip().upper())


def parse_symbol(symbol: str) -> tuple[str, str]:
    """Validate and normalize standard A-share/ETF/CB symbol; rejects .BJ in Phase 1."""
    s = symbol.strip().upper()
    m = SYMBOL_RE.match(s)
    if not m:
        raise GatewayError(E_INVALID_PARAM, f"invalid symbol: {symbol!r}")
    return m.group(1), m.group(2)


def normalize_symbol(symbol: str) -> tuple[str, str, str]:
    """Return (canonical_symbol, code, exchange)."""
    code, exch = parse_symbol(symbol)
    return f"{code}.{exch}", code, exch


def classify_symbol(
    symbol: str,
    overrides: Mapping[str, InstrumentClass] | None = None,
) -> InstrumentClass:
    """Classify symbol into MAIN/STAR/GEM/ETF/CB using exchange & prefix rules (§6.5)."""
    canonical, code, exch = normalize_symbol(symbol)
    if overrides and canonical in overrides:
        return overrides[canonical]
    if exch == "SH":
        if code.startswith(("688", "689")):
            return InstrumentClass.STAR
        if code.startswith(("51", "56", "58")):
            return InstrumentClass.ETF
        if code.startswith(("110", "111", "113", "118")):
            return InstrumentClass.CB
        if code.startswith(("600", "601", "603", "605")):
            return InstrumentClass.MAIN
        return InstrumentClass.MAIN
    # SZ
    if code.startswith(("300", "301")):
        return InstrumentClass.GEM
    if code.startswith("159"):
        return InstrumentClass.ETF
    if code.startswith(("123", "127", "128")):
        return InstrumentClass.CB
    if code.startswith(("000", "001", "002", "003")):
        return InstrumentClass.MAIN
    return InstrumentClass.MAIN


def default_tick_e4(inst_class: InstrumentClass) -> int:
    """Default price tick in _e4: 100 (0.01 yuan) for equities, 10 (0.001 yuan) for ETF/CB."""
    if inst_class in (InstrumentClass.ETF, InstrumentClass.CB):
        return 10
    return 100


def validate_buy_qty(inst_class: InstrumentClass, qty: int) -> None:
    """Validate buy-side lot rules (§6.5)."""
    if qty <= 0:
        raise GatewayError(E_INVALID_PARAM, f"qty must be positive, got {qty}")
    if inst_class is InstrumentClass.STAR:
        if qty < 200:
            raise GatewayError(E_INVALID_PARAM, f"STAR buy qty must be >= 200, got {qty}")
        return
    if inst_class is InstrumentClass.CB:
        if qty % 10 != 0:
            raise GatewayError(E_INVALID_PARAM, f"CB buy qty must be multiple of 10, got {qty}")
        return
    if qty % 100 != 0:
        raise GatewayError(E_INVALID_PARAM, f"{inst_class.value} buy qty must be multiple of 100, got {qty}")


def sanitize_limit_prices(
    down_limit_e4: int | None,
    up_limit_e4: int | None,
) -> tuple[int | None, int | None]:
    """Validate price cage sanity (0 < down < up < 1e6*E4); invalid values become (None, None)."""
    if (
        down_limit_e4 is not None
        and up_limit_e4 is not None
        and 0 < down_limit_e4 < up_limit_e4 < MAX_VALID_LIMIT_PRICE_E4
    ):
        return down_limit_e4, up_limit_e4
    return None, None
