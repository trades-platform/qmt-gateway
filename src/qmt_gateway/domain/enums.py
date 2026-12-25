"""Domain enumerations serialized as uppercase snake_case strings (§6.1)."""

from __future__ import annotations

from enum import StrEnum


class AccountType(StrEnum):
    STOCK = "STOCK"
    CREDIT = "CREDIT"


class Side(StrEnum):
    BUY = "BUY"
    SELL = "SELL"
    NONE = "NONE"


class OrderBiz(StrEnum):
    BUY = "BUY"
    SELL = "SELL"
    COLLATERAL_BUY = "COLLATERAL_BUY"
    COLLATERAL_SELL = "COLLATERAL_SELL"
    MARGIN_BUY = "MARGIN_BUY"
    SHORT_SELL = "SHORT_SELL"
    SELL_TO_REPAY = "SELL_TO_REPAY"
    BUY_TO_RETURN = "BUY_TO_RETURN"
    RETURN_STOCK = "RETURN_STOCK"
    DIRECT_REPAY = "DIRECT_REPAY"


class RiskClass(StrEnum):
    OPEN_LONG = "OPEN_LONG"
    OPEN_SHORT = "OPEN_SHORT"
    REDUCE = "REDUCE"
    NON_TRADE = "NON_TRADE"


class PriceType(StrEnum):
    LIMIT = "LIMIT"
    LATEST = "LATEST"
    SH_BEST5_IOC = "SH_BEST5_IOC"
    SH_BEST5_TO_LIMIT = "SH_BEST5_TO_LIMIT"
    COUNTER_BEST = "COUNTER_BEST"
    OWN_BEST = "OWN_BEST"
    SZ_IOC = "SZ_IOC"
    SZ_BEST5_IOC = "SZ_BEST5_IOC"
    SZ_FOK = "SZ_FOK"


class InstrumentClass(StrEnum):
    MAIN = "MAIN"
    STAR = "STAR"
    GEM = "GEM"
    ETF = "ETF"
    CB = "CB"


class FeeClass(StrEnum):
    STOCK = "STOCK"
    FUND = "FUND"
    BOND = "BOND"


class OrderState(StrEnum):
    SUBMITTING = "SUBMITTING"
    SUBMITTED = "SUBMITTED"
    ACCEPTED = "ACCEPTED"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    CANCEL_PENDING = "CANCEL_PENDING"
    UNKNOWN = "UNKNOWN"
    FILLED = "FILLED"
    CANCELLED = "CANCELLED"
    REJECTED = "REJECTED"
    EXPIRED = "EXPIRED"

    @property
    def rank(self) -> int:
        return _STATE_RANK[self]

    @property
    def is_terminal(self) -> bool:
        return self in _TERMINAL_STATES


_STATE_RANK: dict[OrderState, int] = {
    OrderState.SUBMITTING: 1,
    OrderState.SUBMITTED: 2,
    OrderState.UNKNOWN: 2,
    OrderState.ACCEPTED: 3,
    OrderState.PARTIALLY_FILLED: 4,
    OrderState.CANCEL_PENDING: 5,
    OrderState.FILLED: 9,
    OrderState.CANCELLED: 9,
    OrderState.REJECTED: 9,
    OrderState.EXPIRED: 9,
}

_TERMINAL_STATES: frozenset[OrderState] = frozenset(
    {
        OrderState.FILLED,
        OrderState.CANCELLED,
        OrderState.REJECTED,
        OrderState.EXPIRED,
    }
)


class StateSource(StrEnum):
    GATEWAY = "GATEWAY"
    BROKER = "BROKER"


class CancelState(StrEnum):
    NONE = "NONE"
    DEFERRED = "DEFERRED"
    SENT = "SENT"
    ACCEPTED = "ACCEPTED"
    FAILED = "FAILED"
    DONE = "DONE"


class QuoteLevel(StrEnum):
    LEVEL_1 = "LEVEL_1"
    LEVEL_2 = "LEVEL_2"


class AccountReadiness(StrEnum):
    OFFLINE = "OFFLINE"
    RECONCILING = "RECONCILING"
    READY = "READY"
    DEGRADED = "DEGRADED"
