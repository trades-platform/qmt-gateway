"""Thin strategy contract: yuan-denominated DTOs, BrokerAdapter, Context, and Strategy ABC (R§6.1, B7).

Pure stdlib + ``msgspec`` only — zero ``qmt_gateway`` imports. User strategies under ``strategies/``
may ONLY import from ``qgw_strategy.api`` (and ``qgw_strategy.testing`` in tests).
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Annotated, Any, ClassVar, Literal, Protocol, runtime_checkable

import msgspec

from qgw_strategy._money import round_price

Side = Literal["BUY", "SELL"]
StrategyMode = Literal["live", "paper", "observe"]
MarketPhase = Literal[
    "PRE_OPEN",
    "CALL_AUCTION",
    "NO_CANCEL",
    "CONTINUOUS",
    "MIDDAY_BREAK",
    "CLOSED",
    "UNKNOWN",
]

DividendType = Literal["none", "front", "back", "front_ratio", "back_ratio"]

MAX_BARS_BATCH_SYMBOLS = 50
MAX_QUERY_CIDS = 100


@dataclass(frozen=True, slots=True)
class SecretRefMarker:
    """Type metadata marking a Params field as a mandatory ``${ENV:VAR}`` reference (§9.6)."""

    kind: Literal["env_ref"] = "env_ref"


# Annotate sensitive strategy Params fields with ``SecretRef`` so plaintext values fail validation.
SecretRef = Annotated[str, SecretRefMarker()]


# ------------------------------------------------------------------ Params semantic types & x-qgw-* UI metadata

# Canonical uppercase ``NNNNNN.SH`` / ``NNNNNN.SZ``. ``[0-9]`` rejects full-width digits, and ``(?!\n)`` rejects a
# trailing newline that Python's ``$`` would accept; the pattern means the same in Python and in browsers.
SYMBOL_PATTERN = r"^[0-9]{6}\.(SH|SZ)$(?!\n)"
MAX_SYMBOL_LIST = 500
BAR_PERIODS = ("1m", "5m", "15m", "30m", "60m", "1d", "1w", "1mon")

ParamGroup = Literal["primary", "params", "advanced"]

Symbol = Annotated[
    str,
    msgspec.Meta(
        pattern=SYMBOL_PATTERN,
        extra_json_schema={"x-qgw-widget": "symbol", "x-qgw-group": "primary"},
    ),
]

# Duplicates and ``MAX_SYMBOL_LIST`` are enforced in ``config.expand_and_validate_params``: msgspec has no uniqueness
# check, and a ``max_length`` here would stop strategies from declaring their own tighter limit.
SymbolList = Annotated[
    tuple[Symbol, ...],
    msgspec.Meta(
        min_length=1,
        extra_json_schema={"x-qgw-widget": "symbol-list", "x-qgw-group": "primary", "uniqueItems": True},
    ),
]

BarPeriod = Annotated[
    Literal["1m", "5m", "15m", "30m", "60m", "1d", "1w", "1mon"],
    msgspec.Meta(extra_json_schema={"x-qgw-widget": "period"}),
]


def param_meta(
    *,
    title: str | None = None,
    description: str | None = None,
    widget: str | None = None,
    group: ParamGroup | None = None,
    options: Sequence[tuple[Any, str] | tuple[Any, str, str]] | None = None,
    unit: str | None = None,
    placeholder: str | None = None,
    ge: float | None = None,
    gt: float | None = None,
    le: float | None = None,
    lt: float | None = None,
    min_length: int | None = None,
    max_length: int | None = None,
    pattern: str | None = None,
    extra: Mapping[str, Any] | None = None,
) -> msgspec.Meta:
    """Build a ``msgspec.Meta`` carrying the ``x-qgw-*`` form metadata.

    ``options`` lists ``(value, label)`` or ``(value, label, hint)`` for ``Literal`` / enum fields. Metadata only
    affects how the form is rendered; allowed values always come from the annotated type. Keys merge with those of
    ``Symbol`` / ``SymbolList`` / ``BarPeriod``, so only what differs needs to be given.
    """
    xmeta: dict[str, Any] = dict(extra or {})
    for key, value in (("widget", widget), ("group", group), ("unit", unit), ("placeholder", placeholder)):
        if value is not None:
            xmeta[f"x-qgw-{key}"] = value
    if options is not None:
        xmeta["x-qgw-options"] = [dict(zip(("value", "label", "hint"), opt, strict=False)) for opt in options]
    kwargs: dict[str, Any] = {
        "title": title,
        "description": description,
        "ge": ge,
        "gt": gt,
        "le": le,
        "lt": lt,
        "min_length": min_length,
        "max_length": max_length,
        "pattern": pattern,
        "extra_json_schema": xmeta or None,
    }
    return msgspec.Meta(**kwargs)


# ------------------------------------------------------------------ exceptions


class StrategyError(Exception):
    """Base exception for strategy runtime errors."""


class NotLive(StrategyError):
    """Raised when a strategy attempts to place/modify orders while not live or under a stale takeover round."""


class RiskPausedError(StrategyError):
    """Raised when Gateway risk controls / switches / breakers refuse an order (strategy should back off)."""

    def __init__(self, code: str, msg: str = "") -> None:
        super().__init__(f"{code}: {msg}" if msg else code)
        self.code = code
        self.msg = msg


class OrderRejected(StrategyError):
    """Raised when Gateway / broker definitively rejects an order for a business/validation/allocation reason."""

    def __init__(self, code: str, msg: str = "") -> None:
        super().__init__(f"{code}: {msg}" if msg else code)
        self.code = code
        self.msg = msg


class OrderOutcomeUnknown(StrategyError):
    """Raised when an order outcome is ambiguous (e.g. ``E_TIMEOUT`` / disconnect); do not re-order blindly."""

    def __init__(self, code: str, msg: str = "", *, cid: str = "") -> None:
        super().__init__(f"{code}: {msg}" if msg else code)
        self.code = code
        self.msg = msg
        self.cid = cid


class OrderNotSent(StrategyError):
    """Raised when persisting the local intent failed, so the order request provably never left this process.

    The only ``place()`` failure after which the caller may roll its own intent back; any failure once the request
    may have been sent raises something else.
    """

    def __init__(self, msg: str = "", *, cid: str = "") -> None:
        super().__init__(msg)
        self.msg = msg
        self.cid = cid


class QueryFailed(StrategyError):
    """Raised when a query failed. A query that succeeds without data returns an empty result instead."""

    def __init__(self, code: str, msg: str = "") -> None:
        super().__init__(f"{code}: {msg}" if msg else code)
        self.code = code
        self.msg = msg


# ------------------------------------------------------------------ DTOs (yuan prices/amounts, *_us timestamps)


class Params(msgspec.Struct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Base class for strongly-typed strategy Params (subclass and define fields)."""


class OrderRef(msgspec.Struct, frozen=True, kw_only=True):
    account: str
    cid: str
    order_uid: int


class OrderView(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    order_uid: int
    account: str
    cid: str
    symbol: str
    side: Side
    qty: int
    price: float
    state: str
    filled_qty: int = 0
    filled_amount: float = 0.0
    unproven_qty: int = 0
    broker_order_id: str | None = None
    reject_code: str | None = None
    created_us: int = 0
    updated_us: int = 0

    @property
    def is_terminal(self) -> bool:
        return self.state in ("FILLED", "CANCELLED", "REJECTED", "EXPIRED")

    @property
    def ref(self) -> OrderRef:
        return OrderRef(account=self.account, cid=self.cid, order_uid=self.order_uid)


class PositionView(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    account: str
    symbol: str
    total_qty: int
    sellable_qty: int
    reserved_sell_qty: int = 0
    free_sellable_qty: int = 0
    cost: float = 0.0
    cost_price: float | None = None


class AssetView(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    account: str
    cash: float
    reserved_cash: float = 0.0
    free_cash: float = 0.0
    owner_version: int = 0
    ready: bool = True
    not_ready_reason: str | None = None
    ts_us: int = 0


class QuoteView(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    symbol: str
    last_price: float
    bid1: float | None = None
    ask1: float | None = None
    bid1_vol: int = 0
    ask1_vol: int = 0
    volume: int = 0
    amount: float = 0.0
    ts_us: int = 0  # exchange time, or receive time when the source has no exchange time
    source: str = "qmt"
    stale: bool = False
    pre_close: float | None = None
    exch_ts_us: int | None = None  # None when the source has no exchange time (never the receive time)
    recv_ts_us: int | None = None


class Bar(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    """``ts_us`` is the bar's end time (15:00 exchange time for daily and longer periods), 0 when unknown."""

    symbol: str
    period: str
    ts_us: int
    open: float
    high: float
    low: float
    close: float
    volume: int = 0
    amount: float = 0.0


class InstrumentView(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    symbol: str
    exchange: str
    name: str | None = None
    price_tick: float | None = None
    up_limit: float | None = None
    down_limit: float | None = None
    pre_close: float | None = None
    suspended: bool = False


class CorporateActionView(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    """One ex-dividend event; ratios are per share held (10-for-3 bonus -> ``bonus_ratio=0.3``)."""

    symbol: str
    ex_day: str
    cash_per_share: float = 0.0
    bonus_ratio: float = 0.0
    transfer_ratio: float = 0.0
    allot_ratio: float = 0.0
    allot_price: float = 0.0


class UnprovenView(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    order_uid: int
    symbol: str
    side: str
    qty: int
    reason: str | None = None


class FreezeView(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    symbol: str
    side: str
    reason: str
    ts_us: int = 0


class AccountSnapshot(msgspec.Struct, frozen=True, kw_only=True):
    """This strategy's view of one account at a single point in time.

    ``watermark`` is comparable with ``OrderQueryResult.watermark``: equal values mean no order event of this
    strategy happened on the account between the two reads.
    """

    account: str
    asset: AssetView
    positions: tuple[PositionView, ...]
    unproven: tuple[UnprovenView, ...]
    frozen: tuple[FreezeView, ...]
    trading_day: str
    ready: bool
    not_ready_reason: str | None
    watermark: int
    version: int
    ts_us: int


class OrderQueryResult(msgspec.Struct, frozen=True, kw_only=True):
    account: str
    orders: tuple[OrderView, ...]
    watermark: int | None  # None when the broker cannot provide one


class SessionGeneration(msgspec.Struct, frozen=True, kw_only=True):
    """Data epoch plus the confirmed takeover. Compare for equality only: ``round`` restarts with the gateway."""

    seq_epoch: str
    takeover_id: str | None = None
    round: int = 0


class StartSnapshot(msgspec.Struct, frozen=True, kw_only=True):
    """Consistent initial view passed into ``Strategy.on_start(ctx, snapshot)``."""

    mode: StrategyMode
    accounts: tuple[str, ...]
    orders: tuple[OrderView, ...]
    positions: Mapping[str, tuple[PositionView, ...]]
    assets: Mapping[str, AssetView]
    restored: bool
    ts_us: int


# ------------------------------------------------------------------ interfaces


class StrategyLogger(Protocol):
    def debug(self, msg: str, **fields: Any) -> None: ...
    def info(self, msg: str, **fields: Any) -> None: ...
    def warning(self, msg: str, **fields: Any) -> None: ...
    def error(self, msg: str, **fields: Any) -> None: ...


@runtime_checkable
class StateStore(Protocol):
    """Simple key-value JSON state persisted atomically to the strategy's local state store."""

    @property
    def data(self) -> dict[str, Any]: ...
    def get(self, key: str, default: Any = None) -> Any: ...
    def set(self, key: str, value: Any) -> None: ...
    def save(self) -> None: ...


class BrokerAdapter(ABC):
    """Unified async broker surface implemented by ``GatewayBroker``, ``PaperBroker``, and ``FakeBroker``."""

    @property
    @abstractmethod
    def live(self) -> bool: ...

    @abstractmethod
    async def place(
        self,
        account: str,
        symbol: str,
        side: Side,
        qty: int,
        *,
        price: float,
        cid: str | None = None,
    ) -> OrderRef: ...

    @abstractmethod
    async def cancel(self, ref: OrderRef) -> None: ...

    @abstractmethod
    async def open_orders(self, account: str | None = None) -> list[OrderView]: ...

    @abstractmethod
    async def positions(self, account: str) -> list[PositionView]: ...

    @abstractmethod
    async def asset(self, account: str) -> AssetView: ...

    @abstractmethod
    async def bars(
        self, symbol: str, period: str, count: int, *, dividend_type: DividendType = "none"
    ) -> list[Bar]: ...

    @abstractmethod
    async def bars_batch(
        self, symbols: Sequence[str], period: str, count: int, *, dividend_type: DividendType = "none"
    ) -> dict[str, list[Bar]]: ...

    @abstractmethod
    async def instrument(self, symbol: str, *, fresh: bool = False) -> InstrumentView:
        """``fresh=True`` always asks the data source again instead of accepting a cached value."""
        ...

    @abstractmethod
    def account_ready(self, account: str) -> bool: ...

    @abstractmethod
    async def subscribe(self, symbols: Sequence[str]) -> None: ...

    @abstractmethod
    async def unsubscribe(self, symbols: Sequence[str]) -> None: ...

    # Not abstract, so brokers written before these existed can still be instantiated.

    async def corporate_actions(self, symbol: str, *, start_day: str, end_day: str) -> list[CorporateActionView]:
        """Ex-dividend events with ``start_day <= ex_day <= end_day`` (``YYYYMMDD``)."""
        raise NotImplementedError

    async def trading_dates(self, start_day: str, end_day: str) -> list[str]:
        """Trading days within the closed range, ascending."""
        raise NotImplementedError

    def trading_day(self) -> str:
        raise NotImplementedError

    async def query_open_orders(self, account: str) -> OrderQueryResult:
        """All open orders of this strategy on ``account``, read at one watermark."""
        raise NotImplementedError

    async def query_orders_by_cids(self, account: str, cids: Sequence[str]) -> OrderQueryResult:
        """Orders by client id, terminal ones included; unknown ids are absent from the result.

        Raises ``ValueError`` for an empty list or more than ``MAX_QUERY_CIDS`` ids.
        """
        raise NotImplementedError

    async def has_order_history(self, account: str) -> bool:
        """Whether this strategy ever had an order on ``account``, terminal ones included."""
        raise NotImplementedError

    async def account_snapshot(self, account: str) -> AccountSnapshot:
        raise NotImplementedError

    def session_generation(self) -> SessionGeneration:
        raise NotImplementedError

    def request_resync(self) -> None:
        """Ask the host for a new takeover confirmation and return at once.

        Orders are refused with ``NotLive`` until it completes. ``session_generation()`` then has a different
        takeover, and ``Strategy.on_resync`` runs once per account with reason ``"requested"``. Order events that
        arrived in between may have been dropped, so re-read orders and positions there.
        """
        raise NotImplementedError


TimerCallback = Callable[["Context"], Awaitable[None] | None]


@runtime_checkable
class Context(Protocol):
    """Execution context supplied to every ``Strategy`` callback (R§6.1)."""

    @property
    def strategy_id(self) -> str: ...
    @property
    def mode(self) -> StrategyMode: ...
    @property
    def accounts(self) -> tuple[str, ...]: ...
    @property
    def params(self) -> Any: ...
    @property
    def broker(self) -> BrokerAdapter: ...
    @property
    def state(self) -> StateStore: ...
    @property
    def log(self) -> StrategyLogger: ...

    def now_us(self) -> int: ...
    def is_trading_day(self) -> bool | None: ...
    def market_phase(self) -> MarketPhase: ...

    def call_every(
        self,
        seconds: float,
        name: str,
        fn: TimerCallback | None = None,
        *,
        jitter_s: float = 0.0,
        non_trading_day: bool = False,
    ) -> None: ...


class Strategy(ABC):
    """Base class for user strategies under ``strategies/``."""

    Params: type[Params] = Params
    # Set True when the strategy may hold BUY and SELL orders on one symbol at the same time (e.g. grid).
    two_sided_orders: ClassVar[bool] = False

    @abstractmethod
    async def on_start(self, ctx: Context, snapshot: StartSnapshot) -> None: ...

    async def on_quote(self, ctx: Context, quote: QuoteView) -> None:
        return None

    async def on_timer(self, ctx: Context, name: str) -> None:
        return None

    async def on_order(self, ctx: Context, order: OrderView) -> None:
        return None

    async def on_resync(self, ctx: Context, account: str, next_seq: int, reason: str) -> None:
        return None

    async def on_stop(self, ctx: Context) -> None:
        return None


__all__ = [
    "AccountSnapshot",
    "AssetView",
    "BAR_PERIODS",
    "Bar",
    "BarPeriod",
    "BrokerAdapter",
    "Context",
    "CorporateActionView",
    "DividendType",
    "FreezeView",
    "InstrumentView",
    "MAX_BARS_BATCH_SYMBOLS",
    "MAX_QUERY_CIDS",
    "MAX_SYMBOL_LIST",
    "MarketPhase",
    "NotLive",
    "OrderNotSent",
    "OrderOutcomeUnknown",
    "OrderQueryResult",
    "OrderRef",
    "OrderRejected",
    "OrderView",
    "ParamGroup",
    "Params",
    "PositionView",
    "QueryFailed",
    "QuoteView",
    "RiskPausedError",
    "SYMBOL_PATTERN",
    "SecretRef",
    "SecretRefMarker",
    "SessionGeneration",
    "Side",
    "StartSnapshot",
    "StateStore",
    "Strategy",
    "StrategyError",
    "StrategyLogger",
    "StrategyMode",
    "Symbol",
    "SymbolList",
    "TimerCallback",
    "UnprovenView",
    "param_meta",
    "round_price",
]
