"""Thin strategy contract: fixed-point integer DTOs, BrokerAdapter, Context, and Strategy ABC (R§6.1, B7).

Pure stdlib + ``msgspec`` only — zero ``qmt_gateway`` imports. User strategies under ``strategies/``
may ONLY import from ``qgw_strategy.api`` (and ``qgw_strategy.testing`` in tests).
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Annotated, Any, Literal, Protocol, runtime_checkable

import msgspec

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
ParentState = Literal[
    "PENDING",
    "WORKING",
    "CANCELLING",
    "SUSPENDED",
    "DONE",
    "CANCELLED",
    "EXPIRED",
    "FAILED",
]

MAX_BARS_BATCH_SYMBOLS = 50


@dataclass(frozen=True, slots=True)
class SecretRefMarker:
    """Type metadata marking a Params field as a mandatory ``${ENV:VAR}`` reference (§9.6)."""

    kind: Literal["env_ref"] = "env_ref"


# Annotate sensitive strategy Params fields with ``SecretRef`` so plaintext values fail validation.
SecretRef = Annotated[str, SecretRefMarker()]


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


# ------------------------------------------------------------------ fixed-point DTOs (*_e4, *_us)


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
    price_e4: int
    state: str
    filled_qty: int = 0
    filled_amount_e4: int = 0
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
    cost_e4: int = 0
    cost_price_e4: int | None = None


class AssetView(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    account: str
    cash_e4: int
    reserved_cash_e4: int = 0
    free_cash_e4: int = 0
    owner_version: int = 0
    ready: bool = True
    not_ready_reason: str | None = None
    ts_us: int = 0


class QuoteView(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    symbol: str
    last_price_e4: int
    bid1_e4: int | None = None
    ask1_e4: int | None = None
    bid1_vol: int = 0
    ask1_vol: int = 0
    volume: int = 0
    amount_e4: int = 0
    ts_us: int = 0


class Bar(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    symbol: str
    period: str
    ts_us: int
    open_e4: int
    high_e4: int
    low_e4: int
    close_e4: int
    volume: int = 0
    amount_e4: int = 0


class InstrumentView(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    symbol: str
    exchange: str
    name: str | None = None
    price_tick_e4: int = 100
    up_limit_e4: int | None = None
    down_limit_e4: int | None = None
    pre_close_e4: int | None = None
    suspended: bool = False


class StartSnapshot(msgspec.Struct, frozen=True, kw_only=True):
    """Consistent initial view passed into ``Strategy.on_start(ctx, snapshot)``."""

    mode: StrategyMode
    accounts: tuple[str, ...]
    orders: tuple[OrderView, ...]
    positions: Mapping[str, tuple[PositionView, ...]]
    assets: Mapping[str, AssetView]
    restored: bool
    ts_us: int


class ExecRequest(msgspec.Struct, frozen=True, kw_only=True):
    """Parent execution request submitted by a signal ``Strategy`` via ``ctx.execute(...)``."""

    account: str
    symbol: str
    side: Side
    qty: int
    limit_price_e4: int | None = None
    profile: str | None = None
    policy: str | None = None
    params: Mapping[str, Any] | None = None
    ttl_s: int | None = 300
    parent_id: str | None = None
    tag: str | None = None


class ParentRef(msgspec.Struct, frozen=True):
    """Opaque handle referencing a managed parent execution order."""

    parent_id: str
    account: str


class ChildOrderView(OrderView, frozen=True, kw_only=True, omit_defaults=True):
    """Read-only snapshot of a child order belonging to a parent execution order."""

    parent_id: str = ""
    seq: int = 0

    @property
    def remaining_qty(self) -> int:
        return max(0, self.qty - self.filled_qty)


class ParentOrderView(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    """Read-only snapshot of a parent execution order exposed to strategies and policies."""

    parent_id: str
    account: str
    symbol: str
    side: Side
    qty: int
    filled_qty: int = 0
    filled_amount_e4: int = 0
    open_child_qty: int = 0
    state: ParentState = "PENDING"
    policy: str = ""
    limit_price_e4: int | None = None
    reason: str | None = None
    children: tuple[ChildOrderView, ...] = ()
    created_us: int = 0
    updated_us: int = 0
    ttl_budget_ms: int | None = None
    active_elapsed_ms: int = 0
    replaces_used: int = 0

    @property
    def is_terminal(self) -> bool:
        return self.state in ("DONE", "CANCELLED", "EXPIRED", "FAILED")

    @property
    def remaining_qty(self) -> int:
        return max(0, self.qty - self.filled_qty - self.open_child_qty)


# ------------------------------------------------------------------ interfaces


class StrategyLogger(Protocol):
    def debug(self, msg: str, **fields: Any) -> None: ...
    def info(self, msg: str, **fields: Any) -> None: ...
    def warning(self, msg: str, **fields: Any) -> None: ...
    def error(self, msg: str, **fields: Any) -> None: ...


@runtime_checkable
class StateStore(Protocol):
    """Simple key-value JSON state persisted atomically to ``state.json``."""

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
        price_e4: int,
        *,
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
    async def bars(self, symbol: str, period: str, count: int) -> list[Bar]: ...

    @abstractmethod
    async def bars_batch(self, symbols: Sequence[str], period: str, count: int) -> dict[str, list[Bar]]: ...

    @abstractmethod
    async def instrument(self, symbol: str) -> InstrumentView: ...

    @abstractmethod
    def account_ready(self, account: str) -> bool: ...

    @abstractmethod
    async def subscribe(self, symbols: Sequence[str]) -> None: ...

    @abstractmethod
    async def unsubscribe(self, symbols: Sequence[str]) -> None: ...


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

    async def execute(self, req: ExecRequest) -> ParentRef: ...
    async def cancel_parent(self, ref: ParentRef, reason: str = "strategy") -> None: ...
    def parents(self, *, active_only: bool = True) -> tuple[ParentOrderView, ...]: ...


class Strategy(ABC):
    """Base class for user strategies under ``strategies/``."""

    Params: type[Params] = Params

    @abstractmethod
    async def on_start(self, ctx: Context, snapshot: StartSnapshot) -> None: ...

    async def on_quote(self, ctx: Context, quote: QuoteView) -> None:
        return None

    async def on_timer(self, ctx: Context, name: str) -> None:
        return None

    async def on_order(self, ctx: Context, order: OrderView) -> None:
        return None

    async def on_parent(self, ctx: Context, parent: ParentOrderView) -> None:
        return None

    async def on_resync(self, ctx: Context, account: str, next_seq: int, reason: str) -> None:
        return None

    async def on_stop(self, ctx: Context) -> None:
        return None


__all__ = [
    "AssetView",
    "Bar",
    "BrokerAdapter",
    "ChildOrderView",
    "Context",
    "ExecRequest",
    "InstrumentView",
    "MAX_BARS_BATCH_SYMBOLS",
    "MarketPhase",
    "NotLive",
    "OrderOutcomeUnknown",
    "OrderRef",
    "OrderRejected",
    "OrderView",
    "Params",
    "ParentOrderView",
    "ParentRef",
    "ParentState",
    "PositionView",
    "QuoteView",
    "RiskPausedError",
    "SecretRef",
    "SecretRefMarker",
    "Side",
    "StartSnapshot",
    "StateStore",
    "Strategy",
    "StrategyError",
    "StrategyLogger",
    "StrategyMode",
    "TimerCallback",
]
