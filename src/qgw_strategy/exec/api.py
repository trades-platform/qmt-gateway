"""Execution policy plugin contract (`qgw_strategy.exec.api`).

Pure stdlib + ``msgspec`` + ``qgw_strategy.api`` only — zero gateway or broker-internal imports.
Custom ``ExecPolicy`` plugins NEVER hold a ``BrokerAdapter``; every action flows through the
engine-enforced ``PolicyContext`` so safety invariants I1–I9 cannot be bypassed.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import MutableMapping
from typing import Any, ClassVar, Literal, Protocol, runtime_checkable

from qgw_strategy.api import (
    ChildOrderView,
    ExecRequest,
    InstrumentView,
    MarketPhase,
    OrderRef,
    OrderView,
    Params,
    ParentOrderView,
    ParentRef,
    ParentState,
    QuoteView,
    Side,
    StrategyError,
    StrategyLogger,
)

FinishState = Literal["DONE", "EXPIRED", "FAILED"]


class ExecError(StrategyError):
    """Base exception for execution-policy engine errors."""


class ExecValidationError(ExecError):
    """Raised when an ``ExecRequest``, policy entry, or policy ``Params`` fails strict validation."""


class ExecLimitError(ExecError):
    """Raised when an execution engine safety cap (e.g. ``max_active_parents``) is exceeded."""


@runtime_checkable
class PolicyContext(Protocol):
    """Controlled surface injected into every ``ExecPolicy`` callback by ``ExecutionManager``."""

    @property
    def parent(self) -> ParentOrderView: ...
    @property
    def params(self) -> Any: ...
    @property
    def state(self) -> MutableMapping[str, Any]: ...
    @property
    def log(self) -> StrategyLogger: ...

    def now_us(self) -> int: ...
    def market_phase(self) -> MarketPhase: ...
    def quote(self) -> QuoteView | None: ...
    def instrument(self) -> InstrumentView: ...
    def remaining_qty(self) -> int: ...

    async def place_child(self, price_e4: int, qty: int | None = None) -> OrderRef | None: ...
    async def cancel_child(self, ref: OrderRef) -> None: ...
    async def cancel_all_children(self) -> None: ...

    def set_timer(self, name: str, delay_s: float) -> None: ...
    def clear_timer(self, name: str) -> None: ...
    def finish(self, state: FinishState, reason: str) -> None: ...


class ExecPolicy(ABC):
    """Base class for built-in and user-defined execution policies."""

    Params: type[Params] = Params
    name: ClassVar[str] = ""

    @abstractmethod
    async def on_start(self, pc: PolicyContext) -> None: ...

    async def on_quote(self, pc: PolicyContext, q: QuoteView) -> None:
        return None

    async def on_child(self, pc: PolicyContext, child: ChildOrderView) -> None:
        return None

    async def on_timer(self, pc: PolicyContext, name: str) -> None:
        return None

    async def on_cancel(self, pc: PolicyContext) -> None:
        await pc.cancel_all_children()

    async def on_resume(self, pc: PolicyContext) -> None:
        await self.on_start(pc)


__all__ = [
    "ChildOrderView",
    "ExecError",
    "ExecLimitError",
    "ExecPolicy",
    "ExecRequest",
    "ExecValidationError",
    "FinishState",
    "InstrumentView",
    "MarketPhase",
    "OrderRef",
    "OrderView",
    "Params",
    "ParentOrderView",
    "ParentRef",
    "ParentState",
    "PolicyContext",
    "QuoteView",
    "Side",
    "StrategyLogger",
]
