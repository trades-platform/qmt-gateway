"""Thin strategy runtime framework (R§6.1, B7).

Re-exports only public contract types from ``qgw_strategy.api`` so user strategies under ``strategies/``
never pull in runtime/SDK modules.
"""

from qgw_strategy.api import (
    AssetView,
    Bar,
    BrokerAdapter,
    Context,
    InstrumentView,
    MarketPhase,
    NotLive,
    OrderOutcomeUnknown,
    OrderRef,
    OrderRejected,
    OrderView,
    Params,
    PositionView,
    QuoteView,
    RiskPausedError,
    SecretRef,
    Side,
    StartSnapshot,
    StateStore,
    Strategy,
    StrategyError,
    StrategyLogger,
    StrategyMode,
)

__all__ = [
    "AssetView",
    "Bar",
    "BrokerAdapter",
    "Context",
    "InstrumentView",
    "MarketPhase",
    "NotLive",
    "OrderOutcomeUnknown",
    "OrderRef",
    "OrderRejected",
    "OrderView",
    "Params",
    "PositionView",
    "QuoteView",
    "RiskPausedError",
    "SecretRef",
    "Side",
    "StartSnapshot",
    "StateStore",
    "Strategy",
    "StrategyError",
    "StrategyLogger",
    "StrategyMode",
]
