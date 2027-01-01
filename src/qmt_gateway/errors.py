"""Gateway error types."""

from __future__ import annotations

from typing import Any

from qmt_gateway import constants
from qmt_gateway.constants import ERROR_CODE_NUMBERS, NB_ERROR_CODE_NUMBERS

# Every canonical code, including the few without a number.
ERROR_CODES: frozenset[str] = frozenset(
    value for name, value in vars(constants).items() if name.startswith("E_") and isinstance(value, str)
)


class GatewayError(Exception):
    """Structured domain/service/protocol error carrying a canonical E_* code."""

    def __init__(self, code: str, msg: str = "", data: Any = None) -> None:
        super().__init__(f"{code}: {msg}" if msg else code)
        self.code: str = code
        self.msg: str = msg
        self.data: Any = data
        numeric = ERROR_CODE_NUMBERS.get(code)
        if numeric is None:
            numeric = NB_ERROR_CODE_NUMBERS.get(code, 1099)
        self.numeric_code: int = numeric


class ConfigError(Exception):
    """Raised when gateway configuration parsing or validation fails."""


class SessionClosed(Exception):
    """Raised when waiting on a closed transport session."""


class TagConflict(Exception):
    """Raised when broker observation conflicts with claimed order identity/attributes."""

    def __init__(self, order_uid: int, reason: str, broker_obs: Any = None) -> None:
        super().__init__(f"tag conflict on order_uid={order_uid}: {reason}")
        self.order_uid = order_uid
        self.reason = reason
        self.broker_obs = broker_obs
