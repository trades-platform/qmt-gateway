"""Session-less CallerContext for all core domain services (INV-14, §7.4)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from qmt_gateway.constants import E_FORBIDDEN
from qmt_gateway.errors import GatewayError


@dataclass(frozen=True, slots=True)
class CallerContext:
    """Identity and authorization envelope passed into OMS, RiskEngine, EventBus, QuoteHub."""

    caller_id: str
    caller_kind: Literal["internal", "admin", "strategy"]
    allowed_accounts: frozenset[str] | None
    allowed_owners: frozenset[str] | None
    can_trade: bool
    observe_all: bool
    can_read_account_catalog: bool = False
    takeover_id: str | None = None

    @classmethod
    def internal(
        cls,
        name: str = "default",
        *,
        allowed_accounts: frozenset[str] | None = None,
        allowed_owners: frozenset[str] | None = None,
        can_trade: bool = True,
        observe_all: bool = True,
    ) -> CallerContext:
        return cls(
            caller_id=f"internal:{name}",
            caller_kind="internal",
            allowed_accounts=allowed_accounts,
            allowed_owners=allowed_owners,
            can_trade=can_trade,
            observe_all=observe_all,
        )

    def check_account(self, account_id: str) -> None:
        if self.allowed_accounts is not None and account_id not in self.allowed_accounts:
            raise GatewayError(E_FORBIDDEN, f"caller {self.caller_id} not allowed on account {account_id}")

    def check_trade(self, account_id: str, owner_strategy_id: str) -> None:
        if not self.can_trade:
            raise GatewayError(E_FORBIDDEN, f"caller {self.caller_id} does not have trade permission")
        self.check_account(account_id)
        if self.allowed_owners is not None and owner_strategy_id not in self.allowed_owners:
            raise GatewayError(
                E_FORBIDDEN,
                f"caller {self.caller_id} not allowed to act for owner {owner_strategy_id}",
            )

    def can_see_owner(self, owner_strategy_id: str | None) -> bool:
        if self.observe_all:
            return True
        if owner_strategy_id is None:
            return False
        if self.allowed_owners is None:
            return True
        return owner_strategy_id in self.allowed_owners
