"""Account 4-tuple model and bidirectional logical <-> physical router (§6.3)."""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass

from qmt_gateway.constants import E_UNKNOWN_ACCOUNT
from qmt_gateway.domain.enums import AccountType
from qmt_gateway.errors import GatewayError

ACCOUNT_ID_RE = re.compile(r"^[a-z0-9_]{1,32}$")
PROVIDER_RE = re.compile(r"^[a-z0-9_]{1,16}$")


@dataclass(frozen=True, slots=True)
class AccountRef:
    account_id: str
    provider: str
    agent_id: str
    broker_account_id: str
    account_type: AccountType
    direct_repay_symbol: str = ""
    maintenance_ratio_scale: float = 1.0

    @property
    def physical_key(self) -> tuple[str, str, AccountType]:
        return (self.agent_id, self.broker_account_id, self.account_type)

    @property
    def provider_physical_key(self) -> tuple[str, str, AccountType]:
        return (self.provider, self.broker_account_id, self.account_type)


class AccountRouter:
    """O(1) bidirectional mapping between logical account_id and agent physical account."""

    def __init__(self, accounts: Iterable[AccountRef]) -> None:
        self.by_logical: dict[str, AccountRef] = {}
        self.by_physical: dict[tuple[str, str, AccountType], AccountRef] = {}
        self.by_agent_number: dict[tuple[str, str], AccountRef] = {}
        self.by_agent: dict[str, list[AccountRef]] = {}

        number_counts: dict[tuple[str, str], int] = {}
        all_accts = list(accounts)
        for acct in all_accts:
            self.by_logical[acct.account_id] = acct
            self.by_physical[acct.physical_key] = acct
            self.by_agent.setdefault(acct.agent_id, []).append(acct)
            nk = (acct.agent_id, acct.broker_account_id)
            number_counts[nk] = number_counts.get(nk, 0) + 1

        for acct in all_accts:
            nk = (acct.agent_id, acct.broker_account_id)
            if number_counts[nk] == 1:
                self.by_agent_number[nk] = acct

    def get(self, account_id: str) -> AccountRef:
        acct = self.by_logical.get(account_id)
        if acct is None:
            raise GatewayError(E_UNKNOWN_ACCOUNT, f"unknown account_id: {account_id}")
        return acct

    def resolve_inbound(
        self,
        agent_id: str,
        broker_account_id: str,
        account_type: AccountType | str | None,
    ) -> AccountRef | None:
        if account_type is not None:
            try:
                at = AccountType(account_type) if not isinstance(account_type, AccountType) else account_type
            except ValueError:
                return None
            return self.by_physical.get((agent_id, broker_account_id, at))
        return self.by_agent_number.get((agent_id, broker_account_id))

    def accounts_for_agent(self, agent_id: str) -> list[AccountRef]:
        return list(self.by_agent.get(agent_id, ()))

    def expected_physical_set(self, agent_id: str) -> set[tuple[str, str]]:
        return {(a.broker_account_id, a.account_type.value) for a in self.by_agent.get(agent_id, ())}

    def all_accounts(self) -> list[AccountRef]:
        return list(self.by_logical.values())
