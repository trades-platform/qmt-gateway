"""Domain commands and read models for passive account discovery and mapping approval (Issue #40)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal

from qmt_gateway.domain.enums import AccountType

DiscoveryStatus = Literal["PENDING", "IGNORED", "APPROVED"]
EffectiveDiscoveryStatus = Literal[
    "PENDING",
    "IGNORED",
    "CONFIGURED",
    "APPROVED_PENDING_RESTART",
    "APPROVED_ACTIVE",
]
LastRegisterState = Literal["ACCEPTED", "REJECTED_ACCOUNT_MISMATCH", "NONE"]
MappingSource = Literal["CONFIG", "APPROVED"]
MappingState = Literal["ACTIVE", "REVOKED"]


def mask_broker_account(broker_account_id: str) -> str:
    tail = broker_account_id[-4:] if len(broker_account_id) >= 4 else broker_account_id
    return f"****{tail}"


@dataclass(frozen=True, slots=True)
class DiscoveryDecisionCmd:
    discovery_id: int
    operator: str
    expected_version: int
    note: str = ""
    client_ip: str | None = None
    user_agent: str | None = None


@dataclass(frozen=True, slots=True)
class ApproveDiscoveredCmd:
    discovery_id: int
    operator: str
    expected_version: int
    account_id: str
    account_type: AccountType
    confirm_account_type: AccountType
    ack_type_mismatch: bool = False
    direct_repay_symbol: str = ""
    note: str = ""
    client_ip: str | None = None
    user_agent: str | None = None


@dataclass(frozen=True, slots=True)
class ModifyMappingCmd:
    account_id: str
    operator: str
    expected_version: int
    account_type: AccountType | None = None
    confirm_account_type: AccountType | None = None
    ack_type_change: bool = False
    direct_repay_symbol: str | None = None
    note: str = ""
    client_ip: str | None = None
    user_agent: str | None = None


@dataclass(frozen=True, slots=True)
class RevokeMappingCmd:
    account_id: str
    operator: str
    expected_version: int
    reason: str
    client_ip: str | None = None
    user_agent: str | None = None


@dataclass(frozen=True, slots=True)
class MappingRefInfo:
    account_id: str
    account_type: AccountType
    source: MappingSource


@dataclass(frozen=True, slots=True)
class DiscoveredAccountInfo:
    discovery_id: int
    agent_id: str
    provider: str
    broker_account_id: str
    trust: Literal["UNVERIFIED"]
    reported_account_types: tuple[str, ...]
    present: bool
    stale: bool
    first_seen_us: int
    last_reported_us: int
    status: DiscoveryStatus
    effective_status: EffectiveDiscoveryStatus
    mapping: MappingRefInfo | None
    type_report_mismatch: bool
    version: int
    decided_by: str | None
    decided_us: int | None
    decision_note: str | None


@dataclass(frozen=True, slots=True)
class DiscoveryAgentInfo:
    agent_id: str
    provider: str
    connected: bool
    last_register: LastRegisterState
    last_register_us: int | None
    missing: int
    unexpected: int


@dataclass(frozen=True, slots=True)
class DiscoveryOverview:
    agents: list[DiscoveryAgentInfo]
    items: list[DiscoveredAccountInfo]
    server_us: int


@dataclass(frozen=True, slots=True)
class AccountHistoryInfo:
    account_id: str
    agent_id: str
    account_type: AccountType
    enabled: bool


@dataclass(frozen=True, slots=True)
class AuditEntry:
    id: int
    ts_us: int
    actor: str
    action: str
    target: str | None
    detail: dict[str, Any] | None


@dataclass(frozen=True, slots=True)
class DiscoveredAccountDetail:
    item: DiscoveredAccountInfo
    broker_account_id: str
    audit: list[AuditEntry]
    history: list[AccountHistoryInfo]


@dataclass(frozen=True, slots=True)
class AccountMappingInfo:
    account_id: str
    agent_id: str
    provider: str
    broker_account_id: str
    account_type: AccountType
    direct_repay_symbol: str
    source: MappingSource
    overlay_redundant: bool
    state: MappingState | None
    effective: bool
    pending_restart: bool
    readiness: str | None
    risk_configured: bool
    referenced_by_strategies: tuple[str, ...]
    version: int | None
    discovery_id: int | None
    created_by: str | None
    created_us: int | None
    updated_by: str | None
    updated_us: int | None


@dataclass(frozen=True, slots=True)
class ApproveResult:
    mapping: AccountMappingInfo
    item: DiscoveredAccountInfo
    restart_required: Literal[True]
    agent_json_entry: dict[str, str]
    next_steps: list[str]
