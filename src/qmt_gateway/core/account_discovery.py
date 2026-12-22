"""AccountDiscoveryService: passive ingestion, DB overlay approval workflow & audit (Issue #40)."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
import json
import logging
import re
from typing import TYPE_CHECKING, Any, Literal

import msgspec

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.config import (
    AccountProvenance,
    GatewayConfig,
    OverlayAccount,
    merge_account_overlay,
    validate_config,
)
from qmt_gateway.constants import (
    E_CONFLICT,
    E_FORBIDDEN,
    E_INVALID_PARAM,
    E_NOT_FOUND,
    E_SAFE_MODE,
)
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.domain.accounts import ACCOUNT_ID_RE, AccountRouter
from qmt_gateway.domain.discovery import (
    AccountHistoryInfo,
    AccountMappingInfo,
    ApproveDiscoveredCmd,
    ApproveResult,
    AuditEntry,
    DiscoveredAccountDetail,
    DiscoveredAccountInfo,
    DiscoveryAgentInfo,
    DiscoveryDecisionCmd,
    DiscoveryOverview,
    DiscoveryStatus,
    EffectiveDiscoveryStatus,
    LastRegisterState,
    MappingRefInfo,
    MappingSource,
    MappingState,
    ModifyMappingCmd,
    RevokeMappingCmd,
)
from qmt_gateway.domain.enums import AccountReadiness, AccountType
from qmt_gateway.errors import ConfigError, GatewayError
from qmt_gateway.storage.db import Database, UnitOfWork
from qmt_gateway.storage.repos import AccountMappingRow, DiscoveredAccountRow, GatewayRepo

if TYPE_CHECKING:
    from qmt_gateway.core.agent_manager import AgentLink
    from qmt_gateway.core.strategy_registry import StrategyRegistry

log = logging.getLogger("qmt_gateway.core.account_discovery")

MAX_DISCOVERED_PER_AGENT: int = 64
WRITE_THROTTLE_S: float = 60.0

_BAID_RE = re.compile(r"^[A-Za-z0-9_.-]{1,32}$")
_OPERATOR_RE = re.compile(r"^[A-Za-z0-9_.@-]{1,32}$")
_REPAY_SYMBOL_RE = re.compile(r"^[0-9A-Za-z._]{0,16}$")
_VALID_TYPES = frozenset({"STOCK", "CREDIT"})
_VALID_STATUS_FILTERS = frozenset({"pending", "ignored", "approved", "all"})
_STALE_US = 7 * 86_400 * 1_000_000
_CAP_ALERT_INTERVAL_S = 3600.0
_MAX_NOTE_LEN = 200
_MAX_UA_LEN = 200

AUDIT_ACTION_APPROVE = "ACCOUNT_DISCOVERY_APPROVE"
AUDIT_ACTION_IGNORE = "ACCOUNT_DISCOVERY_IGNORE"
AUDIT_ACTION_UNIGNORE = "ACCOUNT_DISCOVERY_UNIGNORE"
AUDIT_ACTION_MODIFY = "ACCOUNT_MAPPING_MODIFY"
AUDIT_ACTION_REVOKE = "ACCOUNT_MAPPING_REVOKE"

ACCOUNT_MAPPING_AUDIT_ACTIONS: tuple[str, ...] = (
    AUDIT_ACTION_APPROVE,
    AUDIT_ACTION_IGNORE,
    AUDIT_ACTION_UNIGNORE,
    AUDIT_ACTION_MODIFY,
    AUDIT_ACTION_REVOKE,
)


def _mask_broker_account(baid: str) -> str:
    tail = baid[-4:] if len(baid) >= 4 else baid
    return f"****{tail}"


def _clean_text(val: str, *, field_name: str, required: bool = False) -> str:
    s = val.strip()
    if required and not s:
        raise GatewayError(E_INVALID_PARAM, f"{field_name} is required", data={"reason": f"invalid_{field_name}"})
    if len(s) > _MAX_NOTE_LEN or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in s):
        raise GatewayError(
            E_INVALID_PARAM,
            f"{field_name} must be <= {_MAX_NOTE_LEN} printable characters",
            data={"reason": f"invalid_{field_name}"},
        )
    return s


def _validate_operator(operator: str) -> str:
    s = operator.strip()
    if not _OPERATOR_RE.fullmatch(s):
        raise GatewayError(
            E_INVALID_PARAM,
            "operator must match ^[A-Za-z0-9_.@-]{1,32}$",
            data={"reason": "invalid_operator"},
        )
    return s


def _clean_user_agent(ua: str | None) -> str | None:
    if not ua:
        return None
    cleaned = "".join(ch for ch in ua if 0x20 <= ord(ch) <= 0x7E).strip()
    return cleaned[:_MAX_UA_LEN] if cleaned else None


def _split_csv(val: str) -> tuple[str, ...]:
    return tuple(part for part in val.split(",") if part) if val else ()


@dataclass(slots=True)
class _AgentRegisterMeta:
    instance_id: str
    last_register: LastRegisterState
    last_register_us: int
    declared_baids: frozenset[str]
    missing: int
    unexpected: int


class AccountDiscoveryService:
    """Owns declared-account ingestion from authenticated registers and the approval overlay workflow."""

    def __init__(
        self,
        config: GatewayConfig,
        provenance: AccountProvenance,
        router: AccountRouter,
        db: Database,
        repo: GatewayRepo,
        alerts: AlertSink,
        *,
        clock: Clock | None = None,
        link_lookup: Callable[[str], AgentLink | None] | None = None,
        readiness_lookup: Callable[[str], AccountReadiness] | None = None,
        strategy_registry: StrategyRegistry | None = None,
    ) -> None:
        self.config = config
        self.provenance = provenance
        self.router = router
        self.db = db
        self.repo = repo
        self.alerts = alerts
        self._clock = clock or SystemClock(config.timezone)
        self._link_lookup = link_lookup or (lambda _aid: None)
        self._readiness_lookup = readiness_lookup or (lambda _acc: AccountReadiness.OFFLINE)
        self._strategy_registry = strategy_registry

        self._lock = asyncio.Lock()
        self._agent_meta: dict[str, _AgentRegisterMeta] = {}
        self._last_write: dict[str, tuple[frozenset[tuple[str, tuple[str, ...]]], float]] = {}
        self._cap_alert_at: dict[str, float] = {}
        self._mismatch_alerted: set[tuple[str, str, str]] = set()
        self.invalid_baid_skipped: int = 0
        self.db_writes_total: int = 0

        self._yaml_by_agent_baid: dict[tuple[str, str], tuple[str, Any]] = {
            (entry.agent_id, entry.broker_account_id): (aid, entry)
            for aid, entry in provenance.yaml_accounts.items()
        }

    # ---- Ingestion (called from AgentManager ONLY after auth #1 token & #2 agent/provider pass) ----

    def on_declared_accounts(
        self,
        agent_id: str,
        provider: str,
        instance_id: str,
        declared: list[tuple[str, str]],
        unexpected: list[tuple[str, str]],
        accepted: bool,
    ) -> None:
        """Record unverified accounts declared in register.accounts; never raises or alters auth_fail."""
        try:
            self._on_declared_accounts_inner(
                agent_id,
                provider,
                instance_id,
                declared,
                unexpected,
                accepted,
            )
        except Exception:
            log.exception("unexpected error recording declared accounts for agent %s", agent_id)

    def _on_declared_accounts_inner(
        self,
        agent_id: str,
        provider: str,
        instance_id: str,
        declared: list[tuple[str, str]],
        unexpected: list[tuple[str, str]],
        accepted: bool,
    ) -> None:
        now_us = self._clock.now_us()
        expected = self.router.expected_physical_set(agent_id)
        declared_set = set(declared)
        missing_cnt = len(expected - declared_set)
        declared_baids = frozenset(
            baid.strip() for baid, _atype in declared if isinstance(baid, str) and _BAID_RE.fullmatch(baid.strip())
        )
        self._agent_meta[agent_id] = _AgentRegisterMeta(
            instance_id=instance_id,
            last_register="ACCEPTED" if accepted else "REJECTED_ACCOUNT_MISMATCH",
            last_register_us=now_us,
            declared_baids=declared_baids,
            missing=missing_cnt,
            unexpected=len(unexpected),
        )
        if accepted or not unexpected:
            return

        grouped: dict[str, set[str]] = {}
        for raw_baid, raw_type in unexpected:
            baid = raw_baid.strip() if isinstance(raw_baid, str) else ""
            if not _BAID_RE.fullmatch(baid):
                self.invalid_baid_skipped += 1
                continue
            bucket = grouped.setdefault(baid, set())
            if isinstance(raw_type, str) and raw_type in _VALID_TYPES:
                bucket.add(raw_type)

        if not grouped:
            return

        valid_items: list[tuple[str, tuple[str, ...]]] = [
            (baid, tuple(sorted(types))) for baid, types in sorted(grouped.items())
        ]

        # Type mismatch signal for already-mapped accounts (never alters routing/config).
        for baid, types in valid_items:
            if not types:
                continue
            mapped_ref = self.router.resolve_inbound(agent_id, baid, None)
            if mapped_ref is not None and mapped_ref.account_type.value not in types:
                mkey = (agent_id, baid, instance_id)
                if mkey not in self._mismatch_alerted:
                    self._mismatch_alerted.add(mkey)
                    self.alerts.emit(
                        "ACCOUNT_TYPE_REPORT_MISMATCH",
                        level="WARNING",
                        msg=(
                            f"agent {agent_id} declared types {list(types)} for mapped account "
                            f"{mapped_ref.account_id} ({_mask_broker_account(baid)}), "
                            f"configured as {mapped_ref.account_type.value}"
                        ),
                        data={
                            "agent_id": agent_id,
                            "account_id": mapped_ref.account_id,
                            "broker_account_mask": _mask_broker_account(baid),
                            "configured_type": mapped_ref.account_type.value,
                            "reported_types": list(types),
                        },
                    )

        # 60s write throttle when the agent's unexpected set has not changed.
        now_m = self._clock.mono()
        unexp_sig = frozenset(valid_items)
        prev_write = self._last_write.get(agent_id)
        if prev_write is not None and prev_write[0] == unexp_sig and (now_m - prev_write[1]) < WRITE_THROTTLE_S:
            return

        if self.db.safe_mode:
            return

        cap = MAX_DISCOVERED_PER_AGENT
        current_count = self.repo.count_discovered_for_agent(agent_id)
        newly_discovered: list[str] = []
        cap_hit = False

        with UnitOfWork(self.db) as uow:
            for baid, types in valid_items:
                existing = self.repo.get_discovered_by_key(agent_id, baid)
                if existing is None and current_count >= cap:
                    cap_hit = True
                    continue
                inserted = self.repo.upsert_discovered_account(
                    uow,
                    agent_id=agent_id,
                    provider=provider,
                    broker_account_id=baid,
                    reported_types=",".join(types),
                    instance_id=instance_id,
                    now_us=now_us,
                )
                if inserted:
                    current_count += 1
                    newly_discovered.append(baid)

            if newly_discovered:
                def _emit_discovered(items: list[str] = newly_discovered) -> None:
                    for baid_i in items:
                        self.alerts.emit(
                            "ACCOUNT_DISCOVERED",
                            level="INFO",
                            msg=f"discovered account {_mask_broker_account(baid_i)} declared by agent {agent_id}",
                            data={
                                "agent_id": agent_id,
                                "broker_account_mask": _mask_broker_account(baid_i),
                            },
                        )

                uow.after_commit_io(_emit_discovered)

        self._last_write[agent_id] = (unexp_sig, now_m)
        self.db_writes_total += 1

        if cap_hit:
            prev_cap = self._cap_alert_at.get(agent_id, -1e9)
            if now_m - prev_cap >= _CAP_ALERT_INTERVAL_S:
                self._cap_alert_at[agent_id] = now_m
                self.alerts.emit(
                    "ACCOUNT_DISCOVERY_CAP",
                    level="WARNING",
                    msg=f"agent {agent_id} reached discovered accounts cap ({cap})",
                    data={"agent_id": agent_id, "cap": cap},
                )

    # ---- Read Models (provenance-driven, never infers YAML from DB) ----

    def _active_mappings_by_agent_baid(self) -> dict[tuple[str, str], AccountMappingRow]:
        return {
            (m.agent_id, m.broker_account_id): m
            for m in self.repo.list_account_mappings(state="ACTIVE")
        }

    def _to_discovered_info(
        self,
        row: DiscoveredAccountRow,
        *,
        active_by_agent_baid: dict[tuple[str, str], AccountMappingRow],
        now_us: int,
    ) -> DiscoveredAccountInfo:
        reported_types = _split_csv(row.reported_types)

        meta = self._agent_meta.get(row.agent_id)
        present = bool(meta is not None and row.broker_account_id in meta.declared_baids)
        stale = (now_us - row.last_reported_us) > _STALE_US

        yaml_hit = self._yaml_by_agent_baid.get((row.agent_id, row.broker_account_id))
        active_hit = active_by_agent_baid.get((row.agent_id, row.broker_account_id))

        mapping: MappingRefInfo | None = None
        effective_status: EffectiveDiscoveryStatus
        if yaml_hit is not None:
            y_aid, y_entry = yaml_hit
            effective_status = "CONFIGURED"
            mapping = MappingRefInfo(
                account_id=y_aid,
                account_type=AccountType(y_entry.account_type),
                source="CONFIG",
            )
        elif active_hit is not None:
            r_acct = self.router.by_logical.get(active_hit.account_id)
            in_router = (
                active_hit.account_id in self.provenance.overlay_merged_ids
                and r_acct is not None
                and r_acct.agent_id == active_hit.agent_id
                and r_acct.broker_account_id == active_hit.broker_account_id
                and r_acct.account_type.value == active_hit.account_type
            )
            effective_status = "APPROVED_ACTIVE" if in_router else "APPROVED_PENDING_RESTART"
            mapping = MappingRefInfo(
                account_id=active_hit.account_id,
                account_type=AccountType(active_hit.account_type),
                source="APPROVED",
            )
        elif row.status == "IGNORED":
            effective_status = "IGNORED"
        else:
            effective_status = "PENDING"

        mismatch = bool(
            mapping is not None
            and reported_types
            and mapping.account_type.value not in reported_types
        )
        status_lit: DiscoveryStatus = (
            "IGNORED" if row.status == "IGNORED" else ("APPROVED" if row.status == "APPROVED" else "PENDING")
        )
        return DiscoveredAccountInfo(
            discovery_id=row.discovery_id,
            agent_id=row.agent_id,
            provider=row.provider,
            broker_account_id=row.broker_account_id,
            trust="UNVERIFIED",
            reported_account_types=reported_types,
            present=present,
            stale=stale,
            first_seen_us=row.first_seen_us,
            last_reported_us=row.last_reported_us,
            status=status_lit,
            effective_status=effective_status,
            mapping=mapping,
            type_report_mismatch=mismatch,
            version=row.version,
            decided_by=row.decided_by,
            decided_us=row.decided_us,
            decision_note=row.decision_note,
        )

    def _strategies_referencing(self, account_id: str) -> tuple[str, ...]:
        if self._strategy_registry is not None:
            return self._strategy_registry.generation.strategies_referencing_account(account_id)
        return ()

    def _to_mapping_info_from_yaml(
        self,
        account_id: str,
        active_overlay: AccountMappingRow | None,
    ) -> AccountMappingInfo:
        entry = self.provenance.yaml_accounts[account_id]
        provider = self.config.agents[entry.agent_id].provider
        r_acct = self.router.by_logical.get(account_id)
        readiness = self._readiness_lookup(account_id).value if r_acct is not None else None
        overlay_redundant = account_id in self.provenance.overlay_redundant_ids or active_overlay is not None
        state_lit: MappingState | None = "ACTIVE" if active_overlay is not None else None
        return AccountMappingInfo(
            account_id=account_id,
            agent_id=entry.agent_id,
            provider=provider,
            broker_account_id=entry.broker_account_id,
            account_type=AccountType(entry.account_type),
            direct_repay_symbol=entry.direct_repay_symbol,
            source="CONFIG",
            overlay_redundant=overlay_redundant,
            state=state_lit,
            effective=r_acct is not None,
            pending_restart=False,
            readiness=readiness,
            risk_configured=account_id in self.config.risk.accounts,
            referenced_by_strategies=self._strategies_referencing(account_id),
            version=active_overlay.version if active_overlay is not None else None,
            discovery_id=active_overlay.discovery_id if active_overlay is not None else None,
            created_by=active_overlay.created_by if active_overlay is not None else None,
            created_us=active_overlay.created_us if active_overlay is not None else None,
            updated_by=active_overlay.updated_by if active_overlay is not None else None,
            updated_us=active_overlay.updated_us if active_overlay is not None else None,
        )

    def _to_mapping_info_from_overlay(self, row: AccountMappingRow) -> AccountMappingInfo:
        ag = self.config.agents.get(row.agent_id)
        provider = ag.provider if ag is not None else ""
        r_acct = self.router.by_logical.get(row.account_id)
        in_merged = row.account_id in self.provenance.overlay_merged_ids
        in_redundant = row.account_id in self.provenance.overlay_redundant_ids
        is_yaml = row.account_id in self.provenance.yaml_accounts
        source: MappingSource = "CONFIG" if is_yaml else "APPROVED"
        state_lit: MappingState = "ACTIVE" if row.state == "ACTIVE" else "REVOKED"

        router_matches = (
            r_acct is not None
            and r_acct.agent_id == row.agent_id
            and r_acct.broker_account_id == row.broker_account_id
            and r_acct.account_type.value == row.account_type
            and r_acct.direct_repay_symbol == row.direct_repay_symbol
        )
        if state_lit == "ACTIVE":
            effective = (in_merged or is_yaml) and router_matches
            pending_restart = not (in_merged or in_redundant) or not router_matches
        else:
            effective = in_merged and r_acct is not None
            pending_restart = in_merged and not is_yaml

        readiness = self._readiness_lookup(row.account_id).value if effective else None
        return AccountMappingInfo(
            account_id=row.account_id,
            agent_id=row.agent_id,
            provider=provider,
            broker_account_id=row.broker_account_id,
            account_type=AccountType(row.account_type),
            direct_repay_symbol=row.direct_repay_symbol,
            source=source,
            overlay_redundant=in_redundant and state_lit == "ACTIVE",
            state=state_lit,
            effective=effective,
            pending_restart=pending_restart,
            readiness=readiness,
            risk_configured=row.account_id in self.config.risk.accounts,
            referenced_by_strategies=self._strategies_referencing(row.account_id),
            version=row.version,
            discovery_id=row.discovery_id,
            created_by=row.created_by,
            created_us=row.created_us,
            updated_by=row.updated_by,
            updated_us=row.updated_us,
        )

    def _row_to_audit(self, r: dict[str, Any]) -> AuditEntry:
        raw_detail = r.get("detail_json")
        detail: dict[str, Any] | None = None
        if isinstance(raw_detail, str) and raw_detail:
            try:
                parsed = json.loads(raw_detail)
                if isinstance(parsed, dict):
                    detail = parsed
            except Exception:
                detail = None
        return AuditEntry(
            id=int(r["id"]),
            ts_us=int(r["ts_us"]),
            actor=str(r["actor"]),
            action=str(r["action"]),
            target=str(r["target"]) if r.get("target") is not None else None,
            detail=detail,
        )

    def overview(
        self,
        *,
        status: str = "pending",
        agent_id: str | None = None,
    ) -> DiscoveryOverview:
        st = status.strip().lower()
        if st not in _VALID_STATUS_FILTERS:
            raise GatewayError(
                E_INVALID_PARAM,
                f"invalid status filter: {status!r}",
                data={"reason": "invalid_status"},
            )
        if agent_id is not None and agent_id not in self.config.agents:
            raise GatewayError(
                E_INVALID_PARAM,
                f"unknown agent_id: {agent_id!r}",
                data={"reason": "unknown_agent"},
            )
        now_us = self._clock.now_us()
        active_by_ab = self._active_mappings_by_agent_baid()
        all_rows = self.repo.list_discovered(agent_id=agent_id)

        items: list[DiscoveredAccountInfo] = []
        for row in all_rows:
            info = self._to_discovered_info(row, active_by_agent_baid=active_by_ab, now_us=now_us)
            if st == "all":
                items.append(info)
            elif st == "pending" and info.effective_status == "PENDING":
                items.append(info)
            elif st == "ignored" and info.effective_status == "IGNORED":
                items.append(info)
            elif st == "approved" and info.effective_status in (
                "CONFIGURED",
                "APPROVED_PENDING_RESTART",
                "APPROVED_ACTIVE",
            ):
                items.append(info)

        agents_out: list[DiscoveryAgentInfo] = []
        for aid, acfg in sorted(self.config.agents.items()):
            if agent_id is not None and aid != agent_id:
                continue
            link = self._link_lookup(aid)
            connected = link is not None
            meta = self._agent_meta.get(aid)
            last_reg: LastRegisterState = meta.last_register if meta is not None else "NONE"
            agents_out.append(
                DiscoveryAgentInfo(
                    agent_id=aid,
                    provider=acfg.provider,
                    connected=connected,
                    last_register=last_reg,
                    last_register_us=meta.last_register_us if meta is not None else None,
                    missing=meta.missing if meta is not None else 0,
                    unexpected=meta.unexpected if meta is not None else 0,
                )
            )
        return DiscoveryOverview(agents=agents_out, items=items, server_us=now_us)

    def detail(self, discovery_id: int) -> DiscoveredAccountDetail:
        row = self.repo.get_discovered(discovery_id)
        if row is None:
            raise GatewayError(E_NOT_FOUND, f"discovered account {discovery_id} not found")
        now_us = self._clock.now_us()
        active_by_ab = self._active_mappings_by_agent_baid()
        info = self._to_discovered_info(row, active_by_agent_baid=active_by_ab, now_us=now_us)
        audit_rows = self.repo.list_audit_logs(
            limit=100,
            target=f"discovery:{discovery_id}",
            actions=ACCOUNT_MAPPING_AUDIT_ACTIONS,
        )
        if info.mapping is not None:
            audit_rows.extend(
                self.repo.list_audit_logs(
                    limit=100,
                    target=info.mapping.account_id,
                    actions=ACCOUNT_MAPPING_AUDIT_ACTIONS,
                )
            )
        audit_rows.sort(key=lambda r: int(r["id"]), reverse=True)
        seen_ids: set[int] = set()
        audits: list[AuditEntry] = []
        for r in audit_rows:
            rid = int(r["id"])
            if rid in seen_ids:
                continue
            seen_ids.add(rid)
            audits.append(self._row_to_audit(r))

        hist_rows = self.repo.list_account_history_by_provider_broker(row.provider, row.broker_account_id)
        history = [
            AccountHistoryInfo(
                account_id=h.account_id,
                agent_id=h.agent_id,
                account_type=AccountType(h.account_type),
                enabled=h.enabled,
            )
            for h in hist_rows
        ]
        return DiscoveredAccountDetail(
            item=info,
            broker_account_id=row.broker_account_id,
            audit=audits,
            history=history,
        )

    def mappings(self) -> list[AccountMappingInfo]:
        all_overlay = self.repo.list_account_mappings()
        active_by_id: dict[str, AccountMappingRow] = {
            m.account_id: m for m in all_overlay if m.state == "ACTIVE"
        }
        out: list[AccountMappingInfo] = []
        for aid in sorted(self.provenance.yaml_accounts.keys()):
            out.append(self._to_mapping_info_from_yaml(aid, active_by_id.get(aid)))
        for m in all_overlay:
            if m.account_id in self.provenance.yaml_accounts:
                if m.state == "ACTIVE":
                    continue  # represented on the CONFIG row with overlay_redundant=True
                out.append(self._to_mapping_info_from_overlay(m))
            else:
                out.append(self._to_mapping_info_from_overlay(m))
        return out

    def audit(self, *, target: str | None = None, limit: int = 100) -> list[AuditEntry]:
        if not 1 <= limit <= 500:
            raise GatewayError(
                E_INVALID_PARAM,
                "limit must be in [1, 500]",
                data={"reason": "invalid_limit"},
            )
        rows = self.repo.list_audit_logs(
            limit=limit,
            target=target,
            actions=ACCOUNT_MAPPING_AUDIT_ACTIONS,
        )
        return [self._row_to_audit(r) for r in rows]

    # ---- Candidate Config Validation Helpers (D11 / D12 / N3) ----

    def _yaml_base_config(self) -> GatewayConfig:
        return msgspec.structs.replace(self.config, accounts=dict(self.provenance.yaml_accounts))

    @staticmethod
    def _to_overlay_accounts(rows: list[AccountMappingRow]) -> list[OverlayAccount]:
        return [
            OverlayAccount(
                mapping_id=r.mapping_id,
                version=r.version,
                account_id=r.account_id,
                agent_id=r.agent_id,
                broker_account_id=r.broker_account_id,
                account_type=r.account_type,
                direct_repay_symbol=r.direct_repay_symbol,
            )
            for r in rows
        ]

    def _validate_candidate_overlay(self, candidate_overlay: list[OverlayAccount]) -> None:
        base_cfg = self._yaml_base_config()
        try:
            merged, _ = merge_account_overlay(base_cfg, candidate_overlay)
            validate_config(merged)
        except ConfigError as exc:
            raise GatewayError(
                E_INVALID_PARAM,
                str(exc),
                data={"reason": "config_validation"},
            ) from None

    def _check_physical_taken(
        self,
        *,
        provider: str,
        broker_account_id: str,
        account_type: str,
        active_overlay: list[AccountMappingRow],
        exclude_account_id: str | None = None,
    ) -> None:
        for aid, y_entry in self.provenance.yaml_accounts.items():
            if aid == exclude_account_id:
                continue
            y_prov = self.config.agents[y_entry.agent_id].provider
            if (y_prov, y_entry.broker_account_id, y_entry.account_type) == (
                provider,
                broker_account_id,
                account_type,
            ):
                raise GatewayError(
                    E_CONFLICT,
                    f"physical account already mapped to {aid} on agent {y_entry.agent_id}",
                    data={"reason": "physical_taken", "agent_id": y_entry.agent_id, "account_id": aid},
                )
        for row in active_overlay:
            if row.account_id == exclude_account_id:
                continue
            ag = self.config.agents.get(row.agent_id)
            r_prov = ag.provider if ag is not None else ""
            if (r_prov, row.broker_account_id, row.account_type) == (
                provider,
                broker_account_id,
                account_type,
            ):
                raise GatewayError(
                    E_CONFLICT,
                    f"physical account already mapped to {row.account_id} on agent {row.agent_id}",
                    data={"reason": "physical_taken", "agent_id": row.agent_id, "account_id": row.account_id},
                )

    def _check_history_identity(
        self,
        *,
        account_id: str,
        provider: str,
        agent_id: str,
        broker_account_id: str,
        account_type: str,
    ) -> None:
        h_id = self.repo.get_account_history(account_id)
        if h_id is not None:
            if (h_id.provider, h_id.agent_id, h_id.broker_account_id, h_id.account_type) != (
                provider,
                agent_id,
                broker_account_id,
                account_type,
            ):
                raise GatewayError(
                    E_CONFLICT,
                    f"account_id {account_id} has conflicting historical 4-tuple in accounts table",
                    data={"reason": "account_id_history_conflict"},
                )
        h_phys = self.repo.find_account_history_by_physical(provider, broker_account_id, account_type)
        if h_phys is not None and h_phys.account_id != account_id:
            raise GatewayError(
                E_CONFLICT,
                f"physical account was historically mapped to {h_phys.account_id}; reuse that account_id",
                data={
                    "reason": "physical_history_conflict",
                    "historical_account_id": h_phys.account_id,
                    "historical_agent_id": h_phys.agent_id,
                },
            )

    def _ensure_writable(self, ctx: CallerContext) -> None:
        if ctx.caller_kind == "strategy":
            raise GatewayError(E_FORBIDDEN, f"caller {ctx.caller_id} is not allowed to manage account mappings")
        if self.db.safe_mode:
            raise GatewayError(E_SAFE_MODE, "database is in safe mode; write operations are disabled")

    # ---- Human Decisions (serialized via asyncio.Lock, single UnitOfWork) ----

    async def approve(self, ctx: CallerContext, cmd: ApproveDiscoveredCmd) -> ApproveResult:
        self._ensure_writable(ctx)
        operator = _validate_operator(cmd.operator)
        note = _clean_text(cmd.note, field_name="note", required=False)
        account_id = cmd.account_id.strip()
        if not ACCOUNT_ID_RE.fullmatch(account_id):
            raise GatewayError(
                E_INVALID_PARAM,
                "account_id must match ^[a-z0-9_]{1,32}$",
                data={"reason": "invalid_account_id"},
            )
        if cmd.account_type is not cmd.confirm_account_type:
            raise GatewayError(
                E_INVALID_PARAM,
                "account_type and confirm_account_type must match",
                data={"reason": "type_confirmation_mismatch"},
            )
        repay_sym = cmd.direct_repay_symbol.strip()
        if repay_sym and cmd.account_type is not AccountType.CREDIT:
            raise GatewayError(
                E_INVALID_PARAM,
                "direct_repay_symbol is only allowed for CREDIT accounts",
                data={"reason": "invalid_direct_repay_symbol"},
            )
        if not _REPAY_SYMBOL_RE.fullmatch(repay_sym):
            raise GatewayError(
                E_INVALID_PARAM,
                "invalid direct_repay_symbol",
                data={"reason": "invalid_direct_repay_symbol"},
            )
        ua = _clean_user_agent(cmd.user_agent)
        actor = f"{ctx.caller_id}:{operator}"

        async with self._lock:
            if self.db.safe_mode:
                raise GatewayError(E_SAFE_MODE, "database is in safe mode; write operations are disabled")
            row = self.repo.get_discovered(cmd.discovery_id)
            if row is None:
                raise GatewayError(E_NOT_FOUND, f"discovered account {cmd.discovery_id} not found")
            if row.version != cmd.expected_version:
                raise GatewayError(
                    E_CONFLICT,
                    "stale discovery version; refresh and retry",
                    data={"reason": "stale_version"},
                )
            if row.status != "PENDING":
                raise GatewayError(
                    E_CONFLICT,
                    f"discovered account {cmd.discovery_id} is {row.status}, not PENDING",
                    data={"reason": "not_pending"},
                )
            ag_cfg = self.config.agents.get(row.agent_id)
            if ag_cfg is None:
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"agent {row.agent_id} is no longer configured",
                    data={"reason": "config_validation"},
                )
            provider = ag_cfg.provider

            active_overlay = self.repo.list_account_mappings(state="ACTIVE")
            active_by_ab = {(m.agent_id, m.broker_account_id): m for m in active_overlay}
            active_by_id = {m.account_id: m for m in active_overlay}

            if (row.agent_id, row.broker_account_id) in self._yaml_by_agent_baid or (
                row.agent_id,
                row.broker_account_id,
            ) in active_by_ab:
                raise GatewayError(
                    E_CONFLICT,
                    "this agent physical account is already mapped",
                    data={"reason": "already_mapped"},
                )
            if account_id in self.provenance.yaml_accounts or account_id in active_by_id:
                raise GatewayError(
                    E_CONFLICT,
                    f"account_id {account_id} is already in use",
                    data={"reason": "account_id_taken"},
                )

            reported_types = _split_csv(row.reported_types)
            type_override = bool(reported_types and cmd.account_type.value not in reported_types)
            if type_override and not cmd.ack_type_mismatch:
                raise GatewayError(
                    E_INVALID_PARAM,
                    "selected account_type differs from unverified reported_types; set ack_type_mismatch=true",
                    data={"reason": "type_mismatch_unacknowledged"},
                )

            self._check_physical_taken(
                provider=provider,
                broker_account_id=row.broker_account_id,
                account_type=cmd.account_type.value,
                active_overlay=active_overlay,
            )
            self._check_history_identity(
                account_id=account_id,
                provider=provider,
                agent_id=row.agent_id,
                broker_account_id=row.broker_account_id,
                account_type=cmd.account_type.value,
            )

            candidate_overlay = self._to_overlay_accounts(active_overlay) + [
                OverlayAccount(
                    mapping_id=0,
                    version=1,
                    account_id=account_id,
                    agent_id=row.agent_id,
                    broker_account_id=row.broker_account_id,
                    account_type=cmd.account_type.value,
                    direct_repay_symbol=repay_sym,
                )
            ]
            self._validate_candidate_overlay(candidate_overlay)

            alloc_bind = self.db.conn.execute(
                "SELECT agent_id, broker_account_id, account_type FROM alloc_accounts WHERE account_id = ?",
                (account_id,),
            ).fetchone()
            if alloc_bind is not None and (
                str(alloc_bind[0]) != row.agent_id
                or str(alloc_bind[1]) != row.broker_account_id
                or str(alloc_bind[2]) != cmd.account_type.value
            ):
                raise GatewayError(
                    E_CONFLICT,
                    f"account {account_id} physical identity is permanently bound in alloc_accounts",
                    data={"reason": "alloc_identity_bound"},
                )

            now_us = self._clock.now_us()
            with UnitOfWork(self.db) as uow:
                mapping_id = self.repo.insert_account_mapping(
                    uow,
                    account_id=account_id,
                    agent_id=row.agent_id,
                    broker_account_id=row.broker_account_id,
                    account_type=cmd.account_type.value,
                    direct_repay_symbol=repay_sym,
                    discovery_id=row.discovery_id,
                    actor=actor,
                    now_us=now_us,
                )
                updated = self.repo.update_discovered_decision(
                    uow,
                    row.discovery_id,
                    expected_version=cmd.expected_version,
                    new_status="APPROVED",
                    decided_by=actor,
                    decision_note=note or None,
                    now_us=now_us,
                )
                if not updated:
                    raise GatewayError(
                        E_CONFLICT,
                        "stale discovery version; refresh and retry",
                        data={"reason": "stale_version"},
                    )
                self.repo.insert_audit(
                    uow,
                    now_us=now_us,
                    actor=actor,
                    action=AUDIT_ACTION_APPROVE,
                    target=account_id,
                    detail={
                        "discovery_id": row.discovery_id,
                        "agent_id": row.agent_id,
                        "provider": provider,
                        "broker_account_id": row.broker_account_id,
                        "account_type": cmd.account_type.value,
                        "reported_types": list(reported_types),
                        "type_override": type_override,
                        "direct_repay_symbol": repay_sym,
                        "note": note,
                        "client_ip": cmd.client_ip,
                        "user_agent": ua,
                        "restart_required": True,
                    },
                )

            m_row = self.repo.get_account_mapping(mapping_id)
            d_row = self.repo.get_discovered(row.discovery_id)
            assert m_row is not None and d_row is not None
            mapping_info = self._to_mapping_info_from_overlay(m_row)
            disc_info = self._to_discovered_info(
                d_row,
                active_by_agent_baid=self._active_mappings_by_agent_baid(),
                now_us=self._clock.now_us(),
            )
            return ApproveResult(
                mapping=mapping_info,
                item=disc_info,
                restart_required=True,
                agent_json_entry={
                    "broker_account_id": row.broker_account_id,
                    "account_type": cmd.account_type.value,
                },
                next_steps=[
                    "Restart qmt-gateway / qmt-gateway-web; the agent will automatically reconnect once restarted.",
                    (
                        f"If strategies should trade or view {account_id}, explicitly add '{account_id}' to "
                        "the strategy's allowed_accounts in the Web Strategy Config UI (/strategies) and apply/restart."
                    ),
                    f"Configure risk.accounts.{account_id} in gateway.yaml before enabling live strategy trading.",
                ],
            )

    async def ignore(self, ctx: CallerContext, cmd: DiscoveryDecisionCmd) -> DiscoveredAccountInfo:
        return await self._decide_ignore(ctx, cmd, target_status="IGNORED", action=AUDIT_ACTION_IGNORE)

    async def unignore(self, ctx: CallerContext, cmd: DiscoveryDecisionCmd) -> DiscoveredAccountInfo:
        return await self._decide_ignore(ctx, cmd, target_status="PENDING", action=AUDIT_ACTION_UNIGNORE)

    async def _decide_ignore(
        self,
        ctx: CallerContext,
        cmd: DiscoveryDecisionCmd,
        *,
        target_status: Literal["IGNORED", "PENDING"],
        action: str,
    ) -> DiscoveredAccountInfo:
        self._ensure_writable(ctx)
        operator = _validate_operator(cmd.operator)
        note = _clean_text(cmd.note, field_name="note", required=False)
        ua = _clean_user_agent(cmd.user_agent)
        actor = f"{ctx.caller_id}:{operator}"
        expected_status = "PENDING" if target_status == "IGNORED" else "IGNORED"

        async with self._lock:
            if self.db.safe_mode:
                raise GatewayError(E_SAFE_MODE, "database is in safe mode; write operations are disabled")
            row = self.repo.get_discovered(cmd.discovery_id)
            if row is None:
                raise GatewayError(E_NOT_FOUND, f"discovered account {cmd.discovery_id} not found")
            if row.version != cmd.expected_version:
                raise GatewayError(
                    E_CONFLICT,
                    "stale discovery version; refresh and retry",
                    data={"reason": "stale_version"},
                )
            if row.status != expected_status:
                raise GatewayError(
                    E_CONFLICT,
                    f"discovered account {cmd.discovery_id} is {row.status}, expected {expected_status}",
                    data={"reason": "not_pending"},
                )
            now_us = self._clock.now_us()
            with UnitOfWork(self.db) as uow:
                updated = self.repo.update_discovered_decision(
                    uow,
                    row.discovery_id,
                    expected_version=cmd.expected_version,
                    new_status=target_status,
                    decided_by=actor,
                    decision_note=note or None,
                    now_us=now_us,
                )
                if not updated:
                    raise GatewayError(
                        E_CONFLICT,
                        "stale discovery version; refresh and retry",
                        data={"reason": "stale_version"},
                    )
                self.repo.insert_audit(
                    uow,
                    now_us=now_us,
                    actor=actor,
                    action=action,
                    target=f"discovery:{row.discovery_id}",
                    detail={
                        "agent_id": row.agent_id,
                        "broker_account_id": row.broker_account_id,
                        "note": note,
                        "client_ip": cmd.client_ip,
                        "user_agent": ua,
                    },
                )
            d_row = self.repo.get_discovered(row.discovery_id)
            assert d_row is not None
            return self._to_discovered_info(
                d_row,
                active_by_agent_baid=self._active_mappings_by_agent_baid(),
                now_us=self._clock.now_us(),
            )

    async def modify(self, ctx: CallerContext, cmd: ModifyMappingCmd) -> AccountMappingInfo:
        self._ensure_writable(ctx)
        operator = _validate_operator(cmd.operator)
        note = _clean_text(cmd.note, field_name="note", required=False)
        ua = _clean_user_agent(cmd.user_agent)
        actor = f"{ctx.caller_id}:{operator}"

        if cmd.account_type is None and cmd.direct_repay_symbol is None:
            raise GatewayError(
                E_INVALID_PARAM,
                "at least one of account_type or direct_repay_symbol must be provided",
                data={"reason": "empty_modification"},
            )
        if cmd.account_type is not None:
            if cmd.confirm_account_type is None or cmd.account_type is not cmd.confirm_account_type:
                raise GatewayError(
                    E_INVALID_PARAM,
                    "account_type and confirm_account_type must match",
                    data={"reason": "type_confirmation_mismatch"},
                )

        async with self._lock:
            if self.db.safe_mode:
                raise GatewayError(E_SAFE_MODE, "database is in safe mode; write operations are disabled")
            if cmd.account_id in self.provenance.yaml_accounts:
                raise GatewayError(
                    E_CONFLICT,
                    f"account {cmd.account_id} is owned by gateway.yaml and cannot be modified via Workbench",
                    data={"reason": "config_owned"},
                )
            row = self.repo.get_active_account_mapping(cmd.account_id)
            if row is None:
                raise GatewayError(E_NOT_FOUND, f"active overlay mapping {cmd.account_id} not found")
            if row.version != cmd.expected_version:
                raise GatewayError(
                    E_CONFLICT,
                    "stale mapping version; refresh and retry",
                    data={"reason": "stale_version"},
                )

            new_type = cmd.account_type.value if cmd.account_type is not None else row.account_type
            type_changed = new_type != row.account_type
            if type_changed:
                if (
                    self.db.conn.execute(
                        "SELECT 1 FROM alloc_accounts WHERE account_id = ?", (row.account_id,)
                    ).fetchone()
                    is not None
                ):
                    raise GatewayError(
                        E_CONFLICT,
                        f"account {row.account_id} physical identity is permanently bound in alloc_accounts",
                        data={"reason": "alloc_identity_bound"},
                    )
                if not cmd.ack_type_change:
                    raise GatewayError(
                        E_INVALID_PARAM,
                        "changing account_type requires ack_type_change=true",
                        data={"reason": "type_change_unacknowledged"},
                    )
                if self.repo.get_account_history(row.account_id) is not None:
                    raise GatewayError(
                        E_CONFLICT,
                        f"account {row.account_id} has already been activated in accounts table; cannot change type",
                        data={"reason": "mapping_effective"},
                    )
                if (
                    self.repo.count_orders_for_account(row.account_id) > 0
                    or self.repo.count_trades_for_account(row.account_id) > 0
                ):
                    raise GatewayError(
                        E_CONFLICT,
                        f"account {row.account_id} has historical orders or trades; cannot change type",
                        data={"reason": "has_history"},
                    )

            new_repay = (
                cmd.direct_repay_symbol.strip() if cmd.direct_repay_symbol is not None else row.direct_repay_symbol
            )
            if new_type != "CREDIT":
                if cmd.direct_repay_symbol is not None and new_repay != "":
                    raise GatewayError(
                        E_INVALID_PARAM,
                        "direct_repay_symbol is only allowed for CREDIT accounts",
                        data={"reason": "invalid_direct_repay_symbol"},
                    )
                if type_changed and cmd.direct_repay_symbol is None:
                    new_repay = ""
            if not _REPAY_SYMBOL_RE.fullmatch(new_repay):
                raise GatewayError(
                    E_INVALID_PARAM,
                    "invalid direct_repay_symbol",
                    data={"reason": "invalid_direct_repay_symbol"},
                )

            ag_cfg = self.config.agents.get(row.agent_id)
            if ag_cfg is None:
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"agent {row.agent_id} is no longer configured",
                    data={"reason": "config_validation"},
                )
            active_overlay = self.repo.list_account_mappings(state="ACTIVE")
            if type_changed:
                self._check_physical_taken(
                    provider=ag_cfg.provider,
                    broker_account_id=row.broker_account_id,
                    account_type=new_type,
                    active_overlay=active_overlay,
                    exclude_account_id=row.account_id,
                )
                self._check_history_identity(
                    account_id=row.account_id,
                    provider=ag_cfg.provider,
                    agent_id=row.agent_id,
                    broker_account_id=row.broker_account_id,
                    account_type=new_type,
                )

            candidate_overlay = [
                OverlayAccount(
                    mapping_id=m.mapping_id,
                    version=m.version + 1 if m.mapping_id == row.mapping_id else m.version,
                    account_id=m.account_id,
                    agent_id=m.agent_id,
                    broker_account_id=m.broker_account_id,
                    account_type=new_type if m.mapping_id == row.mapping_id else m.account_type,
                    direct_repay_symbol=new_repay if m.mapping_id == row.mapping_id else m.direct_repay_symbol,
                )
                for m in active_overlay
            ]
            self._validate_candidate_overlay(candidate_overlay)

            now_us = self._clock.now_us()
            with UnitOfWork(self.db) as uow:
                ok = self.repo.update_account_mapping(
                    uow,
                    row.mapping_id,
                    expected_version=cmd.expected_version,
                    account_type=new_type,
                    direct_repay_symbol=new_repay,
                    actor=actor,
                    now_us=now_us,
                )
                if not ok:
                    raise GatewayError(
                        E_CONFLICT,
                        "stale mapping version; refresh and retry",
                        data={"reason": "stale_version"},
                    )
                self.repo.insert_audit(
                    uow,
                    now_us=now_us,
                    actor=actor,
                    action=AUDIT_ACTION_MODIFY,
                    target=row.account_id,
                    detail={
                        "old": {
                            "account_type": row.account_type,
                            "direct_repay_symbol": row.direct_repay_symbol,
                        },
                        "new": {
                            "account_type": new_type,
                            "direct_repay_symbol": new_repay,
                        },
                        "note": note,
                        "client_ip": cmd.client_ip,
                        "user_agent": ua,
                    },
                )
            fresh = self.repo.get_account_mapping(row.mapping_id)
            assert fresh is not None
            return self._to_mapping_info_from_overlay(fresh)

    async def revoke(self, ctx: CallerContext, cmd: RevokeMappingCmd) -> AccountMappingInfo:
        self._ensure_writable(ctx)
        operator = _validate_operator(cmd.operator)
        reason = _clean_text(cmd.reason, field_name="reason", required=True)
        ua = _clean_user_agent(cmd.user_agent)
        actor = f"{ctx.caller_id}:{operator}"

        async with self._lock:
            if self.db.safe_mode:
                raise GatewayError(E_SAFE_MODE, "database is in safe mode; write operations are disabled")
            row = self.repo.get_active_account_mapping(cmd.account_id)
            if row is None:
                if cmd.account_id in self.provenance.yaml_accounts:
                    raise GatewayError(
                        E_CONFLICT,
                        f"account {cmd.account_id} is owned by gateway.yaml and has no overlay row to revoke",
                        data={"reason": "config_owned"},
                    )
                raise GatewayError(E_NOT_FOUND, f"active overlay mapping {cmd.account_id} not found")
            if row.version != cmd.expected_version:
                raise GatewayError(
                    E_CONFLICT,
                    "stale mapping version; refresh and retry",
                    data={"reason": "stale_version"},
                )

            is_redundant = (
                row.account_id in self.provenance.overlay_redundant_ids
                or row.account_id in self.provenance.yaml_accounts
            )
            if not is_redundant:
                aa_row = self.db.conn.execute(
                    "SELECT state FROM alloc_accounts WHERE account_id = ?", (row.account_id,)
                ).fetchone()
                if aa_row is not None and str(aa_row[0]) in ("ENABLING", "ACTIVE", "DISABLING"):
                    raise GatewayError(
                        E_CONFLICT,
                        f"cannot revoke {row.account_id} while shared allocation is {aa_row[0]}",
                        data={"reason": "alloc_active"},
                    )
                if self.repo.count_open_orders_for_account(row.account_id) > 0:
                    raise GatewayError(
                        E_CONFLICT,
                        f"cannot revoke {row.account_id} while open orders exist",
                        data={"reason": "open_orders"},
                    )
                refs: list[str] = [
                    f"strategies.{sid}.allowed_accounts" for sid in self._strategies_referencing(row.account_id)
                ]
                if row.account_id in self.config.risk.accounts:
                    refs.append(f"risk.accounts.{row.account_id}")
                if refs:
                    raise GatewayError(
                        E_CONFLICT,
                        f"cannot revoke {row.account_id} while referenced in gateway.yaml",
                        data={"reason": "referenced_by_config", "refs": refs},
                    )
                active_overlay = [
                    m for m in self.repo.list_account_mappings(state="ACTIVE") if m.mapping_id != row.mapping_id
                ]
                self._validate_candidate_overlay(self._to_overlay_accounts(active_overlay))

            now_us = self._clock.now_us()
            with UnitOfWork(self.db) as uow:
                ok = self.repo.revoke_account_mapping(
                    uow,
                    row.mapping_id,
                    expected_version=cmd.expected_version,
                    actor=actor,
                    now_us=now_us,
                )
                if not ok:
                    raise GatewayError(
                        E_CONFLICT,
                        "stale mapping version; refresh and retry",
                        data={"reason": "stale_version"},
                    )
                if row.discovery_id is not None and not is_redundant:
                    self.repo.reset_discovered_to_pending(
                        uow,
                        row.discovery_id,
                        decided_by=actor,
                        decision_note=f"revoked: {reason}"[:_MAX_NOTE_LEN],
                        now_us=now_us,
                    )
                self.repo.insert_audit(
                    uow,
                    now_us=now_us,
                    actor=actor,
                    action=AUDIT_ACTION_REVOKE,
                    target=row.account_id,
                    detail={
                        "mapping": {
                            "mapping_id": row.mapping_id,
                            "account_id": row.account_id,
                            "agent_id": row.agent_id,
                            "broker_account_id": row.broker_account_id,
                            "account_type": row.account_type,
                            "direct_repay_symbol": row.direct_repay_symbol,
                            "discovery_id": row.discovery_id,
                        },
                        "overlay_redundant": is_redundant,
                        "reason": reason,
                        "client_ip": cmd.client_ip,
                        "user_agent": ua,
                    },
                )
            fresh = self.repo.get_account_mapping(row.mapping_id)
            assert fresh is not None
            return self._to_mapping_info_from_overlay(fresh)
