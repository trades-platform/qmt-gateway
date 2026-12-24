"""GatewayService: Phase 1 Python async service facade (Management & Access Layer, §10)."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import uuid
from collections.abc import AsyncIterator, Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal

from qmt_gateway.app import GatewayApp
from qmt_gateway.clock import Clock
from qmt_gateway.config import AccountProvenance, GatewayConfig, YamlStrategiesImportPlan
from qmt_gateway.core.strategy_registry import (
    AllocConfig,
    ConfigGeneration as ConfigGeneration,
    PublishedStrategy as PublishedStrategy,
    StrategyRegistry as StrategyRegistry,
    StrategyRevConfig,
    canonical_json,
    normalize_display_name,
)
from qmt_gateway.storage.db import DbLifecycleLock, UnitOfWork
from qmt_gateway.constants import (
    E_ACCOUNT_NOT_READY,
    E_CONFLICT,
    E_FORBIDDEN,
    E_INVALID_PARAM,
    E_METHOD_NOT_FOUND,
    E_NOT_FOUND,
    E_ORDER_NOT_FOUND,
)
from qmt_gateway.core.agent_manager import AccountStatusEvent as AccountStatusEvent
from qmt_gateway.core.agent_manager import AgentStatus as AgentStatus
from qmt_gateway.core.alerts import AlertRecord
from qmt_gateway.core.allocation import (
    UNASSIGNED_OWNER,
    AllocationEngine as AllocationEngine,
    FreezeReason,
    PhysicalSnapshot,
    derive_unassigned,
)
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.cancel_jobs import (
    CancelJobExecutor as CancelJobExecutor,
    CancelJobRow as CancelJobRow,
    ShutdownBlocker as ShutdownBlocker,
    ShutdownReadiness as ShutdownReadiness,
)
from qmt_gateway.core.event_bus import (
    EventCursor,
    EventRecord,
    EventSubscriber,
    QueueEventSubscriber,
    StoredEvent,
    StreamMarker,
)
from qmt_gateway.core.oms import CancelAllResult, CancelResult, OrderQuery, PlaceOrderResult, TradeQuery
from qmt_gateway.core.oms import DisconnectCancelItem as DisconnectCancelItem
from qmt_gateway.core.oms import DisconnectCancelReport as DisconnectCancelReport
from qmt_gateway.core.ops_journal import OpsJournal as OpsJournal, OpsJournalError
from qmt_gateway.core.strategy_logs import LogDirection, LogStream
from qmt_gateway.core.strategy_procs import (
    StopReport as StopReport,
    StrategyProcessManager as StrategyProcessManager,
    StrategyProcView as StrategyProcView,
)
from qmt_gateway.core.takeover import (
    TakeoverConfirmRequest as TakeoverConfirmRequest,
    TakeoverConfirmResult as TakeoverConfirmResult,
    TakeoverDeadlineView as TakeoverDeadlineView,
    TakeoverRegistry as TakeoverRegistry,
    UnresolvedIntentItem as UnresolvedIntentItem,
)
from qmt_gateway.core.quotes import (
    MarketDataQuery,
    MarketDataResult,
    QuoteSink,
    ReleaseResult,
    SnapshotEntry,
    SubscribeResult,
)
from qmt_gateway.core.reconciler import ReconResult as ReconResult
from qmt_gateway.core.risk import RiskContrib
from qmt_gateway.domain import nb_wire as nb_w
from qmt_gateway.domain.discovery import (
    AccountMappingInfo,
    ApproveDiscoveredCmd,
    ApproveResult,
    AuditEntry,
    DiscoveredAccountDetail,
    DiscoveredAccountInfo,
    DiscoveryDecisionCmd,
    DiscoveryOverview,
    ModifyMappingCmd,
    RevokeMappingCmd,
)
from qmt_gateway.domain.enums import AccountReadiness, AccountType, OrderState, QuoteLevel
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.domain.models import (
    BondDetail,
    CreditAsset,
    CreditDebt,
    DividendFactor,
    DownloadJob,
    EtfInfo,
    EtfValuation,
    InstrumentDetail,
    OrderSnapshot,
    Position,
    QuoteSnapshot,
    StockAsset,
    TradeReport,
)
from qmt_gateway.errors import GatewayError
from qmt_gateway.protocol.dto import DownloadJobDTO
from qmt_gateway.storage.repos import RiskSwitchRow
import msgspec

log = logging.getLogger("qmt_gateway.service")

DIAG_RPC_METHODS: frozenset[str] = frozenset(
    {
        "sys.ping",
        "sys.info",
        "sys.dispatch_status",
        "sys.logs",
        "query_account",
        "query_positions",
        "query_orders",
        "query_trades",
        "can_cancel_order",
        "get_full_tick",
        "get_instrument_detail",
        "get_market_data",
        "get_etf_iopv",
        "get_etf_info",
        "get_sector_list",
        "get_sector_stocks",
        "get_divid_factors",
        "get_trading_dates",
        "get_bond_info",
        "download_status",
    }
)
_DIAG_ACCOUNT_SCOPED: frozenset[str] = frozenset(
    {
        "query_account",
        "query_positions",
        "query_orders",
        "query_trades",
        "can_cancel_order",
    }
)
_DOWNLOAD_TERMINAL_STATES: frozenset[str] = frozenset({"SUCCEEDED", "PARTIAL", "FAILED", "CANCELLED"})


@dataclass(frozen=True, slots=True)
class DiagRpcResult:
    agent_id: str
    account_id: str | None
    method: str
    payload: dict[str, Any]


@dataclass(frozen=True, slots=True)
class AccountInfo:
    account_id: str
    agent_id: str
    provider: str
    account_type: AccountType
    broker_account_id: str
    readiness: AccountReadiness


@dataclass(frozen=True, slots=True)
class RiskStatus:
    switches: list[RiskSwitchRow]
    accumulators: dict[str, RiskContrib]
    safe_mode: bool


@dataclass(frozen=True, slots=True)
class QuoteSourceStatus:
    active_agent_id: str | None  # agent that would serve quotes now (pure peek, no failover side effects)
    source_agents: list[str]
    sub_mode: str


@dataclass(frozen=True, slots=True)
class Health:
    ok: bool
    safe_mode: bool
    safe_mode_reason: str | None
    db_uuid: str
    node_id: str
    bound_addresses: list[str]
    agents_connected: int
    agents_total: int
    unknown_orders: int
    recent_alerts: list[AlertRecord]


class GatewayService:
    """Phase 1 Python async service interface exposing full trading, quote, event, risk & ops capabilities (§10)."""

    def __init__(self, app: GatewayApp) -> None:
        self._app = app

    @classmethod
    async def start(
        cls,
        config: GatewayConfig,
        *,
        clock: Clock | None = None,
        allow_account_remap: bool = False,
        auth_fail_delay_range: tuple[float, float] = (0.2, 0.5),
        run_ticker: bool = True,
        account_provenance: AccountProvenance | None = None,
        lifecycle_lock: DbLifecycleLock | None = None,
        yaml_import_plan: YamlStrategiesImportPlan | None = None,
        extra_principal_secrets: Iterable[str] = (),
    ) -> GatewayService:
        app = GatewayApp(
            config,
            clock=clock,
            allow_account_remap=allow_account_remap,
            auth_fail_delay_range=auth_fail_delay_range,
            account_provenance=account_provenance,
            lifecycle_lock=lifecycle_lock,
            yaml_import_plan=yaml_import_plan,
            extra_principal_secrets=extra_principal_secrets,
        )
        try:
            await app.start(run_ticker=run_ticker)
        except BaseException:
            # e.g. a squatted npipe name: release the SQLite connection (and WAL files) before propagating.
            try:
                await app.stop(grace_s=0.1)
            except Exception:
                log.exception("error releasing gateway resources after failed start")
            raise
        return cls(app)

    async def stop(self, grace_s: float = 5.0, *, external_errors: Sequence[str] = ()) -> StopReport:
        return await self._app.stop(grace_s=grace_s, external_errors=external_errors)

    @property
    def strategy_registry(self) -> StrategyRegistry:
        return self._app.strategy_registry

    @property
    def allocation(self) -> AllocationEngine:
        return self._app.allocation

    @property
    def ops_journal(self) -> OpsJournal | None:
        return self._app.ops_journal

    @property
    def takeover(self) -> TakeoverRegistry:
        return self._app.takeover

    @property
    def cancel_jobs(self) -> CancelJobExecutor:
        return self._app.cancel_jobs

    @property
    def spm(self) -> StrategyProcessManager:
        return self._app.spm

    def begin_spm_shutdown(self) -> None:
        """Synchronous shutdown fence for ``StrategyProcessManager`` (§2.3)."""
        self._app.spm.begin_shutdown()

    def strategy_procs_overview(self) -> list[StrategyProcView]:
        """Read-only overview of all managed strategy processes."""
        return self._app.spm.overview()

    async def start_strategy(
        self,
        sid: str,
        *,
        target_rev: int | None = None,
        expected_rev: int,
        expected_run_id: str | None,
        actor: str,
    ) -> StrategyProcView:
        return await self._app.spm.start_strategy(
            sid,
            target_rev=target_rev,
            expected_rev=expected_rev,
            expected_run_id=expected_run_id,
            actor=actor,
        )

    async def stop_strategy(
        self,
        sid: str,
        *,
        expected_rev: int,
        expected_run_id: str | None,
        actor: str,
        reason: str = "manual_stop",
    ) -> StrategyProcView:
        return await self._app.spm.stop_strategy(
            sid,
            expected_rev=expected_rev,
            expected_run_id=expected_run_id,
            actor=actor,
            reason=reason,
        )

    async def restart_strategy(
        self,
        sid: str,
        *,
        target_rev: int | None = None,
        expected_rev: int,
        expected_run_id: str | None,
        actor: str,
        reason: str = "restart",
    ) -> StrategyProcView:
        return await self._app.spm.restart_strategy(
            sid,
            target_rev=target_rev,
            expected_rev=expected_rev,
            expected_run_id=expected_run_id,
            actor=actor,
            reason=reason,
        )

    async def restore_last_run(
        self,
        *,
        actor: str,
        sids: Sequence[str] | None = None,
    ) -> list[str]:
        return await self._app.spm.restore_last_run(actor=actor, sids=sids)

    async def run_auto_restore(self, *, web_ready: bool) -> list[str]:
        """Run automatic boot restore when all 7 gate checks pass and Web is listening (B8-01)."""
        return await self._app.spm.run_auto_restore(web_ready=web_ready)

    async def stop_all_strategies(self, *, grace_s: float | None = None) -> StopReport:
        return await self._app.spm.stop_all(grace_s=grace_s)

    # ---- B9: Strategy logs, status, config CRUD, allocations & restore-lock facades ----

    def configure_strategy_logs(self, *, extra_secrets: Iterable[str] = ()) -> None:
        """Register additional secrets (e.g. ``QGW_WEB_TOKEN``) for two-layer strategy log redaction (§7.1)."""
        self._app.strategy_logs.configure_extra_secrets(extra_secrets)

    def strategy_logs_begin_shutdown(self) -> None:
        """Broadcast ``event: end {reason: 'server_stop'}`` to all active SSE log streams before uvicorn drains."""
        self._app.strategy_logs.begin_shutdown()

    async def read_strategy_logs(
        self,
        sid: str,
        *,
        stream: LogStream = "app",
        cursor: str | None = None,
        direction: LogDirection = "backward",
        limit: int = 200,
        level: str | None = None,
    ) -> dict[str, Any]:
        page = await self._app.strategy_logs.read_logs(
            sid,
            stream=stream,
            cursor=cursor,
            direction=direction,
            limit=limit,
            level=level,
        )
        return page.to_dict()

    def open_strategy_log_stream(
        self,
        sid: str,
        *,
        stream: LogStream = "app",
        cursor: str | None = None,
        level: str | None = None,
        poll_interval_s: float = 1.0,
    ) -> AsyncIterator[tuple[str, Any]]:
        return self._app.strategy_logs.open_log_stream(
            sid,
            stream=stream,
            cursor=cursor,
            level=level,
            poll_interval_s=poll_interval_s,
        )

    def _strategy_risk_paused(self, sid: str) -> bool:
        g = self._app.risk.switches.get(("GLOBAL", "*"))
        s = self._app.risk.switches.get(("STRATEGY", sid))
        return bool((g is not None and g.paused) or (s is not None and s.paused))

    def _safe_to_shutdown_dict(self) -> dict[str, Any]:
        sr = self._app.cancel_jobs.safe_to_shutdown()
        return {
            "safe": sr.safe,
            "blockers": [
                {"code": b.code, "detail": b.detail, "data": dict(b.data)} for b in sr.blockers
            ],
        }

    def _last_run_banner(self) -> dict[str, Any]:
        restorable = self._app.spm.list_restorable_strategies()
        gate_ok, gate_reasons = self._app.spm.check_auto_restore_gate(web_ready=True)
        return {
            "restorable": [{"sid": sid, "rev": rev} for sid, rev in restorable],
            "count": len(restorable),
            "auto_restore_gate_ok": gate_ok,
            "auto_restore_gate_reasons": gate_reasons,
        }

    def _strategy_summary_row(self, sid: str) -> dict[str, Any]:
        gen = self._app.strategy_registry.generation
        snap = gen.strategies[sid]
        pv = self._app.spm.view(sid)
        cfg = snap.effective_config or snap.current_config
        snap_kind = cfg.kind if cfg is not None else None
        return {
            "sid": sid,
            "display_name": snap.display_name,
            "kind": snap_kind,
            "mode": cfg.mode if cfg is not None else None,
            "state": snap.state,
            "proc_state": pv.state,
            "connected": self._app.takeover.has_active_session(sid),
            "takeover_confirmed": self._app.takeover.is_confirmed(sid),
            "run_id": snap.desired.run_id,
            "pid": pv.pid,
            "action": snap.desired.action,
            "action_rev": snap.desired.action_rev,
            "desired": snap.desired.desired,
            "config_rev": snap.effective_rev,
            "current_rev": snap.current_rev,
            "effective_rev": snap.effective_rev,
            "restorable_rev": snap.restorable_rev,
            "target_rev": snap.desired.target_rev,
            "auto_restore": snap.auto_restore,
            "auto_restore_version": snap.auto_restore_version,
            "limits_version": snap.limits.version,
            "credential_state": snap.credential.state if snap.credential is not None else None,
            "credential_version": snap.credential.version if snap.credential is not None else None,
            "risk_paused": self._strategy_risk_paused(sid),
            "last_exit_code": pv.last_exit_code,
            "last_reason": pv.last_reason,
            "crash_count_5m": pv.crash_count_5m,
            "allowed_accounts": list(cfg.allowed_accounts) if cfg is not None else [],
            "can_trade": bool(cfg.can_trade) if cfg is not None else False,
            "entry": cfg.entry if cfg is not None else None,
        }

    def list_strategies_summary(self) -> dict[str, Any]:
        gen = self._app.strategy_registry.generation
        items = [self._strategy_summary_row(sid) for sid in sorted(gen.strategies)]
        return {
            "gen_id": gen.gen_id,
            "runner_enabled": self._app.config.strategy_runner.enabled,
            "restore_pending": self._app.restore.is_restore_pending(),
            "safe_to_shutdown": self._safe_to_shutdown_dict(),
            "last_run": self._last_run_banner(),
            "items": items,
        }

    async def strategy_full_status(self, sid: str) -> dict[str, Any]:
        gen = self._app.strategy_registry.generation
        if sid not in gen.strategies:
            raise GatewayError(E_NOT_FOUND, f"strategy {sid!r} not found")
        log_st = await self._app.strategy_logs.read_status(sid)
        row = self._strategy_summary_row(sid)
        row["status_file"] = log_st["status_file"]
        row["derived_state"] = log_st["derived_state"]
        row["logs_status"] = log_st["logs_status"]
        row["remote_status"] = log_st["remote_status"]
        row["safe_to_shutdown"] = self._safe_to_shutdown_dict()
        row["last_run"] = self._last_run_banner()
        return row

    def list_cancel_jobs(self, *, limit: int = 100) -> list[dict[str, Any]]:
        eff_limit = max(1, min(limit, 500))
        rows = self._app.db.conn.execute(
            "SELECT job_id, kind, scope, scope_id, state, actor, reason, created_us, updated_us "
            "FROM cancel_jobs ORDER BY job_id DESC LIMIT ?",
            (eff_limit,),
        ).fetchall()
        return [
            {
                "job_id": int(r[0]),
                "kind": str(r[1]),
                "scope": str(r[2]),
                "scope_id": str(r[3]),
                "state": str(r[4]),
                "actor": r[5],
                "reason": r[6],
                "created_us": int(r[7]),
                "updated_us": int(r[8]),
            }
            for r in rows
        ]

    async def stop_all_managed_strategies(self, *, actor: str, reason: str = "stop_all") -> dict[str, Any]:
        """Stop all active managed strategies AND transition/cancel-enqueue stopped managed sids (§7.2)."""
        from qmt_gateway.core.cancel_jobs import enqueue_cancel_job

        gen = self._app.strategy_registry.generation
        stopped_sids: list[str] = []
        errors: list[str] = []
        now_us = self._app.clock.now_us()

        for sid in sorted(gen.strategies):
            snap = gen.strategies[sid]
            if snap.state != "ACTIVE":
                continue
            cfg = snap.effective_config or snap.current_config
            if cfg is None or cfg.kind != "managed":
                continue
            if self._app.spm.has_live_run(sid):
                try:
                    await self._app.spm.stop_strategy(
                        sid,
                        expected_rev=snap.desired.action_rev,
                        expected_run_id=snap.desired.run_id,
                        actor=actor,
                        reason=reason,
                    )
                    stopped_sids.append(sid)
                except GatewayError as exc:
                    errors.append(f"{sid}:{exc.code}")
            else:
                # Cover already-stopped/backoff/failed sids: clear desired, cancel backoff, enqueue STOP job if cancel
                rt = self._app.spm._rt(sid)
                self._app.spm._cancel_backoff_timer(rt)
                with UnitOfWork(self._app.db) as uow:
                    uow.execute(
                        "UPDATE strategy_desired "
                        "SET desired = 'stopped', action = 'none', action_rev = action_rev + 1, "
                        "target_rev = NULL, run_id = NULL, reason = ?, actor = ?, updated_us = ? "
                        "WHERE sid = ?",
                        (reason, actor, now_us, sid),
                    )
                    if cfg.stop_orders == "cancel":
                        enqueue_cancel_job(
                            uow,
                            kind="STOP",
                            scope="STRATEGY",
                            scope_id=sid,
                            actor=actor,
                            now_us=now_us,
                            reason=reason,
                        )
                    self._app.strategy_registry.stage_publish(uow)
                self._app.takeover.invalidate(sid)
                rt.state = "STOPPED"
                rt.last_reason = reason
                stopped_sids.append(sid)

        with UnitOfWork(self._app.db) as uow:
            self._app.repo.insert_audit(
                uow,
                now_us=now_us,
                actor=actor,
                action="STRATEGY_STOP_ALL",
                target="*",
                detail={"stopped": stopped_sids, "errors": errors, "reason": reason},
            )
        return {"stopped": stopped_sids, "errors": errors}

    # ---- B9: Ops-journal wrapper & Strategy Config CRUD (§9.6–§9.9) ----

    def _journal_intent(self, *, request_id: str, op: str, actor: str, params: Mapping[str, Any]) -> None:
        if self._app.ops_journal is None:
            return
        try:
            self._app.ops_journal.write_intent(request_id=request_id, op=op, actor=actor, params=params)
        except OpsJournalError as exc:
            raise GatewayError(
                E_CONFLICT,
                f"ops-journal intent write failed: {exc}",
                data={"reason": "ops_journal_write_failed"},
            ) from exc

    def _journal_outcome(
        self,
        *,
        request_id: str,
        op: str,
        phase: Literal["committed", "aborted"],
        actor: str,
        result: Mapping[str, Any] | None = None,
        error: str | None = None,
    ) -> None:
        if self._app.ops_journal is None:
            return
        try:
            self._app.ops_journal.write_outcome(
                request_id=request_id, op=op, phase=phase, actor=actor, result=result, error=error
            )
        except OpsJournalError:
            log.critical("ops-journal %s outcome write failed for request_id=%s op=%s", phase, request_id, op)

    def _parse_rev_cfg(self, raw_cfg: Mapping[str, Any]) -> StrategyRevConfig:
        d = dict(raw_cfg)
        d.setdefault("schema", 1)
        try:
            return StrategyRevConfig.from_json(canonical_json(d))
        except Exception as exc:
            raise GatewayError(E_INVALID_PARAM, f"invalid strategy config: {exc}") from exc

    async def describe_strategy_entries(self) -> dict[str, Any]:
        return await self._app.spm.describe_entries()

    async def create_strategy_web(
        self,
        *,
        sid: str,
        config: dict[str, Any],
        request_id: str,
        actor: str,
        publish: bool = False,
        note: str | None = None,
        display_name: str | None = None,
    ) -> dict[str, Any]:
        rev_cfg = self._parse_rev_cfg(config)
        norm_name = normalize_display_name(display_name)
        j_params = {"sid": sid, "display_name": norm_name, "config": rev_cfg.to_dict(), "publish": publish}
        # B9-03 (§8.1 step 1): check DB idempotency BEFORE writing ops-journal intent!
        if (replay := self._lookup_alloc_request_replay(request_id, "create_strategy", j_params)) is not None:
            return replay
        # Validate entry & params off-loop before opening DB transaction (§9.8)
        await self._app.spm.check_strategy_config(sid, rev_cfg)
        self._journal_intent(request_id=request_id, op="create_strategy", actor=actor, params=j_params)
        try:
            snap = self._app.strategy_registry.create_strategy(
                sid,
                rev_cfg,
                request_id=request_id,
                actor=actor,
                publish=publish,
                note=note,
                display_name=norm_name,
            )
            with UnitOfWork(self._app.db) as uow:
                self._app.repo.insert_audit(
                    uow,
                    now_us=self._app.clock.now_us(),
                    actor=actor,
                    action="STRATEGY_CREATE",
                    target=sid,
                    detail={
                        "kind": rev_cfg.kind,
                        "display_name": snap.display_name,
                        "current_rev": snap.current_rev,
                        "effective_rev": snap.effective_rev,
                    },
                )
        except Exception as exc:
            self._journal_outcome(
                request_id=request_id, op="create_strategy", phase="aborted", actor=actor, error=str(exc)
            )
            raise
        res = {
            "sid": snap.sid,
            "display_name": snap.display_name,
            "kind": rev_cfg.kind,
            "state": snap.state,
            "current_rev": snap.current_rev,
            "effective_rev": snap.effective_rev,
            "restorable_rev": snap.restorable_rev,
            "action_rev": snap.desired.action_rev,
            "limits_version": snap.limits.version,
            "auto_restore_version": snap.auto_restore_version,
            "config": rev_cfg.to_dict(),
        }
        self._journal_outcome(
            request_id=request_id, op="create_strategy", phase="committed", actor=actor, result=res
        )
        return res

    def set_strategy_display_name_web(
        self,
        sid: str,
        display_name: str | None,
        *,
        actor: str = "web:operator",
    ) -> dict[str, Any]:
        snap = self._app.strategy_registry.set_display_name(sid, display_name, actor=actor)
        with UnitOfWork(self._app.db) as uow:
            self._app.repo.insert_audit(
                uow,
                now_us=self._app.clock.now_us(),
                actor=actor,
                action="STRATEGY_RENAME",
                target=sid,
                detail={"display_name": snap.display_name},
            )
        return {"sid": snap.sid, "display_name": snap.display_name}

    def get_strategy_config_web(self, sid: str) -> dict[str, Any]:
        snap = self._app.strategy_registry.generation.strategies.get(sid)
        if snap is None:
            raise GatewayError(E_NOT_FOUND, f"strategy {sid!r} not found")
        cfg = snap.effective_config or snap.current_config
        return {
            "sid": snap.sid,
            "display_name": snap.display_name,
            "kind": cfg.kind if cfg is not None else None,
            "state": snap.state,
            "current_rev": snap.current_rev,
            "effective_rev": snap.effective_rev,
            "restorable_rev": snap.restorable_rev,
            "action_rev": snap.desired.action_rev,
            "run_id": snap.desired.run_id,
            "action": snap.desired.action,
            "auto_restore": snap.auto_restore,
            "auto_restore_version": snap.auto_restore_version,
            "limits": {
                "max_daily_buy_notional_e4": snap.limits.max_daily_buy_notional_e4,
                "max_open_orders": snap.limits.max_open_orders,
                "max_consecutive_rejects": snap.limits.max_consecutive_rejects,
                "version": snap.limits.version,
            },
            "credential": {
                "state": snap.credential.state if snap.credential is not None else None,
                "version": snap.credential.version if snap.credential is not None else None,
            },
            "current_config": snap.current_config.to_dict() if snap.current_config is not None else None,
            "effective_config": snap.effective_config.to_dict() if snap.effective_config is not None else None,
        }

    async def save_strategy_config_web(
        self,
        sid: str,
        *,
        config: dict[str, Any],
        expected_config_rev: int,
        request_id: str,
        actor: str,
        note: str | None = None,
    ) -> dict[str, Any]:
        rev_cfg = self._parse_rev_cfg(config)
        j_params = {"sid": sid, "rev": expected_config_rev + 1, "config": rev_cfg.to_dict()}
        if (replay := self._lookup_alloc_request_replay(request_id, "save_config_revision", j_params)) is not None:
            return replay
        snap_before = self._app.strategy_registry.generation.strategies.get(sid)
        if snap_before is None:
            raise GatewayError(E_NOT_FOUND, f"strategy {sid!r} not found")
        if snap_before.state != "ACTIVE":
            raise GatewayError(E_CONFLICT, f"strategy {sid!r} is archived", data={"reason": "archived"})
        # Async validation WITHOUT holding a DB transaction (§9.8); final UoW rechecks state & current_rev -> 409!
        await self._app.spm.check_strategy_config(sid, rev_cfg)
        self._journal_intent(request_id=request_id, op="save_config_revision", actor=actor, params=j_params)
        try:
            new_rev = self._app.strategy_registry.save_config_revision(
                sid,
                rev_cfg,
                expected_config_rev=expected_config_rev,
                request_id=request_id,
                actor=actor,
                note=note,
            )
            with UnitOfWork(self._app.db) as uow:
                self._app.repo.insert_audit(
                    uow,
                    now_us=self._app.clock.now_us(),
                    actor=actor,
                    action="STRATEGY_CONFIG_SAVE",
                    target=sid,
                    detail={"rev": new_rev, "expected_config_rev": expected_config_rev, "note": note},
                )
        except Exception as exc:
            self._journal_outcome(
                request_id=request_id, op="save_config_revision", phase="aborted", actor=actor, error=str(exc)
            )
            raise
        res = {"sid": sid, "current_rev": new_rev, "config": rev_cfg.to_dict()}
        self._journal_outcome(
            request_id=request_id, op="save_config_revision", phase="committed", actor=actor, result=res
        )
        return res

    def list_strategy_revisions_web(self, sid: str) -> dict[str, Any]:
        snap = self._app.strategy_registry.generation.strategies.get(sid)
        if snap is None:
            raise GatewayError(E_NOT_FOUND, f"strategy {sid!r} not found")
        rows = self._app.db.conn.execute(
            "SELECT rev, kind, config_json, actor, note, created_us "
            "FROM strategy_config_revs WHERE sid = ? ORDER BY rev ASC",
            (sid,),
        ).fetchall()
        items: list[dict[str, Any]] = []
        prev_dict: dict[str, Any] | None = None
        for r in rows:
            cfg = StrategyRevConfig.from_json(str(r[2]), expected_kind=str(r[1]))
            d = cfg.to_dict()
            diff: dict[str, dict[str, Any]] = {}
            if prev_dict is not None:
                for k in sorted(set(prev_dict) | set(d)):
                    if prev_dict.get(k) != d.get(k):
                        diff[k] = {"before": prev_dict.get(k), "after": d.get(k)}
            items.append(
                {
                    "rev": int(r[0]),
                    "kind": str(r[1]),
                    "config": d,
                    "diff": diff,
                    "actor": r[3],
                    "note": r[4],
                    "created_us": int(r[5]),
                }
            )
            prev_dict = d
        return {
            "sid": sid,
            "current_rev": snap.current_rev,
            "effective_rev": snap.effective_rev,
            "restorable_rev": snap.restorable_rev,
            "revisions": items,
        }

    def rollback_strategy_config_web(
        self,
        sid: str,
        *,
        from_rev: int,
        expected_config_rev: int,
        request_id: str,
        actor: str,
        note: str | None = None,
    ) -> dict[str, Any]:
        j_params = {"sid": sid, "from_rev": from_rev, "expected_config_rev": expected_config_rev}
        if (replay := self._lookup_alloc_request_replay(request_id, "rollback_revision", j_params)) is not None:
            return replay
        self._journal_intent(request_id=request_id, op="rollback_revision", actor=actor, params=j_params)
        try:
            new_rev = self._app.strategy_registry.rollback_revision(
                sid,
                from_rev=from_rev,
                expected_config_rev=expected_config_rev,
                request_id=request_id,
                actor=actor,
                note=note,
            )
            with UnitOfWork(self._app.db) as uow:
                self._app.repo.insert_audit(
                    uow,
                    now_us=self._app.clock.now_us(),
                    actor=actor,
                    action="STRATEGY_CONFIG_ROLLBACK",
                    target=sid,
                    detail={"from_rev": from_rev, "new_rev": new_rev},
                )
        except Exception as exc:
            self._journal_outcome(
                request_id=request_id, op="rollback_revision", phase="aborted", actor=actor, error=str(exc)
            )
            raise
        snap = self._app.strategy_registry.generation.strategies[sid]
        res = {
            "sid": sid,
            "from_rev": from_rev,
            "current_rev": new_rev,
            "config": snap.current_config.to_dict() if snap.current_config is not None else None,
        }
        self._journal_outcome(
            request_id=request_id, op="rollback_revision", phase="committed", actor=actor, result=res
        )
        return res

    def apply_strategy_config_web(
        self,
        sid: str,
        *,
        target_rev: int,
        expected_rev: int,
        expected_run_id: str | None,
        actor: str,
        reason: str | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        req_id = request_id or f"apply:{sid}:{target_rev}:{expected_rev}:{uuid.uuid4().hex[:8]}"
        j_params = {"sid": sid, "rev": target_rev, "expected_rev": expected_rev}
        if (replay := self._lookup_alloc_request_replay(req_id, "publish", j_params)) is not None:
            return replay
        self._journal_intent(request_id=req_id, op="publish", actor=actor, params=j_params)
        try:
            sw = self._app.strategy_registry.request_config_switch(
                sid,
                target_rev,
                expected_action_rev=expected_rev,
                expected_run_id=expected_run_id,
                actor=actor,
                reason=reason,
                reconciled_accounts=self._app.reconciler.reconciled_accounts,
                request_id=req_id,
            )
            with UnitOfWork(self._app.db) as uow:
                self._app.repo.insert_audit(
                    uow,
                    now_us=self._app.clock.now_us(),
                    actor=actor,
                    action="STRATEGY_CONFIG_APPLY",
                    target=sid,
                    detail={"target_rev": target_rev, "switched": sw.switched, "blockers": list(sw.blockers)},
                )
        except Exception as exc:
            self._journal_outcome(request_id=req_id, op="publish", phase="aborted", actor=actor, error=str(exc))
            raise
        snap = self._app.strategy_registry.generation.strategies[sid]
        res = {
            "sid": sid,
            "switched": sw.switched,
            "target_rev": target_rev,
            "effective_rev": snap.effective_rev,
            "action": snap.desired.action,
            "action_rev": snap.desired.action_rev,
            "blockers": list(sw.blockers),
        }
        self._journal_outcome(request_id=req_id, op="publish", phase="committed", actor=actor, result=res)
        return res

    def cancel_strategy_apply_web(
        self,
        sid: str,
        *,
        expected_rev: int,
        expected_run_id: str | None,
        actor: str,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        req_id = request_id or f"cancel-apply:{sid}:{expected_rev}:{uuid.uuid4().hex[:8]}"
        j_params = {"sid": sid, "expected_rev": expected_rev, "expected_run_id": expected_run_id}
        if (replay := self._lookup_alloc_request_replay(req_id, "cancel_config_switch", j_params)) is not None:
            return replay
        self._journal_intent(request_id=req_id, op="cancel_config_switch", actor=actor, params=j_params)
        try:
            des = self._app.strategy_registry.cancel_config_switch(
                sid,
                expected_action_rev=expected_rev,
                expected_run_id=expected_run_id,
                actor=actor,
                request_id=req_id,
            )
            with UnitOfWork(self._app.db) as uow:
                self._app.repo.insert_audit(
                    uow,
                    now_us=self._app.clock.now_us(),
                    actor=actor,
                    action="STRATEGY_CONFIG_APPLY_CANCEL",
                    target=sid,
                    detail={"action_rev": des.action_rev},
                )
        except Exception as exc:
            self._journal_outcome(
                request_id=req_id, op="cancel_config_switch", phase="aborted", actor=actor, error=str(exc)
            )
            raise
        res = {"sid": sid, "action": des.action, "action_rev": des.action_rev}
        self._journal_outcome(
            request_id=req_id, op="cancel_config_switch", phase="committed", actor=actor, result=res
        )
        return res

    def update_strategy_limits_web(
        self,
        sid: str,
        *,
        max_daily_buy_notional_e4: int | None,
        max_open_orders: int | None,
        max_consecutive_rejects: int | None,
        expected_limits_version: int,
        actor: str,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        req_id = request_id or f"limits:{sid}:{expected_limits_version}:{uuid.uuid4().hex[:8]}"
        params = {
            "sid": sid,
            "max_daily_buy_notional_e4": max_daily_buy_notional_e4,
            "max_open_orders": max_open_orders,
            "max_consecutive_rejects": max_consecutive_rejects,
        }
        if (replay := self._lookup_alloc_request_replay(req_id, "update_limits", params)) is not None:
            return replay
        self._journal_intent(request_id=req_id, op="update_limits", actor=actor, params=params)
        try:
            lim = self._app.strategy_registry.update_limits(
                sid,
                max_daily_buy_notional_e4=max_daily_buy_notional_e4,
                max_open_orders=max_open_orders,
                max_consecutive_rejects=max_consecutive_rejects,
                expected_limits_version=expected_limits_version,
                actor=actor,
                request_id=req_id,
            )
            with UnitOfWork(self._app.db) as uow:
                self._app.repo.insert_audit(
                    uow,
                    now_us=self._app.clock.now_us(),
                    actor=actor,
                    action="STRATEGY_LIMITS_UPDATE",
                    target=sid,
                    detail={"version": lim.version, **params},
                )
        except Exception as exc:
            self._journal_outcome(request_id=req_id, op="update_limits", phase="aborted", actor=actor, error=str(exc))
            raise
        res = {
            "sid": sid,
            "max_daily_buy_notional_e4": lim.max_daily_buy_notional_e4,
            "max_open_orders": lim.max_open_orders,
            "max_consecutive_rejects": lim.max_consecutive_rejects,
            "version": lim.version,
        }
        self._journal_outcome(request_id=req_id, op="update_limits", phase="committed", actor=actor, result=res)
        return res

    def update_strategy_auto_restore_web(
        self,
        sid: str,
        *,
        auto_restore: bool,
        expected_auto_restore_version: int,
        actor: str,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        req_id = request_id or f"autorestore:{sid}:{expected_auto_restore_version}:{uuid.uuid4().hex[:8]}"
        params = {"sid": sid, "auto_restore": auto_restore}
        if (replay := self._lookup_alloc_request_replay(req_id, "update_auto_restore", params)) is not None:
            return replay
        self._journal_intent(request_id=req_id, op="update_auto_restore", actor=actor, params=params)
        try:
            new_ver = self._app.strategy_registry.update_auto_restore(
                sid,
                auto_restore=auto_restore,
                expected_auto_restore_version=expected_auto_restore_version,
                request_id=req_id,
                actor=actor,
            )
            with UnitOfWork(self._app.db) as uow:
                self._app.repo.insert_audit(
                    uow,
                    now_us=self._app.clock.now_us(),
                    actor=actor,
                    action="STRATEGY_AUTO_RESTORE_UPDATE",
                    target=sid,
                    detail={"auto_restore": auto_restore, "version": new_ver},
                )
        except Exception as exc:
            self._journal_outcome(
                request_id=req_id, op="update_auto_restore", phase="aborted", actor=actor, error=str(exc)
            )
            raise
        res = {"sid": sid, "auto_restore": auto_restore, "auto_restore_version": new_ver}
        self._journal_outcome(request_id=req_id, op="update_auto_restore", phase="committed", actor=actor, result=res)
        return res

    def issue_strategy_credential_web(
        self,
        sid: str,
        *,
        expected_credential_version: int | None,
        request_id: str,
        actor: str,
    ) -> dict[str, Any]:
        """Issue/rotate external credential ONCE; replay returns ``already_issued`` (no secret/re-rotate, §9.6)."""
        params = {"sid": sid, "expected_credential_version": expected_credential_version}
        p_sha = hashlib.sha256(canonical_json(params).encode("utf-8")).hexdigest()

        # Check DB idempotency FIRST (survives restarts; never stores secret!)
        existing = self._app.db.conn.execute(
            "SELECT op, params_sha256, result_json FROM alloc_requests WHERE request_id = ?",
            (request_id,),
        ).fetchone()
        if existing is not None:
            if str(existing[0]) != "issue_credential" or str(existing[1]) != p_sha:
                raise GatewayError(
                    E_CONFLICT,
                    f"request_id {request_id!r} already used with different parameters",
                    data={"reason": "request_id_reused", "request_id": request_id},
                )
            prev = json.loads(str(existing[2]))
            return {
                "sid": sid,
                "credential_version": int(prev["credential_version"]),
                "already_issued": True,
            }

        self._journal_intent(request_id=request_id, op="issue_credential", actor=actor, params={"sid": sid})
        try:
            secret, new_ver = self._app.strategy_registry.issue_credential(
                sid, expected_credential_version=expected_credential_version, actor=actor
            )
            stored_meta = {"sid": sid, "credential_version": new_ver, "state": "ACTIVE"}
            now_us = self._app.clock.now_us()
            with UnitOfWork(self._app.db) as uow:
                uow.execute(
                    "INSERT INTO alloc_requests(request_id, op, params_sha256, result_json, actor, ts_us) "
                    "VALUES(?, 'issue_credential', ?, ?, ?, ?)",
                    (request_id, p_sha, canonical_json(stored_meta), actor, now_us),
                )
                self._app.repo.insert_audit(
                    uow,
                    now_us=now_us,
                    actor=actor,
                    action="STRATEGY_CREDENTIAL_ISSUE",
                    target=sid,
                    detail={"credential_version": new_ver},
                )
        except Exception as exc:
            self._journal_outcome(
                request_id=request_id, op="issue_credential", phase="aborted", actor=actor, error=str(exc)
            )
            raise
        self._journal_outcome(
            request_id=request_id,
            op="issue_credential",
            phase="committed",
            actor=actor,
            result={"sid": sid, "credential_version": new_ver},
        )
        return {
            "sid": sid,
            "credential_version": new_ver,
            "already_issued": False,
            "secret": secret,
        }

    def revoke_strategy_credential_web(
        self,
        sid: str,
        *,
        expected_credential_version: int,
        actor: str,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        req_id = request_id or f"revoke-cred:{sid}:{expected_credential_version}:{uuid.uuid4().hex[:8]}"
        j_params = {"sid": sid, "expected_credential_version": expected_credential_version}
        if (replay := self._lookup_alloc_request_replay(req_id, "revoke_credential", j_params)) is not None:
            return replay
        self._journal_intent(request_id=req_id, op="revoke_credential", actor=actor, params=j_params)
        try:
            new_ver = self._app.strategy_registry.revoke_credential(
                sid,
                expected_credential_version=expected_credential_version,
                actor=actor,
                request_id=req_id,
            )
            with UnitOfWork(self._app.db) as uow:
                self._app.repo.insert_audit(
                    uow,
                    now_us=self._app.clock.now_us(),
                    actor=actor,
                    action="STRATEGY_CREDENTIAL_REVOKE",
                    target=sid,
                    detail={"credential_version": new_ver},
                )
        except Exception as exc:
            self._journal_outcome(
                request_id=req_id, op="revoke_credential", phase="aborted", actor=actor, error=str(exc)
            )
            raise
        res = {"sid": sid, "state": "REVOKED", "credential_version": new_ver}
        self._journal_outcome(
            request_id=req_id, op="revoke_credential", phase="committed", actor=actor, result=res
        )
        return res

    def archive_strategy_web(
        self,
        sid: str,
        *,
        expected_rev: int,
        expected_run_id: str | None,
        actor: str,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        req_id = request_id or f"archive:{sid}:{expected_rev}:{uuid.uuid4().hex[:8]}"
        j_params = {"sid": sid, "expected_rev": expected_rev, "expected_run_id": expected_run_id}
        if (replay := self._lookup_alloc_request_replay(req_id, "archive_strategy", j_params)) is not None:
            return replay
        if self._app.takeover.has_active_session(sid):
            raise GatewayError(
                E_CONFLICT,
                f"strategy {sid!r} has an active northbound session; disconnect before archiving",
                data={"reason": "active_session"},
            )
        if self._app.spm.has_live_run(sid):
            raise GatewayError(
                E_CONFLICT,
                f"strategy {sid!r} is still running; stop before archiving",
                data={"reason": "strategy_running"},
            )
        self._journal_intent(request_id=req_id, op="archive_strategy", actor=actor, params=j_params)
        try:
            snap = self._app.strategy_registry.archive_strategy(
                sid,
                expected_rev=expected_rev,
                expected_run_id=expected_run_id,
                actor=actor,
                request_id=req_id,
            )
            with UnitOfWork(self._app.db) as uow:
                self._app.repo.insert_audit(
                    uow,
                    now_us=self._app.clock.now_us(),
                    actor=actor,
                    action="STRATEGY_ARCHIVE",
                    target=sid,
                    detail={"action_rev": snap.desired.action_rev},
                )
        except Exception as exc:
            self._journal_outcome(
                request_id=req_id, op="archive_strategy", phase="aborted", actor=actor, error=str(exc)
            )
            raise
        res = {"sid": sid, "state": snap.state, "action_rev": snap.desired.action_rev}
        self._journal_outcome(
            request_id=req_id, op="archive_strategy", phase="committed", actor=actor, result=res
        )
        return res

    def unarchive_strategy_web(
        self,
        sid: str,
        *,
        actor: str,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        req_id = request_id or f"unarchive:{sid}:{uuid.uuid4().hex[:8]}"
        j_params = {"sid": sid}
        if (replay := self._lookup_alloc_request_replay(req_id, "unarchive_strategy", j_params)) is not None:
            return replay
        self._journal_intent(request_id=req_id, op="unarchive_strategy", actor=actor, params=j_params)
        try:
            snap = self._app.strategy_registry.unarchive_strategy(sid, request_id=req_id, actor=actor)
            with UnitOfWork(self._app.db) as uow:
                self._app.repo.insert_audit(
                    uow,
                    now_us=self._app.clock.now_us(),
                    actor=actor,
                    action="STRATEGY_UNARCHIVE",
                    target=sid,
                    detail={"state": snap.state},
                )
        except Exception as exc:
            self._journal_outcome(
                request_id=req_id, op="unarchive_strategy", phase="aborted", actor=actor, error=str(exc)
            )
            raise
        res = {"sid": sid, "state": snap.state, "action_rev": snap.desired.action_rev}
        self._journal_outcome(
            request_id=req_id, op="unarchive_strategy", phase="committed", actor=actor, result=res
        )
        return res

    def list_fee_schedules_web(self) -> list[dict[str, Any]]:
        rows = self._app.db.conn.execute(
            "SELECT fee_ver, params_json, created_us FROM alloc_fee_schedules ORDER BY fee_ver ASC"
        ).fetchall()
        return [
            {"fee_ver": int(r[0]), "params": json.loads(str(r[1])), "created_us": int(r[2])}
            for r in rows
        ]

    def create_fee_schedule_web(
        self,
        *,
        commission_ppm: int = 250,
        min_commission_e4: int = 50_000,
        stamp_duty_ppm: int = 500,
        transfer_fee_ppm: int = 10,
        request_id: str | None = None,
        actor: str = "web:operator",
    ) -> dict[str, Any]:
        """Create/reuse fee schedule with ops-journal + alloc_requests so alloc_enable REDO never dangles (B9 R2 N6)."""
        j_params = {
            "commission_ppm": commission_ppm,
            "min_commission_e4": min_commission_e4,
            "stamp_duty_ppm": stamp_duty_ppm,
            "transfer_fee_ppm": transfer_fee_ppm,
        }
        req_id = request_id or f"fee:{commission_ppm}:{min_commission_e4}:{uuid.uuid4().hex[:8]}"
        if (replay := self._lookup_alloc_request_replay(req_id, "create_fee_schedule", j_params)) is not None:
            return replay
        self._journal_intent(request_id=req_id, op="create_fee_schedule", actor=actor, params=j_params)
        try:
            fs = self._app.strategy_registry.get_or_create_fee_schedule(
                commission_ppm=commission_ppm,
                min_commission_e4=min_commission_e4,
                stamp_duty_ppm=stamp_duty_ppm,
                transfer_fee_ppm=transfer_fee_ppm,
                request_id=req_id,
                actor=actor,
            )
            res = {"fee_ver": fs.fee_ver, "params": fs.params_dict()}
        except Exception as exc:
            self._journal_outcome(
                request_id=req_id, op="create_fee_schedule", phase="aborted", actor=actor, error=str(exc)
            )
            raise
        self._journal_outcome(
            request_id=req_id, op="create_fee_schedule", phase="committed", actor=actor, result=res
        )
        return res

    # ---- B9: Allocations Web 5-step flow & unrealized PnL view (§8.1) ----

    def _quote_price_for_pnl(self, symbol: str) -> tuple[int | None, bool]:
        """Return ``(last_px_e4, stale)`` from ``QuoteHub`` LVC without contacting an Agent."""
        entry = self._app.quotes.lvc.get(symbol)
        if entry is None or entry.quote is None or entry.quote.last_e4 is None or entry.quote.last_e4 <= 0:
            return None, True
        now_us = self._app.clock.now_us()
        stale = bool(entry.stale or self._app.quotes._entry_is_stale(entry, now_us))
        return int(entry.quote.last_e4), stale

    def get_account_allocations_web(self, account_id: str) -> dict[str, Any]:
        acct = self._app.router.get(account_id)
        gen = self._app.strategy_registry.generation
        aa = gen.alloc_accounts.get(account_id)
        if aa is None:
            return {
                "account_id": account_id,
                "account_type": acct.account_type.value,
                "enabled": False,
                "state": "DISABLED",
                "owners": [],
                "unassigned": None,
                "deficits": [],
                "freezes": [],
                "credit": None,
            }
        alloc = self._app.allocation
        owners_list = alloc.list_owners(account_id)
        all_positions = alloc.list_positions(account_id)
        phys_snap = self._app.cache.build_physical_snapshot(account_id)
        freezes = [
            {"symbol": f.symbol, "reason": f.reason, "side": f.side, "ts_us": f.ts_us}
            for f in alloc.list_freezes(account_id)
        ]

        pos_by_owner: dict[str, list[Any]] = {}
        for p in all_positions:
            pos_by_owner.setdefault(p.owner, []).append(p)

        deficits: list[dict[str, Any]] = []
        owners_out: list[dict[str, Any]] = []
        for ol in owners_list:
            res_cash = alloc.reserved_cash_e4(account_id, ol.owner)
            if ol.cash_e4 < 0:
                deficits.append({"owner": ol.owner, "kind": "cash", "symbol": None, "value": ol.cash_e4})
            pos_out: list[dict[str, Any]] = []
            total_upnl: int | None = 0
            any_stale = False
            for p in pos_by_owner.get(ol.owner, []):
                res_sell = alloc.reserved_sell_qty(account_id, ol.owner, p.symbol)
                if p.total_qty < 0 or p.sellable_qty < 0:
                    deficits.append(
                        {
                            "owner": ol.owner,
                            "kind": "position",
                            "symbol": p.symbol,
                            "total_qty": p.total_qty,
                            "sellable_qty": p.sellable_qty,
                        }
                    )
                last_px, stale = self._quote_price_for_pnl(p.symbol)
                upnl_e4: int | None = None
                if last_px is not None:
                    upnl_e4 = p.total_qty * last_px - p.cost_e4
                    if total_upnl is not None:
                        total_upnl += upnl_e4
                else:
                    total_upnl = None
                if stale:
                    any_stale = True
                pos_out.append(
                    {
                        "symbol": p.symbol,
                        "total_qty": p.total_qty,
                        "sellable_qty": p.sellable_qty,
                        "reserved_sell_qty": res_sell,
                        "free_sellable_qty": p.sellable_qty - res_sell,
                        "cost_e4": p.cost_e4,
                        "last_px_e4": last_px,
                        "unrealized_pnl_e4": upnl_e4,
                        "pnl_stale": stale,
                    }
                )
            st_snap = gen.strategies.get(ol.owner)
            owners_out.append(
                {
                    "owner": ol.owner,
                    "display_name": st_snap.display_name if st_snap is not None else None,
                    "state": ol.state,
                    "trade_suspended": ol.trade_suspended,
                    "version": ol.version,
                    "cash_e4": ol.cash_e4,
                    "reserved_cash_e4": res_cash,
                    "free_cash_e4": ol.cash_e4 - res_cash,
                    "unrealized_pnl_e4": total_upnl if pos_out else 0,
                    "pnl_stale": any_stale,
                    "positions": pos_out,
                }
            )

        unassigned_out: dict[str, Any] | None = None
        if phys_snap is not None:
            eff_cf: str | None = None
            if aa.account_type == "CREDIT":
                from qmt_gateway.core.credit_allocation import load_credit_gate

                g_u = load_credit_gate(self._app.db.conn, account_id)
                eff_cf = g_u.caps.active_cash_formula(self._app.clock.now_us()) if g_u is not None else None
            uv = derive_unassigned(owners_list, all_positions, phys_snap, cash_formula=eff_cf)
            u_pos = []
            for sym in sorted(set(uv.u_qty) | set(uv.u_sell)):
                last_px, stale = self._quote_price_for_pnl(sym)
                u_pos.append(
                    {
                        "symbol": sym,
                        "total_qty": uv.u_qty.get(sym, 0),
                        "sellable_qty": uv.u_sell.get(sym, 0),
                        "locked_qty": uv.u_locked.get(sym, 0),
                        "last_px_e4": last_px,
                        "pnl_stale": stale,
                    }
                )
            unassigned_out = {
                "owner": UNASSIGNED_OWNER,
                "cash_e4": uv.u_cash_e4,
                "positions": u_pos,
            }

        credit_web: dict[str, Any] | None = None
        if aa.account_type == "CREDIT":
            credit_web = self._build_credit_web_summary(account_id, aa)

        return {
            "account_id": account_id,
            "account_type": aa.account_type,
            "enabled": aa.state in ("ENABLING", "ACTIVE", "DISABLING"),
            "state": aa.state,
            "account_day": aa.account_day,
            "config_rev": aa.config_rev,
            "members_version": aa.members_version,
            "fee_ver": aa.fee_ver,
            "config": aa.config.to_dict(),
            "owners": owners_out,
            "unassigned": unassigned_out,
            "deficits": deficits,
            "freezes": freezes,
            "credit": credit_web,
        }

    def _build_credit_web_summary(self, account_id: str, aa: Any) -> dict[str, Any]:
        from qmt_gateway.core.credit_allocation import (
            compute_credit_order_metrics,
            contract_need_e4,
            credit_order_reserve,
            derive_credit_unassigned,
            list_credit_blocks,
            list_credit_contracts,
            load_credit_gate,
            owner_cover_e4,
            parse_credit_terms,
            safe_js_int,
        )
        from qmt_gateway.core.credit_snapshot import compute_own_cash_e4
        from qmt_gateway.domain.enums import OrderBiz

        conn = self._app.db.conn
        now_us = self._app.clock.now_us()
        gate = load_credit_gate(conn, account_id)
        blocks = list_credit_blocks(conn, account_id)
        contracts = list_credit_contracts(conn, account_id, include_closed=False)
        lk_row = conn.execute(
            "SELECT kind, holder_order_uid, admin_request_id, acquired_us "
            "FROM alloc_credit_lock WHERE account_id = ?",
            (account_id,),
        ).fetchone()
        lock_out = (
            {
                "kind": str(lk_row[0]),
                "holder_order_uid": int(lk_row[1]) if lk_row[1] is not None else None,
                "admin_request_id": str(lk_row[2]) if lk_row[2] is not None else None,
                "acquired_us": int(lk_row[3]),
            }
            if lk_row is not None
            else None
        )
        snap_res = self._app._build_live_credit_snapshot(account_id)
        snap = snap_res.snapshot if (snap_res is not None and snap_res.ready) else None

        active_orders = [
            o
            for o in self._app.oms.orders.values()
            if o.account_id == account_id and o.credit_phase in ("WAIT", "PARTIAL")
        ]
        overflow = False

        def _s(v: int | None) -> int | None:
            nonlocal overflow
            if v is None:
                return None
            out = safe_js_int(v)
            if out is None:
                overflow = True
            return out

        owners_credit: dict[str, dict[str, Any]] = {}
        own_rows = conn.execute(
            "SELECT owner, cash_e4, fin_limit_e4 FROM alloc_owners WHERE account_id = ? ORDER BY owner ASC",
            (account_id,),
        ).fetchall()
        owner_cash_map = {str(r[0]): int(r[1]) for r in own_rows}
        owner_limit_map = {str(r[0]): int(r[2]) for r in own_rows}
        for own_sid, own_cash in owner_cash_map.items():
            own_lim = owner_limit_map[own_sid]
            o_contracts = [c for c in contracts if c["owner"] == own_sid]
            pc = sum(int(c["principal_e4"]) for c in o_contracts)
            iv = sum(int(c["interest_e4"]) for c in o_contracts)
            fv = sum(int(c["fee_e4"]) for c in o_contracts)
            c_needs = [
                contract_need_e4(
                    int(c["principal_e4"]),
                    int(c["interest_e4"]),
                    int(c["fee_e4"]),
                    int(c["margin_bp"] or 10_000),
                )
                for c in o_contracts
            ]
            res_cash = 0
            res_lim = 0
            sum_h = 0
            o27_needs: list[int] = []
            for o in active_orders:
                if o.strategy_id != own_sid:
                    continue
                fm, mb = parse_credit_terms(o.credit_terms_json)
                r5 = credit_order_reserve(
                    o,
                    aa.fee_schedule,
                    fee_mode=fm,
                    margin_bp=mb,
                    credit_phase=o.credit_phase,
                    proved_debit_e4=o.proved_debit_e4,
                    proved_not_exec_e4=o.proved_not_exec_e4,
                    proved_financed_e4=o.proved_financed_e4,
                )
                res_cash += r5.cash_e4
                res_lim += r5.limit_e4
                if o.biz is OrderBiz.MARGIN_BUY:
                    sum_h += compute_credit_order_metrics(
                        o, aa.fee_schedule, fee_mode=fm, proved_financed_e4=o.proved_financed_e4
                    ).h_e4
                    if r5.margin_e4 > 0:
                        o27_needs.append(r5.margin_e4)
            p_row = conn.execute(
                "SELECT COALESCE(SUM(COALESCE(p.net_generated_e4, 0) + "
                "COALESCE((SELECT SUM(l.pending_delta_e4) FROM alloc_credit_leg l "
                "WHERE l.order_uid = o.order_uid), 0)), 0) "
                "FROM orders o LEFT JOIN alloc_order_posted p ON p.order_uid = o.order_uid "
                "WHERE o.account_id = ? AND o.strategy_id = ? AND o.biz = 'SELL_TO_REPAY' "
                "AND o.credit_phase IN ('WAIT','PARTIAL')",
                (account_id, own_sid),
            ).fetchone()
            pend_net = int(p_row[0]) if p_row is not None else 0
            free_lim = own_lim - pc - sum_h - res_lim
            cov = owner_cover_e4(
                cash_e4=own_cash,
                reserved_cash_e4=res_cash,
                contract_needs_e4=c_needs,
                order_needs_e4=o27_needs,
            )
            owners_credit[own_sid] = {
                "fin_limit_e4": _s(own_lim),
                "principal_debt_e4": _s(pc),
                "interest_e4": _s(iv),
                "fee_e4": _s(fv),
                "pending_net_e4": _s(pend_net),
                "free_limit_e4": _s(free_lim),
                "cover_e4": _s(cov),
            }

        own_cash_broker = (
            compute_own_cash_e4(snap.asset, gate.caps, now_us=now_us)
            if (snap is not None and gate is not None)
            else None
        )
        u_view = derive_credit_unassigned(
            own_cash_e4=own_cash_broker,
            fin_quota_max_e4=snap.asset.fin_quota_max_e4 if snap is not None else None,
            owner_cash_e4s=owner_cash_map.values(),
            owner_limit_e4s=owner_limit_map.values(),
            external_contracts=[
                (int(c["principal_e4"]), int(c["interest_e4"]), int(c["fee_e4"]))
                for c in contracts
                if c["owner"] is None
            ],
            broker_open_compact_ids=snap.open_compact_ids if snap is not None else (),
            projected_open_compact_ids={str(c["contract_key"]) for c in contracts},
        )
        block_names = [str(b["reason"]) for b in blocks]
        if overflow and "CREDIT_STALE" not in block_names:
            block_names.append("CREDIT_STALE")

        wm_row = conn.execute(
            "SELECT flow_wm_json FROM alloc_credit_gate WHERE account_id = ?",
            (account_id,),
        ).fetchone()
        flow_wm: dict[str, Any] | None = None
        if wm_row is not None and wm_row[0]:
            try:
                parsed_wm = json.loads(str(wm_row[0]))
                if isinstance(parsed_wm, dict):
                    flow_wm = parsed_wm
            except Exception:
                flow_wm = None

        from qmt_gateway.core.strategy_registry import CreditAllocThresholds

        ct = aa.config.credit if aa.config.credit is not None else CreditAllocThresholds()
        unsettled_orders = [
            {
                "order_uid": int(r[0]),
                "strategy_id": str(r[1]),
                "symbol": str(r[2]),
                "biz": str(r[3]),
                "side": str(r[4]),
                "state": str(r[5]),
                "state_source": str(r[6]),
                "qty": int(r[7]),
                "filled_qty": int(r[8]),
                "price_e4": int(r[9]),
                "amount_e4": int(r[10]) if r[10] is not None else None,
                "credit_phase": str(r[11]),
                "proved_debit_e4": int(r[12]),
                "proved_not_exec_e4": int(r[13]),
                "proved_financed_e4": int(r[14]),
                "proved_financed_qty": int(r[15]),
                "unproven_qty": int(r[16]),
                "created_us": int(r[17]),
                "updated_us": int(r[18]),
            }
            for r in conn.execute(
                "SELECT order_uid, strategy_id, symbol, biz, side, state, state_source, "
                "qty, filled_qty, price_e4, amount_e4, credit_phase, "
                "proved_debit_e4, proved_not_exec_e4, proved_financed_e4, proved_financed_qty, "
                "unproven_qty, created_us, updated_us "
                "FROM orders WHERE account_id = ? AND credit_phase IN ('WAIT','PARTIAL') "
                "ORDER BY order_uid ASC",
                (account_id,),
            ).fetchall()
        ]

        return {
            "stage": gate.stage if gate is not None else None,
            "debt_owner": gate.debt_owner if gate is not None else None,
            "risk_rev": gate.risk_rev if gate is not None else 0,
            "caps_version": gate.caps_version if gate is not None else 0,
            "snapshot_key": gate.snapshot_key if gate is not None else None,
            "ready": bool(snap is not None and gate is not None and gate.caps.s1_open(now_us) and not overflow),
            "caps": gate.caps.to_dict() if gate is not None else None,
            "has_test_evidence": gate.caps.has_test_evidence() if gate is not None else False,
            "test_evidence_fields": list(gate.caps.test_evidence_fields()) if gate is not None else [],
            "test_mode": (
                gate.caps.test_mode.to_dict()
                if (gate is not None and gate.caps.test_mode is not None)
                else None
            ),
            "flow_mode": gate.caps.active_flow_mode(now_us) if gate is not None else None,
            "flow_wm": flow_wm,
            "thresholds": ct.to_dict(),
            "lock": lock_out,
            "blocks": blocks,
            "block_reasons": block_names,
            "contracts": contracts,
            "unsettled_orders": unsettled_orders,
            "owners": owners_credit,
            "account": {
                "fin_quota_available_e4": _s(snap.asset.fin_quota_available_e4) if snap is not None else None,
                "available_margin_e4": _s(snap.asset.available_margin_e4) if snap is not None else None,
                "maintenance_ratio_bp": _s(snap.asset.maintenance_ratio_bp) if snap is not None else None,
            },
            "unassigned": {
                "u_cash_e4": _s(u_view.u_cash_e4),
                "u_limit_e4": _s(u_view.u_limit_e4),
                "u_principal_e4": _s(u_view.u_principal_e4),
                "u_interest_e4": _s(u_view.u_interest_e4),
                "u_fee_e4": _s(u_view.u_fee_e4),
                "missing_compact_ids": list(u_view.missing_broker_contracts),
            },
        }

    def list_alloc_config_revisions_web(self, account_id: str) -> list[dict[str, Any]]:
        self._app.router.get(account_id)
        rows = self._app.db.conn.execute(
            "SELECT rev, fee_ver, config_json, actor, note, created_us "
            "FROM alloc_config_revs WHERE account_id = ? ORDER BY rev ASC",
            (account_id,),
        ).fetchall()
        return [
            {
                "rev": int(r[0]),
                "fee_ver": int(r[1]),
                "config": json.loads(str(r[2])),
                "actor": r[3],
                "note": r[4],
                "created_us": int(r[5]),
            }
            for r in rows
        ]

    def _parse_alloc_cfg(self, raw_cfg: Mapping[str, Any]) -> AllocConfig:
        merged = {**AllocConfig().to_dict(), **dict(raw_cfg)}
        try:
            return AllocConfig.from_json(canonical_json(merged))
        except Exception as exc:
            raise GatewayError(E_INVALID_PARAM, f"invalid alloc config: {exc}") from exc

    def update_alloc_config_web(
        self,
        account_id: str,
        *,
        alloc_cfg: dict[str, Any],
        fee_ver: int,
        expected_alloc_config_rev: int,
        request_id: str,
        actor: str,
        note: str | None = None,
    ) -> dict[str, Any]:
        cfg_obj = self._parse_alloc_cfg(alloc_cfg)
        j_params = {
            "account_id": account_id,
            "alloc_cfg": cfg_obj.to_dict(),
            "fee_ver": fee_ver,
            "expected_alloc_config_rev": expected_alloc_config_rev,
        }
        if (replay := self._lookup_alloc_request_replay(request_id, "update_alloc_config", j_params)) is not None:
            return replay
        self._journal_intent(request_id=request_id, op="update_alloc_config", actor=actor, params=j_params)
        try:
            new_rev = self._app.strategy_registry.update_alloc_config(
                account_id,
                cfg_obj,
                fee_ver=fee_ver,
                expected_alloc_config_rev=expected_alloc_config_rev,
                request_id=request_id,
                actor=actor,
                note=note,
            )
            with UnitOfWork(self._app.db) as uow:
                self._app.repo.insert_audit(
                    uow,
                    now_us=self._app.clock.now_us(),
                    actor=actor,
                    action="ALLOC_CONFIG_UPDATE",
                    target=account_id,
                    detail={"config_rev": new_rev, "fee_ver": fee_ver},
                )
        except Exception as exc:
            self._journal_outcome(
                request_id=request_id, op="update_alloc_config", phase="aborted", actor=actor, error=str(exc)
            )
            raise
        res = {"account_id": account_id, "config_rev": new_rev, "fee_ver": fee_ver, "config": cfg_obj.to_dict()}
        self._journal_outcome(
            request_id=request_id, op="update_alloc_config", phase="committed", actor=actor, result=res
        )
        return res

    def _lookup_alloc_request_replay(
        self, request_id: str, op: str, params_for_hash: Mapping[str, Any]
    ) -> dict[str, Any] | None:
        p_sha = hashlib.sha256(canonical_json(dict(params_for_hash)).encode("utf-8")).hexdigest()
        row = self._app.db.conn.execute(
            "SELECT op, params_sha256, result_json FROM alloc_requests WHERE request_id = ?",
            (request_id,),
        ).fetchone()
        if row is None:
            return None
        if str(row[0]) != op or str(row[1]) != p_sha:
            raise GatewayError(
                E_CONFLICT,
                f"request_id {request_id!r} already used with different parameters",
                data={"reason": "request_id_reused", "request_id": request_id},
            )
        parsed: dict[str, Any] = json.loads(str(row[2]))
        return parsed

    async def _fresh_physical_snapshot(self, account_id: str) -> PhysicalSnapshot | None:
        acct = self._app.router.get(account_id)
        link = self._app.agents.current_link(acct.agent_id)
        if link is not None:
            # N3: never swallow a failed snapshot refresh; fail closed cleanly!
            try:
                await self._app.cache.refresh(acct, link_epoch=link.link_epoch, instance_id=link.instance_id)
            except GatewayError:
                raise
            except Exception as exc:
                raise GatewayError(
                    E_ACCOUNT_NOT_READY,
                    f"snapshot refresh failed for {account_id}: {exc}",
                    data={"reason": "snapshot_refresh_failed", "account_id": account_id},
                ) from exc
        return self._app.cache.build_physical_snapshot(account_id)

    def _alloc_order_flags(self, account_id: str, symbol: str | None = None) -> tuple[bool, bool, bool]:
        """Return ``(has_open_orders, has_unproven, has_orphans)`` from live OMS orders & ORPHAN trades (B9-06)."""
        has_open = False
        has_unproven = False
        for o in self._app.oms.orders.values():
            if o.account_id != account_id:
                continue
            if o.unproven_qty > 0 and (symbol is None or o.symbol == symbol):
                has_unproven = True
            if not o.is_terminal:
                if symbol is None or o.symbol == symbol:
                    has_open = True
        # B9-06: strictly filter link_state = 'ORPHAN' so manual EXTERNAL QMT trades never block transfers/unfreeze!
        if symbol is None:
            orph_row = self._app.db.conn.execute(
                "SELECT 1 FROM trades WHERE account_id = ? AND link_state = 'ORPHAN' LIMIT 1",
                (account_id,),
            ).fetchone()
        else:
            orph_row = self._app.db.conn.execute(
                "SELECT 1 FROM trades WHERE account_id = ? AND symbol = ? AND link_state = 'ORPHAN' LIMIT 1",
                (account_id, symbol),
            ).fetchone()
        has_orphans = orph_row is not None
        return has_open, has_unproven, has_orphans

    async def alloc_transfer_web(
        self, account_id: str, *, payload: dict[str, Any], actor: str
    ) -> dict[str, Any]:
        self._app.router.get(account_id)
        req_id = str(payload.get("request_id") or "")
        if not req_id:
            raise GatewayError(E_INVALID_PARAM, "request_id is required", data={"field": "request_id"})
        kind = str(payload.get("kind") or ("position" if payload.get("symbol") else "cash")).lower()
        from_owner = str(payload.get("from_owner") or "")
        to_owner = str(payload.get("to_owner") or "")
        note = payload.get("note")

        if kind == "cash":
            amount_e4 = int(payload.get("amount_e4", 0))
            op = "TRANSFER_CASH"
            h_params = {
                "account_id": account_id,
                "from_owner": from_owner,
                "to_owner": to_owner,
                "amount_e4": amount_e4,
                "note": note,
            }
            if (replay := self._lookup_alloc_request_replay(req_id, op, h_params)) is not None:
                return replay
            snap = await self._fresh_physical_snapshot(account_id)
            _open, has_unproven, has_orphans = self._alloc_order_flags(account_id)
            self._journal_intent(request_id=req_id, op=op, actor=actor, params=h_params)
            try:
                res = self._app.allocation.transfer_cash(
                    account_id,
                    from_owner=from_owner,
                    to_owner=to_owner,
                    amount_e4=amount_e4,
                    request_id=req_id,
                    actor=actor,
                    snap=snap,
                    note=note,
                    has_orphans=has_orphans,
                    has_unproven_cash=has_unproven,
                )
            except Exception as exc:
                self._journal_outcome(request_id=req_id, op=op, phase="aborted", actor=actor, error=str(exc))
                raise
            self._journal_outcome(request_id=req_id, op=op, phase="committed", actor=actor, result=res)
            return res

        if kind == "position":
            symbol = str(payload.get("symbol") or "").strip().upper()
            sellable_qty = int(payload.get("sellable_qty", 0))
            locked_qty = int(payload.get("locked_qty", 0))
            cost_e4 = int(payload["cost_e4"]) if payload.get("cost_e4") is not None else None
            op = "TRANSFER_POS"
            h_params = {
                "account_id": account_id,
                "symbol": symbol,
                "from_owner": from_owner,
                "to_owner": to_owner,
                "sellable_qty": sellable_qty,
                "locked_qty": locked_qty,
                "cost_e4": cost_e4,
                "note": note,
            }
            if (replay := self._lookup_alloc_request_replay(req_id, op, h_params)) is not None:
                return replay
            snap = await self._fresh_physical_snapshot(account_id)
            has_open, _unp, _orph = self._alloc_order_flags(account_id, symbol=symbol)
            self._journal_intent(request_id=req_id, op=op, actor=actor, params=h_params)
            try:
                res = self._app.allocation.transfer_position(
                    account_id,
                    symbol=symbol,
                    from_owner=from_owner,
                    to_owner=to_owner,
                    sellable_qty=sellable_qty,
                    locked_qty=locked_qty,
                    request_id=req_id,
                    actor=actor,
                    snap=snap,
                    cost_e4=cost_e4,
                    note=note,
                    has_open_orders=has_open,
                )
            except Exception as exc:
                self._journal_outcome(request_id=req_id, op=op, phase="aborted", actor=actor, error=str(exc))
                raise
            self._journal_outcome(request_id=req_id, op=op, phase="committed", actor=actor, result=res)
            return res

        raise GatewayError(E_INVALID_PARAM, f"invalid transfer kind: {kind!r}", data={"field": "kind"})

    async def alloc_adjust_web(
        self, account_id: str, *, payload: dict[str, Any], actor: str
    ) -> dict[str, Any]:
        self._app.router.get(account_id)
        req_id = str(payload.get("request_id") or "")
        if not req_id:
            raise GatewayError(E_INVALID_PARAM, "request_id is required", data={"field": "request_id"})
        owner = str(payload.get("owner") or "")
        raw_sym = payload.get("symbol")
        symbol = str(raw_sym).strip().upper() if isinstance(raw_sym, str) and raw_sym.strip() else None
        cash_delta_e4 = int(payload.get("cash_delta_e4", 0))
        qty_delta = int(payload.get("qty_delta", 0))
        sellable_delta = int(payload.get("sellable_delta", 0))
        cost_delta_e4 = int(payload.get("cost_delta_e4", 0))
        note = str(payload.get("note") or "")
        op = "ADJUST"
        eff_symbol = None if (qty_delta == 0 and sellable_delta == 0 and cost_delta_e4 == 0) else symbol
        h_params = {
            "account_id": account_id,
            "owner": owner,
            "symbol": eff_symbol,
            "cash_delta_e4": cash_delta_e4,
            "qty_delta": qty_delta,
            "sellable_delta": sellable_delta,
            "cost_delta_e4": cost_delta_e4,
            "note": note.strip(),
        }
        if (replay := self._lookup_alloc_request_replay(req_id, op, h_params)) is not None:
            return replay
        snap = await self._fresh_physical_snapshot(account_id)
        has_open, _unp, _orph = self._alloc_order_flags(account_id, symbol=symbol)
        self._journal_intent(request_id=req_id, op=op, actor=actor, params={**h_params, "note": note})
        try:
            res = self._app.allocation.adjust_ledger(
                account_id,
                owner=owner,
                symbol=symbol,
                cash_delta_e4=cash_delta_e4,
                qty_delta=qty_delta,
                sellable_delta=sellable_delta,
                cost_delta_e4=cost_delta_e4,
                request_id=req_id,
                actor=actor,
                note=note,
                snap=snap,
                has_open_orders=has_open,
            )
        except Exception as exc:
            self._journal_outcome(request_id=req_id, op=op, phase="aborted", actor=actor, error=str(exc))
            raise
        self._journal_outcome(request_id=req_id, op=op, phase="committed", actor=actor, result=res)
        return res

    async def alloc_corp_action_web(
        self, account_id: str, *, payload: dict[str, Any], actor: str
    ) -> dict[str, Any]:
        self._app.router.get(account_id)
        req_id = str(payload.get("request_id") or "")
        if not req_id:
            raise GatewayError(E_INVALID_PARAM, "request_id is required", data={"field": "request_id"})
        symbol = str(payload.get("symbol") or "").strip().upper()
        record_day = str(payload.get("record_day") or "")
        bonus_num = int(payload.get("bonus_num", 0))
        bonus_den = int(payload.get("bonus_den", 1))
        dividend_e4_per_share = int(payload.get("dividend_e4_per_share", 0))
        note = str(payload.get("note") or "")
        op = "CORP_ACTION"
        h_params = {
            "account_id": account_id,
            "symbol": symbol,
            "record_day": record_day,
            "bonus_num": bonus_num,
            "bonus_den": bonus_den,
            "dividend_e4_per_share": dividend_e4_per_share,
            "note": note,
        }
        if (replay := self._lookup_alloc_request_replay(req_id, op, h_params)) is not None:
            return replay
        self._journal_intent(request_id=req_id, op=op, actor=actor, params={**h_params, "note": note})
        try:
            res = self._app.allocation.apply_corp_action(
                account_id,
                symbol=symbol,
                record_day=record_day,
                bonus_num=bonus_num,
                bonus_den=bonus_den,
                dividend_e4_per_share=dividend_e4_per_share,
                request_id=req_id,
                actor=actor,
                note=note,
            )
        except Exception as exc:
            self._journal_outcome(request_id=req_id, op=op, phase="aborted", actor=actor, error=str(exc))
            raise
        self._journal_outcome(request_id=req_id, op=op, phase="committed", actor=actor, result=res)
        return res

    async def alloc_unfreeze_web(
        self,
        account_id: str,
        *,
        symbol: str,
        reason: FreezeReason,
        request_id: str,
        actor: str,
        note: str = "",
    ) -> dict[str, Any]:
        self._app.router.get(account_id)
        sym = symbol.strip().upper() if symbol != "*" else "*"
        op = "UNFREEZE"
        h_params = {"account_id": account_id, "symbol": sym, "reason": reason, "note": note}
        if (replay := self._lookup_alloc_request_replay(request_id, op, h_params)) is not None:
            return replay
        snap = await self._fresh_physical_snapshot(account_id)
        has_open, has_unproven, has_orphans = self._alloc_order_flags(
            account_id, symbol=None if sym == "*" else sym
        )
        self._journal_intent(request_id=request_id, op=op, actor=actor, params={**h_params, "note": note})
        try:
            res = self._app.allocation.unfreeze(
                account_id,
                symbol=sym,
                reason=reason,
                snap=snap,
                request_id=request_id,
                actor=actor,
                note=note,
                has_open_orders=has_open,
                has_unproven=has_unproven,
                has_orphans=has_orphans,
            )
        except Exception as exc:
            self._journal_outcome(request_id=request_id, op=op, phase="aborted", actor=actor, error=str(exc))
            raise
        self._journal_outcome(request_id=request_id, op=op, phase="committed", actor=actor, result=res)
        return res

    async def alloc_settle_order_web(
        self, account_id: str, *, payload: dict[str, Any], actor: str
    ) -> dict[str, Any]:
        self._app.router.get(account_id)
        req_id = str(payload.get("request_id") or "")
        if not req_id:
            raise GatewayError(E_INVALID_PARAM, "request_id is required", data={"field": "request_id"})
        order_uid = int(payload["order_uid"])
        order = self._app.oms.get_or_load(order_uid)
        if order is None or order.account_id != account_id:
            raise GatewayError(E_ORDER_NOT_FOUND, f"order {order_uid} not found on account {account_id}")
        manual_qty = int(payload.get("manual_qty", 0))
        manual_amount_e4 = int(payload.get("manual_amount_e4", 0))
        note = str(payload.get("note") or "")
        op = "SETTLE_ORDER"
        h_params = {
            "order_uid": order_uid,
            "manual_qty": manual_qty,
            "manual_amount_e4": manual_amount_e4,
            "note": note.strip(),
        }
        if (replay := self._lookup_alloc_request_replay(req_id, op, h_params)) is not None:
            return replay
        self._journal_intent(request_id=req_id, op=op, actor=actor, params={**h_params, "note": note})
        try:
            res = self._app.allocation.settle_order(
                order_uid,
                manual_qty=manual_qty,
                manual_amount_e4=manual_amount_e4,
                request_id=req_id,
                actor=actor,
                note=note,
            )
        except Exception as exc:
            self._journal_outcome(request_id=req_id, op=op, phase="aborted", actor=actor, error=str(exc))
            raise
        self._journal_outcome(request_id=req_id, op=op, phase="committed", actor=actor, result=res)
        return res

    def alloc_credit_contracts_web(
        self,
        account_id: str,
        *,
        owner: str | None = None,
        include_closed: bool = False,
    ) -> list[dict[str, Any]]:
        """List projected financing contracts on a shared CREDIT account (C4a)."""
        self._app.router.get(account_id)
        from qmt_gateway.core.credit_allocation import list_credit_contracts

        return list_credit_contracts(
            self._app.db.conn, account_id, owner=owner, include_closed=include_closed
        )

    def alloc_credit_limit_transfer_web(
        self,
        account_id: str,
        *,
        payload: dict[str, Any],
        actor: str,
    ) -> dict[str, Any]:
        """ADMIN-locked ``fin_limit_e4`` transfer between UNASSIGNED and S1 debt_owner (C4a)."""
        self._app.router.get(account_id)
        req_id = str(payload.get("request_id") or "")
        if not req_id:
            raise GatewayError(E_INVALID_PARAM, "request_id is required", data={"field": "request_id"})
        from_owner = str(payload.get("from_owner") or "")
        to_owner = str(payload.get("to_owner") or "")
        amount_e4 = int(payload.get("amount_e4", 0))
        expected_risk_rev = payload.get("expected_risk_rev")
        expected_snapshot_key = payload.get("expected_snapshot_key")
        note = payload.get("note")
        aa = self._app.strategy_registry.generation.alloc_accounts.get(account_id)
        if aa is None or aa.account_type != "CREDIT":
            raise GatewayError(E_INVALID_PARAM, f"account {account_id} is not a shared CREDIT account")
        snap_res = self._app._build_live_credit_snapshot(account_id)
        snap = snap_res.snapshot if (snap_res is not None and snap_res.ready) else None
        if from_owner == UNASSIGNED_OWNER:
            # H2 fail-closed: LIMIT_IN requires a VALID CreditSnapshot with non-null broker quota fields
            if snap is None or snap.asset.fin_quota_max_e4 is None or snap.asset.fin_quota_available_e4 is None:
                reasons = list(snap_res.reasons) if snap_res is not None else ["snapshot_missing"]
                raise GatewayError(
                    E_ACCOUNT_NOT_READY,
                    f"VALID CreditSnapshot with broker quota is required for LIMIT_IN on {account_id}",
                    data={"reason": "credit_snapshot_not_valid", "reasons": reasons},
                )
        active_orders = [
            o
            for o in self._app.oms.orders.values()
            if o.account_id == account_id and o.credit_phase in ("WAIT", "PARTIAL")
        ]
        now_us = self._app.clock.now_us()
        res = self._app.oms.credit_ledger.transfer_fin_limit(
            account_id,
            from_owner=from_owner,
            to_owner=to_owner,
            amount_e4=amount_e4,
            request_id=req_id,
            actor=actor,
            ts_us=now_us,
            expected_risk_rev=int(expected_risk_rev) if expected_risk_rev is not None else None,
            expected_snapshot_key=str(expected_snapshot_key) if expected_snapshot_key is not None else None,
            fin_quota_max_e4=snap.asset.fin_quota_max_e4 if snap is not None else None,
            fin_quota_available_e4=snap.asset.fin_quota_available_e4 if snap is not None else None,
            active_orders=active_orders,
            schedule=aa.fee_schedule,
            note=str(note) if note is not None else None,
        )
        return res

    def alloc_credit_unblock_web(
        self,
        account_id: str,
        *,
        payload: dict[str, Any],
        actor: str,
    ) -> dict[str, Any]:
        """CAS per-reason credit block resolution under ADMIN lock; never blocked by active blocks (C4a)."""
        self._app.router.get(account_id)
        req_id = str(payload.get("request_id") or "")
        reason = str(payload.get("reason") or "")
        scope_key = str(payload.get("scope_key") or "*")
        if not req_id or not reason:
            raise GatewayError(E_INVALID_PARAM, "request_id and reason are required")
        expected_risk_rev = payload.get("expected_risk_rev")
        expected_snapshot_key = payload.get("expected_snapshot_key")
        note = str(payload.get("note") or "")
        return self._app.oms.credit_ledger.resolve_credit_block(
            account_id,
            reason=reason,
            scope_key=scope_key,
            request_id=req_id,
            actor=actor,
            ts_us=self._app.clock.now_us(),
            expected_risk_rev=int(expected_risk_rev) if expected_risk_rev is not None else None,
            expected_snapshot_key=str(expected_snapshot_key) if expected_snapshot_key is not None else None,
            note=note,
        )

    def alloc_credit_switch_debt_owner_web(
        self,
        account_id: str,
        *,
        payload: dict[str, Any],
        actor: str,
    ) -> dict[str, Any]:
        """ADMIN-locked S1 debt_owner transition (C4a)."""
        self._app.router.get(account_id)
        req_id = str(payload.get("request_id") or "")
        if not req_id:
            raise GatewayError(E_INVALID_PARAM, "request_id is required", data={"field": "request_id"})
        raw_new = payload.get("new_debt_owner")
        new_owner = str(raw_new) if raw_new not in (None, "") else None
        expected_risk_rev = payload.get("expected_risk_rev")
        expected_snapshot_key = payload.get("expected_snapshot_key")
        note = str(payload.get("note") or "")
        return self._app.oms.credit_ledger.switch_debt_owner(
            account_id,
            new_debt_owner=new_owner,
            request_id=req_id,
            actor=actor,
            ts_us=self._app.clock.now_us(),
            expected_risk_rev=int(expected_risk_rev) if expected_risk_rev is not None else None,
            expected_snapshot_key=str(expected_snapshot_key) if expected_snapshot_key is not None else None,
            note=note,
        )

    def credit_preflight_web(self, account_id: str) -> dict[str, Any]:
        """Read-only CREDIT shared-account enablement preflight (no DB writes; E1 SA-1/SA-3)."""
        from qmt_gateway.core.credit_snapshot import (
            CreditCapEntry,
            CreditCapabilities,
        )
        from qmt_gateway.domain.enums import AccountType
        from qmt_gateway.domain.models import CreditAsset

        acct = self._app.router.get(account_id)
        if acct.account_type is not AccountType.CREDIT:
            raise GatewayError(
                E_INVALID_PARAM, f"credit preflight requires CREDIT account, got {acct.account_type.value}"
            )

        now_us = self._app.clock.now_us()
        aa = self._app.strategy_registry.generation.alloc_accounts.get(account_id)
        alloc_state = aa.state if aa is not None else None
        link = self._app.agents.current_link(acct.agent_id)
        agent_online = link is not None and not link.session.closed

        # Build temporary probe caps to validate live cached CreditSnapshot even before alloc_credit_gate exists
        probe_caps = CreditCapabilities(
            credit_enabled=True,
            caps_version=1,
            cash_formula=CreditCapEntry(value="available", evidence_key="preflight"),
            cash_flow_atomic=CreditCapEntry(value=False, evidence_key="preflight"),
            asset_trade_atomic=CreditCapEntry(value=False, evidence_key="preflight"),
            maint_scale_verified=CreditCapEntry(value=acct.maintenance_ratio_scale, evidence_key="preflight"),
            debt_includes_interest=CreditCapEntry(value=True, evidence_key="preflight"),
            contract_link_key=CreditCapEntry(value="single_flight", evidence_key="preflight"),
            repay_cash_encoding=CreditCapEntry(
                value=self._app.config.orders.direct_repay_encoding, evidence_key="preflight"
            ),
            flow_mode=CreditCapEntry(value="snapshot_diff", evidence_key="preflight"),
            flow_retention_days=CreditCapEntry(value=30, evidence_key="preflight"),
            external_identify=CreditCapEntry(value=True, evidence_key="preflight"),
            exclusive_broker_entry=CreditCapEntry(value=True, evidence_key="preflight"),
            recovery_retention_days=CreditCapEntry(value=30, evidence_key="preflight"),
        )
        t1_dig, t2_dig, t2_us, flow_cutoff_us, flow_gap = self._app.cache.get_credit_sandwich_evidence(account_id)
        snap_res = self._app.cache.build_credit_snapshot(
            acct,
            caps=probe_caps,
            expected_link_epoch=link.link_epoch if link is not None else None,
            expected_instance_id=link.instance_id if link is not None else None,
            t1_digest=t1_dig,
            t2_digest=t2_dig,
            t2_us=t2_us,
            flow_cutoff_us=flow_cutoff_us,
            flow_gap=flow_gap,
        )
        raw_asset_entry = self._app.cache._entries.get(account_id)
        raw_asset = (
            raw_asset_entry.asset
            if (raw_asset_entry is not None and isinstance(raw_asset_entry.asset, CreditAsset))
            else None
        )
        raw_debts = raw_asset_entry.debts if raw_asset_entry is not None else ()

        total_debt = raw_asset.total_debt_e4 if raw_asset is not None else None
        fin_debt = raw_asset.fin_debt_e4 if raw_asset is not None else None
        slo_debt = raw_asset.slo_debt_e4 if raw_asset is not None else None
        open_compacts = len(raw_debts) if (raw_asset_entry is not None and raw_asset_entry.debts_obs_us > 0) else None

        non_term = sum(1 for o in self._app.oms.orders.values() if o.account_id == account_id and not o.is_terminal)
        unproven = sum(1 for o in self._app.oms.orders.values() if o.account_id == account_id and o.unproven_qty > 0)
        today = self._app.clock.trading_day()
        pre_ext_orders = [
            str(r[0])
            for r in self._app.db.conn.execute(
                "SELECT broker_order_id FROM broker_orders_external "
                "WHERE account_id = ? AND trading_day = ? ORDER BY broker_order_id ASC",
                (account_id, today),
            ).fetchall()
            if r[0]
        ]
        pre_ext_trades = [
            str(r[0])
            for r in self._app.db.conn.execute(
                "SELECT broker_trade_id FROM trades "
                "WHERE account_id = ? AND trading_day = ? AND link_state IN ('EXTERNAL','ORPHAN') "
                "ORDER BY broker_trade_id ASC",
                (account_id, today),
            ).fetchall()
            if r[0]
        ]

        from qmt_gateway.core.credit_allocation import _due_cutoff_day
        from qmt_gateway.core.strategy_registry import CreditAllocThresholds

        has_non_fin = any(d.kind != "FIN" for d in raw_debts)
        fin_debts = [d for d in raw_debts if d.kind == "FIN"]
        seen_adopt_ids: set[str] = set()
        unidentifiable = False
        for d in fin_debts:
            cid = str(d.compact_id or "").strip()
            if (
                not cid
                or cid in seen_adopt_ids
                or d.remaining_amount_e4 is None
                or d.remaining_amount_e4 < 0
                or d.interest_e4 is None
                or d.interest_e4 < 0
            ):
                unidentifiable = True
            else:
                seen_adopt_ids.add(cid)
        if (total_debt is not None and total_debt > 0) and (open_compacts is not None and open_compacts == 0):
            unidentifiable = True

        blockers: list[str] = []
        if not agent_online:
            blockers.append("AGENT_OFFLINE")
        if alloc_state is not None and alloc_state != "DISABLED":
            blockers.append(f"ALREADY_{alloc_state}")
        if not snap_res.ready:
            blockers.append("SNAPSHOT_NOT_VALID")
        if (slo_debt is not None and slo_debt != 0) or has_non_fin:
            blockers.append("SLO_PRESENT")
        if unidentifiable:
            blockers.append("ADOPT_UNIDENTIFIABLE")
        if non_term > 0 or unproven > 0:
            blockers.append("ACCOUNT_NOT_IDLE")

        due_cutoff = _due_cutoff_day(today, CreditAllocThresholds().due_warn_days)
        adopt_compacts = [
            {
                "compact_id": str(d.compact_id or ""),
                "symbol": d.symbol or "",
                "principal_e4": d.remaining_amount_e4,
                "interest_e4": d.interest_e4,
                "open_date": d.open_date,
                "due_date": d.due_date,
                "due_soon": bool(d.due_date and d.due_date <= due_cutoff),
                "overdue": bool(d.due_date and d.due_date < today),
            }
            for d in sorted(fin_debts, key=lambda x: str(x.compact_id or ""))
        ]
        adopt_ids = sorted(seen_adopt_ids)
        requires_debt_owner = bool(fin_debts) or bool(total_debt is not None and total_debt != 0)

        maint_sentinel = (
            raw_asset.maintenance_ratio_bp
            if (raw_asset is not None and total_debt == 0 and raw_asset.maintenance_ratio_bp is not None)
            else None
        )
        suggested_caps: dict[str, dict[str, Any]] = {
            "cash_formula": {"value": "available", "source": "DEFAULT_CONSERVATIVE", "why": "保守采用可用资金口径"},
            "cash_flow_atomic": {"value": False, "source": "RULE", "why": "snapshot_diff 模式下强制 false"},
            "asset_trade_atomic": {"value": False, "source": "DEFAULT_CONSERVATIVE", "why": "已成交未反映按保守扣减"},
            "maint_scale_verified": {
                "value": acct.maintenance_ratio_scale,
                "source": "AUTO",
                "why": "取自账户配置维保量纲",
            },
            "maint_zero_debt_sentinel_bp": {"value": maint_sentinel, "source": "AUTO", "why": "零负债时柜台原始维保值"},
            "margin_ratio_source": {"value": "broker", "source": "OPERATOR", "why": "保证金比例来源需人工确认"},
            "debt_includes_interest": {"value": True, "source": "OPERATOR", "why": "负债是否含息需实盘确认"},
            "auto_repay_34": {"value": None, "source": "OPERATOR", "why": "仅确认 NEVER 后才放行 34"},
            "contract_link_key": {"value": "single_flight", "source": "RULE", "why": "单飞锁归因模式 (SA-4)"},
            "repay_cash_encoding": {
                "value": self._app.config.orders.direct_repay_encoding,
                "source": "AUTO",
                "why": "取自 orders.direct_repay_encoding 配置",
            },
            "fee_mode": {"value": "CASH", "source": "OPERATOR", "why": "融资买入费用归属需实盘确认"},
            "repay_sell_order": {"value": None, "source": "OPERATOR", "why": "卖券还款冲减顺序需实盘确认"},
            "flow_mode": {"value": "snapshot_diff", "source": "RULE", "why": "夹读快照差分模式 (SA-2)"},
            "flow_retention_days": {"value": 30, "source": "OPERATOR", "why": "对账保留天数"},
            "external_identify": {"value": True, "source": "OPERATOR", "why": "识别外部挂撤单"},
            "exclusive_broker_entry": {"value": True, "source": "OPERATOR", "why": "运维声明不在客户端手工交易"},
            "recovery_retention_days": {"value": 30, "source": "OPERATOR", "why": "恢复补核覆盖期"},
        }

        snap_age_ms = (
            max(0, (now_us - snap_res.snapshot.req_start_us) // 1000)
            if snap_res.snapshot is not None
            else None
        )
        return {
            "account_id": account_id,
            "account_type": "CREDIT",
            "alloc_state": alloc_state,
            "broker": {
                "total_debt_e4": total_debt,
                "fin_debt_e4": fin_debt,
                "slo_debt_e4": slo_debt,
                "open_compacts": open_compacts,
                "fin_quota_max_e4": raw_asset.fin_quota_max_e4 if raw_asset is not None else None,
                "fin_quota_available_e4": raw_asset.fin_quota_available_e4 if raw_asset is not None else None,
            },
            "snapshot": {
                "status": snap_res.status,
                "reasons": list(snap_res.reasons),
                "t2_us": t2_us,
                "age_ms": snap_age_ms,
            },
            "flow": {
                "mode": "snapshot_diff",
                "cutoff_us": flow_cutoff_us,
                "gap": bool(flow_gap or flow_cutoff_us is None),
            },
            "open_orders": {"non_terminal": non_term, "unproven": unproven},
            "existing_debt": {
                "total_debt_e4": total_debt,
                "compacts": adopt_compacts,
                "adopt_ids": adopt_ids,
                "requires_debt_owner": requires_debt_owner,
            },
            "pre_enable_external_today": {
                "orders": len(pre_ext_orders),
                "trades": len(pre_ext_trades),
                "order_ids": pre_ext_orders,
                "trade_ids": pre_ext_trades,
            },
            "suggested_caps": suggested_caps,
            "blockers": blockers,
            "can_enable": len(blockers) == 0,
        }

    def enable_credit_allocation_web(
        self,
        account_id: str,
        *,
        payload: dict[str, Any],
        actor: str,
    ) -> dict[str, Any]:
        """Enable shared CREDIT account via single atomic UoW (SA-1/SA-3/SA-5/SA-6)."""
        from qmt_gateway.core.credit_snapshot import CreditCapabilities

        acct = self._app.router.get(account_id)
        req_id = str(payload.get("request_id") or "")
        if not req_id:
            raise GatewayError(E_INVALID_PARAM, "request_id is required", data={"field": "request_id"})
        raw_caps = dict(payload.get("caps") or {})
        if payload.get("test_mode") is not None:
            raw_caps["test_mode"] = payload["test_mode"]
        raw_caps["credit_enabled"] = True
        caps = CreditCapabilities.from_json(raw_caps)

        preflight = self.credit_preflight_web(account_id)
        broker = preflight["broker"]
        if "AGENT_OFFLINE" in preflight["blockers"]:
            raise GatewayError(
                E_ACCOUNT_NOT_READY,
                f"agent for {account_id} is offline",
                data={"reason": "AGENT_OFFLINE"},
            )

        # Validate live cached snapshot against the submitted capabilities to obtain authoritative debts for adoption
        link = self._app.agents.current_link(acct.agent_id)
        t1_dig, t2_dig, t2_us, flow_cutoff_us, flow_gap = self._app.cache.get_credit_sandwich_evidence(account_id)
        snap_res = self._app.cache.build_credit_snapshot(
            acct,
            caps=caps,
            expected_link_epoch=link.link_epoch if link is not None else None,
            expected_instance_id=link.instance_id if link is not None else None,
            t1_digest=t1_dig,
            t2_digest=t2_dig,
            t2_us=t2_us,
            flow_cutoff_us=flow_cutoff_us,
            flow_gap=flow_gap,
        )
        snap_ok = bool(snap_res.ready and snap_res.snapshot is not None)
        adopt_debts = snap_res.snapshot.debts if (snap_ok and snap_res.snapshot is not None) else ()
        snap_key = f"t2:{snap_res.snapshot.t2_us}" if (snap_ok and snap_res.snapshot is not None) else None

        raw_cfg = payload.get("config") or {}
        alloc_cfg = self._parse_alloc_cfg(raw_cfg) if isinstance(raw_cfg, Mapping) else AllocConfig()
        fv_raw = payload.get("fee_ver")
        fee_ver = (
            int(fv_raw)
            if fv_raw is not None
            else int(self.create_fee_schedule_web(actor=actor)["fee_ver"])
        )
        owners = [str(s) for s in (payload.get("owners") or [])]
        raw_do = payload.get("debt_owner")
        debt_owner = str(raw_do) if raw_do not in (None, "") else None
        raw_exp_ids = payload.get("expected_adopt_ids")
        expected_adopt_ids = [str(x) for x in raw_exp_ids] if isinstance(raw_exp_ids, list) else []
        account_day = str(payload.get("account_day") or self._app.clock.trading_day())
        ack_text = str(payload.get("ack_text") or "")
        note = str(payload["note"]) if payload.get("note") is not None else None

        return self._app.strategy_registry.enable_credit_allocation(
            account_id,
            owners=owners,
            debt_owner=debt_owner,
            fee_ver=fee_ver,
            alloc_cfg=alloc_cfg,
            caps=caps,
            account_day=account_day,
            ack_text=ack_text,
            request_id=req_id,
            actor=actor,
            broker_total_debt_e4=broker["total_debt_e4"],
            broker_open_compacts=broker["open_compacts"],
            broker_slo_debt_e4=broker["slo_debt_e4"],
            snapshot_valid=snap_ok,
            adopt_debts=adopt_debts,
            expected_adopt_ids=expected_adopt_ids,
            snapshot_key=snap_key,
            note=note,
        )

    def update_credit_caps_web(
        self,
        account_id: str,
        *,
        payload: dict[str, Any],
        actor: str,
    ) -> dict[str, Any]:
        """Update CREDIT capability evidence under ADMIN lock + CAS (forbids toggling credit_enabled)."""
        self._app.router.get(account_id)
        req_id = str(payload.get("request_id") or "")
        if not req_id:
            raise GatewayError(E_INVALID_PARAM, "request_id is required", data={"field": "request_id"})
        raw_caps = dict(payload.get("caps") or {})
        if payload.get("test_mode") is not None:
            raw_caps["test_mode"] = payload["test_mode"]
        exp_ver = int(payload.get("expected_caps_version", 0))
        note = str(payload["note"]) if payload.get("note") is not None else None
        return self._app.strategy_registry.set_credit_caps(
            account_id,
            caps_payload=raw_caps,
            expected_caps_version=exp_ver,
            request_id=req_id,
            actor=actor,
            note=note,
        )

    def disable_credit_allocation_web(
        self,
        account_id: str,
        *,
        payload: dict[str, Any],
        actor: str,
    ) -> dict[str, Any]:
        """Disable shared CREDIT mode safely (SA-5)."""
        self._app.router.get(account_id)
        req_id = str(payload.get("request_id") or "")
        if not req_id:
            raise GatewayError(E_INVALID_PARAM, "request_id is required", data={"field": "request_id"})
        exp_mv = int(payload.get("expected_members_version", 0))
        confirm_traders = [str(s) for s in (payload.get("confirm_traders") or [])]
        return self._app.strategy_registry.disable_credit_allocation(
            account_id,
            expected_members_version=exp_mv,
            confirm_traders=confirm_traders,
            request_id=req_id,
            actor=actor,
        )

    @staticmethod
    def _parse_credit_leg_specs(raw_legs: Any) -> list[Any]:
        from qmt_gateway.core.credit_allocation import CreditLegSpec

        if not raw_legs:
            return []
        if not isinstance(raw_legs, list):
            raise GatewayError(E_INVALID_PARAM, "legs must be a list", data={"field": "legs"})
        out: list[CreditLegSpec] = []
        for item in raw_legs:
            if not isinstance(item, Mapping):
                raise GatewayError(E_INVALID_PARAM, "each leg must be an object", data={"field": "legs"})
            out.append(
                CreditLegSpec(
                    contract_key=str(item["contract_key"]) if item.get("contract_key") not in (None, "") else None,
                    owner=str(item["owner"]) if item.get("owner") not in (None, "") else None,
                    order_uid=int(item["order_uid"]) if item.get("order_uid") is not None else None,
                    principal_delta_e4=int(item.get("principal_delta_e4", 0)),
                    interest_delta_e4=int(item.get("interest_delta_e4", 0)),
                    fee_delta_e4=int(item.get("fee_delta_e4", 0)),
                    cash_delta_e4=int(item.get("cash_delta_e4", 0)),
                    limit_delta_e4=int(item.get("limit_delta_e4", 0)),
                    pending_delta_e4=int(item.get("pending_delta_e4", 0)),
                    debit_delta_e4=int(item.get("debit_delta_e4", 0)),
                    not_exec_delta_e4=int(item.get("not_exec_delta_e4", 0)),
                    financed_delta_e4=int(item.get("financed_delta_e4", 0)),
                    financed_qty_delta=int(item.get("financed_qty_delta", 0)),
                )
            )
        return out

    def alloc_credit_apply_fact_web(
        self,
        account_id: str,
        *,
        payload: dict[str, Any],
        actor: str,
    ) -> dict[str, Any]:
        """Audited manual credit fact entry (resolving CONTRACT_DISPUTED / REPAY_CONFLICT / ambiguous orders; E3)."""
        from qmt_gateway.core.credit_allocation import _credit_params_sha, load_credit_gate

        self._app.router.get(account_id)
        req_id = str(payload.get("request_id") or "").strip()
        fact_key = str(payload.get("fact_key") or "").strip()
        kind = str(payload.get("kind") or "").strip()
        note = str(payload.get("note") or "").strip()
        if not req_id or not fact_key or not kind or not note:
            raise GatewayError(E_INVALID_PARAM, "request_id, fact_key, kind, and non-empty note are required")
        if kind == "FINAL":
            raise GatewayError(
                E_INVALID_PARAM,
                "use POST .../credit/settle-order for FINAL settlement facts",
                data={"field": "kind"},
            )
        raw_uid = payload.get("order_uid")
        order_uid = int(raw_uid) if raw_uid is not None else None
        raw_corr = payload.get("corrects_fact_id")
        corrects_fact_id = int(raw_corr) if raw_corr is not None else None
        source = dict(payload.get("source") or {})
        source.setdefault("note", note)
        source.setdefault("request_id", req_id)
        legs = self._parse_credit_leg_specs(payload.get("legs"))
        new_contract = dict(payload["new_contract"]) if isinstance(payload.get("new_contract"), Mapping) else None
        raw_close = payload.get("close_contract_key")
        close_ck = str(raw_close) if raw_close not in (None, "") else None
        exp_rr = int(payload["expected_risk_rev"]) if payload.get("expected_risk_rev") is not None else None
        exp_sk = str(payload["expected_snapshot_key"]) if payload.get("expected_snapshot_key") is not None else None

        op = "CREDIT_MANUAL_FACT"
        p_sha = _credit_params_sha(
            {
                "account_id": account_id,
                "fact_key": fact_key,
                "kind": kind,
                "order_uid": order_uid,
                "source": source,
                "note": note,
            }
        )
        ledger = self._app.oms.credit_ledger
        if (rep := ledger._check_req_replay(self._app.db.conn, request_id=req_id, op=op, params_sha=p_sha)) is not None:
            return rep

        now_us = self._app.clock.now_us()
        with UnitOfWork(self._app.db) as uow:
            if (rep2 := ledger._check_req_replay(uow.db.conn, request_id=req_id, op=op, params_sha=p_sha)) is not None:
                return rep2
            gate = load_credit_gate(uow.db.conn, account_id)
            if gate is None:
                raise GatewayError(E_NOT_FOUND, f"alloc_credit_gate missing for {account_id}")
            if exp_rr is not None and gate.risk_rev != exp_rr:
                raise GatewayError(
                    E_CONFLICT,
                    f"risk_rev mismatch on {account_id}: expected={exp_rr}, actual={gate.risk_rev}",
                    data={"reason": "risk_rev_mismatch", "actual_risk_rev": gate.risk_rev},
                )
            if exp_sk is not None and gate.snapshot_key != exp_sk:
                raise GatewayError(
                    E_CONFLICT,
                    f"snapshot_key mismatch on {account_id}: expected={exp_sk!r}, actual={gate.snapshot_key!r}",
                    data={"reason": "snapshot_key_mismatch"},
                )

            # Reuse matching same-order ORDER lock if held, otherwise acquire temporary ADMIN lock
            lk = uow.execute(
                "SELECT kind, holder_order_uid FROM alloc_credit_lock WHERE account_id = ?",
                (account_id,),
            ).fetchone()
            acquired_admin = False
            if lk is None:
                uow.execute(
                    "INSERT INTO alloc_credit_lock(account_id, kind, holder_order_uid, admin_request_id, acquired_us) "
                    "VALUES(?, 'ADMIN', NULL, ?, ?)",
                    (account_id, req_id, now_us),
                )
                acquired_admin = True
            elif not (str(lk[0]) == "ORDER" and order_uid is not None and lk[1] == order_uid):
                raise GatewayError(
                    E_CONFLICT,
                    f"credit lock held on {account_id} (kind={lk[0]}, order={lk[1]})",
                    data={"reason": "credit_lock_held"},
                )

            try:
                fres = ledger.apply_credit_fact_uow(
                    uow,
                    account_id=account_id,
                    fact_key=fact_key,
                    kind=kind,
                    source=source,
                    legs=legs,
                    order_uid=order_uid,
                    corrects_fact_id=corrects_fact_id,
                    new_contract=new_contract,
                    close_contract_key=close_ck,
                    settle_order=False,
                    actor=actor,
                    ts_us=now_us,
                )
                new_gate = load_credit_gate(uow.db.conn, account_id)
                result: dict[str, Any] = {
                    "account_id": account_id,
                    "fact_id": fres.fact_id,
                    "replayed": fres.replayed,
                    "conflict": fres.conflict,
                    "legs_written": fres.legs_written,
                    "risk_rev": new_gate.risk_rev if new_gate is not None else gate.risk_rev,
                    "request_id": req_id,
                }
                ledger._record_admin_req(
                    uow,
                    request_id=req_id,
                    op=op,
                    params_sha=p_sha,
                    result=result,
                    actor=actor,
                    ts_us=now_us,
                )
                self._app.repo.insert_audit(
                    uow,
                    now_us=now_us,
                    actor=actor,
                    action="CREDIT_MANUAL_FACT",
                    target=f"{account_id}:{fact_key}",
                    detail={"kind": kind, "order_uid": order_uid, "fact_id": fres.fact_id, "note": note},
                )
                touched = {u for u in [order_uid, *(lg.order_uid for lg in legs)] if u is not None}
                reloaded = [o for u in sorted(touched) if (o := self._app.repo.get_order(u)) is not None]
                if reloaded:
                    def _reindex_f() -> None:
                        for ro in reloaded:
                            self._app.oms._index_order(ro)

                    uow.after_commit_state(_reindex_f)
                return result
            finally:
                if acquired_admin:
                    uow.execute(
                        "DELETE FROM alloc_credit_lock "
                        "WHERE account_id = ? AND kind = 'ADMIN' AND admin_request_id = ?",
                        (account_id, req_id),
                    )

    def alloc_credit_settle_order_web(
        self,
        account_id: str,
        *,
        payload: dict[str, Any],
        actor: str,
    ) -> dict[str, Any]:
        """Audited manual settlement & ORDER lock release for shared CREDIT orders via FINAL fact (E3)."""
        from qmt_gateway.core.credit_allocation import (
            _credit_params_sha,
            is_credit_order_settleable,
            load_credit_gate,
            parse_credit_terms,
        )

        self._app.router.get(account_id)
        req_id = str(payload.get("request_id") or "").strip()
        note = str(payload.get("note") or "").strip()
        raw_uid = payload.get("order_uid")
        if not req_id or not note or raw_uid is None:
            raise GatewayError(E_INVALID_PARAM, "request_id, order_uid, and non-empty note are required")
        order_uid = int(raw_uid)
        fact_key = str(payload.get("fact_key") or f"manual_final:{order_uid}:{req_id}").strip()
        legs = self._parse_credit_leg_specs(payload.get("legs"))
        source = dict(payload.get("source") or {})
        source.setdefault("manual_settle", True)
        source.setdefault("note", note)
        source.setdefault("request_id", req_id)
        raw_close = payload.get("close_contract_key")
        close_ck = str(raw_close) if raw_close not in (None, "") else None
        exp_rr = int(payload["expected_risk_rev"]) if payload.get("expected_risk_rev") is not None else None
        exp_sk = str(payload["expected_snapshot_key"]) if payload.get("expected_snapshot_key") is not None else None

        op = "CREDIT_SETTLE_ORDER"
        p_sha = _credit_params_sha(
            {
                "account_id": account_id,
                "order_uid": order_uid,
                "fact_key": fact_key,
                "source": source,
                "note": note,
            }
        )
        ledger = self._app.oms.credit_ledger
        if (rep := ledger._check_req_replay(self._app.db.conn, request_id=req_id, op=op, params_sha=p_sha)) is not None:
            return rep

        now_us = self._app.clock.now_us()
        with UnitOfWork(self._app.db) as uow:
            if (rep2 := ledger._check_req_replay(uow.db.conn, request_id=req_id, op=op, params_sha=p_sha)) is not None:
                return rep2
            gate = load_credit_gate(uow.db.conn, account_id)
            if gate is None:
                raise GatewayError(E_NOT_FOUND, f"alloc_credit_gate missing for {account_id}")
            if exp_rr is not None and gate.risk_rev != exp_rr:
                raise GatewayError(
                    E_CONFLICT,
                    f"risk_rev mismatch on {account_id}: expected={exp_rr}, actual={gate.risk_rev}",
                    data={"reason": "risk_rev_mismatch", "actual_risk_rev": gate.risk_rev},
                )
            if exp_sk is not None and gate.snapshot_key != exp_sk:
                raise GatewayError(
                    E_CONFLICT,
                    f"snapshot_key mismatch on {account_id}: expected={exp_sk!r}, actual={gate.snapshot_key!r}",
                    data={"reason": "snapshot_key_mismatch"},
                )

            order = self._app.repo.get_order(order_uid)
            if order is None or order.account_id != account_id:
                raise GatewayError(E_NOT_FOUND, f"order {order_uid} not found on {account_id}")
            if order.credit_phase not in ("WAIT", "PARTIAL"):
                raise GatewayError(
                    E_CONFLICT,
                    f"order {order_uid} credit_phase={order.credit_phase!r} cannot be settled",
                )
            if order.fee_ver is None:
                raise GatewayError(E_CONFLICT, f"order {order_uid} missing fee_ver")

            # Acquire temporary ADMIN lock if unlocked, or reuse this order's ORDER lock (reject other locks!)
            lk = uow.execute(
                "SELECT kind, holder_order_uid FROM alloc_credit_lock WHERE account_id = ?",
                (account_id,),
            ).fetchone()
            acquired_admin = False
            if lk is None:
                uow.execute(
                    "INSERT INTO alloc_credit_lock(account_id, kind, holder_order_uid, admin_request_id, acquired_us) "
                    "VALUES(?, 'ADMIN', NULL, ?, ?)",
                    (account_id, req_id, now_us),
                )
                acquired_admin = True
            elif not (str(lk[0]) == "ORDER" and lk[1] == order_uid):
                raise GatewayError(
                    E_CONFLICT,
                    f"credit lock held on {account_id} by another holder (kind={lk[0]}, order={lk[1]})",
                    data={"reason": "credit_lock_held"},
                )

            try:
                sched = self._app.allocation.require_fee_schedule(order.fee_ver, conn=self._app.db.conn)
                fm, _mb = parse_credit_terms(order.credit_terms_json)
                add_debit = sum(lg.debit_delta_e4 for lg in legs if lg.order_uid == order_uid)
                add_not_exec = sum(lg.not_exec_delta_e4 for lg in legs if lg.order_uid == order_uid)
                add_fin = sum(lg.financed_delta_e4 for lg in legs if lg.order_uid == order_uid)
                add_pend = sum(lg.pending_delta_e4 for lg in legs if lg.order_uid == order_uid)
                p_row = uow.execute(
                    "SELECT COALESCE(net_generated_e4, 0) FROM alloc_order_posted WHERE order_uid = ?",
                    (order_uid,),
                ).fetchone()
                net_gen = int(p_row[0]) if p_row is not None else 0
                l_row = uow.execute(
                    "SELECT COALESCE(SUM(pending_delta_e4), 0) FROM alloc_credit_leg WHERE order_uid = ?",
                    (order_uid,),
                ).fetchone()
                pend_net = net_gen + (int(l_row[0]) if l_row is not None else 0) + add_pend

                ok_s, why = is_credit_order_settleable(
                    order,
                    sched,
                    fee_mode=fm,
                    proved_debit_e4=order.proved_debit_e4 + add_debit,
                    proved_not_exec_e4=order.proved_not_exec_e4 + add_not_exec,
                    proved_financed_e4=order.proved_financed_e4 + add_fin,
                    pending_net_e4=pend_net,
                )
                if not ok_s:
                    raise GatewayError(
                        E_CONFLICT,
                        f"credit order {order_uid} is not settleable: {why}",
                        data={"order_uid": order_uid, "reason": why},
                    )

                fres = ledger.apply_credit_fact_uow(
                    uow,
                    account_id=account_id,
                    fact_key=fact_key,
                    kind="FINAL",
                    source=source,
                    legs=legs,
                    order_uid=order_uid,
                    close_contract_key=close_ck,
                    settle_order=True,
                    actor=actor,
                    ts_us=now_us,
                )
                new_gate = load_credit_gate(uow.db.conn, account_id)
                result: dict[str, Any] = {
                    "account_id": account_id,
                    "order_uid": order_uid,
                    "fact_id": fres.fact_id,
                    "credit_phase": "SETTLED",
                    "risk_rev": new_gate.risk_rev if new_gate is not None else gate.risk_rev,
                    "request_id": req_id,
                }
                ledger._record_admin_req(
                    uow,
                    request_id=req_id,
                    op=op,
                    params_sha=p_sha,
                    result=result,
                    actor=actor,
                    ts_us=now_us,
                )
                self._app.repo.insert_audit(
                    uow,
                    now_us=now_us,
                    actor=actor,
                    action="CREDIT_SETTLE_ORDER",
                    target=f"{account_id}:{order_uid}",
                    detail={"order_uid": order_uid, "fact_id": fres.fact_id, "note": note},
                )
                fresh = self._app.repo.get_order(order_uid)
                if fresh is not None:
                    def _reindex_s(f_o: Any = fresh) -> None:
                        self._app.oms._index_order(f_o)

                    uow.after_commit_state(_reindex_s)
                return result
            finally:
                if acquired_admin:
                    uow.execute(
                        "DELETE FROM alloc_credit_lock "
                        "WHERE account_id = ? AND kind = 'ADMIN' AND admin_request_id = ?",
                        (account_id, req_id),
                    )

    def alloc_lifecycle_web(
        self, account_id: str, *, op: str, payload: dict[str, Any], actor: str
    ) -> dict[str, Any]:
        self._app.router.get(account_id)
        req_id = str(payload.get("request_id") or f"alloc-lc:{op}:{account_id}:{uuid.uuid4().hex[:8]}")
        reg = self._app.strategy_registry
        full_op = f"alloc_{op}"

        # Build canonical params matching StrategyRegistry's in-UoW alloc_requests digest (B9-03)!
        if op == "enable":
            raw_cfg = payload.get("config") or {}
            alloc_cfg = self._parse_alloc_cfg(raw_cfg)
            fee_ver = (
                int(payload["fee_ver"])
                if payload.get("fee_ver") is not None
                else int(self.create_fee_schedule_web(actor=actor)["fee_ver"])
            )
            owners = list(dict.fromkeys(str(s) for s in (payload.get("owners") or [])))
            account_day = str(payload.get("account_day") or self._app.clock.trading_day())
            j_params: dict[str, Any] = {
                "account_id": account_id,
                "owners": owners,
                "config": alloc_cfg.to_dict(),
                "fee_ver": fee_ver,
                "account_day": account_day,
            }
        elif op == "cancel_enable":
            j_params = {
                "account_id": account_id,
                "expected_members_version": int(payload["expected_members_version"]),
            }
        elif op == "disable":
            j_params = {
                "account_id": account_id,
                "expected_members_version": int(payload["expected_members_version"]),
                "confirm_traders": sorted(str(s) for s in (payload.get("confirm_traders") or [])),
            }
        elif op in ("add_owner", "retire_owner", "reactivate_owner"):
            j_params = {
                "account_id": account_id,
                "sid": str(payload["sid"]),
                "expected_members_version": int(payload["expected_members_version"]),
            }
        else:
            raise GatewayError(E_INVALID_PARAM, f"unknown allocation lifecycle op: {op!r}")

        # B9-03 (§8.1 step 1): check DB replay BEFORE writing ops-journal intent!
        if (replay := self._lookup_alloc_request_replay(req_id, full_op, j_params)) is not None:
            return replay

        self._journal_intent(request_id=req_id, op=full_op, actor=actor, params=j_params)
        try:
            if op == "enable":
                aa = reg.enable_allocation(
                    account_id,
                    owners=j_params["owners"],
                    alloc_cfg=self._parse_alloc_cfg(j_params["config"]),
                    fee_ver=int(j_params["fee_ver"]),
                    account_day=str(j_params["account_day"]),
                    request_id=req_id,
                    actor=actor,
                    note=payload.get("note"),
                )
                res: dict[str, Any] = {
                    "account_id": account_id,
                    "state": aa.state,
                    "config_rev": aa.config_rev,
                    "members_version": aa.members_version,
                    "fee_ver": aa.fee_ver,
                }
            elif op == "cancel_enable":
                aa = reg.cancel_enable_allocation(
                    account_id,
                    expected_members_version=int(j_params["expected_members_version"]),
                    request_id=req_id,
                    actor=actor,
                )
                res = {"account_id": account_id, "state": aa.state, "members_version": aa.members_version}
            elif op == "disable":
                new_ver = reg.disable_allocation(
                    account_id,
                    expected_members_version=int(j_params["expected_members_version"]),
                    confirm_traders=j_params["confirm_traders"],
                    request_id=req_id,
                    actor=actor,
                )
                res = {"account_id": account_id, "state": "DISABLED", "members_version": new_ver}
            elif op == "add_owner":
                sid = str(j_params["sid"])
                new_ver = reg.add_alloc_owner(
                    account_id,
                    sid,
                    expected_members_version=int(j_params["expected_members_version"]),
                    request_id=req_id,
                    actor=actor,
                )
                res = {"account_id": account_id, "sid": sid, "state": "ACTIVE", "members_version": new_ver}
            elif op == "retire_owner":
                sid = str(j_params["sid"])
                new_ver = reg.retire_alloc_owner(
                    account_id,
                    sid,
                    expected_members_version=int(j_params["expected_members_version"]),
                    request_id=req_id,
                    actor=actor,
                )
                res = {"account_id": account_id, "sid": sid, "state": "RETIRED", "members_version": new_ver}
            else:
                sid = str(j_params["sid"])
                new_ver = reg.reactivate_alloc_owner(
                    account_id,
                    sid,
                    expected_members_version=int(j_params["expected_members_version"]),
                    request_id=req_id,
                    actor=actor,
                )
                res = {"account_id": account_id, "sid": sid, "state": "ACTIVE", "members_version": new_ver}

            with UnitOfWork(self._app.db) as uow:
                self._app.repo.insert_audit(
                    uow,
                    now_us=self._app.clock.now_us(),
                    actor=actor,
                    action=f"ALLOC_{op.upper()}",
                    target=account_id,
                    detail=res,
                )
        except Exception as exc:
            self._journal_outcome(request_id=req_id, op=full_op, phase="aborted", actor=actor, error=str(exc))
            raise
        self._journal_outcome(request_id=req_id, op=full_op, phase="committed", actor=actor, result=res)
        return res

    # ---- B9: Restore-lock workflow facade (R3 rule ①, §5.3) ----

    def get_restore_status(self) -> dict[str, Any]:
        return self._app.restore.get_status()

    def resolve_restore_item(
        self,
        item_id: str,
        *,
        action: str,
        actor: str,
        batch_id: str | None = None,
        note: str | None = None,
    ) -> dict[str, Any]:
        return self._app.restore.resolve_item(item_id, action=action, actor=actor, batch_id=batch_id, note=note)

    def resolve_restore_intent(
        self,
        sid: str,
        client_order_id: str,
        *,
        state: str,
        actor: str,
        note: str | None = None,
    ) -> dict[str, Any]:
        return self._app.restore.resolve_intent(sid, client_order_id, state=state, actor=actor, note=note)

    def acknowledge_restore_orphan(
        self,
        account_id: str,
        broker_trade_id: str,
        *,
        resolution: Literal["EXTERNAL", "ADJUSTED"] = "EXTERNAL",
        actor: str,
        note: str,
    ) -> dict[str, Any]:
        """Explicitly acknowledge/resolve an ORPHAN trade during restore with audit record (B9 R2 N4)."""
        return self._app.restore.acknowledge_orphan(
            account_id, broker_trade_id, resolution=resolution, actor=actor, note=note
        )

    def unlock_restore(
        self,
        *,
        confirm: str,
        actor: str,
        batch_id: str | None = None,
    ) -> dict[str, Any]:
        return self._app.restore.unlock(confirm=confirm, actor=actor, batch_id=batch_id)

    def confirm_takeover(self, req: TakeoverConfirmRequest) -> TakeoverConfirmResult:
        """Validate and commit strategy takeover confirmation (R§5.1, R3 sign-off rule ②)."""
        return self._app.takeover.confirm_takeover(req)

    def safe_to_shutdown(self) -> ShutdownReadiness:
        """Evaluate all 4 sufficient conditions for safe Gateway shutdown (R§5.2)."""
        return self._app.cancel_jobs.safe_to_shutdown()

    def on_strategy_session_active(self, strategy_id: str, session_id: str) -> None:
        """Bind active northbound session to ``TakeoverRegistry`` without resetting ``t0``.

        Also advances ``restorable_rev`` automatically for ``paper``/``observe`` strategies on first active
        session (guarded by ``run_id`` for managed strategies, §9.3, B8-01).
        """
        self._app.takeover.on_session_active(strategy_id, session_id)
        if self._app.db.safe_mode:
            return
        snap = self._app.strategy_registry.generation.strategies.get(strategy_id)
        if (
            snap is not None
            and snap.state == "ACTIVE"
            and snap.effective_rev is not None
            and snap.effective_config is not None
            and snap.effective_config.mode in ("paper", "observe")
            and snap.restorable_rev != snap.effective_rev
        ):
            exp_run = snap.desired.run_id if snap.effective_config.kind == "managed" else None
            if snap.effective_config.kind != "managed" or exp_run is not None:
                try:
                    self._app.strategy_registry.mark_restorable(
                        strategy_id, rev=snap.effective_rev, expected_run_id=exp_run
                    )
                except GatewayError:
                    pass

    def on_strategy_session_closed(self, strategy_id: str, session_id: str, *, stopping: bool = False) -> None:
        """Detach closed northbound session from ``TakeoverRegistry`` and arm ``t0`` if open orders exist."""
        self._app.takeover.on_session_closed(strategy_id, session_id, stopping=stopping)

    def bind_shutdown_grace_probe(self, probe: Callable[[], list[str]]) -> None:
        """Expose northbound disconnect/startup grace timers to ``safe_to_shutdown``."""
        self._app.cancel_jobs.bind_grace_probe(probe)

    def get_session_policy(
        self,
        strategy_id: str,
        accounts: Collection[str],
        *,
        with_config: bool = False,
    ) -> nb_w.GetSessionPolicyResultDTO:
        """Return session policy, per-account mode/limits, effective calendar, and optional redacted config (B6)."""
        gen = self._app.strategy_registry.generation
        snap = gen.strategies.get(strategy_id)
        pub = gen.published_strategies.get(strategy_id)
        cfg = pub.config if pub is not None else (snap.effective_config if snap is not None else None)
        risk_cfg = self._app.config.risk

        account_modes: dict[str, nb_w.AccountPolicyDTO] = {}
        daily_limited: dict[str, bool] = {}
        for acc_id in sorted(accounts):
            aa = gen.alloc_accounts.get(acc_id)
            mode: nb_w.AccountPolicyModeLit = "none"
            if aa is not None and aa.state in ("ENABLING", "ACTIVE", "DISABLING"):
                mode = "shared"
            elif any(
                p.config.exclusive_accounts and acc_id in p.config.allowed_accounts
                for p in gen.published_strategies.values()
            ):
                mode = "exclusive"
            acc_risk = risk_cfg.accounts.get(acc_id)
            is_limited = acc_risk is not None and acc_risk.max_daily_actions is not None
            self_trade_on = (
                (aa is not None and aa.state == "ACTIVE" and aa.config.self_trade != "off")
                or risk_cfg.self_trade.mode != "off"
            )
            account_modes[acc_id] = nb_w.AccountPolicyDTO(
                mode=mode,
                self_trade=self_trade_on,
                daily_actions_limited=is_limited,
            )
            daily_limited[acc_id] = is_limited

        ec = self._app.calendar.effective_calendar()
        cal_dto = nb_w.EffectiveCalendarDTO(
            trading_day=ec.trading_day,
            is_trading_day=ec.is_trading_day,
            order_windows=list(ec.order_windows),
            no_cancel_windows=list(ec.no_cancel_windows),
            ts_us=ec.ts_us,
        )
        config_rev = snap.effective_rev if snap is not None else None
        config_dict = cfg.to_dict() if (with_config and cfg is not None) else None
        return nb_w.GetSessionPolicyResultDTO(
            cancel_on_disconnect=cfg.cancel_on_disconnect if cfg is not None else False,
            disconnect_grace_ms=cfg.disconnect_grace_ms if cfg is not None else 0,
            duplicate_session=cfg.duplicate_session if cfg is not None else "reject",
            takeover_required=cfg.takeover_required if cfg is not None else False,
            managed=(cfg.kind == "managed") if cfg is not None else False,
            session_guard=risk_cfg.session_guard,
            account_modes=account_modes,
            daily_actions_limited=daily_limited,
            effective_calendar=cal_dto,
            config_rev=config_rev,
            config=config_dict,
        )

    def get_allocation_view(
        self,
        ctx: CallerContext,
        account_id: str,
        *,
        owner: str | None = None,
    ) -> nb_w.GetAllocationResultDTO:
        """Pure DB/memory read of a shared-account allocation view (never contacts an Agent, alloc §8.2)."""
        ctx.check_account(account_id)
        if ctx.allowed_owners is not None and len(ctx.allowed_owners) == 1:
            caller_sid = next(iter(ctx.allowed_owners))
        else:
            caller_sid = ctx.caller_id.split(":", 1)[-1] if ":" in ctx.caller_id else ctx.caller_id
        target_owner = owner if owner is not None else caller_sid
        if target_owner != caller_sid and not ctx.observe_all:
            raise GatewayError(E_FORBIDDEN, "forbidden")

        gen = self._app.strategy_registry.generation
        aa = gen.alloc_accounts.get(account_id)
        if aa is None:
            raise GatewayError(E_NOT_FOUND, f"account {account_id} does not have allocation enabled")

        now_us = self._app.clock.now_us()
        tday = self._app.clock.trading_day()
        alloc = self._app.allocation
        conn = self._app.db.conn

        # Determine readiness & not_ready_reason (§6.1, N1/N2)
        ready = True
        not_ready_reason: str | None = None
        if aa.state == "ENABLING":
            ready = False
            not_ready_reason = "alloc_enable_pending"
        elif aa.state == "DISABLING":
            ready = False
            not_ready_reason = "alloc_disable_pending"
        elif aa.state != "ACTIVE":
            ready = False
            not_ready_reason = f"alloc_{aa.state.lower()}"
        elif target_owner != UNASSIGNED_OWNER and (
            (own_snap := aa.owners.get(target_owner)) is not None
            and (own_snap.state == "RETIRED" or own_snap.trade_suspended)
        ):
            ready = False
            not_ready_reason = "owner_retired"
        elif aa.account_day != tday:
            ready = False
            not_ready_reason = "account_day_pending"
        else:
            acct_ref = self._app.router.get(account_id)
            link = self._app.agents.current_link(acct_ref.agent_id)
            max_age_us = aa.config.snapshot_max_age_s * 1_000_000
            if link is None or not self._app.cache.has_complete_snapshot(
                account_id, link_epoch=link.link_epoch, max_age_us=max_age_us
            ):
                ready = False
                not_ready_reason = "snapshot_stale"

        # Owner event watermark
        if target_owner == UNASSIGNED_OWNER:
            seq_row = conn.execute(
                "SELECT COALESCE(MAX(seq), 0) FROM account_events WHERE account_id = ?", (account_id,)
            ).fetchone()
        else:
            seq_row = conn.execute(
                "SELECT COALESCE(MAX(seq), 0) FROM account_events WHERE account_id = ? AND owner_strategy_id = ?",
                (account_id, target_owner),
            ).fetchone()
        owner_seq = int(seq_row[0]) if seq_row is not None else 0

        freezes = [
            nb_w.AllocFreezeDTO(symbol=f.symbol, reason=f.reason, side=f.side, ts_us=f.ts_us)
            for f in alloc.list_freezes(account_id)
        ]

        unproven: list[nb_w.AllocUnprovenDTO] = []
        for o in self._app.oms.orders.values():
            if o.account_id != account_id or o.unproven_qty <= 0:
                continue
            if target_owner != UNASSIGNED_OWNER and o.strategy_id != target_owner:
                continue
            unproven.append(
                nb_w.AllocUnprovenDTO(
                    order_uid=o.order_uid,
                    symbol=o.symbol,
                    side=o.side.value,
                    unproven_qty=o.unproven_qty,
                    reason=o.unproven_reason,
                )
            )
        unproven.sort(key=lambda u: u.order_uid)

        if target_owner == UNASSIGNED_OWNER:
            phys_snap = self._app.cache.build_physical_snapshot(account_id)
            if phys_snap is None:
                return nb_w.GetAllocationResultDTO(
                    account_id=account_id,
                    owner=UNASSIGNED_OWNER,
                    owner_version=0,
                    owner_seq=owner_seq,
                    ts_us=now_us,
                    account_day=aa.account_day,
                    ready=False,
                    not_ready_reason=not_ready_reason or "snapshot_stale",
                    cash_e4=0,
                    reserved_cash_e4=0,
                    free_cash_e4=0,
                    frozen=freezes,
                    unproven=unproven,
                    positions=[],
                    credit=self._build_nb_credit_dto(account_id, UNASSIGNED_OWNER, aa),
                )
            # A2: STOCK uses avail+frozen unchanged; CREDIT uses verified caps.cash_formula
            eff_cf_nb: str | None = None
            if aa.account_type == "CREDIT":
                from qmt_gateway.core.credit_allocation import load_credit_gate

                g_nb = load_credit_gate(conn, account_id)
                eff_cf_nb = g_nb.caps.active_cash_formula(now_us) if g_nb is not None else None
                if eff_cf_nb is None:
                    uv = derive_unassigned(
                        alloc.list_owners(account_id),
                        alloc.list_positions(account_id),
                        PhysicalSnapshot(
                            account_id=phys_snap.account_id,
                            req_start_us=phys_snap.req_start_us,
                            available_cash_e4=None,
                            frozen_cash_e4=None,
                            positions=phys_snap.positions,
                        ),
                    )
                else:
                    uv = derive_unassigned(
                        alloc.list_owners(account_id),
                        alloc.list_positions(account_id),
                        phys_snap,
                        cash_formula=eff_cf_nb,
                    )
            else:
                uv = derive_unassigned(alloc.list_owners(account_id), alloc.list_positions(account_id), phys_snap)
            cash_e4 = uv.u_cash_e4 if uv.u_cash_e4 is not None else 0
            pos_dtos = [
                nb_w.AllocPositionDTO(
                    symbol=sym,
                    total_qty=uv.u_qty.get(sym, 0),
                    sellable_qty=uv.u_sell.get(sym, 0),
                    reserved_sell_qty=0,
                    free_sellable_qty=uv.u_sell.get(sym, 0),
                    cost_e4=0,
                )
                for sym in sorted(set(uv.u_qty) | set(uv.u_sell))
            ]
            return nb_w.GetAllocationResultDTO(
                account_id=account_id,
                owner=UNASSIGNED_OWNER,
                owner_version=0,
                owner_seq=owner_seq,
                ts_us=now_us,
                account_day=aa.account_day,
                ready=ready,
                not_ready_reason=not_ready_reason,
                cash_e4=cash_e4,
                reserved_cash_e4=0,
                free_cash_e4=cash_e4,
                frozen=freezes,
                unproven=unproven,
                positions=pos_dtos,
                credit=self._build_nb_credit_dto(account_id, UNASSIGNED_OWNER, aa),
            )

        ol = alloc.get_owner(account_id, target_owner)
        if ol is None:
            raise GatewayError(E_NOT_FOUND, f"owner {target_owner} not found on shared account {account_id}")
        res_cash = alloc.reserved_cash_e4(account_id, target_owner)
        pos_list = []
        for p in alloc.list_positions(account_id, owner=target_owner):
            res_sell = alloc.reserved_sell_qty(account_id, target_owner, p.symbol)
            pos_list.append(
                nb_w.AllocPositionDTO(
                    symbol=p.symbol,
                    total_qty=p.total_qty,
                    sellable_qty=p.sellable_qty,
                    reserved_sell_qty=res_sell,
                    free_sellable_qty=p.sellable_qty - res_sell,
                    cost_e4=p.cost_e4,
                )
            )
        return nb_w.GetAllocationResultDTO(
            account_id=account_id,
            owner=target_owner,
            owner_version=ol.version,
            owner_seq=owner_seq,
            ts_us=now_us,
            account_day=aa.account_day,
            ready=ready,
            not_ready_reason=not_ready_reason,
            cash_e4=ol.cash_e4,
            reserved_cash_e4=res_cash,
            free_cash_e4=ol.cash_e4 - res_cash,
            frozen=freezes,
            unproven=unproven,
            positions=pos_list,
            credit=self._build_nb_credit_dto(account_id, target_owner, aa),
        )

    def _build_nb_credit_dto(
        self, account_id: str, target_owner: str, aa: Any
    ) -> nb_w.AllocCreditDTO | None:
        if aa.account_type != "CREDIT":
            return None
        summary = self._build_credit_web_summary(account_id, aa)
        own_c = summary["owners"].get(target_owner) if target_owner != UNASSIGNED_OWNER else None
        acc_c = summary["account"]
        return nb_w.AllocCreditDTO(
            fin_limit_e4=own_c["fin_limit_e4"] if own_c is not None else None,
            principal_debt_e4=own_c["principal_debt_e4"] if own_c is not None else None,
            interest_e4=own_c["interest_e4"] if own_c is not None else None,
            fee_e4=own_c["fee_e4"] if own_c is not None else None,
            pending_net_e4=own_c["pending_net_e4"] if own_c is not None else None,
            free_limit_e4=own_c["free_limit_e4"] if own_c is not None else None,
            cover_e4=own_c["cover_e4"] if own_c is not None else None,
            account=nb_w.AllocCreditAccountDTO(
                fin_quota_available_e4=acc_c["fin_quota_available_e4"],
                available_margin_e4=acc_c["available_margin_e4"],
                maintenance_ratio_bp=acc_c["maintenance_ratio_bp"],
                risk_rev=int(summary["risk_rev"]),
                blocks=list(summary["block_reasons"]),
            ),
            ready=bool(summary["ready"]),
        )

    def query_orders_as_of(self, accounts: Collection[str], strategy_id: str) -> dict[str, nb_w.QueryOrdersAsOfDTO]:
        """Return per-account ``{owner_seq, ts_us}`` watermarks for ``query_orders`` cursor queries (B6)."""
        now_us = self._app.clock.now_us()
        conn = self._app.db.conn
        out: dict[str, nb_w.QueryOrdersAsOfDTO] = {}
        for acc_id in sorted(accounts):
            row = conn.execute(
                "SELECT COALESCE(MAX(seq), 0) FROM account_events WHERE account_id = ? AND owner_strategy_id = ?",
                (acc_id, strategy_id),
            ).fetchone()
            out[acc_id] = nb_w.QueryOrdersAsOfDTO(owner_seq=int(row[0]) if row is not None else 0, ts_us=now_us)
        return out

    def snapshot_meta(
        self,
        account_id: str,
        kind: Literal["asset", "positions"],
        max_age_ms: int,
    ) -> tuple[int | None, int | None, bool]:
        """Return ``(req_start_us, link_epoch, stale)`` from ``AccountCache`` for ``with_req_start=true`` (B6)."""
        cache = self._app.cache
        e = cache._entries.get(account_id)
        if e is None:
            return None, None, True
        req_start = e.asset_req_start_us if kind == "asset" else e.positions_req_start_us
        ts_us = e.asset_obs_us if kind == "asset" else e.positions_obs_us
        link_ep = e.asset_link_epoch if kind == "asset" else e.positions_link_epoch
        if link_ep is None:
            link_ep = e.full_snapshot_link_epoch
        now_us = self._app.clock.now_us()
        stale = ts_us <= 0 or (now_us - ts_us) > max_age_ms * 1000
        return (req_start if req_start > 0 else None), link_ep, stale

    def config_generation(self) -> ConfigGeneration:
        return self._app.strategy_registry.generation

    def is_workbench_account_forbidden(self, account_id: str) -> bool:
        """True if ``account_id`` is an active shared account or owned by an exclusive strategy (§6.1, §9.4)."""
        gen = self._app.strategy_registry.generation
        aa = gen.alloc_accounts.get(account_id)
        if aa is not None and aa.state in ("ENABLING", "ACTIVE", "DISABLING"):
            return True
        return any(
            pub.config.exclusive_accounts and account_id in pub.config.allowed_accounts
            for pub in gen.published_strategies.values()
        )

    @property
    def bound_addresses(self) -> list[str]:
        return self._app.bound_addresses

    @property
    def clock(self) -> Clock:
        """The Clock this service runs on (``start_northbound`` reuses it by default, D20)."""
        return self._app.clock

    @property
    def seq_epoch(self) -> str:
        """Event seq epoch (``meta.db_uuid``); changes only after ``tools/rotate_seq_epoch.py`` (D13)."""
        return self._app.db_uuid

    # ---- Trading ----

    async def place_order(self, ctx: CallerContext, cmd: PlaceOrderCmd) -> PlaceOrderResult:
        return self._app.oms.place_order(ctx, cmd)

    async def cancel_order(
        self,
        ctx: CallerContext,
        account_id: str,
        *,
        order_uid: int | None = None,
        strategy_id: str | None = None,
        client_order_id: str | None = None,
        client_cancel_id: str | None = None,
    ) -> CancelResult:
        return self._app.oms.cancel_order(
            ctx,
            account_id,
            order_uid=order_uid,
            strategy_id=strategy_id,
            client_order_id=client_order_id,
            client_cancel_id=client_cancel_id,
            source=self._cancel_source(ctx),
        )

    async def cancel_all(
        self,
        ctx: CallerContext,
        *,
        account_id: str | None = None,
        strategy_id: str | None = None,
        symbol: str | None = None,
    ) -> CancelAllResult:
        # Trade permission and an explicit account are checked before scanning or auditing anything (D11).
        if not ctx.can_trade:
            raise GatewayError(E_FORBIDDEN, f"caller {ctx.caller_id} does not have trade permission")
        if account_id is not None:
            ctx.check_account(account_id)
        res = self._app.oms.cancel_all(
            ctx,
            account_id=account_id,
            strategy_id=strategy_id,
            symbol=symbol,
            source=self._cancel_source(ctx),
        )
        with UnitOfWork(self._app.db) as uow:
            self._app.repo.insert_audit(
                uow,
                now_us=self._app.clock.now_us(),
                actor=ctx.caller_id,
                action="CANCEL_ALL",
                target=account_id or "*",
                detail={
                    "strategy_id": strategy_id,
                    "symbol": symbol,
                    "cancelled": len(res.cancelled),
                    "skipped": res.skipped,
                },
            )
        return res

    @staticmethod
    def _cancel_source(ctx: CallerContext) -> str:
        return "STRATEGY" if ctx.caller_kind == "strategy" else "CALLER"

    def cancel_orders_on_disconnect(self, sid: str, allowed_accounts: Collection[str]) -> DisconnectCancelReport:
        """Synchronous grace-expiry cancel decision for strategy ``sid`` (D15; no await, safe inside a sync segment).

        ``allowed_accounts`` is the strategy's *configured* account set. Every non-terminal order owned by ``sid`` is
        classified as ``existing`` / ``sent`` (enqueued on the Agent link) / ``deferred`` / ``skipped{code}``
        (``out_of_scope`` for accounts outside ``allowed_accounts``); cancels use source ``DISCONNECT`` under a
        restricted context. Writes one ``DISCONNECT_CANCEL`` audit row; ``report.data()`` is the alert payload.
        """
        report = self._app.oms.cancel_orders_on_disconnect(sid, allowed_accounts)
        with UnitOfWork(self._app.db) as uow:
            self._app.repo.insert_audit(
                uow,
                now_us=self._app.clock.now_us(),
                actor=f"internal:nb-disconnect:{sid}",
                action="DISCONNECT_CANCEL",
                target=sid,
                detail={"strategy_id": sid, **report.data()},
            )
        return report

    def open_order_counts_by_strategy(self, scopes: Mapping[str, Collection[str]] | None = None) -> dict[str, int]:
        """Non-terminal order count per owner ``strategy_id`` (owners with none are omitted); ``scopes`` =
        ``{strategy_id: configured accounts}`` restricts both owners and accounts (startup grace, D15)."""
        return self._app.oms.open_order_counts_by_strategy(scopes)

    async def get_order(self, ctx: CallerContext, order_uid: int) -> OrderSnapshot:
        order = self._app.oms.get_or_load(order_uid)
        # Missing, outside the caller's accounts and invisible are indistinguishable (D11 existence hiding).
        if (
            order is None
            or (ctx.allowed_accounts is not None and order.account_id not in ctx.allowed_accounts)
            or not ctx.can_see_owner(order.strategy_id)
        ):
            raise GatewayError(E_ORDER_NOT_FOUND, "order not found")
        return order.snapshot()

    @staticmethod
    def _owner_pushdown(ctx: CallerContext, requested: str | None) -> tuple[bool, frozenset[str] | None]:
        """``(empty, strategy_ids)``: with ``observe_all=false`` the caller's own owners go into SQL; asking for any
        other ``strategy_id`` yields ``[]``."""
        if ctx.observe_all or ctx.allowed_owners is None:
            return False, None
        if requested is not None and requested not in ctx.allowed_owners:
            return True, None
        return False, ctx.allowed_owners

    async def query_orders(self, ctx: CallerContext, q: OrderQuery) -> list[OrderSnapshot]:
        if q.account_id is not None:
            ctx.check_account(q.account_id)
        empty, owners = self._owner_pushdown(ctx, q.strategy_id)
        if empty:
            return []
        states_str = [s.value for s in q.states] if q.states else None
        orders = self._app.repo.query_orders(
            account_id=q.account_id,
            strategy_id=q.strategy_id,
            symbol=q.symbol.strip().upper() if q.symbol else None,
            trading_day=q.trading_day,
            states=states_str,
            limit=q.limit,
            offset=q.offset,
            account_ids=ctx.allowed_accounts if q.account_id is None else None,
            strategy_ids=owners,
            after_uid=q.after_uid,
            client_order_ids=q.client_order_ids,
            include_unproven=q.include_unproven,
        )
        out: list[OrderSnapshot] = []
        for o in orders:
            if ctx.allowed_accounts is not None and o.account_id not in ctx.allowed_accounts:
                continue
            if not ctx.can_see_owner(o.strategy_id):
                continue
            out.append(o.snapshot())
        return out

    async def query_trades(self, ctx: CallerContext, q: TradeQuery) -> list[TradeReport]:
        if q.account_id is not None:
            ctx.check_account(q.account_id)
        empty, owners = self._owner_pushdown(ctx, q.strategy_id)
        if empty:
            return []
        trades = self._app.repo.query_trades(
            account_id=q.account_id,
            order_uid=q.order_uid,
            strategy_id=q.strategy_id,
            symbol=q.symbol.strip().upper() if q.symbol else None,
            trading_day=q.trading_day,
            limit=q.limit,
            offset=q.offset,
            account_ids=ctx.allowed_accounts if q.account_id is None else None,
            strategy_ids=owners,
            linked_only=ctx.caller_kind == "strategy",
        )
        out: list[TradeReport] = []
        for t in trades:
            if ctx.allowed_accounts is not None and t.account_id not in ctx.allowed_accounts:
                continue
            if not ctx.can_see_owner(t.strategy_id):
                continue
            out.append(t)
        return out

    async def resolve_order(
        self,
        ctx: CallerContext,
        order_uid: int,
        action: Literal["reject", "requery"],
        note: str,
    ) -> OrderSnapshot:
        if action == "reject":
            return self._app.oms.resolve_order_reject(ctx, order_uid, note)
        if action == "requery":
            order = self._app.oms.get_or_load(order_uid)
            if order is None:
                raise GatewayError(E_ORDER_NOT_FOUND, f"order {order_uid} not found")
            ctx.check_account(order.account_id)
            acct = self._app.router.get(order.account_id)
            with UnitOfWork(self._app.db) as uow:
                self._app.repo.insert_audit(
                    uow,
                    now_us=self._app.clock.now_us(),
                    actor=ctx.caller_id,
                    action="RESOLVE_ORDER",
                    target=str(order_uid),
                    detail={"action": "requery", "note": note},
                )
            await self._app.reconciler.reconcile(acct, "manual")
            fresh = self._app.oms.reload_order(order_uid)
            assert fresh is not None
            return fresh.snapshot()
        raise GatewayError(E_INVALID_PARAM, f"invalid resolve_order action: {action!r}")

    # ---- Accounts ----

    async def get_asset(
        self,
        ctx: CallerContext,
        account_id: str,
        max_age_ms: int = 1000,
    ) -> StockAsset | CreditAsset:
        ctx.check_account(account_id)
        acct = self._app.router.get(account_id)
        return await self._app.cache.get_asset(acct, max_age_ms=max_age_ms)

    async def get_positions(
        self,
        ctx: CallerContext,
        account_id: str,
        max_age_ms: int = 1000,
    ) -> list[Position]:
        ctx.check_account(account_id)
        acct = self._app.router.get(account_id)
        return await self._app.cache.get_positions(acct, max_age_ms=max_age_ms)

    async def get_debts(
        self,
        ctx: CallerContext,
        account_id: str,
        max_age_ms: int = 1000,
    ) -> list[CreditDebt]:
        ctx.check_account(account_id)
        acct = self._app.router.get(account_id)
        return await self._app.cache.get_debts(acct, max_age_ms=max_age_ms)

    def peek_asset(self, ctx: CallerContext, account_id: str, max_age_ms: int) -> StockAsset | CreditAsset | None:
        """Cache-only ``get_asset``: the value it would return without an Agent request, else ``None``."""
        ctx.check_account(account_id)
        return self._app.cache.peek_asset(self._app.router.get(account_id), max_age_ms)

    def peek_positions(self, ctx: CallerContext, account_id: str, max_age_ms: int) -> list[Position] | None:
        """Cache-only ``get_positions`` (``None`` = the call would query the Agent)."""
        ctx.check_account(account_id)
        return self._app.cache.peek_positions(self._app.router.get(account_id), max_age_ms)

    def peek_debts(self, ctx: CallerContext, account_id: str, max_age_ms: int) -> list[CreditDebt] | None:
        """Cache-only ``get_debts`` (``None`` = the call would query the Agent)."""
        ctx.check_account(account_id)
        return self._app.cache.peek_debts(self._app.router.get(account_id), max_age_ms)

    def debts_snapshot(self, ctx: CallerContext, account_id: str) -> tuple[list[CreditDebt], int] | None:
        """Last cached ``(debts, obs_us)`` regardless of TTL (``None`` = never fetched; STOCK = ``([], 0)``)."""
        ctx.check_account(account_id)
        return self._app.cache.debts_snapshot(self._app.router.get(account_id))

    async def reconcile(self, ctx: CallerContext, account_id: str) -> ReconResult:
        ctx.check_account(account_id)
        acct = self._app.router.get(account_id)
        with UnitOfWork(self._app.db) as uow:
            self._app.repo.insert_audit(
                uow,
                now_us=self._app.clock.now_us(),
                actor=ctx.caller_id,
                action="RECONCILE",
                target=account_id,
                detail={"trigger": "manual"},
            )
        return await self._app.reconciler.reconcile(acct, "manual")

    # ---- Account Events (seq) ----

    async def read_events(
        self,
        ctx: CallerContext,
        account_id: str,
        after_seq: int,
        limit: int = 500,
        owner: str | None = None,
    ) -> list[EventRecord]:
        ctx.check_account(account_id)  # before the existence check: unauthorized == unknown (D11)
        self._app.router.get(account_id)
        return self._app.bus.read_events(ctx, account_id, after_seq, limit=limit, owner=owner)

    async def stream_events(
        self,
        ctx: CallerContext,
        account_id: str,
        after_seq: int,
        *,
        maxsize: int = 10_000,
    ) -> AsyncIterator[EventRecord | StreamMarker]:
        ctx.check_account(account_id)
        self._app.router.get(account_id)
        sub = QueueEventSubscriber(f"sub-{uuid.uuid4().hex[:10]}", ctx, maxsize=maxsize)
        attach_task = asyncio.get_running_loop().create_task(self._app.bus.attach(sub, account_id, after_seq))
        try:
            while True:
                item = await sub.next_item()
                if item is None:
                    break
                yield item
        finally:
            self._app.bus.detach(sub, reason="closed")
            if not attach_task.done():
                attach_task.cancel()
            await asyncio.gather(attach_task, return_exceptions=True)

    # ---- Account Events: subscriber facade for the northbound hub (D13) ----

    def attach_event_subscriber_sync(
        self, ctx: CallerContext, sub: EventSubscriber, account_id: str, after_seq: int
    ) -> Literal["live", "replaying"]:
        """``check_account`` + ``EventBus.begin_attach`` with no await, so a hub can attach every session account
        in the same loop turn as ``hello_ack``. ``after_seq < 0``: live only (``replay_done{head}`` now);
        ``after_seq >= 0``: replay ``seq > after_seq`` (``resync{retention_low}`` first when below the bound).
        Epoch/cursor decisions (``resync{head+1}`` for stale epochs, ``N > head``, ``N == -2``) stay with the
        caller, using :meth:`event_cursor` and :attr:`seq_epoch`."""
        ctx.check_account(account_id)
        self._app.router.get(account_id)
        return self._app.bus.begin_attach(sub, account_id, after_seq)

    async def continue_event_replay(
        self,
        sub: EventSubscriber,
        account_id: str,
        *,
        max_batches: int | None = None,
        max_bytes: int | None = None,
        frame_size: Callable[[StoredEvent], int] | None = None,
    ) -> Literal["live", "replaying", "detached"]:
        """Replay batches for an attached ``"replaying"`` account (re-checks the retention bound before every
        batch, awaits ``sub.wait_capacity()`` after it). ``max_batches=1`` gives one round-robin step;
        ``max_bytes`` + ``frame_size`` enforce the pre-send per-batch byte budget."""
        return await self._app.bus.continue_replay(
            sub, account_id, max_batches=max_batches, max_bytes=max_bytes, frame_size=frame_size
        )

    def detach_event_subscriber(self, sub: EventSubscriber, reason: str = "closed") -> None:
        """Remove ``sub`` from every account and call ``sub.on_detach(reason)`` (on every call)."""
        self._app.bus.detach(sub, reason=reason)

    def event_cursor(self, account_id: str) -> EventCursor:
        """``(head, retention_low)`` of ``account_id`` read in one synchronous step (``(0, 1)`` when empty)."""
        return self._app.bus.cursor(account_id)

    def owner_head(self, account_id: str, owner_strategy_id: str | None) -> int:
        """Latest ``seq`` of ``owner_strategy_id`` on ``account_id`` (0 when none)."""
        return self._app.bus.owner_head(account_id, owner_strategy_id)

    # ---- Quotes (Level-1) ----

    async def subscribe_quotes(
        self,
        ctx: CallerContext,
        symbols: list[str],
        level: QuoteLevel = QuoteLevel.LEVEL_1,
        *,
        prefill: bool = True,
        rollback_failed: bool = False,
    ) -> SubscribeResult:
        """``prefill=False`` skips the background LVC prefill (the caller fetches ticks itself).

        ``rollback_failed=True`` (northbound) also releases the newly added symbols the source rejected per symbol,
        so ``subscribed`` and ``failed`` are disjoint; the default keeps them held (Workbench semantics, §9).
        """
        return await self._app.quotes.subscribe(
            ctx, symbols, level=level, prefill=prefill, rollback_failed=rollback_failed
        )

    async def unsubscribe_quotes(
        self,
        ctx: CallerContext,
        symbols: list[str],
        level: QuoteLevel = QuoteLevel.LEVEL_1,
    ) -> list[str]:
        """Local release only; the linger-expiry upstream unsubscribe runs later in the Ticker and never fails this."""
        return await self._app.quotes.unsubscribe(ctx, symbols, level=level)

    def release_quote_caller(self, ctx: CallerContext) -> list[str]:
        """Synchronously release every quote symbol held by ``ctx.caller_id`` (subscribed or still in flight).

        Local only (linger / pending unsubscribe as for ``unsubscribe_quotes``); in-flight shared upstream subscribes
        are not cancelled. Returns the released symbols.
        """
        return self._app.quotes.release_caller(ctx.caller_id)

    async def release_quotes_now(
        self,
        ctx: CallerContext,
        symbols: list[str],
        level: QuoteLevel = QuoteLevel.LEVEL_1,
    ) -> ReleaseResult:
        """Unsubscribe ``ctx`` skipping the linger debounce; symbols other callers still hold stay subscribed.

        ``deferred`` lists unowned symbols that could not be released upstream for lack of a ready quote source.
        """
        return await self._app.quotes.release_now(ctx, symbols, level=level)

    def quote_source_status(self) -> QuoteSourceStatus:
        cfg = self._app.config.quotes
        return QuoteSourceStatus(
            active_agent_id=self._app.quotes.peek_source_agent(),
            source_agents=list(cfg.source_agents),
            sub_mode=cfg.sub_mode,
        )

    def attach_quote_sink(self, ctx: CallerContext, sink: QuoteSink, *, push_only: bool = False) -> None:
        """Attach a QuoteSink to the LVC fan-out; ``push_only`` skips rows written by pulled refreshes."""
        self._app.quotes.add_sink(sink, push_only=push_only)

    def detach_quote_sink(self, sink: QuoteSink) -> None:
        self._app.quotes.remove_sink(sink)

    async def get_snapshot(
        self,
        ctx: CallerContext,
        symbols: list[str],
        level: QuoteLevel = QuoteLevel.LEVEL_1,
        fallback: bool = False,
    ) -> dict[str, SnapshotEntry]:
        return await self._app.quotes.get_snapshot(symbols, level=level, fallback=fallback)

    def stream_quotes(
        self,
        ctx: CallerContext,
        symbols: list[str],
        level: QuoteLevel = QuoteLevel.LEVEL_1,
    ) -> AsyncIterator[QuoteSnapshot]:
        return self._app.quotes.stream_quotes(ctx, symbols, level=level)

    async def get_instrument_detail(
        self,
        ctx: CallerContext,
        symbol: str,
        max_age_s: int = 3600,
    ) -> InstrumentDetail:
        return await self._app.quotes.get_instrument_detail(symbol, max_age_s=max_age_s)

    async def get_market_data(self, ctx: CallerContext, q: MarketDataQuery) -> MarketDataResult:
        return await self._app.quotes.get_market_data(q)

    # ---- Reference Data, Active Ticks & Downloads (§5.3.7) ----

    def agent_caps(self, ctx: CallerContext, agent_id: str | None = None) -> list[str]:
        aid = agent_id
        if aid is None:
            aid = self._app.quotes._select_source_agent()
            if aid is None:
                return []
        elif aid not in self._app.config.agents:
            raise GatewayError(E_NOT_FOUND, f"unknown agent_id: {aid}")
        return sorted(self._app.agents.agent_caps(aid))

    async def fetch_ticks(self, ctx: CallerContext, symbols: list[str]) -> dict[str, QuoteSnapshot]:
        return await self._app.quotes.fetch_ticks(symbols)

    async def get_etf_valuations(self, ctx: CallerContext, symbols: list[str]) -> dict[str, EtfValuation]:
        return await self._app.refdata.etf_valuations(symbols)

    async def get_etf_iopv(self, ctx: CallerContext, symbol: str) -> EtfValuation:
        return await self._app.refdata.etf_valuation_single(symbol)

    async def get_etf_info(self, ctx: CallerContext, symbol: str, *, include_stocks: bool = False) -> EtfInfo:
        return await self._app.refdata.etf_info(symbol, include_stocks=include_stocks)

    def peek_etf_info(self, ctx: CallerContext, symbol: str) -> EtfInfo | None:
        """Cache-only ``get_etf_info(include_stocks=False)``: the intraday-cached value, else ``None``."""
        return self._app.refdata.peek_etf_info(symbol)

    async def list_sectors(self, ctx: CallerContext, category: str = "") -> list[str]:
        return await self._app.refdata.sectors(category)

    async def get_sector_symbols(self, ctx: CallerContext, sector: str) -> list[str]:
        return await self._app.refdata.sector_symbols(sector)

    async def get_divid_factors(
        self,
        ctx: CallerContext,
        symbol: str,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> list[DividendFactor]:
        return await self._app.refdata.divid_factors(symbol, start=start_date, end=end_date)

    async def get_trading_dates(
        self,
        ctx: CallerContext,
        market: str,
        start_date: str,
        end_date: str,
    ) -> list[str]:
        return await self._app.refdata.trading_dates(market, start_date, end_date)

    async def get_bond_info(self, ctx: CallerContext, symbol: str) -> BondDetail:
        return await self._app.refdata.bond_info(symbol)

    @staticmethod
    def _to_download_job(agent_id: str, raw: dict[str, Any]) -> DownloadJob:
        dto = msgspec.convert(raw, DownloadJobDTO, strict=False)
        failed_norm = [[str(x) for x in entry] for entry in dto.failed]
        return DownloadJob(
            job_id=dto.job_id,
            agent_id=agent_id,
            state=dto.state,
            total=dto.total,
            done=dto.done,
            failed=failed_norm,
            queued_us=dto.queued_us,
            started_us=dto.started_us,
            finished_us=dto.finished_us,
        )

    async def download_history_data(
        self,
        ctx: CallerContext,
        symbols: list[str],
        period: str,
        start_date: str,
        end_date: str = "",
        *,
        agent_id: str | None = None,
        wait_s: float = 0.0,
    ) -> DownloadJob:
        if agent_id is not None:
            if agent_id not in self._app.config.agents:
                raise GatewayError(E_NOT_FOUND, f"unknown agent_id: {agent_id}")
            target_agent = agent_id
        else:
            target_agent = self._app.quotes.require_source_agent()

        raw = await self._app.agents.call_agent(
            target_agent,
            "download_history_data",
            {
                "symbols": list(symbols),
                "period": period,
                "start_date": start_date,
                "end_date": end_date,
            },
        )
        job = self._to_download_job(target_agent, raw)
        if wait_s <= 0 or job.state in _DOWNLOAD_TERMINAL_STATES:
            return job

        deadline = self._app.clock.mono() + float(wait_s)
        while True:
            rem = deadline - self._app.clock.mono()
            if rem <= 0:
                return job
            await asyncio.sleep(min(0.5, rem))
            job = await self.download_status(ctx, target_agent, job.job_id)
            if job.state in _DOWNLOAD_TERMINAL_STATES:
                return job

    async def download_status(self, ctx: CallerContext, agent_id: str, job_id: str) -> DownloadJob:
        if agent_id not in self._app.config.agents:
            raise GatewayError(E_NOT_FOUND, f"unknown agent_id: {agent_id}")
        raw = await self._app.agents.call_agent(agent_id, "download_status", {"job_id": job_id})
        return self._to_download_job(agent_id, raw)

    # ---- Risk & Ops ----

    async def pause(
        self,
        ctx: CallerContext,
        scope: str,
        scope_id: str,
        reason: str,
        cancel_open: bool = False,
        *,
        request_id: str | None = None,
    ) -> None:
        eff_id = "*" if scope == "GLOBAL" else scope_id
        req_id = request_id or f"pause:{scope}:{eff_id}:{uuid.uuid4().hex[:10]}"
        j_params = {"scope": scope, "scope_id": eff_id, "reason": reason, "cancel_open": cancel_open}
        if (self._lookup_alloc_request_replay(req_id, "pause", j_params)) is not None:
            return
        self._journal_intent(request_id=req_id, op="pause", actor=ctx.caller_id, params=j_params)
        now_us = self._app.clock.now_us()
        try:
            with UnitOfWork(self._app.db) as uow:
                row = self._app.risk.set_switch(
                    uow,
                    scope=scope,
                    scope_id=scope_id,
                    paused=True,
                    reason=reason,
                    actor=ctx.caller_id,
                )
                self._app.strategy_registry.record_alloc_request_in_uow(
                    uow,
                    request_id=req_id,
                    op="pause",
                    params=j_params,
                    result={"scope": row.scope, "scope_id": row.scope_id, "paused": True, "reason": reason},
                    actor=ctx.caller_id,
                    now_us=now_us,
                )
                self._app.repo.insert_audit(
                    uow,
                    now_us=now_us,
                    actor=ctx.caller_id,
                    action="RISK_PAUSE",
                    target=f"{row.scope}:{row.scope_id}",
                    detail={"reason": reason, "cancel_open": cancel_open, "request_id": req_id},
                )
        except Exception as exc:
            self._journal_outcome(request_id=req_id, op="pause", phase="aborted", actor=ctx.caller_id, error=str(exc))
            raise
        self._journal_outcome(
            request_id=req_id,
            op="pause",
            phase="committed",
            actor=ctx.caller_id,
            result={"scope": scope, "scope_id": eff_id, "paused": True, "reason": reason},
        )
        if cancel_open:
            acc_filter = scope_id if scope == "ACCOUNT" else None
            strat_filter = scope_id if scope == "STRATEGY" else None
            self._app.oms.cancel_all(ctx, account_id=acc_filter, strategy_id=strat_filter, source="KILL")

    async def resume(
        self,
        ctx: CallerContext,
        scope: str,
        scope_id: str,
        *,
        request_id: str | None = None,
    ) -> None:
        if scope == "GLOBAL" and self._app.restore.is_restore_pending():
            raise GatewayError(
                E_CONFLICT,
                "cannot resume GLOBAL while restore_pending lock is active",
                data={"reason": "restore_pending"},
            )
        eff_id = "*" if scope == "GLOBAL" else scope_id
        req_id = request_id or f"resume:{scope}:{eff_id}:{uuid.uuid4().hex[:10]}"
        j_params = {"scope": scope, "scope_id": eff_id}
        if (self._lookup_alloc_request_replay(req_id, "resume", j_params)) is not None:
            return
        self._journal_intent(request_id=req_id, op="resume", actor=ctx.caller_id, params=j_params)
        now_us = self._app.clock.now_us()
        try:
            with UnitOfWork(self._app.db) as uow:
                row = self._app.risk.set_switch(
                    uow,
                    scope=scope,
                    scope_id=scope_id,
                    paused=False,
                    reason=None,
                    actor=ctx.caller_id,
                )
                self._app.strategy_registry.record_alloc_request_in_uow(
                    uow,
                    request_id=req_id,
                    op="resume",
                    params=j_params,
                    result={"scope": row.scope, "scope_id": row.scope_id, "paused": False},
                    actor=ctx.caller_id,
                    now_us=now_us,
                )
                self._app.repo.insert_audit(
                    uow,
                    now_us=now_us,
                    actor=ctx.caller_id,
                    action="RISK_RESUME",
                    target=f"{row.scope}:{row.scope_id}",
                    detail={"request_id": req_id},
                )
        except Exception as exc:
            self._journal_outcome(request_id=req_id, op="resume", phase="aborted", actor=ctx.caller_id, error=str(exc))
            raise
        self._journal_outcome(
            request_id=req_id,
            op="resume",
            phase="committed",
            actor=ctx.caller_id,
            result={"scope": scope, "scope_id": eff_id, "paused": False},
        )

    def risk_status(self, ctx: CallerContext) -> RiskStatus:
        return RiskStatus(
            switches=list(self._app.risk.switches.values()),
            accumulators=dict(self._app.risk.state),
            safe_mode=self._app.db.safe_mode,
        )

    def agents_status(self) -> list[AgentStatus]:
        return self._app.agents.agents_status()

    def accounts_overview(self, ctx: CallerContext) -> list[AccountInfo]:
        out: list[AccountInfo] = []
        for acct in sorted(self._app.router.all_accounts(), key=lambda a: a.account_id):
            if ctx.allowed_accounts is not None and acct.account_id not in ctx.allowed_accounts:
                continue
            out.append(
                AccountInfo(
                    account_id=acct.account_id,
                    agent_id=acct.agent_id,
                    provider=acct.provider,
                    account_type=acct.account_type,
                    broker_account_id=acct.broker_account_id,
                    readiness=self._app.agents.account_state(acct.account_id),
                )
            )
        return out

    def now_us(self) -> int:
        return self._app.clock.now_us()

    async def diag_rpc(
        self,
        ctx: CallerContext,
        method: str,
        *,
        agent_id: str | None = None,
        account_id: str | None = None,
        params: dict[str, Any] | None = None,
        timeout_s: float | None = None,
    ) -> DiagRpcResult:
        """Read-only diagnostic RPC directly targeting an Agent/Account without audit or state mutation."""
        if ctx.caller_kind == "strategy":
            raise GatewayError(E_FORBIDDEN, f"caller {ctx.caller_id} is not allowed to invoke diag_rpc")
        if method not in DIAG_RPC_METHODS:
            raise GatewayError(E_METHOD_NOT_FOUND, f"diagnostic RPC method not allowed: {method!r}")
        if method in _DIAG_ACCOUNT_SCOPED:
            if not account_id:
                raise GatewayError(E_INVALID_PARAM, f"method {method!r} requires account_id")
            ctx.check_account(account_id)
            acct = self._app.router.get(account_id)
            if agent_id is not None and acct.agent_id != agent_id:
                raise GatewayError(E_INVALID_PARAM, f"account {account_id} does not belong to agent {agent_id}")
            payload = await self._app.agents.call_account(
                acct,
                method,
                dict(params) if params else {},
                timeout_s=timeout_s,
            )
            return DiagRpcResult(
                agent_id=acct.agent_id,
                account_id=acct.account_id,
                method=method,
                payload=payload,
            )
        if not agent_id:
            raise GatewayError(E_INVALID_PARAM, f"method {method!r} requires agent_id")
        if agent_id not in self._app.config.agents:
            raise GatewayError(E_NOT_FOUND, f"unknown agent_id: {agent_id}")
        payload = await self._app.agents.call_agent(
            agent_id,
            method,
            dict(params) if params else {},
            timeout_s=timeout_s,
        )
        return DiagRpcResult(
            agent_id=agent_id,
            account_id=None,
            method=method,
            payload=payload,
        )

    def account_status_changes(self) -> AsyncIterator[AccountStatusEvent]:
        return self._app.agents.account_status_changes()

    # ---- Account Discovery & Mapping Approval (Issue #40) ----

    @staticmethod
    def _require_admin_caller(ctx: CallerContext) -> None:
        if ctx.caller_kind == "strategy":
            raise GatewayError(E_FORBIDDEN, f"caller {ctx.caller_id} is not allowed to access account discovery")

    @staticmethod
    def _require_catalog_reader(ctx: CallerContext) -> None:
        if ctx.caller_kind == "strategy" and not ctx.can_read_account_catalog:
            raise GatewayError(E_FORBIDDEN, f"caller {ctx.caller_id} is not allowed to read account catalog")

    def account_discovery_overview(
        self,
        ctx: CallerContext,
        *,
        status: str = "pending",
        agent_id: str | None = None,
    ) -> DiscoveryOverview:
        self._require_catalog_reader(ctx)
        return self._app.account_discovery.overview(status=status, agent_id=agent_id)

    def get_discovered_account(self, ctx: CallerContext, discovery_id: int) -> DiscoveredAccountDetail:
        self._require_admin_caller(ctx)
        return self._app.account_discovery.detail(discovery_id)

    async def approve_discovered_account(self, ctx: CallerContext, cmd: ApproveDiscoveredCmd) -> ApproveResult:
        self._require_admin_caller(ctx)
        return await self._app.account_discovery.approve(ctx, cmd)

    async def ignore_discovered_account(self, ctx: CallerContext, cmd: DiscoveryDecisionCmd) -> DiscoveredAccountInfo:
        self._require_admin_caller(ctx)
        return await self._app.account_discovery.ignore(ctx, cmd)

    async def unignore_discovered_account(
        self, ctx: CallerContext, cmd: DiscoveryDecisionCmd
    ) -> DiscoveredAccountInfo:
        self._require_admin_caller(ctx)
        return await self._app.account_discovery.unignore(ctx, cmd)

    def list_account_mappings(self, ctx: CallerContext) -> list[AccountMappingInfo]:
        self._require_catalog_reader(ctx)
        return self._app.account_discovery.mappings()

    async def modify_account_mapping(self, ctx: CallerContext, cmd: ModifyMappingCmd) -> AccountMappingInfo:
        self._require_admin_caller(ctx)
        return await self._app.account_discovery.modify(ctx, cmd)

    async def revoke_account_mapping(self, ctx: CallerContext, cmd: RevokeMappingCmd) -> AccountMappingInfo:
        self._require_admin_caller(ctx)
        return await self._app.account_discovery.revoke(ctx, cmd)

    def account_mapping_audit(
        self,
        ctx: CallerContext,
        *,
        target: str | None = None,
        limit: int = 100,
    ) -> list[AuditEntry]:
        self._require_admin_caller(ctx)
        return self._app.account_discovery.audit(target=target, limit=limit)

    def emit_alert(
        self,
        code: str,
        *,
        level: str = "WARNING",
        msg: str = "",
        data: dict[str, Any] | None = None,
    ) -> None:
        """Emit an operational alert into the AlertSink (log line + `health().recent_alerts` ring buffer).

        `msg` and `data` are recursively redacted (Agent/strategy/proxy secrets and derived keys) before storage
        (D22); callers still pass only fixed text, identifiers, counts and reason codes.
        """
        self._app.alerts.emit(code, level=level, msg=msg, data=data)

    def health(self) -> Health:
        statuses = self._app.agents.agents_status()
        connected = sum(1 for a in statuses if a.connected)
        unknown = sum(1 for o in self._app.oms.orders.values() if o.state is OrderState.UNKNOWN)
        return Health(
            ok=not self._app.db.safe_mode,
            safe_mode=self._app.db.safe_mode,
            safe_mode_reason=self._app.db.safe_mode_reason,
            db_uuid=self._app.db_uuid,
            node_id=self._app.config.node_id,
            bound_addresses=self._app.bound_addresses,
            agents_connected=connected,
            agents_total=len(statuses),
            unknown_orders=unknown,
            recent_alerts=self._app.alerts.recent(100),
        )

    def metrics_snapshot(self) -> dict[str, float]:
        m: dict[str, float] = {}
        # Orders by state
        state_counts: dict[str, int] = {}
        for o in self._app.oms.orders.values():
            st = o.state.value
            state_counts[st] = state_counts.get(st, 0) + 1
        for st, cnt in state_counts.items():
            m[f"orders_total{{state={st}}}"] = float(cnt)
        m["unknown_orders"] = float(state_counts.get(OrderState.UNKNOWN.value, 0))

        # SQLite commit latency
        commits = self._app.db.commit_durations_us
        if commits:
            s_c = sorted(commits)
            m["sqlite_commit_us_p50"] = float(s_c[len(s_c) // 2])
            m["sqlite_commit_us_p99"] = float(s_c[min(len(s_c) - 1, int(len(s_c) * 0.99))])
        else:
            m["sqlite_commit_us_p50"] = 0.0
            m["sqlite_commit_us_p99"] = 0.0

        # Place latency
        plats = self._app.oms.place_latency_us
        if plats:
            s_p = sorted(plats)
            m["order_latency_us_p50"] = float(s_p[len(s_p) // 2])
            m["order_latency_us_p99"] = float(s_p[min(len(s_p) - 1, int(len(s_p) * 0.99))])

        # Agent link & transport metrics
        hi_backlog = 0
        coalesced = 0
        lo_evicted = 0
        for aid in self._app.config.agents:
            link = self._app.agents.current_link(aid)
            if link is not None:
                st_s = link.session.stats()
                hi_backlog += st_s.hi_backlog_bytes
                coalesced += st_s.coalesced_total
                lo_evicted += st_s.lo_evicted_total
                if link.latest_hb is not None:
                    m[f"agent_gil_lag_ms{{agent_id={aid}}}"] = float(link.latest_hb.gil_lag_p99_ms)
                    m[f"agent_retx_len{{agent_id={aid}}}"] = float(link.latest_hb.retx_len)
                for meth, tcnt in link.rpc.timeouts_by_method.items():
                    key = f"rpc_timeouts_total{{method={meth}}}"
                    m[key] = m.get(key, 0.0) + float(tcnt)

        m["agent_link_hi_backlog_bytes"] = float(hi_backlog)
        m["quotes_coalesced_total"] = float(coalesced)
        m["lo_evicted_total"] = float(lo_evicted)
        m["recon_changed_items"] = float(self._app.reconciler.last_changed_items)
        for (trig, res), cnt in self._app.reconciler.runs_total.items():
            m[f"recon_runs_total{{trigger={trig},result={res}}}"] = float(cnt)
        for reason, cnt in self._app.limiter.rejected_counts.items():
            m[f"conn_rejected_total{{reason={reason}}}"] = float(cnt)
        return m
