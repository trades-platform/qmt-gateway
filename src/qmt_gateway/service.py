"""GatewayService: Phase 1 Python async service facade (Management & Access Layer, §10)."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, replace
from typing import Any, Literal

from qmt_gateway.app import GatewayApp
from qmt_gateway.clock import Clock
from qmt_gateway.config import GatewayConfig, YamlStrategiesImportPlan
from qmt_gateway.core.strategy_registry import (
    DEFAULT_FEE_TIERS,
    AllocAccountSnapshot,
    AllocConfig,
    ConfigGeneration as ConfigGeneration,
    FeeSchedule,
    PublishedStrategy as PublishedStrategy,
    StrategyInitialAllocation,
    StrategyInitialHolding,
    StrategyRegistry as StrategyRegistry,
    StrategyRevConfig,
    StrategySnapshot,
    archive_request_params,
    canonical_holding_symbol,
    canonical_json,
    normalize_display_name,
    retire_request_params,
    validate_exit_request,
    normalize_fee_tiers,
    reject_exclusive_accounts,
)
from qmt_gateway.storage.db import DbLifecycleLock, UnitOfWork
from qmt_gateway.constants import (
    E_ACCOUNT_NOT_READY,
    E_CONFLICT,
    E_FORBIDDEN,
    E_INTERNAL,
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
    BudgetView,
    PhysicalSnapshot,
    config_r_min_bp,
    credit_budget_tolerance_e4,
    derive_budget,
    judge_credit_budget,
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
from qmt_gateway.core.pnl_service import check_day
from qmt_gateway.core.live_preflight import daily_actions_limited, effective_session_guard, self_trade_guarded
from qmt_gateway.core.ops_journal import OpsJournal as OpsJournal, OpsJournalError
from qmt_gateway.core.strategy_logs import LogDirection, LogStream
from qmt_gateway.core.strategy_procs import (
    StopReport as StopReport,
    StrategyCheckResult,
    StrategyProcessManager as StrategyProcessManager,
    StrategyProcView as StrategyProcView,
)
from qmt_gateway.core.system_settings import (
    SECTION_TICKFLOW_FALLBACK,
    SystemSettingsStore as SystemSettingsStore,
    TickflowFallbackSettings,
    mask_api_key,
    redaction_forms,
)
from qmt_gateway.core.takeover import (
    TakeoverConfirmRequest as TakeoverConfirmRequest,
    TakeoverConfirmResult as TakeoverConfirmResult,
    TakeoverDeadlineView as TakeoverDeadlineView,
    TakeoverRegistry as TakeoverRegistry,
    UnresolvedIntentItem as UnresolvedIntentItem,
)
from qmt_gateway.core.worker_identity import WorkerIdentities as WorkerIdentities
from qmt_gateway.core.worker_manager import WorkerManager
from qmt_gateway.core.quote_fallback import FallbackStatus as FallbackStatus, LatencyRun as LatencyRun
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
from qmt_gateway.domain.enums import AccountReadiness, AccountType, FeeClass, OrderState, QuoteLevel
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
from qmt_gateway.domain.symbols import normalize_symbol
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


def _performance_groups(status: Mapping[str, str | None]) -> dict[str, list[str]]:
    """Members of the built-in groups, from the status group of every strategy."""
    return {
        "running": [sid for sid, s in status.items() if s == "running"],
        "active": [sid for sid, s in status.items() if s is not None],
        "all": list(status),
    }


def _strategy_page(sid: str, day: str | None, rows: Sequence[Any], *, limit: int, offset: int) -> dict[str, Any]:
    """One page; ``rows`` holds one extra row when there are more."""
    return {
        "sid": sid,
        "trading_day": day,
        "items": list(rows[:limit]),
        "limit": limit,
        "offset": offset,
        "has_more": len(rows) > limit,
    }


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
        lifecycle_lock: DbLifecycleLock | None = None,
        yaml_import_plan: YamlStrategiesImportPlan | None = None,
        extra_principal_secrets: Iterable[str] = (),
    ) -> GatewayService:
        app = GatewayApp(
            config,
            clock=clock,
            allow_account_remap=allow_account_remap,
            auth_fail_delay_range=auth_fail_delay_range,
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
    def system_settings(self) -> SystemSettingsStore:
        return self._app.system_settings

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

    @property
    def workers(self) -> WorkerManager:
        return self._app.workers

    @property
    def worker_identities(self) -> WorkerIdentities:
        """Northbound identities of the background workers running now."""
        return self._app.worker_identities

    def in_order_hours(self) -> bool:
        """Whether orders may be placed at this time; a day the calendar does not know counts as open."""
        now = self._app.clock.now_dt()
        calendar = self._app.calendar
        return calendar.is_in_order_window(now) and calendar.is_trading_day(now.strftime("%Y%m%d")) is not False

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

    def strategy_preflight(self, sid: str, *, rev: int | None = None) -> dict[str, Any]:
        """Read-only: what would keep ``sid`` from starting at ``rev`` (default: the revision "start" would use)."""
        return self._app.spm.preflight(sid, rev=rev)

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
        day: str | None = None,
    ) -> dict[str, Any]:
        page = await self._app.strategy_logs.read_logs(
            sid,
            stream=stream,
            cursor=cursor,
            direction=direction,
            limit=limit,
            level=level,
            day=day,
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
            "notices": self._app.workers.shutdown_notices(),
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
            "runner_enabled": self._app.strategy_runner.enabled,
            "runner_disabled_reason": self._app.strategy_runner.reason,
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

    def strategies_pnl(self) -> dict[str, Any]:
        return self._app.pnl.overview()

    def _strategy_status_group(self, sid: str) -> str | None:
        """Problem, running or idle; None once archived. Being paused by risk control does not change the group."""
        snap = self._app.strategy_registry.generation.strategies[sid]
        if snap.state == "ARCHIVED":
            return None
        proc = self._app.spm.view(sid).state
        if snap.invalid_reason is not None or proc in ("FAILED", "BACKOFF"):
            return "problem"
        cfg = snap.effective_config or snap.current_config
        managed = cfg is not None and cfg.kind == "managed"
        if proc in ("RUNNING", "STARTING", "STOPPING", "RESTART_WAIT") or (
            not managed and self._app.takeover.has_active_session(sid)
        ):
            return "running"
        return "idle"

    def _strategy_status_groups(self) -> dict[str, str | None]:
        return {sid: self._strategy_status_group(sid) for sid in self._app.strategy_registry.generation.strategies}

    def strategies_performance(self, *, window: str = "all", sids: Sequence[str] | None = None) -> dict[str, Any]:
        """Returns of every strategy and of the current members of each group; ``sids`` must be registered."""
        status = self._strategy_status_groups()
        groups = _performance_groups(status)
        out = self._app.pnl.performance(
            window=window,
            groups=groups,
            selected=sids,
            not_running=[sid for sid in groups["active"] if status[sid] != "running"],
        )
        for item in out["items"]:
            item["status_group"] = status[item["sid"]]
        return out

    def strategies_performance_history(
        self,
        *,
        sid: str | None = None,
        group: str | None = None,
        sids: Sequence[str] | None = None,
        period: str = "day",
        from_day: str | None = None,
        to_day: str | None = None,
        page_to: str | None = None,
        basis: str | None = None,
        account_id: str | None = None,
    ) -> dict[str, Any]:
        """Look back at one strategy, at the current members of a group, or at the registered strategies ``sids``."""
        kind: Literal["strategy", "group"] = "group"
        if sid is not None:
            kind, key, members = "strategy", sid, [sid]
        elif group is not None:
            groups = _performance_groups(self._strategy_status_groups())
            if group not in groups:
                raise GatewayError(E_INVALID_PARAM, f"group must be one of {tuple(groups)}", data={"field": "group"})
            key, members = group, groups[group]
        else:
            key, members = "selected", list(sids or ())
        return self._app.pnl.history(
            kind=kind,
            key=key,
            members=members,
            period=period,
            from_day=from_day,
            to_day=to_day,
            page_to=page_to,
            basis=basis,
            account_id=account_id,
        )

    def strategy_pnl_daily(
        self,
        sid: str,
        *,
        from_day: str | None = None,
        to_day: str | None = None,
        account_id: str | None = None,
    ) -> dict[str, Any]:
        return self._app.pnl.daily(sid, from_day=from_day, to_day=to_day, account_id=account_id)

    def _known_strategy(self, sid: str) -> None:
        if sid not in self._app.strategy_registry.generation.strategies:
            raise GatewayError(E_NOT_FOUND, f"strategy {sid!r} not found")

    async def strategy_orders(
        self,
        ctx: CallerContext,
        sid: str,
        *,
        trading_day: str | None = None,
        active_only: bool = False,
        account_id: str | None = None,
        limit: int = 200,
        offset: int = 0,
    ) -> dict[str, Any]:
        """Orders of one strategy, newest first; ``trading_day`` defaults to today.

        ``active_only`` without a day covers every day, so an order left open earlier is never hidden. It reads the
        in-memory book: finding open orders in SQL would walk the strategy's whole history on every poll.
        """
        self._known_strategy(sid)
        day = check_day(trading_day, "trading_day")
        if active_only:
            rows = [
                o.snapshot()
                for o in self._app.oms.open_orders_of(sid)
                if (day is None or o.trading_day == day) and (account_id is None or o.account_id == account_id)
            ][offset : offset + limit + 1]
        else:
            day = day or self._app.clock.trading_day()
            rows = await self.query_orders(
                ctx,
                OrderQuery(account_id=account_id, strategy_id=sid, trading_day=day, limit=limit + 1, offset=offset),
            )
        return _strategy_page(sid, day, rows, limit=limit, offset=offset)

    async def strategy_trades(
        self,
        ctx: CallerContext,
        sid: str,
        *,
        trading_day: str | None = None,
        account_id: str | None = None,
        limit: int = 200,
        offset: int = 0,
    ) -> dict[str, Any]:
        """Trades of one strategy on one day (default today), newest first."""
        self._known_strategy(sid)
        day = check_day(trading_day, "trading_day") or self._app.clock.trading_day()
        if account_id is None and ctx.allowed_accounts is None:
            # Trades are indexed by account and day. Without accounts SQLite walks every order the strategy ever
            # placed. The table keeps removed accounts, so naming them all hides nothing.
            rows = self._app.db.conn.execute("SELECT account_id FROM accounts")
            ctx = replace(ctx, allowed_accounts=frozenset(str(r[0]) for r in rows))
        trades = await self.query_trades(
            ctx, TradeQuery(account_id=account_id, strategy_id=sid, trading_day=day, limit=limit + 1, offset=offset)
        )
        return _strategy_page(sid, day, trades, limit=limit, offset=offset)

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
        reject_exclusive_accounts(raw_cfg)
        d = dict(raw_cfg)
        d.setdefault("schema", 1)
        try:
            return StrategyRevConfig.from_json(canonical_json(d))
        except Exception as exc:
            raise GatewayError(E_INVALID_PARAM, f"invalid strategy config: {exc}") from exc

    async def describe_strategy_entries(self) -> dict[str, Any]:
        return await self._app.spm.describe_entries()

    @staticmethod
    def _parse_strategy_initial_allocations(raw_allocs: Any) -> list[StrategyInitialAllocation]:
        if not raw_allocs:
            return []
        if not isinstance(raw_allocs, list):
            raise GatewayError(
                E_INVALID_PARAM, "initial_allocations must be a list", data={"field": "initial_allocations"}
            )
        out: list[StrategyInitialAllocation] = []
        seen_accs: set[str] = set()
        for item in raw_allocs:
            if not isinstance(item, Mapping):
                raise GatewayError(
                    E_INVALID_PARAM,
                    "each initial_allocations item must be an object",
                    data={"field": "initial_allocations"},
                )
            acc = str(item.get("account_id") or "").strip()
            if not acc or acc in seen_accs:
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"invalid or duplicate initial_allocations account_id: {acc!r}",
                    data={"field": "initial_allocations"},
                )
            seen_accs.add(acc)
            raw_cash = item.get("cash_e4", 0)
            if isinstance(raw_cash, bool) or not isinstance(raw_cash, int) or raw_cash < 0:
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"cash_e4 for {acc} must be a non-negative integer",
                    data={"field": "initial_allocations", "account_id": acc},
                )
            raw_h = item.get("holdings") or []
            if not isinstance(raw_h, list):
                raise GatewayError(
                    E_INVALID_PARAM,
                    "initial_allocations holdings must be a list",
                    data={"field": "initial_allocations.holdings", "account_id": acc},
                )
            holdings: list[StrategyInitialHolding] = []
            seen_syms: set[str] = set()
            for h in raw_h:
                if not isinstance(h, Mapping):
                    raise GatewayError(
                        E_INVALID_PARAM,
                        "each holding must be an object",
                        data={"field": "initial_allocations.holdings", "account_id": acc},
                    )
                sym = canonical_holding_symbol(h.get("symbol"), acc)
                if sym in seen_syms:
                    raise GatewayError(
                        E_INVALID_PARAM,
                        f"duplicate holding symbol: {sym!r}",
                        data={"field": "initial_allocations.holdings", "account_id": acc},
                    )
                raw_qty = h.get("qty", 0)
                raw_sell = h.get("sellable_qty", raw_qty)
                if (
                    isinstance(raw_qty, bool)
                    or not isinstance(raw_qty, int)
                    or isinstance(raw_sell, bool)
                    or not isinstance(raw_sell, int)
                    or raw_qty <= 0
                    or raw_sell < 0
                    or raw_sell > raw_qty
                ):
                    raise GatewayError(
                        E_INVALID_PARAM,
                        f"invalid holding quantities for {acc}/{sym}: qty={raw_qty}, sellable={raw_sell}",
                        data={"field": "initial_allocations.holdings", "account_id": acc},
                    )
                raw_cost = h.get("cost_e4")
                cost_e4: int | None
                if raw_cost is None:
                    cost_e4 = None
                elif isinstance(raw_cost, bool) or not isinstance(raw_cost, int) or raw_cost < 0:
                    raise GatewayError(
                        E_INVALID_PARAM,
                        f"invalid holding cost_e4 for {acc}/{sym}",
                        data={"field": "initial_allocations.holdings", "account_id": acc},
                    )
                else:
                    cost_e4 = raw_cost
                seen_syms.add(sym)
                holdings.append(
                    StrategyInitialHolding(symbol=sym, qty=raw_qty, sellable_qty=raw_sell, cost_e4=cost_e4)
                )
            out.append(StrategyInitialAllocation(account_id=acc, cash_e4=raw_cash, holdings=tuple(holdings)))
        return out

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
        initial_allocations: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        from qmt_gateway.core.allocation import AllocMemberHoldingInit, AllocMemberInit, run_alloc_precheck
        from qmt_gateway.core.credit_snapshot import DEFAULT_R_MIN_BP

        rev_cfg = self._parse_rev_cfg(config)
        norm_name = normalize_display_name(display_name)
        alloc_inits = self._parse_strategy_initial_allocations(initial_allocations)
        j_params: dict[str, Any] = {
            "sid": sid,
            "display_name": norm_name,
            "config": rev_cfg.to_dict(),
            "publish": publish,
        }
        if alloc_inits:
            j_params["initial_allocations"] = [a.to_dict() for a in alloc_inits]
        # B9-03 (§8.1 step 1): check DB idempotency BEFORE writing ops-journal intent!
        if (replay := self._lookup_alloc_request_replay(request_id, "create_strategy", j_params)) is not None:
            return replay
        # Validate entry & params off-loop before opening DB transaction (§9.8)
        await self._app.spm.check_strategy_config(sid, rev_cfg)

        phys_snapshots: dict[str, Any] = {}
        credit_snapshots: dict[str, Any] = {}
        gen = self._app.strategy_registry.generation
        for alloc in alloc_inits:
            acc = alloc.account_id
            if acc not in rev_cfg.allowed_accounts:
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"initial_allocations account_id {acc!r} must be in allowed_accounts",
                    data={"field": "initial_allocations", "account_id": acc},
                )
            aa = gen.alloc_accounts.get(acc)
            if aa is None or aa.state != "ACTIVE":
                raise GatewayError(
                    E_CONFLICT,
                    f"account {acc} is not an ACTIVE shared account",
                    data={"reason": "account_not_active_shared", "account_id": acc},
                )
            if alloc.cash_e4 > 0 or alloc.holdings:
                max_age_us = aa.config.snapshot_max_age_s * 1_000_000
                if not self._app.cache.has_complete_snapshot(acc, max_age_us=max_age_us):
                    raise GatewayError(
                        E_CONFLICT,
                        f"fresh broker snapshot required for {acc}; please run reconcile first",
                        data={"reason": "snapshot_stale", "account_id": acc},
                    )
                phys_snap = self._app.cache.build_physical_snapshot(acc)
                if phys_snap is None:
                    raise GatewayError(
                        E_CONFLICT,
                        f"complete broker snapshot required for {acc}; please run reconcile first",
                        data={"reason": "snapshot_stale", "account_id": acc},
                    )
                credit_snap = (
                    self._app.cache.build_credit_read_snapshot(acc) if aa.account_type == "CREDIT" else None
                )
                r_min_bp = aa.config.credit.r_min_bp if aa.config.credit is not None else DEFAULT_R_MIN_BP
                existing_owners = self._app.allocation.list_owners(acc)
                existing_positions = self._app.allocation.list_positions(acc)
                member_init = AllocMemberInit(
                    sid=sid,
                    cash_e4=alloc.cash_e4,
                    holdings=tuple(
                        AllocMemberHoldingInit(
                            symbol=h.symbol, qty=h.qty, sellable_qty=h.sellable_qty, cost_e4=h.cost_e4
                        )
                        for h in alloc.holdings
                    ),
                )
                pre_res = run_alloc_precheck(
                    account_type=aa.account_type,
                    members=[member_init],
                    phys_snap=phys_snap,
                    credit_snap=credit_snap,
                    r_min_bp=r_min_bp,
                    existing_owners=existing_owners,
                    existing_positions=existing_positions,
                )
                if not pre_res.ok:
                    raise GatewayError(
                        E_INVALID_PARAM,
                        "allocation precheck failed",
                        data={
                            "reason": "precheck_failed",
                            "account_id": acc,
                            "items": [it.to_dict() for it in pre_res.items],
                        },
                    )
                phys_snapshots[acc] = phys_snap
                if credit_snap is not None:
                    credit_snapshots[acc] = credit_snap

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
                initial_allocations=alloc_inits,
                phys_snapshots=phys_snapshots,
                credit_snapshots=credit_snapshots,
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
                        "initial_allocations": [a.to_dict() for a in alloc_inits] if alloc_inits else [],
                    },
                )
        except Exception as exc:
            self._journal_outcome(
                request_id=request_id, op="create_strategy", phase="aborted", actor=actor, error=str(exc)
            )
            raise
        res: dict[str, Any] = {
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
        if alloc_inits:
            res["initial_allocations"] = [a.to_dict() for a in alloc_inits]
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

    @staticmethod
    def _require_settings_section(section: str) -> None:
        if section != SECTION_TICKFLOW_FALLBACK:
            raise GatewayError(E_NOT_FOUND, "unknown settings section")

    @staticmethod
    def _tickflow_fallback_view(s: TickflowFallbackSettings) -> dict[str, Any]:
        return {
            "section": SECTION_TICKFLOW_FALLBACK,
            "version": s.version,
            "updated_us": s.updated_us,
            "updated_by": s.updated_by,
            "config": s.config,
            "config_valid": s.valid,
            "has_api_key": s.api_key is not None,
            "api_key_mask": mask_api_key(s.api_key),
        }

    def get_system_settings_web(self, section: str) -> dict[str, Any]:
        self._require_settings_section(section)
        return self._tickflow_fallback_view(self._app.system_settings.get_tickflow_fallback())

    def update_system_settings_web(
        self,
        section: str,
        *,
        config: Mapping[str, Any],
        expected_version: int,
        api_key: str | None = None,
        clear_api_key: bool = False,
        confirm_disable_active: bool = False,
        actor: str = "web:operator",
    ) -> dict[str, Any]:
        self._require_settings_section(section)
        if self._app.quote_fallback.standby_active and config.get("enabled") is False and not confirm_disable_active:
            raise GatewayError(
                E_CONFLICT,
                "standby quotes are in use; disabling them re-enables live orders while QMT may still be down",
                data={"reason": "standby_active"},
            )
        updated = self._app.system_settings.update_tickflow_fallback(
            config,
            expected_version=expected_version,
            api_key=api_key,
            clear_api_key=clear_api_key,
            actor=actor,
        )
        return self._tickflow_fallback_view(updated)

    def quote_fallback_status(self) -> FallbackStatus:
        return self._app.quote_fallback.status()

    def get_quote_fallback_status_web(self, section: str) -> dict[str, Any]:
        self._require_settings_section(section)
        return {
            **asdict(self.quote_fallback_status()),
            "webhook_count": len(self._app.config.alerts.webhooks),
            "server_us": self._app.clock.now_us(),
        }

    async def test_quote_fallback_web(
        self,
        section: str,
        *,
        base_url: str | None = None,
        api_key: str | None = None,
        request_timeout_ms: int | None = None,
        symbol: str = "600000.SH",
    ) -> dict[str, Any]:
        """Probe the given (possibly unsaved) settings; a failed probe is a normal result, not an error."""
        self._require_settings_section(section)
        canon = normalize_symbol(symbol)[0]
        config, key = self._app.system_settings.resolve_tickflow_test_target(
            base_url=base_url, api_key=api_key, request_timeout_ms=request_timeout_ms
        )
        self._app._register_dynamic_secrets(redaction_forms([key]))
        res = await self._app.quote_fallback.test_connection(config, key, canon)
        q = res.quote
        return {
            "ok": q is not None,
            "latency_ms": res.latency_ms,
            "quotes": {
                "ok": q is not None,
                "error": res.quote_error or (None if q is not None else "no_data"),
            },
            "depth": {"ok": res.depth_error is None, "error": res.depth_error},
            "sample": None
            if q is None
            else self._tickflow_sample(q, res.raw_volume, self._cached_qmt_quote(canon)),
        }

    def _cached_qmt_quote(self, symbol: str) -> QuoteSnapshot | None:
        q = self._app.quotes.get_cached_quote(symbol)
        return q if q is not None and not q.source else None

    @staticmethod
    def _tickflow_sample(q: QuoteSnapshot, raw_volume: int | None, qmt: QuoteSnapshot | None) -> dict[str, Any]:
        """TickFlow quote next to the QMT one, so an operator can compare the undocumented volume unit."""
        return {
            "symbol": q.symbol,
            "exch_ts_ms": q.exch_ts_ms,
            "last_e4": q.last_e4,
            "amount_e4": q.amount_e4,
            "raw_volume": raw_volume,
            "bid_px_e4": q.bid_px_e4,
            "ask_px_e4": q.ask_px_e4,
            "qmt_last_e4": qmt.last_e4 if qmt is not None else None,
            "qmt_amount_e4": qmt.amount_e4 if qmt is not None else None,
            "qmt_volume": qmt.volume if qmt is not None else None,
        }

    async def measure_tickflow_latency(
        self,
        symbols: Sequence[str],
        *,
        rounds: int,
        interval_ms: int,
        cancelled: Callable[[], Awaitable[bool]],
    ) -> tuple[LatencyRun, list[dict[str, Any]]]:
        """Real requests with the saved settings; returns the run and the latest quote of each symbol."""
        settings = self._app.system_settings.get_tickflow_fallback()
        if not settings.valid:
            raise GatewayError(
                E_INVALID_PARAM,
                "已保存的 TickFlow 设置无法读取，请在系统设置中重新保存",
                data={"reason": "invalid_settings"},
            )
        if settings.api_key is None:
            raise GatewayError(
                E_INVALID_PARAM, "尚未配置 TickFlow API Key，请先在系统设置中填写", data={"reason": "api_key_required"}
            )
        run = await self._app.quote_fallback.measure_latency(
            settings.config,
            settings.api_key,
            symbols,
            rounds=rounds,
            interval_s=interval_ms / 1000.0,
            cancelled=cancelled,
        )
        latest = {s: v for r in run.rounds for s, v in r.quotes.items()}
        qmt = await self._app.quotes.peek_ticks(list(latest)) if latest else {}
        return run, [
            self._tickflow_sample(q, vol, qmt.get(s) or self._cached_qmt_quote(s)) for s, (q, vol) in latest.items()
        ]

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

    def _config_base_snapshot(self, sid: str, expected_config_rev: int) -> StrategySnapshot:
        """Current strategy snapshot, provided the caller edited its latest revision."""
        snap = self._app.strategy_registry.generation.strategies.get(sid)
        if snap is None:
            raise GatewayError(E_NOT_FOUND, f"strategy {sid!r} not found")
        if snap.state != "ACTIVE":
            raise GatewayError(E_CONFLICT, f"strategy {sid!r} is archived", data={"reason": "archived"})
        if snap.current_rev != expected_config_rev:
            raise GatewayError(
                E_CONFLICT,
                "stale strategy config revision",
                data={"reason": "stale_rev", "resource": "strategy_config"},
            )
        return snap

    def _strategy_exposure(
        self,
        sid: str,
        *,
        accounts: Collection[str],
        account_symbols: Collection[str],
        exclude: Collection[str],
    ) -> dict[str, Any]:
        """Holdings and non-terminal orders the strategy would leave behind, except in ``exclude`` symbols.

        Shared accounts know which holdings belong to the strategy (``scope=strategy``). Elsewhere only the whole
        account's holdings are known, so those are limited to ``account_symbols`` and marked ``scope=account``.
        """
        positions: list[dict[str, Any]] = []
        unavailable: list[str] = []
        alloc_accounts = self._app.strategy_registry.generation.alloc_accounts
        shared = {a for a, aa in alloc_accounts.items() if aa.state in ("ENABLING", "ACTIVE", "DISABLING")}
        for acc in sorted(shared):
            positions.extend(
                {"account_id": acc, "symbol": p.symbol, "total_qty": p.total_qty, "scope": "strategy"}
                for p in self._app.allocation.list_positions(acc, owner=sid)
                if p.total_qty > 0 and p.symbol not in exclude
            )
        for acc in sorted(set(accounts) - shared):
            phys = self._app.cache.build_physical_snapshot(acc)
            if phys is None:
                unavailable.append(acc)
                continue
            positions.extend(
                {"account_id": acc, "symbol": sym, "total_qty": pp.total_qty, "scope": "account"}
                for sym, pp in sorted(phys.positions.items())
                if pp.total_qty > 0 and sym in account_symbols
            )
        orders: dict[tuple[str, str], dict[str, Any]] = {}
        for o in self._app.oms.open_orders_for(sid):
            if o.symbol in exclude:
                continue
            row = orders.setdefault(
                (o.account_id, o.symbol),
                {"account_id": o.account_id, "symbol": o.symbol, "count": 0, "without_broker_id": 0},
            )
            row["count"] += 1
            # Not cancellable until the broker reports an id, so on_start_orders=cancel skips these.
            if not o.broker_order_id:
                row["without_broker_id"] += 1
        return {
            "positions": positions,
            "positions_unavailable": unavailable,
            "open_orders": [orders[k] for k in sorted(orders)],
        }

    def _guard_config_change(
        self,
        sid: str,
        snap: StrategySnapshot,
        new_cfg: StrategyRevConfig,
        check: StrategyCheckResult,
        *,
        confirm_sid: str | None,
    ) -> None:
        """Require ``confirm_sid`` for risky config changes (§9.9); runs before anything is journaled or written."""
        old_cfg = snap.current_config
        if old_cfg is None:
            return
        old_d, new_d = old_cfg.to_dict(), new_cfg.to_dict()
        published = snap.effective_rev is not None
        # Until the first publish the strategy has never traded, so its symbols and entry may change freely.
        watched = ("allowed_accounts", "can_trade", "mode", "kind", *(("entry",) if published else ()))
        changed = [k for k in watched if old_d[k] != new_d[k]]
        previous = check.previous_symbols or frozenset()
        removed: frozenset[str] = frozenset()
        if published and new_cfg.kind != "unmanaged_sdk":
            removed = previous - check.symbols
        if removed and new_cfg.kind == "managed" and new_cfg.can_trade and new_cfg.on_start_orders != "cancel":
            raise GatewayError(
                E_INVALID_PARAM,
                f"removing {', '.join(sorted(removed))} requires on_start_orders=cancel, "
                "so that leftover orders are cancelled when the strategy restarts",
                data={
                    "field": "on_start_orders",
                    "reason": "symbols_removed",
                    "removed": sorted(removed),
                    "added": sorted(check.symbols - previous),
                },
            )
        if not (changed or removed) or confirm_sid == sid:
            return
        exposure = self._strategy_exposure(
            sid,
            accounts=old_cfg.allowed_accounts,
            account_symbols=previous if changed else removed,
            exclude=frozenset() if changed else check.symbols,
        )
        what = list(changed)
        if removed:
            what.append(f"symbols (removes {', '.join(sorted(removed))})")
        msg = f"changing {', '.join(what)} requires confirm_sid == {sid!r}"
        n_pos, n_ord = len(exposure["positions"]), sum(o["count"] for o in exposure["open_orders"])
        if n_pos or n_ord:
            msg += f"; still open: {n_pos} position(s), {n_ord} order(s)"
        if removed and new_cfg.kind == "external_host":
            msg += "; stop the external strategy and cancel its orders first"
        raise GatewayError(
            E_INVALID_PARAM,
            msg,
            data={
                "field": "confirm_sid",
                "reason": "symbols_removed" if removed else "restricted_change",
                "changed": changed,
                "removed": sorted(removed),
                "added": sorted(check.symbols - previous) if removed else [],
                **exposure,
            },
        )

    async def save_strategy_config_web(
        self,
        sid: str,
        *,
        config: dict[str, Any],
        expected_config_rev: int,
        request_id: str,
        actor: str,
        note: str | None = None,
        confirm_sid: str | None = None,
    ) -> dict[str, Any]:
        rev_cfg = self._parse_rev_cfg(config)
        j_params = {"sid": sid, "rev": expected_config_rev + 1, "config": rev_cfg.to_dict()}
        if (replay := self._lookup_alloc_request_replay(request_id, "save_config_revision", j_params)) is not None:
            return replay
        snap = self._config_base_snapshot(sid, expected_config_rev)
        # Async validation WITHOUT holding a DB transaction (§9.8); final UoW rechecks state & current_rev -> 409!
        check = await self._app.spm.check_strategy_config(sid, rev_cfg, previous=snap.current_config)
        # Re-read: the strategy may have been published or edited meanwhile. No await from here to the write.
        snap = self._config_base_snapshot(sid, expected_config_rev)
        self._guard_config_change(sid, snap, rev_cfg, check, confirm_sid=confirm_sid)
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

    async def rollback_strategy_config_web(
        self,
        sid: str,
        *,
        from_rev: int,
        expected_config_rev: int,
        request_id: str,
        actor: str,
        note: str | None = None,
        confirm_sid: str | None = None,
    ) -> dict[str, Any]:
        j_params = {"sid": sid, "from_rev": from_rev, "expected_config_rev": expected_config_rev}
        if (replay := self._lookup_alloc_request_replay(request_id, "rollback_revision", j_params)) is not None:
            return replay
        snap = self._config_base_snapshot(sid, expected_config_rev)
        rev_cfg = self._app.strategy_registry.load_revision(sid, from_rev)
        # Same checks as saving: the strategy code may no longer accept the old params.
        check = await self._app.spm.check_strategy_config(sid, rev_cfg, previous=snap.current_config)
        snap = self._config_base_snapshot(sid, expected_config_rev)
        self._guard_config_change(sid, snap, rev_cfg, check, confirm_sid=confirm_sid)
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

    def _strategy_run_blocker(self, sid: str) -> str | None:
        return self._app.spm.run_blocker(sid) or (
            "active_session" if self._app.takeover.has_active_session(sid) else None
        )

    def _require_strategy_idle(self, sid: str, *, verb: str) -> None:
        reason = self._strategy_run_blocker(sid)
        if reason is None:
            return
        what = {
            "strategy_running": f"is still running; stop before {verb}",
            "start_pending": f"is queued for an automatic start; stop it after it starts, before {verb}",
            "active_session": f"has an active northbound session; disconnect before {verb}",
        }[reason]
        raise GatewayError(E_CONFLICT, f"strategy {sid!r} {what}", data={"reason": reason})

    def strategy_exit_plan_web(self, sid: str, account_id: str | None = None) -> dict[str, Any]:
        """Preview of archiving ``sid`` (or retiring it from ``account_id``): balances to reclaim and blockers."""
        if account_id is not None:
            if not account_id.strip():
                raise GatewayError(
                    E_INVALID_PARAM, "account_id must be non-empty", data={"field": "account_id"}
                )
            self._app.router.get(account_id)
        plan = self._app.strategy_registry.owner_exit_plan(sid, account_id)
        if plan["state"] == "ARCHIVED":
            return plan
        run_blocker = self._strategy_run_blocker(sid)
        if run_blocker is not None:
            blockers = [{"code": run_blocker}, *plan["blockers"]]
            if run_blocker in ("strategy_running", "start_pending"):
                blockers = [b for b in blockers if b["code"] != "action_pending"]
            plan = {**plan, "blockers": blockers, "ok": False}
        return plan

    def _committed_alloc_result(self, request_id: str) -> dict[str, Any]:
        """Public result of a request whose business UoW has committed."""
        row = self._app.db.conn.execute(
            "SELECT result_json FROM alloc_requests WHERE request_id = ?", (request_id,)
        ).fetchone()
        if row is None:
            raise GatewayError(E_INTERNAL, f"committed request {request_id!r} has no stored result")
        result: dict[str, Any] = json.loads(str(row[0]))
        return result

    def archive_strategy_web(
        self,
        sid: str,
        *,
        expected_rev: int,
        expected_run_id: str | None,
        actor: str,
        request_id: str | None = None,
        reclaim_owner_versions: Mapping[str, int] | None = None,
    ) -> dict[str, Any]:
        op = "archive_strategy"
        validate_exit_request(
            request_id=request_id, reclaim_versions=reclaim_owner_versions, field_name="reclaim_owner_versions"
        )
        req_id = request_id or f"archive:{sid}:{expected_rev}:{uuid.uuid4().hex[:8]}"
        j_params = archive_request_params(
            sid,
            expected_rev=expected_rev,
            expected_run_id=expected_run_id,
            reclaim_owner_versions=reclaim_owner_versions,
        )
        if (replay := self._lookup_alloc_request_replay(req_id, op, j_params)) is not None:
            return replay
        self._require_strategy_idle(sid, verb="archiving")

        def _audit(uow: UnitOfWork, result: Mapping[str, Any]) -> None:
            self._app.repo.insert_audit(
                uow,
                now_us=self._app.clock.now_us(),
                actor=actor,
                action="STRATEGY_ARCHIVE",
                target=sid,
                detail=result,
            )

        self._journal_intent(request_id=req_id, op=op, actor=actor, params=j_params)
        try:
            self._app.strategy_registry.archive_strategy(
                sid,
                expected_rev=expected_rev,
                expected_run_id=expected_run_id,
                actor=actor,
                request_id=req_id,
                reclaim_owner_versions=reclaim_owner_versions,
                audit=_audit,
            )
        except Exception as exc:
            self._journal_outcome(request_id=req_id, op=op, phase="aborted", actor=actor, error=str(exc))
            raise
        # Committed: a failure from here on must never be journaled as aborted (startup reconciles the intent).
        res = self._committed_alloc_result(req_id)
        self._journal_outcome(request_id=req_id, op=op, phase="committed", actor=actor, result=res)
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
            "SELECT fee_ver, name, params_json, created_us FROM alloc_fee_schedules ORDER BY fee_ver ASC"
        ).fetchall()
        return [
            {
                "fee_ver": int(r[0]),
                "name": str(r[1]) if r[1] is not None else None,
                "params": json.loads(str(r[2])),
                "created_us": int(r[3]),
            }
            for r in rows
        ]

    def create_fee_schedule_web(
        self,
        *,
        commission_ppm: int = 250,
        min_commission_e4: int = 50_000,
        stamp_duty_ppm: int = 500,
        transfer_fee_ppm: int = 10,
        name: str | None = None,
        request_id: str | None = None,
        actor: str = "web:operator",
    ) -> dict[str, Any]:
        """Create/reuse fee schedule with ops-journal + alloc_requests so alloc_enable REDO never dangles (B9 R2 N6)."""
        clean_name = name.strip() if isinstance(name, str) else None
        if clean_name == "":
            clean_name = None
        j_params: dict[str, Any] = {
            "commission_ppm": commission_ppm,
            "min_commission_e4": min_commission_e4,
            "stamp_duty_ppm": stamp_duty_ppm,
            "transfer_fee_ppm": transfer_fee_ppm,
        }
        if clean_name is not None:
            j_params["name"] = clean_name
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
                name=clean_name,
                request_id=req_id,
                actor=actor,
            )
            res = {"fee_ver": fs.fee_ver, "name": fs.name, "params": fs.params_dict()}
        except Exception as exc:
            self._journal_outcome(
                request_id=req_id, op="create_fee_schedule", phase="aborted", actor=actor, error=str(exc)
            )
            raise
        self._journal_outcome(
            request_id=req_id, op="create_fee_schedule", phase="committed", actor=actor, result=res
        )
        return res

    # ---- Per-account 3-tier fee configuration (account-fee-tiers) ----

    @staticmethod
    def _fee_tier_view(fv: int, sched: FeeSchedule) -> dict[str, Any]:
        return {
            "fee_ver": fv,
            "commission_ppm": sched.commission_ppm,
            "min_commission_e4": sched.min_commission_e4,
            "stamp_duty_ppm": sched.stamp_duty_ppm,
            "transfer_fee_ppm": sched.transfer_fee_ppm,
        }

    def get_account_fees_web(self, account_id: str) -> dict[str, Any]:
        acct = self._app.router.get(account_id)
        gen = self._app.strategy_registry.generation
        eff = gen.account_fees.get(account_id)
        max_row = self._app.db.conn.execute(
            "SELECT MAX(rev) FROM account_fee_revs WHERE account_id = ?",
            (account_id,),
        ).fetchone()
        max_rev = int(max_row[0]) if (max_row is not None and max_row[0] is not None) else 0
        hist_rows = self._app.db.conn.execute(
            "SELECT rev, stock_fee_ver, fund_fee_ver, bond_fee_ver, source, actor, note, created_us "
            "FROM account_fee_revs "
            "WHERE account_id = ? AND agent_id = ? AND broker_account_id = ? AND account_type = ? "
            "ORDER BY rev DESC LIMIT 20",
            (account_id, acct.agent_id, acct.broker_account_id, acct.account_type.value),
        ).fetchall()
        history: list[dict[str, Any]] = []
        for r in hist_rows:
            sfv, ffv, bfv = int(r[1]), int(r[2]), int(r[3])
            history.append(
                {
                    "rev": int(r[0]),
                    "source": str(r[4]),
                    "tiers": {
                        "stock": self._fee_tier_view(sfv, gen.fee_schedules[sfv]),
                        "fund": self._fee_tier_view(ffv, gen.fee_schedules[ffv]),
                        "bond": self._fee_tier_view(bfv, gen.fee_schedules[bfv]),
                    },
                    "actor": str(r[5]),
                    "note": str(r[6]) if r[6] is not None else None,
                    "created_us": int(r[7]),
                }
            )
        if eff is not None:
            return {
                "account_id": account_id,
                "account_type": acct.account_type.value,
                "configured": True,
                "rev": eff.rev,
                "source": eff.source,
                "tiers": {
                    "stock": self._fee_tier_view(eff.stock_fee_ver, gen.fee_schedules[eff.stock_fee_ver]),
                    "fund": self._fee_tier_view(eff.fund_fee_ver, gen.fee_schedules[eff.fund_fee_ver]),
                    "bond": self._fee_tier_view(eff.bond_fee_ver, gen.fee_schedules[eff.bond_fee_ver]),
                },
                "actor": eff.actor,
                "note": eff.note,
                "created_us": eff.created_us,
                "history": history,
            }
        return {
            "account_id": account_id,
            "account_type": acct.account_type.value,
            "configured": False,
            "rev": max_rev,
            "source": "DEFAULT",
            "tiers": {
                "stock": {"fee_ver": None, **DEFAULT_FEE_TIERS[FeeClass.STOCK].to_dict()},
                "fund": {"fee_ver": None, **DEFAULT_FEE_TIERS[FeeClass.FUND].to_dict()},
                "bond": {"fee_ver": None, **DEFAULT_FEE_TIERS[FeeClass.BOND].to_dict()},
            },
            "actor": None,
            "note": None,
            "created_us": None,
            "history": history,
        }

    def update_account_fees_web(
        self,
        account_id: str,
        *,
        tiers: Mapping[str, Any],
        expected_rev: int,
        request_id: str,
        actor: str,
        note: str | None = None,
    ) -> dict[str, Any]:
        acct = self._app.router.get(account_id)
        if not isinstance(expected_rev, int) or isinstance(expected_rev, bool) or expected_rev < 0:
            raise GatewayError(
                E_INVALID_PARAM, "expected_rev must be a non-negative integer", data={"field": "expected_rev"}
            )
        norm = normalize_fee_tiers(tiers)
        req_tiers = {k: norm[k].to_dict() for k in ("stock", "fund", "bond")}
        j_params: dict[str, Any] = {
            "account_id": account_id,
            "expected_rev": expected_rev,
            "tiers": req_tiers,
        }
        if (replay := self._lookup_alloc_request_replay(request_id, "update_account_fees", j_params)) is not None:
            return replay
        self._journal_intent(request_id=request_id, op="update_account_fees", actor=actor, params=j_params)
        try:
            snap = self._app.strategy_registry.update_account_fees(
                account_id,
                tiers=req_tiers,
                expected_rev=expected_rev,
                request_id=request_id,
                actor=actor,
                note=note,
            )
            with UnitOfWork(self._app.db) as uow:
                self._app.repo.insert_audit(
                    uow,
                    now_us=self._app.clock.now_us(),
                    actor=actor,
                    action="ACCOUNT_FEES_UPDATE",
                    target=account_id,
                    detail={
                        "rev": snap.rev,
                        "source": snap.source,
                        "stock_fee_ver": snap.stock_fee_ver,
                        "fund_fee_ver": snap.fund_fee_ver,
                        "bond_fee_ver": snap.bond_fee_ver,
                        "tiers": req_tiers,
                    },
                )
        except Exception as exc:
            self._journal_outcome(
                request_id=request_id, op="update_account_fees", phase="aborted", actor=actor, error=str(exc)
            )
            raise
        res: dict[str, Any] = {
            "account_id": account_id,
            "account_type": acct.account_type.value,
            "configured": True,
            "rev": snap.rev,
            "source": snap.source,
            "tiers": {
                "stock": {"fee_ver": snap.stock_fee_ver, **req_tiers["stock"]},
                "fund": {"fee_ver": snap.fund_fee_ver, **req_tiers["fund"]},
                "bond": {"fee_ver": snap.bond_fee_ver, **req_tiers["bond"]},
            },
            "actor": snap.actor,
            "note": snap.note,
            "created_us": snap.created_us,
        }
        self._journal_outcome(
            request_id=request_id, op="update_account_fees", phase="committed", actor=actor, result=res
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
                "credit": None,
                "default_confirm_traders": [],
            }
        alloc = self._app.allocation
        owners_list = alloc.list_owners(account_id)
        all_positions = alloc.list_positions(account_id)
        phys_snap = self._app.cache.build_physical_snapshot(account_id)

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
                    "fin_debt_e4": ol.fin_debt_e4,
                    "reserved_cash_e4": res_cash,
                    "free_cash_e4": ol.cash_e4 - res_cash,
                    "unrealized_pnl_e4": total_upnl if pos_out else 0,
                    "pnl_stale": any_stale,
                    "positions": pos_out,
                }
            )

        unassigned_out: dict[str, Any] | None = None
        if phys_snap is not None:
            budget = self._account_budget(aa, phys_snap)
            uv = budget.unassigned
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
                "cash_e4": budget.assignable_e4,
                "positions": u_pos,
            }

        credit_web: dict[str, Any] | None = None
        if aa.account_type == "CREDIT":
            credit_web = self._build_credit_web_summary(account_id, aa)

        default_confirm_traders = sorted(
            sid
            for sid, ps in gen.published_strategies.items()
            if ps.config.can_trade and account_id in ps.config.allowed_accounts and sid not in aa.owners
        )
        return {
            "account_id": account_id,
            "account_type": aa.account_type,
            "enabled": aa.state in ("ENABLING", "ACTIVE", "DISABLING"),
            "state": aa.state,
            "account_day": aa.account_day,
            "config_rev": aa.config_rev,
            "members_version": aa.members_version,
            "fee_ver": aa.fees.stock_fee_ver if aa.fees is not None else None,
            "config": aa.config.to_dict(),
            "owners": owners_out,
            "unassigned": unassigned_out,
            "deficits": deficits,
            "credit": credit_web,
            "default_confirm_traders": default_confirm_traders,
        }

    def _account_budget(self, aa: AllocAccountSnapshot, phys_snap: PhysicalSnapshot) -> BudgetView:
        acc = aa.account_id
        return derive_budget(
            aa.account_type,
            self._app.allocation.list_owners(acc),
            self._app.allocation.list_positions(acc),
            phys_snap,
            credit_snap=self._app.cache.build_credit_read_snapshot(acc) if aa.account_type == "CREDIT" else None,
            r_min_bp=config_r_min_bp(aa.config),
        )

    def _build_credit_web_summary(self, account_id: str, aa: Any) -> dict[str, Any]:
        from datetime import date, timedelta

        from qmt_gateway.core.credit_snapshot import derive_credit_capacity, safe_js_int
        from qmt_gateway.core.strategy_registry import CreditAllocThresholds

        ct = aa.config.credit if aa.config.credit is not None else CreditAllocThresholds()
        snap = self._app.cache.build_credit_read_snapshot(account_id)
        asset = snap.asset
        cap = derive_credit_capacity(snap, ct.r_min_bp)
        owners_list = self._app.allocation.list_owners(account_id)
        sum_strat_debt = sum(ol.fin_debt_e4 for ol in owners_list)
        owners_credit: dict[str, dict[str, Any]] = {
            ol.owner: {
                "fin_debt_e4": safe_js_int(ol.fin_debt_e4),
                "principal_debt_e4": safe_js_int(ol.fin_debt_e4),
                "interest_e4": 0,
                "fee_e4": 0,
            }
            for ol in owners_list
        }
        today = self._app.clock.trading_day()
        due_cutoff = (
            (
                date(int(today[0:4]), int(today[4:6]), int(today[6:8]))
                + timedelta(days=max(0, ct.due_warn_days))
            ).strftime("%Y%m%d")
            if len(today) == 8 and today.isdigit()
            else today
        )
        compacts_out = [
            {
                "compact_id": str(d.compact_id or ""),
                "kind": d.kind,
                "symbol": d.symbol or "",
                "principal_e4": safe_js_int(d.remaining_amount_e4),
                "interest_e4": safe_js_int(d.interest_e4),
                "open_date": d.open_date,
                "due_date": d.due_date,
                "due_soon": bool(d.due_date and d.due_date <= due_cutoff),
                "overdue": bool(d.due_date and d.due_date < today),
            }
            for d in snap.debts
        ]
        due_soon_compacts = [c for c in compacts_out if c["due_soon"]]
        deviation_alerts: list[dict[str, Any]] = []
        if snap.has_slo:
            deviation_alerts.append({"code": "ALLOC_SLO_PRESENT", "level": "WARNING"})
        if asset is not None and asset.fin_debt_e4 is not None and sum_strat_debt > asset.fin_debt_e4:
            deviation_alerts.append(
                {
                    "code": "ALLOC_DEBT_DRIFT_WARN",
                    "level": "WARNING",
                    "strategy_fin_debt_e4": safe_js_int(sum_strat_debt),
                    "broker_fin_debt_e4": safe_js_int(asset.fin_debt_e4),
                }
            )
        if snap.computed_maint_bp is not None and snap.computed_maint_bp < ct.r_min_bp:
            deviation_alerts.append(
                {
                    "code": "ALLOC_MAINT_BELOW_R_MIN",
                    "level": "WARNING",
                    "maint_bp": snap.computed_maint_bp,
                    "r_min_bp": ct.r_min_bp,
                }
            )
        elif snap.computed_maint_bp is not None and snap.computed_maint_bp < ct.warn_bp:
            deviation_alerts.append(
                {
                    "code": "ALLOC_MAINT_WARN",
                    "level": "WARNING",
                    "maint_bp": snap.computed_maint_bp,
                    "warn_bp": ct.warn_bp,
                }
            )
        phys_snap = self._app.cache.build_physical_snapshot(account_id)
        if phys_snap is not None:
            budget = self._account_budget(aa, phys_snap)
            open_buy = self._app.allocation.total_open_buy_reserve_e4(account_id)
            verdict, gap = judge_credit_budget(budget, open_buy)
            if verdict in ("unknown", "exceeded"):
                exceeded = verdict == "exceeded"
                deviation_alerts.append(
                    {
                        "code": "ALLOC_CREDIT_BUDGET_EXCEEDED" if exceeded else "ALLOC_CREDIT_CAPACITY_UNKNOWN",
                        "level": "WARNING",
                        "claims_e4": safe_js_int(budget.claims_cash_e4),
                        "actual_e4": safe_js_int(budget.capacity_e4),
                        "inflight_buy_e4": safe_js_int(open_buy),
                        "gap_e4": safe_js_int(gap) if exceeded else None,
                        "tolerance_e4": safe_js_int(credit_budget_tolerance_e4(budget.claims_cash_e4)),
                    }
                )
        if due_soon_compacts:
            deviation_alerts.append(
                {"code": "ALLOC_COMPACT_DUE_SOON", "level": "WARNING", "count": len(due_soon_compacts)}
            )
        return {
            "ready": asset is not None,
            "thresholds": ct.to_dict(),
            "owners": owners_credit,
            "compacts": compacts_out,
            "due_soon_compacts": due_soon_compacts,
            "deviation_alerts": deviation_alerts,
            "account": {
                "total_asset_e4": safe_js_int(asset.total_asset_e4) if asset is not None else None,
                "total_debt_e4": safe_js_int(asset.total_debt_e4) if asset is not None else None,
                "available_cash_e4": safe_js_int(asset.available_cash_e4) if asset is not None else None,
                "fin_quota_available_e4": safe_js_int(asset.fin_quota_available_e4) if asset is not None else None,
                "available_margin_e4": safe_js_int(asset.available_margin_e4) if asset is not None else None,
                "maintenance_ratio_bp": safe_js_int(snap.computed_maint_bp),
                "broker_maintenance_ratio_bp": safe_js_int(asset.maintenance_ratio_bp) if asset is not None else None,
                "delta_l_max_e4": safe_js_int(cap.delta_l_max_e4),
                "capacity_e4": safe_js_int(cap.capacity_e4),
                "sum_strategy_fin_debt_e4": safe_js_int(sum_strat_debt),
                "has_slo": snap.has_slo,
                "fin_compact_count": snap.fin_compact_count,
                "fin_principal_sum_e4": safe_js_int(snap.fin_principal_sum_e4),
                "fin_interest_sum_e4": safe_js_int(snap.fin_interest_sum_e4),
            },
            "risk_rev": 0,
            "block_reasons": (
                ["MAINT_BLOCK"]
                if (snap.computed_maint_bp is not None and snap.computed_maint_bp < ct.r_min_bp)
                else []
            ),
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
        fee_ver: int | None = None,
        expected_alloc_config_rev: int,
        request_id: str,
        actor: str,
        note: str | None = None,
    ) -> dict[str, Any]:
        aa_cur = self._app.strategy_registry.generation.alloc_accounts.get(account_id)
        if "self_trade" not in alloc_cfg and aa_cur is not None:
            # The default is for new accounts; an update that leaves the key out must not loosen this one.
            alloc_cfg = {**alloc_cfg, "self_trade": aa_cur.config.self_trade}
        cfg_obj = self._parse_alloc_cfg(alloc_cfg)
        j_params: dict[str, Any] = {
            "account_id": account_id,
            "alloc_cfg": cfg_obj.to_dict(),
            "expected_alloc_config_rev": expected_alloc_config_rev,
        }
        if fee_ver is not None:
            j_params["fee_ver"] = fee_ver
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
            aa_after = self._app.strategy_registry.generation.alloc_accounts.get(account_id)
            audit_fee_ver = (
                aa_after.fees.stock_fee_ver
                if (aa_after is not None and aa_after.fees is not None)
                else fee_ver
            )
            with UnitOfWork(self._app.db) as uow:
                self._app.repo.insert_audit(
                    uow,
                    now_us=self._app.clock.now_us(),
                    actor=actor,
                    action="ALLOC_CONFIG_UPDATE",
                    target=account_id,
                    detail={"config_rev": new_rev, "fee_ver": audit_fee_ver},
                )
        except Exception as exc:
            self._journal_outcome(
                request_id=request_id, op="update_alloc_config", phase="aborted", actor=actor, error=str(exc)
            )
            raise
        res = {
            "account_id": account_id,
            "config_rev": new_rev,
            "fee_ver": audit_fee_ver,
            "config": cfg_obj.to_dict(),
        }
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
            credit_snap = self._app.cache.build_credit_read_snapshot(account_id)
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
                    credit_snap=credit_snap,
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
        debt_delta_e4 = int(payload.get("debt_delta_e4", 0))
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
            "debt_delta_e4": debt_delta_e4,
            "qty_delta": qty_delta,
            "sellable_delta": sellable_delta,
            "cost_delta_e4": cost_delta_e4,
            "note": note.strip(),
        }
        if (replay := self._lookup_alloc_request_replay(req_id, op, h_params)) is not None:
            return replay
        snap = await self._fresh_physical_snapshot(account_id)
        credit_snap = self._app.cache.build_credit_read_snapshot(account_id)
        has_open, _unp, _orph = self._alloc_order_flags(account_id, symbol=symbol)
        self._journal_intent(request_id=req_id, op=op, actor=actor, params={**h_params, "note": note})
        try:
            res = self._app.allocation.adjust_ledger(
                account_id,
                owner=owner,
                symbol=symbol,
                cash_delta_e4=cash_delta_e4,
                debt_delta_e4=debt_delta_e4,
                qty_delta=qty_delta,
                sellable_delta=sellable_delta,
                cost_delta_e4=cost_delta_e4,
                request_id=req_id,
                actor=actor,
                note=note,
                snap=snap,
                credit_snap=credit_snap,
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

    @staticmethod
    def _parse_alloc_member_inits(raw_members: Any) -> list[Any]:
        from qmt_gateway.core.allocation import AllocMemberHoldingInit, AllocMemberInit

        if not raw_members:
            return []
        if not isinstance(raw_members, list):
            raise GatewayError(E_INVALID_PARAM, "members must be a list", data={"field": "members"})
        out: list[AllocMemberInit] = []
        seen: set[str] = set()
        for item in raw_members:
            if not isinstance(item, Mapping):
                raise GatewayError(E_INVALID_PARAM, "each member must be an object", data={"field": "members"})
            sid = str(item.get("sid") or "").strip()
            if not sid or sid in seen:
                raise GatewayError(
                    E_INVALID_PARAM, f"invalid or duplicate member sid: {sid!r}", data={"field": "members"}
                )
            seen.add(sid)
            cash_e4 = int(item.get("cash_e4", 0))
            raw_h = item.get("holdings") or []
            if not isinstance(raw_h, list):
                raise GatewayError(E_INVALID_PARAM, "member holdings must be a list", data={"field": "members"})
            holdings: list[AllocMemberHoldingInit] = []
            for h in raw_h:
                if not isinstance(h, Mapping):
                    raise GatewayError(E_INVALID_PARAM, "holding must be an object", data={"field": "members"})
                sym = str(h.get("symbol") or "").strip().upper()
                qty = int(h.get("qty", 0))
                sell = int(h.get("sellable_qty", qty))
                cost_raw = h.get("cost_e4")
                cost_e4 = int(cost_raw) if cost_raw is not None else None
                holdings.append(AllocMemberHoldingInit(symbol=sym, qty=qty, sellable_qty=sell, cost_e4=cost_e4))
            out.append(AllocMemberInit(sid=sid, cash_e4=cash_e4, holdings=tuple(holdings)))
        return out

    def alloc_precheck_web(
        self,
        account_id: str,
        *,
        payload: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Read-only unified precheck for STOCK and CREDIT shared accounts (enable & active member join)."""
        from qmt_gateway.core.allocation import run_alloc_precheck
        from qmt_gateway.core.credit_snapshot import DEFAULT_R_MIN_BP

        acct = self._app.router.get(account_id)
        aa = self._app.strategy_registry.generation.alloc_accounts.get(account_id)
        is_active_shared = aa is not None and aa.state == "ACTIVE"
        pl = payload or {}
        raw_cfg = pl.get("config") or {}
        if isinstance(raw_cfg, Mapping) and raw_cfg:
            alloc_cfg = self._parse_alloc_cfg(raw_cfg)
        elif is_active_shared and aa is not None:
            alloc_cfg = aa.config
        else:
            alloc_cfg = AllocConfig()
        max_age_us = alloc_cfg.snapshot_max_age_s * 1_000_000
        if not self._app.cache.has_complete_snapshot(account_id, max_age_us=max_age_us):
            raise GatewayError(
                E_CONFLICT,
                f"fresh broker snapshot required for {account_id}; please run reconcile first",
                data={"reason": "snapshot_stale"},
            )
        phys_snap = self._app.cache.build_physical_snapshot(account_id)
        if phys_snap is None:
            raise GatewayError(
                E_CONFLICT,
                f"complete broker snapshot required for {account_id}; please run reconcile first",
                data={"reason": "snapshot_stale"},
            )
        member_inits = self._parse_alloc_member_inits(pl.get("members"))
        r_min_bp = (
            alloc_cfg.credit.r_min_bp
            if alloc_cfg.credit is not None
            else int(pl.get("r_min_bp", DEFAULT_R_MIN_BP))
        )
        credit_snap = (
            self._app.cache.build_credit_read_snapshot(account_id)
            if acct.account_type.value == "CREDIT"
            else None
        )
        existing_owners = self._app.allocation.list_owners(account_id) if is_active_shared else ()
        existing_positions = self._app.allocation.list_positions(account_id) if is_active_shared else ()
        res = run_alloc_precheck(
            account_type=acct.account_type.value,
            members=member_inits,
            phys_snap=phys_snap,
            credit_snap=credit_snap,
            r_min_bp=r_min_bp,
            existing_owners=existing_owners,
            existing_positions=existing_positions,
        )
        ex_qty_by_sym: dict[str, int] = {}
        ex_sell_by_sym: dict[str, int] = {}
        for ep in existing_positions:
            sym_e = ep.symbol.strip().upper()
            ex_qty_by_sym[sym_e] = ex_qty_by_sym.get(sym_e, 0) + max(0, ep.total_qty)
            ex_sell_by_sym[sym_e] = ex_sell_by_sym.get(sym_e, 0) + max(0, ep.sellable_qty)
        out = res.to_dict()
        warnings_list = list(out.get("warnings") or [])
        if account_id not in self._app.strategy_registry.generation.account_fees:
            if "FEE_DEFAULTED" not in warnings_list:
                warnings_list.append("FEE_DEFAULTED")
        today = self._app.clock.trading_day()
        ext_manual = self._app.strategy_registry.list_open_manual_external_orders(account_id, today)
        if ext_manual:
            if "EXTERNAL_OPEN_ORDERS" not in warnings_list:
                warnings_list.append("EXTERNAL_OPEN_ORDERS")
            sample_syms = list(
                dict.fromkeys(str(r["symbol"]).strip() for r in ext_manual if r.get("symbol"))
            )[:5]
            sym_hint = f"（如 {'、'.join(sample_syms)}）" if sample_syms else ""
            out["external_open_orders"] = {
                "count": len(ext_manual),
                "symbols": sample_syms,
                "message": (
                    f"当前存在 {len(ext_manual)} 笔外部手动未成交委托{sym_hint}，"
                    "不会阻止启用，但请注意勿与策略同标的反向成交"
                ),
            }
        out["warnings"] = warnings_list
        out["account_id"] = account_id
        out["broker_positions"] = [
            {
                "symbol": sym,
                "total_qty": p.total_qty,
                "available_qty": p.available_qty,
                "remaining_total_qty": max(0, p.total_qty - ex_qty_by_sym.get(sym, 0)),
                "remaining_available_qty": max(
                    0,
                    min(
                        max(0, p.total_qty - ex_qty_by_sym.get(sym, 0)),
                        p.available_qty - ex_sell_by_sym.get(sym, 0),
                    ),
                ),
                "cost_price_e4": p.cost_price_e4,
            }
            for sym, p in sorted(phys_snap.positions.items())
        ]
        if credit_snap is not None and credit_snap.asset is not None:
            from qmt_gateway.core.credit_snapshot import safe_js_int

            out["credit_overview"] = {
                "total_asset_e4": safe_js_int(credit_snap.asset.total_asset_e4),
                "total_debt_e4": safe_js_int(credit_snap.asset.total_debt_e4),
                "fin_debt_e4": safe_js_int(credit_snap.asset.fin_debt_e4),
                "slo_debt_e4": safe_js_int(credit_snap.asset.slo_debt_e4),
                "fin_quota_available_e4": safe_js_int(credit_snap.asset.fin_quota_available_e4),
                "computed_maint_bp": safe_js_int(credit_snap.computed_maint_bp),
                "fin_compact_count": credit_snap.fin_compact_count,
                "fin_principal_sum_e4": safe_js_int(credit_snap.fin_principal_sum_e4),
                "fin_interest_sum_e4": safe_js_int(credit_snap.fin_interest_sum_e4),
                "has_slo": credit_snap.has_slo,
            }
        return out

    def _retire_owner_web(self, account_id: str, *, payload: dict[str, Any], actor: str) -> dict[str, Any]:
        op = "alloc_retire_owner"
        sid = str(payload["sid"])
        members_version = int(payload["expected_members_version"])
        raw_req_id: str | None = payload.get("request_id")
        owner_version: int | None = payload.get("reclaim_owner_version")
        validate_exit_request(
            request_id=raw_req_id,
            reclaim_versions={account_id: owner_version} if owner_version is not None else None,
            field_name="reclaim_owner_version",
        )
        req_id = raw_req_id or f"alloc-lc:retire_owner:{account_id}:{uuid.uuid4().hex[:8]}"
        j_params = retire_request_params(
            account_id, sid, expected_members_version=members_version, reclaim_owner_version=owner_version
        )
        if (replay := self._lookup_alloc_request_replay(req_id, op, j_params)) is not None:
            return replay
        if owner_version is not None:
            self._require_strategy_idle(sid, verb="retiring")

        def _audit(uow: UnitOfWork, result: Mapping[str, Any]) -> None:
            self._app.repo.insert_audit(
                uow,
                now_us=self._app.clock.now_us(),
                actor=actor,
                action="ALLOC_RETIRE_OWNER",
                target=account_id,
                detail=result,
            )

        self._journal_intent(request_id=req_id, op=op, actor=actor, params=j_params)
        try:
            self._app.strategy_registry.retire_alloc_owner(
                account_id,
                sid,
                expected_members_version=members_version,
                request_id=req_id,
                actor=actor,
                reclaim_owner_version=owner_version,
                audit=_audit,
            )
        except Exception as exc:
            self._journal_outcome(request_id=req_id, op=op, phase="aborted", actor=actor, error=str(exc))
            raise
        # Committed: a failure from here on must never be journaled as aborted (startup reconciles the intent).
        res = self._committed_alloc_result(req_id)
        self._journal_outcome(request_id=req_id, op=op, phase="committed", actor=actor, result=res)
        return res

    def alloc_lifecycle_web(
        self, account_id: str, *, op: str, payload: dict[str, Any], actor: str
    ) -> dict[str, Any]:
        acct = self._app.router.get(account_id)
        if op == "retire_owner":
            return self._retire_owner_web(account_id, payload=payload, actor=actor)
        req_id = str(payload.get("request_id") or f"alloc-lc:{op}:{account_id}:{uuid.uuid4().hex[:8]}")
        reg = self._app.strategy_registry
        full_op = f"alloc_{op}"

        # Build canonical params matching StrategyRegistry's in-UoW alloc_requests digest (B9-03)!
        member_inits: list[Any] = []
        has_members_payload = payload.get("members") is not None
        if op == "enable":
            raw_cfg = payload.get("config") or {}
            alloc_cfg = self._parse_alloc_cfg(raw_cfg)
            req_fee_ver: int | None = int(payload["fee_ver"]) if payload.get("fee_ver") is not None else None
            member_inits = self._parse_alloc_member_inits(payload.get("members"))
            owners = list(
                dict.fromkeys([*(str(s) for s in (payload.get("owners") or [])), *(m.sid for m in member_inits)])
            )
            account_day = str(payload.get("account_day") or self._app.clock.trading_day())
            j_params: dict[str, Any] = {
                "account_id": account_id,
                "owners": owners,
                "config": alloc_cfg.to_dict(),
                "account_day": account_day,
            }
            if req_fee_ver is not None:
                j_params["fee_ver"] = req_fee_ver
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
        elif op in ("add_owner", "reactivate_owner"):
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
                alloc_cfg_e = self._parse_alloc_cfg(j_params["config"])
                precheck_out: dict[str, Any] | None = None
                phys_positions: Mapping[str, Any] | None = None
                must_precheck = has_members_payload or acct.account_type.value == "CREDIT"
                if must_precheck:
                    precheck_out = self.alloc_precheck_web(
                        account_id,
                        payload={"members": payload.get("members") or [], "config": j_params["config"]},
                    )
                    if not precheck_out["ok"]:
                        raise GatewayError(
                            E_INVALID_PARAM,
                            "allocation precheck failed",
                            data={"reason": "precheck_failed", "items": precheck_out["items"]},
                        )
                    ps_e = self._app.cache.build_physical_snapshot(account_id)
                    phys_positions = ps_e.positions if ps_e is not None else None
                aa = reg.enable_allocation(
                    account_id,
                    owners=j_params["owners"],
                    alloc_cfg=alloc_cfg_e,
                    fee_ver=int(j_params["fee_ver"]) if "fee_ver" in j_params else None,
                    account_day=str(j_params["account_day"]),
                    request_id=req_id,
                    actor=actor,
                    note=payload.get("note"),
                    member_inits=member_inits,
                    phys_positions=phys_positions,
                )
                assert aa.fees is not None
                res: dict[str, Any] = {
                    "account_id": account_id,
                    "account_type": aa.account_type,
                    "state": aa.state,
                    "config_rev": aa.config_rev,
                    "members_version": aa.members_version,
                    "fee_ver": aa.fees.stock_fee_ver,
                    "fees": {"rev": aa.fees.rev, "source": aa.fees.source},
                }
                if precheck_out is not None:
                    res["precheck"] = precheck_out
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
            is_limited = daily_actions_limited(risk_cfg, acc_id)
            account_modes[acc_id] = nb_w.AccountPolicyDTO(
                mode=mode,
                self_trade=self_trade_guarded(risk_cfg, aa),
                daily_actions_limited=is_limited,
                alloc_state=aa.state if aa is not None else None,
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
            session_guard=effective_session_guard(risk_cfg, gen.alloc_accounts, accounts),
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

        freezes: list[nb_w.AllocFreezeDTO] = []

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
            budget = self._account_budget(aa, phys_snap)
            uv = budget.unassigned
            cash_e4 = budget.assignable_e4 if budget.assignable_e4 is not None else 0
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
            fin_limit_e4=None,
            principal_debt_e4=own_c["principal_debt_e4"] if own_c is not None else None,
            interest_e4=0 if own_c is not None else None,
            fee_e4=0 if own_c is not None else None,
            pending_net_e4=0 if own_c is not None else None,
            free_limit_e4=None,
            cover_e4=None,
            account=nb_w.AllocCreditAccountDTO(
                fin_quota_available_e4=acc_c["fin_quota_available_e4"],
                available_margin_e4=acc_c["available_margin_e4"],
                maintenance_ratio_bp=acc_c["maintenance_ratio_bp"],
                risk_rev=0,
                blocks=[],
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
        """True if ``account_id`` uses shared allocation (§6.1, §9.4)."""
        aa = self._app.strategy_registry.generation.alloc_accounts.get(account_id)
        return aa is not None and aa.state in ("ENABLING", "ACTIVE", "DISABLING")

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

    def instrument_names(self, symbols: Iterable[str]) -> tuple[dict[str, str], list[str]]:
        """Known security names, and the symbols worth asking for again soon; never waits for an Agent."""
        return self._app.names.lookup(symbols)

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
