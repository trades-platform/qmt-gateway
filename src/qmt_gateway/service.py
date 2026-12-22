"""GatewayService: Phase 1 Python async service facade (Management & Access Layer, §10)."""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import AsyncIterator, Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal

from qmt_gateway.app import GatewayApp
from qmt_gateway.clock import Clock
from qmt_gateway.config import AccountProvenance, GatewayConfig, YamlStrategiesImportPlan
from qmt_gateway.core.strategy_registry import (
    ConfigGeneration as ConfigGeneration,
    PublishedStrategy as PublishedStrategy,
    StrategyRegistry as StrategyRegistry,
)
from qmt_gateway.storage.db import DbLifecycleLock, UnitOfWork
from qmt_gateway.constants import (
    E_FORBIDDEN,
    E_INVALID_PARAM,
    E_METHOD_NOT_FOUND,
    E_NOT_FOUND,
    E_ORDER_NOT_FOUND,
)
from qmt_gateway.core.agent_manager import AccountStatusEvent as AccountStatusEvent
from qmt_gateway.core.agent_manager import AgentStatus as AgentStatus
from qmt_gateway.core.alerts import AlertRecord
from qmt_gateway.core.allocation import UNASSIGNED_OWNER, AllocationEngine as AllocationEngine, derive_unassigned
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
from qmt_gateway.core.ops_journal import OpsJournal as OpsJournal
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

    async def restore_last_run(self, *, actor: str) -> list[str]:
        return await self._app.spm.restore_last_run(actor=actor)

    async def run_auto_restore(self, *, web_ready: bool) -> list[str]:
        """Run automatic boot restore when all 7 gate checks pass and Web is listening (B8-01)."""
        return await self._app.spm.run_auto_restore(web_ready=web_ready)

    async def stop_all_strategies(self, *, grace_s: float | None = None) -> StopReport:
        return await self._app.spm.stop_all(grace_s=grace_s)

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
                )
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
    ) -> None:
        with UnitOfWork(self._app.db) as uow:
            row = self._app.risk.set_switch(
                uow,
                scope=scope,
                scope_id=scope_id,
                paused=True,
                reason=reason,
                actor=ctx.caller_id,
            )
            self._app.repo.insert_audit(
                uow,
                now_us=self._app.clock.now_us(),
                actor=ctx.caller_id,
                action="RISK_PAUSE",
                target=f"{row.scope}:{row.scope_id}",
                detail={"reason": reason, "cancel_open": cancel_open},
            )
        if cancel_open:
            acc_filter = scope_id if scope == "ACCOUNT" else None
            strat_filter = scope_id if scope == "STRATEGY" else None
            self._app.oms.cancel_all(ctx, account_id=acc_filter, strategy_id=strat_filter, source="KILL")

    async def resume(self, ctx: CallerContext, scope: str, scope_id: str) -> None:
        with UnitOfWork(self._app.db) as uow:
            row = self._app.risk.set_switch(
                uow,
                scope=scope,
                scope_id=scope_id,
                paused=False,
                reason=None,
                actor=ctx.caller_id,
            )
            self._app.repo.insert_audit(
                uow,
                now_us=self._app.clock.now_us(),
                actor=ctx.caller_id,
                action="RISK_RESUME",
                target=f"{row.scope}:{row.scope_id}",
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
