"""Order Management System (OMS): idempotent place/cancel, two-phase UoW, event ingest (§6.6-6.7, §7.3-7.8)."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Collection, Coroutine, Mapping, Sequence
from dataclasses import dataclass, field
from functools import partial
import logging
from typing import TYPE_CHECKING, Any, Literal

import msgspec

if TYPE_CHECKING:
    from qmt_gateway.core.calendar import TradingCalendar
    from qmt_gateway.core.credit_snapshot import CreditSnapshotResult
    from qmt_gateway.core.takeover import TakeoverRegistry

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.config import GatewayConfig
from qmt_gateway.constants import (
    E_ACCOUNT_NOT_READY,
    E_AGENT_DEGRADED,
    E_AGENT_OFFLINE,
    E_BUSY,
    E_CONFLICT,
    E_FORBIDDEN,
    E_IDEMPOTENCY_CONFLICT,
    E_INVALID_PARAM,
    E_MANUAL_RESOLVED,
    E_ORDER_NOT_FOUND,
    E_ORDER_TERMINAL,
    E_QMT_CANCEL_FAILED,
    E_QMT_EXCEPTION,
    E_QMT_REJECTED,
    E_SAFE_MODE,
    IDEM_CONFLICT_OUT_OF_SCOPE,
    JOURNAL_DISPATCHING,
    JOURNAL_DONE_ERR,
    JOURNAL_DONE_OK,
    JOURNAL_DROPPED_STALE,
    JOURNAL_RECEIVED,
    MSG_ORDER_ERROR,
    MSG_ORDER_UPDATE,
    MSG_TRADE,
    QUICK_TRADE_IMMEDIATE,
)
from qmt_gateway.core.agent_manager import AgentLink, AgentManager
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.allocation import AllocationEngine
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.credit_allocation import (
    CreditAdmissionDecision,
    CreditFactResult,
    CreditLedgerEngine,
    CreditLegSpec,
    check_credit_admission,
    is_credit_order_settleable,
    parse_credit_terms,
    record_credit_block_in_uow,
)
from qmt_gateway.core.event_bus import EventBus
from qmt_gateway.core.quotes import QuoteHub
from qmt_gateway.core.risk import RiskEngine
from qmt_gateway.core.strategy_registry import StrategyRegistry
from qmt_gateway.domain.accounts import AccountRef, AccountRouter
from qmt_gateway.domain.broker_tag import make_tag, parse_tag
from qmt_gateway.domain.enums import (
    AccountReadiness,
    AccountType,
    CancelState,
    InstrumentClass,
    OrderBiz,
    OrderState,
    PriceType,
    Side,
    StateSource,
)
from qmt_gateway.domain.fingerprint import fingerprint_v1
from qmt_gateway.domain.mapping import (
    SHARED_CREDIT_WHITELIST_BIZ,
    NormalizedOrder,
    OrderValidationPolicy,
    PlaceOrderCmd,
    normalize_and_validate_order,
    resolve_direct_repay_params,
)
from qmt_gateway.domain.models import (
    AckPayload,
    ObsKey,
    Order,
    OrderSnapshot,
    QuoteSnapshot,
    TradeReport,
    order_eff_qty,
    order_price_gap,
)
from qmt_gateway.domain.money import e4_to_float, float_to_e4
from qmt_gateway.domain.state_machine import (
    STATUS_MAP,
    BrokerOrderObs,
    BrokerTradeObs,
    apply_order_obs_ex,
    apply_trade,
    apply_trade_reprice,
    check_claim_consistency,
    check_trade_claim_consistency,
    clean_sysid,
)
from qmt_gateway.domain.symbols import normalize_exchange
from qmt_gateway.errors import GatewayError, TagConflict
from qmt_gateway.protocol.codec import decode_payload
from qmt_gateway.protocol.dto import BrokerOrderDTO, BrokerOrderErrorDTO, BrokerTradeDTO, DispatchStatusDTO
from qmt_gateway.protocol.envelope import Envelope, ErrorBody
from qmt_gateway.storage.db import Database, UnitOfWork
from qmt_gateway.storage.repos import GatewayRepo

log = logging.getLogger("qmt_gateway.core.oms")

CANCEL_PERIOD_S: float = 1.0  # periodic DEFERRED retry / SENT verification cadence (D15)
CANCEL_STATUS_MAX_ATTEMPTS: int = 4  # sys.dispatch_status: first try + up to 3 backoff retries before "status_failed"
DISCONNECT_OUT_OF_SCOPE: str = "out_of_scope"

DisconnectOutcome = Literal["existing", "sent", "deferred", "skipped"]


@dataclass(frozen=True, slots=True)
class DisconnectCancelItem:
    order_uid: int
    account_id: str
    outcome: DisconnectOutcome
    cancel_uid: int = 0
    code: str | None = None  # skipped reason: facade error code or "out_of_scope"


@dataclass(frozen=True, slots=True)
class DisconnectCancelReport:
    """Per-order classification of a disconnect-cancel decision (D15); counts never call an unsent request "sent"."""

    strategy_id: str
    items: list[DisconnectCancelItem]
    existing: int = 0
    sent: int = 0
    deferred: int = 0
    skipped: dict[str, int] = field(default_factory=dict)

    def data(self) -> dict[str, Any]:
        """``{existing, sent, deferred, skipped:{reason:count}}`` for the audit row and STRATEGY_DISCONNECT_CANCEL."""
        return {
            "existing": self.existing,
            "sent": self.sent,
            "deferred": self.deferred,
            "skipped": dict(self.skipped),
        }


def _settled_cancel_state(order: Order) -> str:
    """Cancel request state for a cancel whose order is already terminal (``_apply_cancel_rpc_result`` rule)."""
    return "DONE" if order.state is OrderState.CANCELLED else "ABANDONED"


def _in_caller_scope(ctx: CallerContext, order: Order) -> bool:
    """Whether an earlier order may be disclosed to ``ctx`` (D11 existence hiding)."""
    if ctx.allowed_accounts is not None and order.account_id not in ctx.allowed_accounts:
        return False
    return ctx.can_see_owner(order.strategy_id)


def _conflict_out_of_scope() -> GatewayError:
    return GatewayError(E_IDEMPOTENCY_CONFLICT, "idempotency conflict", data={"reason": IDEM_CONFLICT_OUT_OF_SCOPE})


def _cancel_target(link: AgentLink) -> str:
    """Delivery-target anchor value: the Agent process (uuid4 per start) and its instance_gen (D15)."""
    return f"{link.instance_id}:{link.instance_gen}"


@dataclass(frozen=True, slots=True)
class PlaceOrderResult:
    order: OrderSnapshot
    ack_seq: int | None
    duplicate: bool


@dataclass(frozen=True, slots=True)
class CancelResult:
    cancel_uid: int
    order: OrderSnapshot
    cancel_state: CancelState
    ack_seq: int | None


@dataclass(frozen=True, slots=True)
class CancelAllResult:
    cancelled: list[CancelResult]
    skipped: int


@dataclass(frozen=True, slots=True)
class OrderQuery:
    account_id: str | None = None
    strategy_id: str | None = None
    symbol: str | None = None
    trading_day: str | None = None
    states: list[OrderState] | None = None
    limit: int = 500
    offset: int = 0
    after_uid: int | None = None
    client_order_ids: list[str] | None = None
    include_unproven: bool = False


@dataclass(frozen=True, slots=True)
class TradeQuery:
    account_id: str | None = None
    order_uid: int | None = None
    strategy_id: str | None = None
    symbol: str | None = None
    trading_day: str | None = None
    limit: int = 500
    offset: int = 0


def broker_order_digest(b: BrokerOrderDTO) -> tuple[Any, ...]:
    return (
        b.order_sys_id,
        b.status,
        b.traded_volume,
        b.traded_amount,
        b.traded_price,
        b.remark,
        b.cancel_info,
    )


def broker_order_dto_to_obs(b: BrokerOrderDTO) -> BrokerOrderObs:
    side_val: Side | None = None
    if b.side is not None:
        try:
            side_val = Side(b.side)
        except ValueError:
            side_val = None
    exch = normalize_exchange(b.exchange)
    sym = b.symbol.upper() if b.symbol else (f"{b.instrument}.{exch}" if b.instrument and exch else None)
    return BrokerOrderObs(
        order_sys_id=b.order_sys_id,
        exchange=exch,
        symbol=sym,
        status=b.status,
        price_e4=float_to_e4(b.price),
        volume=b.volume,
        traded_volume=b.traded_volume,
        traded_price_e4=float_to_e4(b.traded_price),
        traded_amount_e4=float_to_e4(b.traded_amount),
        side=side_val,
        broker_op_type=b.broker_op_type if b.broker_op_type is not None else b.op_type,
        remark=b.remark,
        cancel_info=b.cancel_info,
    )


def broker_trade_dto_to_obs(t: BrokerTradeDTO) -> BrokerTradeObs:
    side_val: Side | None = None
    if t.side is not None:
        try:
            side_val = Side(t.side)
        except ValueError:
            side_val = None
    exch = normalize_exchange(t.exchange)
    sym = t.symbol.upper() if t.symbol else (f"{t.instrument}.{exch}" if t.instrument and exch else "")
    px_e4 = float_to_e4(t.price) or 0
    amt_e4 = float_to_e4(t.amount) or 0
    if amt_e4 <= 0 and px_e4 > 0 and t.volume > 0:
        amt_e4 = px_e4 * t.volume
    return BrokerTradeObs(
        trade_id=t.trade_id,
        order_sys_id=t.order_sys_id,
        exchange=exch,
        symbol=sym,
        price_e4=px_e4,
        volume=t.volume,
        amount_e4=amt_e4,
        commission_e4=float_to_e4(t.commission),
        side=side_val,
        broker_op_type=t.broker_op_type if t.broker_op_type is not None else t.op_type,
        remark=t.remark,
        trade_time=t.trade_time,
    )


class OMS:
    """Core Order Management System."""

    def __init__(
        self,
        config: GatewayConfig,
        router: AccountRouter,
        db: Database,
        repo: GatewayRepo,
        bus: EventBus,
        risk: RiskEngine,
        agents: AgentManager,
        quotes: QuoteHub,
        alerts: AlertSink,
        *,
        clock: Clock | None = None,
    ) -> None:
        self.config = config
        self.router = router
        self.db = db
        self.repo = repo
        self.bus = bus
        self.risk = risk
        self.agents = agents
        self.quotes = quotes
        self.alerts = alerts
        self._clock = clock or SystemClock()
        self.allocation: AllocationEngine | None = None
        self.strategy_registry: StrategyRegistry | None = None
        self.calendar: TradingCalendar | None = None
        self.takeover: TakeoverRegistry | None = None

        self.policy = OrderValidationPolicy(
            credit_alias_plain_buy_sell=config.orders.credit_alias_plain_buy_sell,
            allow_latest_price=config.orders.allow_latest_price,
            direct_repay_encoding=config.orders.direct_repay_encoding,
            sh_best_enabled=config.orders.price_types.sh_best_enabled,
            market_requires_protect_price=frozenset(
                InstrumentClass(x) for x in config.orders.price_types.market_requires_protect_price
            ),
            max_order_qty=config.orders.max_order_qty,
        )

        # Memory indices (updated exclusively inside UnitOfWork.after_commit_state)
        self.orders: dict[int, Order] = {}
        self.cid_index: dict[tuple[str, str], int] = {}
        self.by_tag: dict[str, int] = {}
        self.by_broker: dict[tuple[str, str, str, str], int] = {}
        self.pending_place: dict[tuple[str, int, int], int] = {}  # (agent_id, link_epoch, req_id) -> order_uid
        self.pending_cancel: dict[tuple[str, int, int], tuple[int, int]] = {}  # -> (order_uid, cancel_uid)
        self._last_cancel_sent_mono: dict[int, float] = {}

        # Incremental reconciliation short-circuit sets (cleared on day rollover)
        self.seen_trades: set[tuple[str, str, str, str, str]] = set()
        self.order_digests: dict[tuple[str, str, str, str], tuple[Any, ...]] = {}

        self._on_need_recon: Callable[[str, str], None] | None = None
        self._on_place_timeout: Callable[[Order], None] | None = None
        self._on_uncancellable: Callable[[int], None] | None = None
        self._bg_tasks: set[asyncio.Task[Any]] = set()
        self.orders_by_state_counts: dict[str, int] = {}
        self.place_latency_us: list[int] = []
        self._inject_after_commit_io_error: bool = False

        # Cancel hardening (D15): enqueue-failure reverts, periodic retry, crash-recovery verification of SENT cancels
        self._spawn_bg: Callable[[Coroutine[Any, Any, Any], str], Any] | None = None
        self._on_order_probe: Callable[[int], None] | None = None
        self._cancel_revert_pending: dict[int, int] = {}  # cancel_uid -> order_uid (revert UoW failed; redo)
        self._cancel_verify: dict[int, int] = {}  # cancel_uid -> order_uid (SENT inherited from a previous process)
        self._cancel_uncertain: set[int] = set()  # one-shot: alerted + probed, never re-queried or re-alerted
        self._cancel_status_inflight: set[int] = set()
        self._cancel_pending_since: dict[int, float] = {}  # first RECEIVED/DISPATCHING observation (mono)
        self._cancel_status_failures: dict[int, tuple[int, float]] = {}  # cancel_uid -> (failures, next_try_mono)
        self._last_cancel_tick_mono: float | None = None
        self._startup_cancels_loaded: bool = False

        # Shared CREDIT ledger engine, snapshot provider, and pre-trade admission hook (R7.5-C C3)
        self.credit_ledger = CreditLedgerEngine(self.db)
        self._credit_snapshot_provider: Callable[[str], CreditSnapshotResult | None] | None = None
        self._credit_admission_overrides: dict[str, dict[str, Any]] = {}
        self.risk.bind_credit_admission_checker(self._check_credit_admission_for_risk)

    def bind_credit_snapshot_provider(
        self,
        provider: Callable[[str], CreditSnapshotResult | None],
        *,
        overrides: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> None:
        self._credit_snapshot_provider = provider
        if overrides is not None:
            for k, v in overrides.items():
                self._credit_admission_overrides[k] = dict(v)

    def _check_credit_admission_for_risk(
        self,
        acct: AccountRef,
        norm: NormalizedOrder,
        quote: QuoteSnapshot | None,
    ) -> CreditAdmissionDecision | None:
        if self.strategy_registry is None:
            return None
        aa = self.strategy_registry.generation.alloc_accounts.get(acct.account_id)
        if aa is None or aa.account_type != "CREDIT" or aa.state != "ACTIVE":
            return None

        snap_res = (
            self._credit_snapshot_provider(acct.account_id) if self._credit_snapshot_provider is not None else None
        )
        active = [
            o
            for o in self.orders.values()
            if o.account_id == acct.account_id and o.credit_phase in ("WAIT", "PARTIAL")
        ]
        ov = self._credit_admission_overrides.get(acct.account_id, {})
        px_marks: dict[str, int] = dict(ov.get("px_marks_e4", {}))
        if norm.symbol and norm.symbol not in px_marks:
            if quote is not None and quote.last_e4 is not None and quote.last_e4 > 0:
                px_marks[norm.symbol] = quote.last_e4
            elif norm.price_e4 > 0:
                px_marks[norm.symbol] = norm.price_e4
        phys_totals: dict[str, int] = dict(ov.get("phys_total_qty_by_symbol", {}))
        if snap_res is not None and snap_res.snapshot is not None:
            for sym, p in snap_res.snapshot.positions.items():
                phys_totals.setdefault(sym, p.total_qty)

        ct = aa.config.credit
        return check_credit_admission(
            self.db.conn,
            account_id=acct.account_id,
            norm=norm,
            snap_result=snap_res,
            active_orders=active,
            schedule=aa.fee_schedule,
            now_us=self._clock.now_us(),
            today=self._clock.trading_day(),
            px_marks_e4=px_marks,
            reflected_order_uids=ov.get("reflected_order_uids", ()),
            debit_reflected_order_uids=ov.get("debit_reflected_order_uids", ()),
            margin_bp_default=int(ov.get("margin_bp_default", ct.margin_bp_default if ct is not None else 10_000)),
            buffer_e4=int(ov.get("buffer_e4", ct.buffer_e4 if ct is not None else 0)),
            block_bp=int(ov.get("block_bp", ct.block_bp if ct is not None else 15_000)),
            emergency_bp=int(ov.get("emergency_bp", ct.emergency_bp if ct is not None else 13_000)),
            due_warn_days=int(ov.get("due_warn_days", ct.due_warn_days if ct is not None else 7)),
            need_due_e4_override=ov.get("need_due_e4_override"),
            phys_total_qty_by_symbol=phys_totals,
            allow_debt_biz=ov.get("allow_debt_biz"),
        )

    def apply_credit_fact(
        self,
        *,
        account_id: str,
        fact_key: str,
        kind: str,
        source: Mapping[str, Any],
        legs: Sequence[CreditLegSpec] = (),
        order_uid: int | None = None,
        corrects_fact_id: int | None = None,
        new_contract: Mapping[str, Any] | None = None,
        close_contract_key: str | None = None,
        actor: str = "system",
        now_us: int | None = None,
    ) -> CreditFactResult:
        """Apply a non-settling CREDIT fact inside a single UoW and refresh affected in-memory order cache."""
        ts_us = now_us if now_us is not None else self._clock.now_us()
        with UnitOfWork(self.db) as uow:
            res = self.credit_ledger.apply_credit_fact_uow(
                uow,
                account_id=account_id,
                fact_key=fact_key,
                kind=kind,
                source=source,
                legs=legs,
                order_uid=order_uid,
                corrects_fact_id=corrects_fact_id,
                new_contract=new_contract,
                close_contract_key=close_contract_key,
                settle_order=False,
                actor=actor,
                ts_us=ts_us,
            )
            reloaded: list[Order] = []
            touched_uids = {uid for uid in [order_uid, *(lg.order_uid for lg in legs)] if uid is not None}
            for uid in touched_uids:
                fresh = self.repo.get_order(uid)
                if fresh is not None:
                    reloaded.append(fresh)
            if reloaded:
                def _reindex_orders() -> None:
                    for ro in reloaded:
                        self._index_order(ro)

                uow.after_commit_state(_reindex_orders)
        return res

    def settle_credit_order(
        self,
        order_uid: int,
        *,
        fact_key: str,
        source: Mapping[str, Any],
        legs: Sequence[CreditLegSpec] = (),
        close_contract_key: str | None = None,
        actor: str = "system",
        now_us: int | None = None,
    ) -> CreditFactResult:
        """Close a shared CREDIT order in a single UoW via a FINAL fact (only path that releases ORDER lock)."""
        ts_us = now_us if now_us is not None else self._clock.now_us()
        with UnitOfWork(self.db) as uow:
            order = self.repo.get_order(order_uid)
            if order is None:
                raise GatewayError(E_ORDER_NOT_FOUND, f"order {order_uid} not found")
            if order.credit_phase not in ("WAIT", "PARTIAL"):
                raise GatewayError(
                    E_CONFLICT,
                    f"order {order_uid} credit_phase={order.credit_phase!r} cannot be settled",
                )
            if order.fee_ver is None or self.allocation is None:
                raise GatewayError(E_CONFLICT, f"order {order_uid} missing fee_ver or allocation engine")
            sched = self.allocation.require_fee_schedule(order.fee_ver, conn=self.db.conn)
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
            sum_pend = int(l_row[0]) if l_row is not None else 0
            pending_net = net_gen + sum_pend + add_pend

            ok_settle, reason = is_credit_order_settleable(
                order,
                sched,
                fee_mode=fm,
                proved_debit_e4=order.proved_debit_e4 + add_debit,
                proved_not_exec_e4=order.proved_not_exec_e4 + add_not_exec,
                proved_financed_e4=order.proved_financed_e4 + add_fin,
                pending_net_e4=pending_net,
            )
            if not ok_settle:
                raise GatewayError(
                    E_CONFLICT,
                    f"credit order {order_uid} is not settleable: {reason}",
                    data={"order_uid": order_uid, "reason": reason},
                )

            res = self.credit_ledger.apply_credit_fact_uow(
                uow,
                account_id=order.account_id,
                fact_key=fact_key,
                kind="FINAL",
                source=source,
                legs=legs,
                order_uid=order_uid,
                close_contract_key=close_contract_key,
                settle_order=True,
                actor=actor,
                ts_us=ts_us,
            )
            fresh = self.repo.get_order(order_uid)
            if fresh is not None:
                uow.after_commit_state(lambda: self._index_order(fresh))
        return res

    def bind_reconciler_hooks(
        self,
        *,
        on_need_recon: Callable[[str, str], None],
        on_place_timeout: Callable[[Order], None],
        on_uncancellable: Callable[[int], None] | None = None,
    ) -> None:
        self._on_need_recon = on_need_recon
        self._on_place_timeout = on_place_timeout
        self._on_uncancellable = on_uncancellable

    def bind_allocation(
        self,
        allocation: AllocationEngine,
        strategy_registry: StrategyRegistry,
    ) -> None:
        self.allocation = allocation
        self.strategy_registry = strategy_registry
        allocation.bind_order_settled_hook(self._on_alloc_order_settled)

    def bind_calendar(self, calendar: TradingCalendar) -> None:
        self.calendar = calendar

    def bind_takeover(self, takeover: TakeoverRegistry) -> None:
        self.takeover = takeover

    def is_in_no_cancel_window(self, account_id: str) -> bool:
        """Unified no-cancel window guard (§5.2): applies when session_guard='enforce' or shared account active."""
        if self.calendar is None:
            return False
        enforced = self.config.risk.session_guard == "enforce"
        if not enforced and self.strategy_registry is not None:
            aa = self.strategy_registry.generation.alloc_accounts.get(account_id)
            if aa is not None and aa.state in ("ENABLING", "ACTIVE", "DISABLING"):
                enforced = True
        if not enforced:
            return False
        return self.calendar.is_in_no_cancel_window()

    def _on_alloc_order_settled(self, old: Order, new: Order) -> None:
        """Keep OMS in-memory indices and RiskEngine deltas in sync after AllocationEngine.settle_order."""
        self._index_order(new)
        self.risk.apply_delta(old, new)

    def bind_cancel_verifier(
        self,
        *,
        spawn: Callable[[Coroutine[Any, Any, Any], str], Any],
        probe: Callable[[int], None],
    ) -> None:
        """Task spawner (cancelled on shutdown) and ``Reconciler.request_order_probe`` for SENT verification."""
        self._spawn_bg = spawn
        self._on_order_probe = probe

    def load_from_db(self) -> None:
        today = self._clock.trading_day()
        loaded = self.repo.load_active_and_day_orders(today)
        self.orders.clear()
        self.cid_index.clear()
        self.by_tag.clear()
        self.by_broker.clear()
        self.pending_place.clear()
        for o in loaded:
            self._index_order(o)
        self.risk.rebuild_from_orders(loaded, today=today)
        if self.allocation is not None:
            self.allocation.rebuild_reserves_from_orders(loaded)
        if not self._startup_cancels_loaded:
            self._startup_cancels_loaded = True
            self._load_sent_cancels()

    def _load_sent_cancels(self) -> None:
        """Startup (D15): a SENT cancel's outcome is unknown, so it is never blindly turned back into DEFERRED.

        SENT on a terminal order settles like ``_apply_cancel_rpc_result`` (DONE if CANCELLED, else ABANDONED); SENT
        on a non-terminal order stays SENT and is verified after the account's register reconciliation.
        """
        settle: list[tuple[int, Order]] = []
        for cr in self.repo.list_cancels_in_state("SENT"):
            o = self.orders.get(cr.order_uid) or self.repo.get_order(cr.order_uid)
            if o is None:
                continue
            if o.is_terminal:
                settle.append((cr.cancel_uid, o))
            else:
                self._cancel_verify[cr.cancel_uid] = cr.order_uid
        if not settle:
            return
        now_us = self._clock.now_us()
        try:
            with UnitOfWork(self.db) as uow:
                for cancel_uid, o in settle:
                    self.repo.update_cancel_request(uow, cancel_uid, state=_settled_cancel_state(o), now_us=now_us)
                    self.repo.delete_cancel_target(uow, cancel_uid)
        except Exception:
            log.exception("settling SENT cancels of terminal orders at startup failed")

    def clear_day_caches(self, new_today: str) -> None:
        self.seen_trades.clear()
        self.order_digests.clear()
        # Keep non-terminal, new_today, overnight shared orders with unproven_qty > 0,
        # and unsettled shared CREDIT orders (WAIT/PARTIAL) across trading days (§6.5)
        keep_uids = {
            uid
            for uid, o in self.orders.items()
            if (not o.is_terminal)
            or o.trading_day == new_today
            or (o.unproven_qty > 0 and o.fee_ver is not None)
            or o.credit_phase in ("WAIT", "PARTIAL")
        }
        self.orders = {uid: o for uid, o in self.orders.items() if uid in keep_uids}
        self.cid_index = {(o.strategy_id, o.client_order_id): o.order_uid for o in self.orders.values()}
        self.by_tag = {o.broker_tag: o.order_uid for o in self.orders.values()}
        self.by_broker = {
            (o.account_id, o.trading_day, o.exchange, o.broker_order_id): o.order_uid
            for o in self.orders.values()
            if o.broker_order_id is not None
        }
        self.risk.rebuild_from_orders(self.orders.values(), today=new_today)
        if self.allocation is not None:
            self.allocation.rebuild_reserves_from_orders(self.orders.values())

    def _index_order(self, o: Order) -> None:
        self.orders[o.order_uid] = o
        self.cid_index[(o.strategy_id, o.client_order_id)] = o.order_uid
        self.by_tag[o.broker_tag] = o.order_uid
        if o.broker_order_id is not None:
            self.by_broker[(o.account_id, o.trading_day, o.exchange, o.broker_order_id)] = o.order_uid

    def get_or_load(self, order_uid: int) -> Order | None:
        o = self.orders.get(order_uid)
        if o is not None:
            return o
        o = self.repo.get_order(order_uid)
        if o is not None and not self.db.in_tx:
            self._index_order(o)
        return o

    def get_in_uow(self, uow: UnitOfWork, order_uid: int) -> Order | None:
        """Read order inside an active UoW without mutating live memory indices before commit (P0-1, P2-1)."""
        w = uow.working.get(order_uid)
        if w is not None:
            return w  # type: ignore[no-any-return]
        o = self.orders.get(order_uid)
        if o is not None:
            return o
        return self.repo.get_order(order_uid)

    def reload_order(self, order_uid: int) -> Order | None:
        o = self.repo.get_order(order_uid)
        if o is not None and not self.db.in_tx:
            self._index_order(o)
        return o

    def reload_in_uow(self, uow: UnitOfWork, order_uid: int) -> Order | None:
        """Read latest order state inside UoW (overlay first, then DB; never mutates self.orders)."""
        w = uow.working.get(order_uid)
        if w is not None:
            return w  # type: ignore[no-any-return]
        return self.repo.get_order(order_uid)

    def open_orders(self, account_id: str | None = None, *, uow: UnitOfWork | None = None) -> list[Order]:
        if uow is not None and uow.working:
            out: list[Order] = []
            seen: set[int] = set()
            for uid, w in uow.working.items():
                seen.add(uid)
                if (not w.is_terminal) and (account_id is None or w.account_id == account_id):
                    out.append(w)
            for uid, o in self.orders.items():
                if uid in seen:
                    continue
                if (not o.is_terminal) and (account_id is None or o.account_id == account_id):
                    out.append(o)
            return out
        return [
            o
            for o in self.orders.values()
            if (not o.is_terminal) and (account_id is None or o.account_id == account_id)
        ]

    def open_orders_for(self, owner: str, accounts: Collection[str] | None = None) -> list[Order]:
        """Non-terminal orders of ``owner`` (optionally restricted to ``accounts``), ascending ``order_uid``."""
        return sorted(
            (
                o
                for o in self.orders.values()
                if not o.is_terminal and o.strategy_id == owner and (accounts is None or o.account_id in accounts)
            ),
            key=lambda o: o.order_uid,
        )

    def open_order_counts_by_strategy(self, scopes: Mapping[str, Collection[str]] | None = None) -> dict[str, int]:
        """Non-terminal order count per owner (only owners with >= 1). ``scopes`` = ``{strategy_id: accounts}``
        limits the count to the listed owners and their accounts."""
        counts: dict[str, int] = {}
        for o in self.orders.values():
            if o.is_terminal:
                continue
            if scopes is not None:
                accs = scopes.get(o.strategy_id)
                if accs is None or o.account_id not in accs:
                    continue
            counts[o.strategy_id] = counts.get(o.strategy_id, 0) + 1
        return counts

    # ---- Place Order (§7.4) ----

    def place_order(self, ctx: CallerContext, cmd: PlaceOrderCmd) -> PlaceOrderResult:
        """Synchronous core place_order (no await inside UoW; INV-2, INV-3, INV-6)."""
        t0_us = self._clock.now_us()
        ctx.check_trade(cmd.account_id, cmd.strategy_id)
        acct = self.router.get(cmd.account_id)

        is_shared_credit = False
        if self.strategy_registry is not None:
            _aa_pre = self.strategy_registry.generation.alloc_accounts.get(acct.account_id)
            is_shared_credit = (
                _aa_pre is not None
                and _aa_pre.account_type == "CREDIT"
                and _aa_pre.state in ("ENABLING", "ACTIVE", "DISABLING")
            )

        inst_detail = self.quotes.get_cached_instrument(cmd.symbol.strip().upper()) if cmd.symbol else None
        tick_e4 = inst_detail.price_tick_e4 if inst_detail is not None else None
        norm = normalize_and_validate_order(
            acct, cmd, self.policy, tick_e4=tick_e4, shared_credit=is_shared_credit
        )
        fp = fingerprint_v1(norm)

        uid = self.cid_index.get((norm.strategy_id, norm.client_order_id)) or self.repo.find_uid_by_cid(
            norm.strategy_id, norm.client_order_id
        )
        if uid is not None:
            existing = self.get_or_load(uid)
            assert existing is not None
            if existing.req_fingerprint != fp:
                if not _in_caller_scope(ctx, existing):
                    raise _conflict_out_of_scope()
                raise GatewayError(E_IDEMPOTENCY_CONFLICT, "idempotency conflict", data=existing.snapshot())
            return PlaceOrderResult(order=existing.snapshot(), ack_seq=existing.ack_seq, duplicate=True)

        # Availability checks before persistence (transient failures never persisted)
        if self.db.safe_mode:
            raise GatewayError(E_SAFE_MODE, f"gateway in SAFE_MODE: {self.db.safe_mode_reason}")
        link = self.agents.current_link(acct.agent_id)
        if link is None:
            raise GatewayError(E_AGENT_OFFLINE, f"agent {acct.agent_id} is offline")
        readiness = self.agents.account_state(acct.account_id)
        if readiness is AccountReadiness.RECONCILING:
            raise GatewayError(E_ACCOUNT_NOT_READY, f"account {acct.account_id} is reconciling")
        if readiness is AccountReadiness.DEGRADED:
            raise GatewayError(E_AGENT_DEGRADED, f"account {acct.account_id} is degraded")
        if readiness is not AccountReadiness.READY:
            raise GatewayError(E_AGENT_OFFLINE, f"account {acct.account_id} is {readiness.value}")
        if not link.rpc.has_capacity():
            raise GatewayError(E_BUSY, f"agent {acct.agent_id} inflight RPC cap reached")

        now_us = self._clock.now_us()
        tdate = self._clock.trading_date()
        tday = tdate.strftime("%Y%m%d")

        # Re-verify ownership, switch barrier, takeover gate, workbench prohibition, and shared readiness
        # inside this synchronous segment (prevents preflight-to-place races, §5.1, §6.1, §9.4).
        order_fee_ver: int | None = None
        if self.strategy_registry is not None:
            gen = self.strategy_registry.generation
            st_snap = gen.strategies.get(norm.strategy_id)
            if st_snap is not None and st_snap.desired.action == "switch_wait":
                raise GatewayError(
                    E_ACCOUNT_NOT_READY,
                    f"strategy {norm.strategy_id} config switch is pending",
                    data={"reason": "config_switching"},
                )
        if self.takeover is not None:
            self.takeover.check_place_gate(
                norm.strategy_id,
                takeover_id=cmd.takeover_id or ctx.takeover_id,
                takeover_round=cmd.takeover_round,
            )
        if self.strategy_registry is not None:
            gen = self.strategy_registry.generation
            aa = gen.alloc_accounts.get(acct.account_id)
            if norm.strategy_id.lower().startswith("wb_"):
                if aa is not None and aa.state in ("ENABLING", "ACTIVE", "DISABLING"):
                    raise GatewayError(
                        E_FORBIDDEN,
                        f"workbench orders are forbidden on shared account {acct.account_id}",
                    )
                for pub in gen.published_strategies.values():
                    if pub.config.exclusive_accounts and acct.account_id in pub.config.allowed_accounts:
                        raise GatewayError(
                            E_FORBIDDEN,
                            f"workbench orders are forbidden on exclusive strategy account {acct.account_id}",
                        )
            if aa is not None:
                if aa.state == "ENABLING":
                    raise GatewayError(
                        E_ACCOUNT_NOT_READY,
                        f"shared account {acct.account_id} is enabling",
                        data={"reason": "alloc_enable_pending"},
                    )
                if aa.state == "DISABLING":
                    raise GatewayError(
                        E_ACCOUNT_NOT_READY,
                        f"shared account {acct.account_id} is disabling",
                        data={"reason": "alloc_disable_pending"},
                    )
                if aa.state == "ACTIVE":
                    owner_snap = aa.owners.get(norm.strategy_id)
                    if owner_snap is not None and (owner_snap.state == "RETIRED" or owner_snap.trade_suspended):
                        raise GatewayError(
                            E_ACCOUNT_NOT_READY,
                            f"owner {norm.strategy_id} is retired on shared account {acct.account_id}",
                            data={"reason": "owner_retired"},
                        )
                    tradable = gen.tradable_by_account.get(acct.account_id, frozenset())
                    if norm.strategy_id not in tradable:
                        raise GatewayError(
                            E_FORBIDDEN,
                            f"strategy {norm.strategy_id} is not authorized to trade shared account {acct.account_id}",
                        )
                    if aa.account_type == "CREDIT":
                        if norm.price_type is not PriceType.LIMIT or norm.biz not in SHARED_CREDIT_WHITELIST_BIZ:
                            raise GatewayError(
                                E_INVALID_PARAM,
                                "shared CREDIT accounts only support whitelisted LIMIT credit orders",
                            )
                        if aa.account_day != tday:
                            raise GatewayError(
                                E_ACCOUNT_NOT_READY,
                                f"shared account {acct.account_id} account_day={aa.account_day} != today={tday}",
                                data={"reason": "account_day_pending"},
                            )
                        order_fee_ver = aa.fee_ver
                    else:
                        if norm.price_type is not PriceType.LIMIT or norm.biz not in (OrderBiz.BUY, OrderBiz.SELL):
                            raise GatewayError(
                                E_INVALID_PARAM,
                                "shared accounts only support LIMIT BUY/SELL orders",
                            )
                        if aa.account_day != tday:
                            raise GatewayError(
                                E_ACCOUNT_NOT_READY,
                                f"shared account {acct.account_id} account_day={aa.account_day} != today={tday}",
                                data={"reason": "account_day_pending"},
                            )
                        max_age_us = aa.config.snapshot_max_age_s * 1_000_000
                        if not self.risk.cache.has_complete_snapshot(
                            acct.account_id, link_epoch=link.link_epoch, max_age_us=max_age_us
                        ):
                            raise GatewayError(
                                E_ACCOUNT_NOT_READY,
                                f"shared account {acct.account_id} physical snapshot is missing or stale",
                                data={"reason": "snapshot_stale"},
                            )
                        order_fee_ver = aa.fee_ver
                elif aa.state == "DISABLED":
                    owner_snap = aa.owners.get(norm.strategy_id)
                    if owner_snap is not None and owner_snap.trade_suspended:
                        raise GatewayError(
                            E_ACCOUNT_NOT_READY,
                            f"former owner {norm.strategy_id} remains suspended after disable on {acct.account_id}",
                            data={"reason": "owner_retired"},
                        )

        quote = self.quotes.get_cached_quote(norm.symbol) if norm.symbol else None
        decision = self.risk.check(acct, norm, quote=quote, instrument=inst_detail)

        with UnitOfWork(self.db) as uow:
            counter = self.repo.allocate_tag_counter(uow, self.config.node_id, tday)
            tag = make_tag(self.config.orders.broker_tag_prefix, self.config.node_id, tdate, counter)

            if decision.ok:
                credit_terms_json: str | None = None
                credit_phase: str | None = None
                if is_shared_credit:
                    cdec = decision.credit_decision
                    if cdec is None or not cdec.ok:
                        raise GatewayError(E_CONFLICT, "missing credit admission decision on shared CREDIT")
                    g_row = uow.execute(
                        "SELECT risk_rev, snapshot_key FROM alloc_credit_gate WHERE account_id = ?",
                        (acct.account_id,),
                    ).fetchone()
                    if g_row is None or int(g_row[0]) != cdec.risk_rev or g_row[1] != cdec.snapshot_key:
                        raise GatewayError(
                            E_CONFLICT,
                            f"credit admission CAS mismatch on {acct.account_id}",
                            data={"reason": "credit_cas_mismatch"},
                        )
                    credit_terms_json = cdec.credit_terms_json
                    credit_phase = "WAIT"

                req_id = link.rpc.reserve_req_id()
                order = Order(
                    order_uid=0,
                    strategy_id=norm.strategy_id,
                    client_order_id=norm.client_order_id,
                    account_id=acct.account_id,
                    account_type=acct.account_type,
                    trading_day=tday,
                    exchange=norm.exchange,
                    symbol=norm.symbol,
                    biz=norm.biz,
                    risk_class=norm.risk_class,
                    side=norm.side,
                    price_type=norm.price_type,
                    price_e4=norm.price_e4,
                    protect_price_e4=norm.protect_price_e4,
                    qty=norm.qty,
                    amount_e4=norm.amount_e4,
                    op_type=norm.op_type,
                    order_type=norm.order_type,
                    pr_type=norm.pr_type,
                    ref_price_e4=decision.ref_price_e4,
                    notional_e4=decision.notional_e4,
                    broker_tag=tag,
                    broker_order_id=None,
                    state=OrderState.SUBMITTING,
                    state_source=StateSource.GATEWAY,
                    broker_status=None,
                    filled_qty=0,
                    filled_amount_e4=0,
                    avg_price_e4=None,
                    status_filled_qty=0,
                    status_filled_amount_e4=0,
                    trade_qty_sum=0,
                    trade_amount_sum_e4=0,
                    cancel_state=CancelState.NONE,
                    reject_code=None,
                    reject_msg=None,
                    recon_flag=None,
                    grace_enter_gen=None,
                    grace_enter_aseq=None,
                    grace_deadline_us=None,
                    grace_misses=0,
                    req_fingerprint=fp,
                    agent_id=acct.agent_id,
                    agent_instance_id=link.instance_id,
                    link_epoch=link.link_epoch,
                    agent_req_id=req_id,
                    last_obs_gen=0,
                    last_obs_aseq=0,
                    last_obs_qseq=0,
                    ack_seq=None,
                    tags=norm.tags,
                    created_us=now_us,
                    sent_us=now_us,
                    dispatched_us=None,
                    broker_ack_us=None,
                    updated_us=now_us,
                    terminal_us=None,
                    version=0,
                    fee_ver=order_fee_ver,
                    credit_terms_json=credit_terms_json,
                    credit_phase=credit_phase,
                )
                self.repo.insert_order(uow, order)
                if self.allocation is not None and order.fee_ver is not None:
                    self.allocation.init_order_posted_in_uow(uow, order.order_uid)
                self.risk.record_daily_action(uow, acct.account_id, "PLACE")
                ev = self.bus.emit(
                    uow, acct.account_id, norm.strategy_id, "ack", order.order_uid, AckPayload.place(True, order)
                )
                order.ack_seq = ev.seq
                self.repo.set_ack_seq(uow, order.order_uid, ev.seq)

                agent_params = self._build_agent_place_params(acct, order, agent_symbol=norm.agent_symbol)
                uow.after_commit_state(lambda: self._on_place_committed_state(order, link, req_id))
                uow.after_commit_io(lambda: self._dispatch_place_to_agent(order, link, req_id, agent_params))
            else:
                order = Order(
                    order_uid=0,
                    strategy_id=norm.strategy_id,
                    client_order_id=norm.client_order_id,
                    account_id=acct.account_id,
                    account_type=acct.account_type,
                    trading_day=tday,
                    exchange=norm.exchange,
                    symbol=norm.symbol,
                    biz=norm.biz,
                    risk_class=norm.risk_class,
                    side=norm.side,
                    price_type=norm.price_type,
                    price_e4=norm.price_e4,
                    protect_price_e4=norm.protect_price_e4,
                    qty=norm.qty,
                    amount_e4=norm.amount_e4,
                    op_type=norm.op_type,
                    order_type=norm.order_type,
                    pr_type=norm.pr_type,
                    ref_price_e4=decision.ref_price_e4,
                    notional_e4=decision.notional_e4,
                    broker_tag=tag,
                    broker_order_id=None,
                    state=OrderState.REJECTED,
                    state_source=StateSource.GATEWAY,
                    broker_status=None,
                    filled_qty=0,
                    filled_amount_e4=0,
                    avg_price_e4=None,
                    status_filled_qty=0,
                    status_filled_amount_e4=0,
                    trade_qty_sum=0,
                    trade_amount_sum_e4=0,
                    cancel_state=CancelState.NONE,
                    reject_code=decision.code,
                    reject_msg=decision.msg,
                    recon_flag=None,
                    grace_enter_gen=None,
                    grace_enter_aseq=None,
                    grace_deadline_us=None,
                    grace_misses=0,
                    req_fingerprint=fp,
                    agent_id=acct.agent_id,
                    agent_instance_id=link.instance_id,
                    link_epoch=link.link_epoch,
                    agent_req_id=None,
                    last_obs_gen=0,
                    last_obs_aseq=0,
                    last_obs_qseq=0,
                    ack_seq=None,
                    tags=norm.tags,
                    created_us=now_us,
                    sent_us=None,
                    dispatched_us=None,
                    broker_ack_us=None,
                    updated_us=now_us,
                    terminal_us=now_us,
                    version=0,
                )
                self.repo.insert_order(uow, order)
                if (
                    is_shared_credit
                    and decision.credit_decision is not None
                    and decision.credit_decision.write_block is not None
                ):
                    b_reason, b_scope, b_sev, b_ops = decision.credit_decision.write_block
                    record_credit_block_in_uow(
                        uow,
                        account_id=acct.account_id,
                        reason=b_reason,
                        scope_key=b_scope,
                        severity=b_sev,
                        blocked_ops_json=b_ops,
                        evidence_key=f"order_reject:{tag}",
                        actor="system:credit_admission",
                        ts_us=now_us,
                    )
                self.risk.on_order_committed_in_uow(uow, order)
                ev = self.bus.emit(
                    uow, acct.account_id, norm.strategy_id, "ack", order.order_uid, AckPayload.place(False, order)
                )
                order.ack_seq = ev.seq
                self.repo.set_ack_seq(uow, order.order_uid, ev.seq)
                uow.after_commit_state(lambda: self._index_order(order))

        self.place_latency_us.append(max(0, self._clock.now_us() - t0_us))
        if len(self.place_latency_us) > 4096:
            del self.place_latency_us[:2048]
        return PlaceOrderResult(order=order.snapshot(), ack_seq=order.ack_seq, duplicate=False)

    def _on_place_committed_state(self, order: Order, link: AgentLink, req_id: int) -> None:
        self._index_order(order)
        self.risk.apply_delta(None, order)
        if self.allocation is not None and order.fee_ver is not None:
            self.allocation.apply_order_reserve_delta(None, order)
        self.pending_place[(link.agent_id, link.link_epoch, req_id)] = order.order_uid

    def _build_agent_place_params(self, acct: AccountRef, order: Order, *, agent_symbol: str) -> dict[str, Any]:
        if order.biz is OrderBiz.DIRECT_REPAY:
            assert order.amount_e4 is not None
            order_type, vol = resolve_direct_repay_params(self.config.orders.direct_repay_encoding, order.amount_e4)
            price_f = 0.0
        elif order.biz is OrderBiz.RETURN_STOCK:
            order_type = order.order_type
            vol = order.qty
            price_f = 0.0
        else:
            order_type = order.order_type
            vol = order.qty
            px_e4 = order.protect_price_e4 if (order.price_e4 == 0 and order.protect_price_e4) else order.price_e4
            price_f = e4_to_float(px_e4)

        return {
            "broker_account_id": acct.broker_account_id,
            "account_type": acct.account_type.value,
            "op_type": order.op_type,
            "order_type": order_type,
            "symbol": agent_symbol,
            "pr_type": order.pr_type,
            "price": price_f,
            "volume": vol,
            "strategy_name": self.config.orders.qmt_strategy_name,
            "broker_tag": order.broker_tag,
            "quick_trade": QUICK_TRADE_IMMEDIATE,
            "ttl_ms": self.config.orders.agent_place_ttl_ms,
        }

    def _dispatch_place_to_agent(
        self,
        order: Order,
        link: AgentLink,
        req_id: int,
        params: dict[str, Any],
    ) -> None:
        if self._inject_after_commit_io_error:
            self._inject_after_commit_io_error = False
            raise RuntimeError("injected after_commit_io send failure")
        timeout_s = self.config.agent_listen.rpc_timeouts_ms.timeout_s("place_order")
        try:
            _rid, fut = link.rpc.send_request(
                "place_order",
                params,
                timeout_s=timeout_s,
                req_id=req_id,
                deliver_late=True,
            )
        except GatewayError as exc:
            # Frame never left this process (session closed / HI overflow): same handling as a lost link.
            self.pending_place.pop((link.agent_id, link.link_epoch, req_id), None)
            if exc.code in (E_AGENT_OFFLINE, E_BUSY):
                self._mark_order_probe(order.order_uid)
                return
            raise
        fut.add_done_callback(lambda f: self._on_place_rpc_done(link, req_id, order.order_uid, f))

    def _on_place_rpc_done(
        self,
        link: AgentLink,
        req_id: int,
        order_uid: int,
        fut: asyncio.Future[dict[str, Any]],
    ) -> None:
        self.pending_place.pop((link.agent_id, link.link_epoch, req_id), None)
        if fut.cancelled():
            return
        exc = fut.exception()
        if exc is None:
            self._apply_place_rpc_result(order_uid, ok=True, err_code=None, err_msg=None)
        elif isinstance(exc, GatewayError):
            if exc.code in ("E_TIMEOUT", E_AGENT_OFFLINE):
                self._mark_order_probe(order_uid)
                if exc.code == "E_TIMEOUT" and self._on_place_timeout is not None:
                    o = self.get_or_load(order_uid)
                    if o is not None and not o.is_terminal:
                        self._on_place_timeout(o)
            else:
                self._apply_place_rpc_result(order_uid, ok=False, err_code=exc.code, err_msg=exc.msg)
        else:
            self._apply_place_rpc_result(order_uid, ok=False, err_code=E_QMT_EXCEPTION, err_msg=str(exc))

    def on_late_rpc_response(
        self,
        link: AgentLink,
        req_id: int,
        method: str,
        payload: dict[str, Any] | None,
        err: ErrorBody | None,
    ) -> None:
        if method == "place_order":
            uid = self.pending_place.pop((link.agent_id, link.link_epoch, req_id), None)
            if uid is None:
                # Find by (agent_id, link_epoch, agent_req_id)
                for o in self.orders.values():
                    if o.agent_id == link.agent_id and o.link_epoch == link.link_epoch and o.agent_req_id == req_id:
                        uid = o.order_uid
                        break
            if uid is not None:
                if err is None:
                    self._apply_place_rpc_result(uid, ok=True, err_code=None, err_msg=None)
                else:
                    self._apply_place_rpc_result(uid, ok=False, err_code=err.code, err_msg=err.msg)
        elif method == "cancel_order":
            pair = self.pending_cancel.pop((link.agent_id, link.link_epoch, req_id), None)
            if pair is not None:
                order_uid, cancel_uid = pair
                accepted = bool(payload.get("accepted", False)) if (err is None and payload) else False
                uncancellable = (
                    err is None
                    and not accepted
                    and isinstance(payload, dict)
                    and payload.get("cancellable") is False
                )
                err_msg = (
                    err.msg
                    if err is not None
                    else (
                        ""
                        if accepted
                        else (
                            "broker cancel returned False (not cancellable)"
                            if uncancellable
                            else "broker cancel returned False"
                        )
                    )
                )
                self._apply_cancel_rpc_result(
                    order_uid,
                    cancel_uid,
                    accepted=accepted,
                    err_code=err.code if err is not None else (None if accepted else E_QMT_CANCEL_FAILED),
                    err_msg=err_msg,
                )
                if uncancellable and self._on_uncancellable is not None:
                    try:
                        self._on_uncancellable(order_uid)
                    except Exception as cb_exc:
                        log.warning("on_uncancellable hook failed for order %d: %s", order_uid, cb_exc)

    def _apply_place_rpc_result(
        self,
        order_uid: int,
        *,
        ok: bool,
        err_code: str | None,
        err_msg: str | None,
    ) -> None:
        old = self.get_or_load(order_uid)
        if old is None:
            return
        now_us = self._clock.now_us()
        n = old.evolve()
        emit_update = False
        if ok:
            n.dispatched_us = now_us
            if old.state is OrderState.SUBMITTING:
                n.set_state(OrderState.SUBMITTED, StateSource.GATEWAY, now_us=now_us)
                n.version = old.version + 1
                n.updated_us = now_us
                emit_update = True
        else:
            if old.state is OrderState.SUBMITTING:
                n.set_state(OrderState.REJECTED, StateSource.GATEWAY, now_us=now_us)
                n.reject_code = err_code or E_QMT_EXCEPTION
                n.reject_msg = err_msg or ""
                n.version = old.version + 1
                n.updated_us = now_us
                emit_update = True
            else:
                return

        with UnitOfWork(self.db) as uow:
            self._commit_order_change(uow, old, n, emit_update=emit_update)

    def _mark_order_probe(self, order_uid: int) -> None:
        old = self.get_or_load(order_uid)
        if old is None or old.is_terminal or old.broker_order_id is not None:
            return
        n = old.evolve()
        n.recon_flag = "PROBE"
        n.updated_us = self._clock.now_us()
        with UnitOfWork(self.db) as uow:
            self._commit_order_change(uow, old, n, emit_update=False)

    # ---- Cancel Order (§7.5) ----

    def cancel_order(
        self,
        ctx: CallerContext,
        account_id: str,
        *,
        order_uid: int | None = None,
        strategy_id: str | None = None,
        client_order_id: str | None = None,
        client_cancel_id: str | None = None,
        source: str = "CALLER",
    ) -> CancelResult:
        ctx.check_account(account_id)
        if order_uid is None:
            if not strategy_id or not client_order_id:
                raise GatewayError(E_INVALID_PARAM, "must provide order_uid or (strategy_id, client_order_id)")
            order_uid = self.cid_index.get((strategy_id, client_order_id)) or self.repo.find_uid_by_cid(
                strategy_id, client_order_id
            )
            if order_uid is None:
                raise GatewayError(E_ORDER_NOT_FOUND, "order not found")

        order = self.get_or_load(order_uid)
        if order is None or order.account_id != account_id:
            raise GatewayError(E_ORDER_NOT_FOUND, f"order {order_uid} not found on account {account_id}")

        if source != "KILL":
            ctx.check_trade(account_id, order.strategy_id)

        # Idempotent client_cancel_id (Carbon P2-2: reject cross-order reuse). Looked up before the terminal check and
        # the cancel rate limit so a retry returns the first result even once that cancel made the order terminal.
        if client_cancel_id is not None:
            prev_c = self.repo.find_cancel_by_idem(order.strategy_id, client_cancel_id)
            if prev_c is not None:
                if prev_c.order_uid != order.order_uid:
                    prev_o = self.get_or_load(prev_c.order_uid)
                    if prev_o is None or not _in_caller_scope(ctx, prev_o):
                        raise _conflict_out_of_scope()
                    raise GatewayError(
                        E_IDEMPOTENCY_CONFLICT,
                        f"client_cancel_id {client_cancel_id!r} already bound to order_uid={prev_c.order_uid}",
                        data={"existing_order_uid": prev_c.order_uid, "cancel_uid": prev_c.cancel_uid},
                    )
                return CancelResult(
                    cancel_uid=prev_c.cancel_uid,
                    order=order.snapshot(),
                    cancel_state=order.cancel_state,
                    ack_seq=None,
                )

        # DISCONNECT (grace-expiry cancel) is exempt from the cancel rate limit only; KILL from all caller checks.
        if source not in ("KILL", "DISCONNECT"):
            self.risk.check_cancel_rate(account_id)

        if order.is_terminal:
            raise GatewayError(E_ORDER_TERMINAL, f"order {order_uid} is already terminal ({order.state.value})")

        # Dedup rapid key-less resend while SENT/ACCEPTED within cancel_resend_ms. A request carrying a (new)
        # client_cancel_id always gets its own persisted, key-bound request so a same-key retry or a cross-order
        # reuse resolves deterministically (D11).
        now_m = self._clock.mono()
        resend_s = self.config.orders.cancel_resend_ms / 1000.0
        last_sent = self._last_cancel_sent_mono.get(order.order_uid, -1e9)
        if (
            client_cancel_id is None
            and order.cancel_state in (CancelState.SENT, CancelState.ACCEPTED)
            and (now_m - last_sent) < resend_s
        ):
            return CancelResult(
                cancel_uid=0,
                order=order.snapshot(),
                cancel_state=order.cancel_state,
                ack_seq=None,
            )

        acct = self.router.get(account_id)
        link = self.agents.current_link(acct.agent_id)
        readiness = self.agents.account_state(account_id)
        can_send_now = (
            order.broker_order_id is not None
            and link is not None
            and readiness in (AccountReadiness.READY, AccountReadiness.DEGRADED)
            and not self.is_in_no_cancel_window(account_id)
        )
        c_state = "SENT" if can_send_now else "DEFERRED"
        new_cancel_state = CancelState.SENT if can_send_now else CancelState.DEFERRED
        now_us = self._clock.now_us()

        n = order.evolve()
        n.cancel_state = new_cancel_state
        n.version = order.version + 1
        n.updated_us = now_us

        enqueued: list[bool] = []
        with UnitOfWork(self.db) as uow:
            cancel_uid = self.repo.insert_cancel_request(
                uow,
                order_uid=order.order_uid,
                strategy_id=order.strategy_id,
                client_cancel_id=client_cancel_id,
                source=source,
                state=c_state,
                now_us=now_us,
            )
            self._commit_order_change(uow, order, n, emit_update=False)
            ev = self.bus.emit(
                uow,
                account_id,
                order.strategy_id,
                "ack",
                order.order_uid,
                AckPayload.cancel(True, n, cancel_uid=cancel_uid),
            )
            if can_send_now and link is not None:
                assert order.broker_order_id is not None
                self.risk.record_daily_action(uow, account_id, "CANCEL")
                self.repo.set_cancel_target(uow, cancel_uid, _cancel_target(link))
                uow.after_commit_io(
                    lambda: enqueued.append(
                        self._dispatch_cancel_to_agent(
                            acct, link, order.order_uid, cancel_uid, order.broker_order_id or ""
                        )
                    )
                )

        if can_send_now and not (enqueued and enqueued[0]):
            # Never report a cancel whose frame did not reach the Agent link send queue as SENT (D15).
            cur = self.orders.get(order.order_uid)
            return CancelResult(
                cancel_uid=cancel_uid,
                order=cur.snapshot() if cur is not None else n.snapshot(),
                cancel_state=CancelState.DEFERRED,
                ack_seq=ev.seq,
            )
        return CancelResult(
            cancel_uid=cancel_uid,
            order=n.snapshot(),
            cancel_state=new_cancel_state,
            ack_seq=ev.seq,
        )

    def _dispatch_cancel_to_agent(
        self,
        acct: AccountRef,
        link: AgentLink,
        order_uid: int,
        cancel_uid: int,
        broker_order_id: str,
    ) -> bool:
        """Enqueue the cancel RPC; when it cannot be enqueued, revert request and order to DEFERRED (returns False)."""
        timeout_s = self.config.agent_listen.rpc_timeouts_ms.timeout_s("cancel_order")
        try:
            req_id, fut = link.rpc.send_request(
                "cancel_order",
                {
                    **link.p_acc(acct),
                    "broker_order_id": broker_order_id,
                    "cancel_key": str(cancel_uid),
                },
                timeout_s=timeout_s,
                deliver_late=True,
            )
        except Exception as exc:
            log.warning("cancel %d of order %d not enqueued (%s); reverting to DEFERRED", cancel_uid, order_uid, exc)
            self._revert_cancel_to_deferred(order_uid, cancel_uid)
            return False
        self._last_cancel_sent_mono[order_uid] = self._clock.mono()
        self.pending_cancel[(link.agent_id, link.link_epoch, req_id)] = (order_uid, cancel_uid)
        fut.add_done_callback(lambda f: self._on_cancel_rpc_done(link, req_id, order_uid, cancel_uid, f))
        return True

    def _revert_cancel_to_deferred(self, order_uid: int, cancel_uid: int) -> None:
        """Provably-unsent SENT cancel -> DEFERRED (request + order ``cancel_state``, ``order_update``, anchor dropped).

        If this UoW fails the cancel is remembered and the 1 s periodic retry redoes the revert first.
        """
        try:
            with UnitOfWork(self.db) as uow:
                row = self.repo.get_cancel_request(cancel_uid)
                if row is not None and row.state == "SENT":
                    now_us = self._clock.now_us()
                    self.repo.update_cancel_request(uow, cancel_uid, state="DEFERRED", now_us=now_us)
                    self.repo.delete_cancel_target(uow, cancel_uid)
                    old = self.get_in_uow(uow, order_uid)
                    if old is not None and not old.is_terminal and old.cancel_state is CancelState.SENT:
                        n = old.evolve()
                        n.cancel_state = CancelState.DEFERRED
                        n.version = old.version + 1
                        n.updated_us = now_us
                        self._commit_order_change(uow, old, n, emit_update=True)
                uow.after_commit_state(partial(self._forget_cancel, cancel_uid))
        except Exception:
            log.exception("reverting cancel %d of order %d to DEFERRED failed; will retry", cancel_uid, order_uid)
            self._cancel_revert_pending[cancel_uid] = order_uid

    def _on_cancel_rpc_done(
        self,
        link: AgentLink,
        req_id: int,
        order_uid: int,
        cancel_uid: int,
        fut: asyncio.Future[dict[str, Any]],
    ) -> None:
        self.pending_cancel.pop((link.agent_id, link.link_epoch, req_id), None)
        if fut.cancelled():
            return
        exc = fut.exception()
        if exc is None:
            res = fut.result()
            accepted = bool(res.get("accepted", False))
            uncancellable = (not accepted) and (res.get("cancellable") is False)
            err_msg = (
                ""
                if accepted
                else (
                    "broker cancel returned False (not cancellable)"
                    if uncancellable
                    else "broker cancel returned False"
                )
            )
            self._apply_cancel_rpc_result(
                order_uid,
                cancel_uid,
                accepted=accepted,
                err_code=None if accepted else E_QMT_CANCEL_FAILED,
                err_msg=err_msg,
            )
            if uncancellable and self._on_uncancellable is not None:
                try:
                    self._on_uncancellable(order_uid)
                except Exception as cb_exc:
                    log.warning("on_uncancellable hook failed for order %d: %s", order_uid, cb_exc)
        elif isinstance(exc, GatewayError):
            if exc.code in ("E_TIMEOUT", E_AGENT_OFFLINE):
                return
            self._apply_cancel_rpc_result(
                order_uid,
                cancel_uid,
                accepted=False,
                err_code=E_QMT_CANCEL_FAILED,
                err_msg=exc.msg,
            )
        else:
            self._apply_cancel_rpc_result(
                order_uid,
                cancel_uid,
                accepted=False,
                err_code=E_QMT_CANCEL_FAILED,
                err_msg=str(exc),
            )

    def _apply_cancel_rpc_result(
        self,
        order_uid: int,
        cancel_uid: int,
        *,
        accepted: bool,
        err_code: str | None,
        err_msg: str,
    ) -> None:
        old = self.get_or_load(order_uid)
        if old is None:
            return
        now_us = self._clock.now_us()
        if old.is_terminal:
            with UnitOfWork(self.db) as uow:
                self.repo.update_cancel_request(uow, cancel_uid, state=_settled_cancel_state(old), now_us=now_us)
                self.repo.delete_cancel_target(uow, cancel_uid)
                uow.after_commit_state(partial(self._forget_cancel, cancel_uid))
            return

        c_state = "ACCEPTED" if accepted else "FAILED"
        if self.repo.has_newer_cancel_request(order_uid, cancel_uid):
            # A late result of a superseded cancel settles only its own request row and anchor; the order's
            # aggregate cancel_state belongs to the newer request and no order_update is emitted for it.
            with UnitOfWork(self.db) as uow:
                self.repo.update_cancel_request(
                    uow,
                    cancel_uid,
                    state=c_state,
                    err_code=err_code,
                    err_msg=err_msg if not accepted else None,
                    now_us=now_us,
                )
                self.repo.delete_cancel_target(uow, cancel_uid)
                uow.after_commit_state(partial(self._forget_cancel, cancel_uid))
            return

        n = old.evolve()
        if accepted:
            n.cancel_state = CancelState.ACCEPTED
            # Do not bump version when no order_update event is emitted (Opus P2-13)
        else:
            n.cancel_state = CancelState.FAILED
            n.version = old.version + 1
        n.updated_us = now_us
        with UnitOfWork(self.db) as uow:
            self.repo.update_cancel_request(
                uow,
                cancel_uid,
                state=c_state,
                err_code=err_code,
                err_msg=err_msg if not accepted else None,
                now_us=now_us,
            )
            self.repo.delete_cancel_target(uow, cancel_uid)
            self._commit_order_change(uow, old, n, emit_update=(not accepted))
            uow.after_commit_state(partial(self._forget_cancel, cancel_uid))

    def flush_deferred_cancels_for_order(self, order_uid: int) -> None:
        """Dispatch DEFERRED cancel requests once broker_order_id is known and account is READY/DEGRADED."""
        order = self.get_or_load(order_uid)
        if order is None:
            return
        deferred = self.repo.list_deferred_cancels(order_uid)
        if not deferred:
            return
        now_us = self._clock.now_us()
        if order.is_terminal:
            with UnitOfWork(self.db) as uow:
                for cr in deferred:
                    self.repo.update_cancel_request(uow, cr.cancel_uid, state="ABANDONED", now_us=now_us)
            return
        if order.broker_order_id is None:
            return
        acct = self.router.get(order.account_id)
        link = self.agents.current_link(acct.agent_id)
        readiness = self.agents.account_state(order.account_id)
        if link is None or readiness not in (AccountReadiness.READY, AccountReadiness.DEGRADED):
            return
        if self.is_in_no_cancel_window(order.account_id):
            return
        if not link.rpc.has_capacity():
            return  # stays DEFERRED; the 1 s periodic retry sends it once in-flight RPCs drain

        latest = deferred[-1]
        n = order.evolve()
        n.cancel_state = CancelState.SENT
        # Do not bump version since no order_update event is emitted (Opus P2-13)
        n.updated_us = now_us
        with UnitOfWork(self.db) as uow:
            for cr in deferred[:-1]:
                self.repo.update_cancel_request(uow, cr.cancel_uid, state="ABANDONED", now_us=now_us)
            self.repo.update_cancel_request(uow, latest.cancel_uid, state="SENT", now_us=now_us)
            self.risk.record_daily_action(uow, order.account_id, "CANCEL")
            self.repo.set_cancel_target(uow, latest.cancel_uid, _cancel_target(link))
            self._commit_order_change(uow, order, n, emit_update=False)
            uow.after_commit_io(
                lambda: self._dispatch_cancel_to_agent(
                    acct, link, order.order_uid, latest.cancel_uid, order.broker_order_id or ""
                )
            )

    def flush_deferred_cancels_for_account(self, account_id: str) -> None:
        for o in list(self.orders.values()):
            if o.account_id == account_id and o.cancel_state is CancelState.DEFERRED:
                self.flush_deferred_cancels_for_order(o.order_uid)

    # ---- Cancel hardening: periodic retry and crash-recovery verification of SENT cancels (D15) ----

    def cancel_tick(self) -> None:
        """Called by the 100 ms ticker; runs at most every ``CANCEL_PERIOD_S``: redo failed reverts, verify
        inherited SENT cancels and retry DEFERRED cancels on READY/DEGRADED accounts."""
        now_m = self._clock.mono()
        if self._last_cancel_tick_mono is not None and (now_m - self._last_cancel_tick_mono) < CANCEL_PERIOD_S:
            return
        self._last_cancel_tick_mono = now_m
        for cancel_uid, order_uid in list(self._cancel_revert_pending.items()):
            self._cancel_revert_pending.pop(cancel_uid, None)
            self._revert_cancel_to_deferred(order_uid, cancel_uid)
        ready = {
            a.account_id
            for a in self.router.all_accounts()
            if self.agents.account_state(a.account_id) in (AccountReadiness.READY, AccountReadiness.DEGRADED)
        }
        if self._cancel_verify:
            for account_id in sorted(ready):
                self.verify_sent_cancels(account_id)
        deferred = [
            o.order_uid
            for o in self.orders.values()
            if o.cancel_state is CancelState.DEFERRED and not o.is_terminal and o.account_id in ready
        ]
        for order_uid in deferred:
            self.flush_deferred_cancels_for_order(order_uid)

    def verify_sent_cancels(self, account_id: str) -> None:
        """D15 decision table for SENT cancels inherited from a previous process (after register reconciliation).

        (a) order terminal -> settle; (b) CANCEL_PENDING -> keep SENT; (c) otherwise the anchor must equal the current
        link's ``instance_id:instance_gen`` before ``sys.dispatch_status`` is consulted, else the outcome is uncertain.
        Uncertain cancels are alerted/probed once and afterwards only settled when (a) holds.
        """
        acct = self.router.get(account_id)
        for cancel_uid, order_uid in list(self._cancel_verify.items()):
            order = self.get_or_load(order_uid)
            if order is None:
                self._forget_cancel(cancel_uid)
                continue
            if order.account_id != account_id:
                continue
            if order.is_terminal:
                self._settle_sent_cancel(cancel_uid, order)
                continue
            if order.state is OrderState.CANCEL_PENDING:
                continue
            if cancel_uid in self._cancel_uncertain or cancel_uid in self._cancel_status_inflight:
                continue
            fails = self._cancel_status_failures.get(cancel_uid)
            if fails is not None and self._clock.mono() < fails[1]:
                continue
            link = self.agents.current_link(acct.agent_id)
            if link is None:
                continue
            anchor = self.repo.get_cancel_target(cancel_uid)
            if anchor is None:
                self._cancel_outcome_uncertain(cancel_uid, order_uid, "no_target")
                continue
            if anchor != _cancel_target(link):
                self._cancel_outcome_uncertain(cancel_uid, order_uid, "target_changed")
                continue
            if self._spawn_bg is None:
                continue
            self._cancel_status_inflight.add(cancel_uid)
            self._spawn_bg(self._query_cancel_status(cancel_uid, order_uid, link), f"cancel-verify-{cancel_uid}")

    async def _query_cancel_status(self, cancel_uid: int, order_uid: int, link: AgentLink) -> None:
        key = f"C:{cancel_uid}"
        try:
            raw = await link.rpc.call(
                "sys.dispatch_status",
                {"keys": [key]},
                timeout_s=self.config.agent_listen.rpc_timeouts_ms.timeout_s("sys.dispatch_status"),
            )
            js = msgspec.convert(raw, DispatchStatusDTO, strict=False)
        except asyncio.CancelledError:
            self._cancel_status_inflight.discard(cancel_uid)
            raise
        except Exception as exc:
            self._cancel_status_inflight.discard(cancel_uid)
            log.warning("sys.dispatch_status for cancel %d failed: %s", cancel_uid, exc)
            self._on_cancel_status_failed(cancel_uid, order_uid)
            return
        self._cancel_status_inflight.discard(cancel_uid)
        self._cancel_status_failures.pop(cancel_uid, None)
        self._apply_cancel_status(cancel_uid, order_uid, link, js)

    def _on_cancel_status_failed(self, cancel_uid: int, order_uid: int) -> None:
        if cancel_uid not in self._cancel_verify:
            return
        n_fail = self._cancel_status_failures.get(cancel_uid, (0, 0.0))[0] + 1
        if n_fail >= CANCEL_STATUS_MAX_ATTEMPTS:
            self._cancel_status_failures.pop(cancel_uid, None)
            self._cancel_outcome_uncertain(cancel_uid, order_uid, "status_failed")
            return
        self._cancel_status_failures[cancel_uid] = (n_fail, self._clock.mono() + CANCEL_PERIOD_S * (2 ** (n_fail - 1)))

    def _apply_cancel_status(self, cancel_uid: int, order_uid: int, link: AgentLink, js: DispatchStatusDTO) -> None:
        if cancel_uid not in self._cancel_verify or cancel_uid in self._cancel_uncertain:
            return
        order = self.get_or_load(order_uid)
        if order is None:
            self._forget_cancel(cancel_uid)
            return
        if order.is_terminal:
            self._settle_sent_cancel(cancel_uid, order)
            return
        if order.state is OrderState.CANCEL_PENDING:
            return
        acct = self.router.get(order.account_id)
        if self.agents.current_link(acct.agent_id) is not link:
            return  # link replaced while querying: re-evaluated against the new link next period
        if js.instance_id != link.instance_id:
            self._cancel_outcome_uncertain(cancel_uid, order_uid, "target_changed")
            return
        entry = js.entries.get(f"C:{cancel_uid}")
        if entry is None:
            if js.evicted == 0:
                self._redispatch_unreceived_cancel(cancel_uid, order_uid)
            else:
                self._cancel_outcome_uncertain(cancel_uid, order_uid, "journal_evicted")
            return
        state = entry.state
        if state in (JOURNAL_DONE_ERR, JOURNAL_DROPPED_STALE):
            # Registered by the Agent but failed/dropped before (or inside) the host call: same path as a runtime
            # error reply (E_BUSY "queue full" / DONE_ERR) -> FAILED, never resent automatically.
            self._apply_cancel_rpc_result(
                order_uid,
                cancel_uid,
                accepted=False,
                err_code=E_QMT_CANCEL_FAILED,
                err_msg=entry.err_msg or "agent queue full",
            )
        elif state == JOURNAL_DONE_OK:
            self._cancel_outcome_uncertain(cancel_uid, order_uid, "done_ok_no_result")
        elif state in (JOURNAL_RECEIVED, JOURNAL_DISPATCHING):
            now_m = self._clock.mono()
            first = self._cancel_pending_since.setdefault(cancel_uid, now_m)
            if now_m - first >= self.config.agent_listen.rpc_timeouts_ms.timeout_s("cancel_order"):
                self._cancel_outcome_uncertain(cancel_uid, order_uid, "pending_timeout")
        else:
            self._cancel_outcome_uncertain(cancel_uid, order_uid, "unknown_state")

    def _redispatch_unreceived_cancel(self, cancel_uid: int, order_uid: int) -> None:
        """Anchor matches the live link, its journal has no entry and never evicted: provably never delivered.

        Latest request wins (as in ``flush_deferred_cancels_for_order``): when a newer cancel request for the order
        already exists (e.g. created after the restart and flushed on READY before this status reply arrived), the
        undelivered one is ABANDONED instead of resent and the order's ``cancel_state`` is left to the newer one.
        """
        superseded = False
        try:
            with UnitOfWork(self.db) as uow:
                row = self.repo.get_cancel_request(cancel_uid)
                if row is None or row.state != "SENT":
                    return
                now_us = self._clock.now_us()
                superseded = self.repo.has_newer_cancel_request(order_uid, cancel_uid)
                self.repo.update_cancel_request(
                    uow, cancel_uid, state="ABANDONED" if superseded else "DEFERRED", now_us=now_us
                )
                self.repo.delete_cancel_target(uow, cancel_uid)
                old = self.get_in_uow(uow, order_uid)
                if (
                    not superseded
                    and old is not None
                    and not old.is_terminal
                    and old.cancel_state is CancelState.SENT
                ):
                    n = old.evolve()
                    n.cancel_state = CancelState.DEFERRED
                    n.updated_us = now_us
                    self._commit_order_change(uow, old, n, emit_update=False)
                uow.after_commit_state(partial(self._forget_cancel, cancel_uid))
        except Exception:
            log.exception("re-queueing undelivered cancel %d failed", cancel_uid)
            return
        if not superseded:
            self.flush_deferred_cancels_for_order(order_uid)

    def _settle_sent_cancel(self, cancel_uid: int, order: Order) -> None:
        try:
            with UnitOfWork(self.db) as uow:
                row = self.repo.get_cancel_request(cancel_uid)
                if row is not None and row.state == "SENT":
                    self.repo.update_cancel_request(
                        uow, cancel_uid, state=_settled_cancel_state(order), now_us=self._clock.now_us()
                    )
                self.repo.delete_cancel_target(uow, cancel_uid)
                uow.after_commit_state(partial(self._forget_cancel, cancel_uid))
        except Exception:
            log.exception("settling SENT cancel %d failed", cancel_uid)

    def _cancel_outcome_uncertain(self, cancel_uid: int, order_uid: int, reason: str) -> None:
        """Keep SENT and the anchor, never resend; probe the order and alert exactly once per ``cancel_uid``."""
        if cancel_uid in self._cancel_uncertain:
            return
        self._cancel_uncertain.add(cancel_uid)
        self._cancel_pending_since.pop(cancel_uid, None)
        self._cancel_status_failures.pop(cancel_uid, None)
        if self._on_order_probe is not None:
            try:
                self._on_order_probe(order_uid)
            except Exception:
                log.exception("order probe for uncertain cancel %d failed", cancel_uid)
        self.alerts.emit(
            "CANCEL_OUTCOME_UNCERTAIN",
            level="WARNING",
            msg=f"outcome of cancel {cancel_uid} (order {order_uid}) unknown after restart: {reason}",
            data={"order_uid": order_uid, "cancel_uid": cancel_uid, "reason": reason},
        )

    def _forget_cancel(self, cancel_uid: int) -> None:
        self._cancel_verify.pop(cancel_uid, None)
        self._cancel_uncertain.discard(cancel_uid)
        self._cancel_pending_since.pop(cancel_uid, None)
        self._cancel_status_failures.pop(cancel_uid, None)
        self._cancel_revert_pending.pop(cancel_uid, None)

    def cancel_orders_on_disconnect(
        self, strategy_id: str, allowed_accounts: Collection[str]
    ) -> DisconnectCancelReport:
        """Grace-expiry decision (D15): freeze ``strategy_id``'s non-terminal orders and cancel each one in scope
        with source ``DISCONNECT`` under a restricted context (rate-limit exempt, ``check_trade`` still applies)."""
        allowed = frozenset(allowed_accounts)
        ctx = CallerContext.internal(
            f"nb-disconnect:{strategy_id}",
            allowed_accounts=allowed,
            allowed_owners=frozenset({strategy_id}),
            can_trade=True,
            observe_all=False,
        )
        items: list[DisconnectCancelItem] = []
        counts = {"existing": 0, "sent": 0, "deferred": 0}
        skipped: dict[str, int] = {}
        for o in self.open_orders_for(strategy_id):
            outcome: DisconnectOutcome
            cancel_uid = 0
            code: str | None = None
            if o.account_id not in allowed:
                outcome, code = "skipped", DISCONNECT_OUT_OF_SCOPE
            elif o.cancel_state in (CancelState.SENT, CancelState.ACCEPTED):
                outcome = "existing"
            else:
                try:
                    res = self.cancel_order(ctx, o.account_id, order_uid=o.order_uid, source="DISCONNECT")
                except GatewayError as exc:
                    outcome, code = "skipped", exc.code
                else:
                    cancel_uid = res.cancel_uid
                    if res.cancel_uid == 0:
                        outcome = "existing"
                    elif res.cancel_state is CancelState.SENT:
                        outcome = "sent"
                    else:
                        outcome = "deferred"
            if outcome == "skipped":
                assert code is not None
                skipped[code] = skipped.get(code, 0) + 1
            else:
                counts[outcome] += 1
            items.append(DisconnectCancelItem(o.order_uid, o.account_id, outcome, cancel_uid, code))
        return DisconnectCancelReport(
            strategy_id=strategy_id,
            items=items,
            existing=counts["existing"],
            sent=counts["sent"],
            deferred=counts["deferred"],
            skipped=skipped,
        )

    def cancel_all(
        self,
        ctx: CallerContext,
        *,
        account_id: str | None = None,
        strategy_id: str | None = None,
        symbol: str | None = None,
        source: str = "CALLER",
    ) -> CancelAllResult:
        cancelled: list[CancelResult] = []
        skipped = 0
        norm_sym = symbol.strip().upper() if symbol else None
        for o in list(self.orders.values()):
            if o.is_terminal:
                continue
            if account_id is not None and o.account_id != account_id:
                continue
            if strategy_id is not None and o.strategy_id != strategy_id:
                continue
            if norm_sym is not None and o.symbol != norm_sym:
                continue
            if ctx.allowed_accounts is not None and o.account_id not in ctx.allowed_accounts:
                continue
            if ctx.allowed_owners is not None and o.strategy_id not in ctx.allowed_owners:
                continue
            try:
                res = self.cancel_order(ctx, o.account_id, order_uid=o.order_uid, source=source)
                cancelled.append(res)
            except GatewayError:
                skipped += 1
        return CancelAllResult(cancelled=cancelled, skipped=skipped)

    def resolve_order_reject(self, ctx: CallerContext, order_uid: int, note: str) -> OrderSnapshot:
        old = self.get_or_load(order_uid)
        if old is None:
            raise GatewayError(E_ORDER_NOT_FOUND, f"order {order_uid} not found")
        ctx.check_account(old.account_id)
        if old.is_terminal:
            raise GatewayError(E_ORDER_TERMINAL, f"order {order_uid} is already terminal")
        now_us = self._clock.now_us()
        n = old.evolve()
        n.set_state(OrderState.REJECTED, StateSource.GATEWAY, now_us=now_us)
        n.reject_code = E_MANUAL_RESOLVED
        n.reject_msg = note
        n.recon_flag = "MANUAL"
        n.unproven_qty = 0
        n.unproven_reason = None
        n.version = old.version + 1
        n.updated_us = now_us
        with UnitOfWork(self.db) as uow:
            self._commit_order_change(uow, old, n, emit_update=True)
            self.repo.insert_audit(
                uow,
                now_us=now_us,
                actor=ctx.caller_id,
                action="RESOLVE_ORDER",
                target=str(order_uid),
                detail={"action": "reject", "note": note},
            )
        return n.snapshot()

    # ---- Agent Reliable Event Ingest (§7.8) ----

    def on_agent_event(self, link: AgentLink, env: Envelope, codec: str) -> None:
        if env.aseq is None or env.aseq <= link.ingest_last:
            return
        gap = env.aseq > link.ingest_last + 1
        obs = ObsKey(link.instance_gen, env.aseq, 0)
        now_us = self._clock.now_us()

        # Decode payload BEFORE opening SQLite transaction so wire BadFrameError never touches DB
        dto_o: BrokerOrderDTO | None = None
        dto_t: BrokerTradeDTO | None = None
        dto_e: BrokerOrderErrorDTO | None = None
        if env.t == MSG_ORDER_UPDATE:
            dto_o = decode_payload(env.p, codec, BrokerOrderDTO)
        elif env.t == MSG_TRADE:
            dto_t = decode_payload(env.p, codec, BrokerTradeDTO)
        elif env.t == MSG_ORDER_ERROR:
            dto_e = decode_payload(env.p, codec, BrokerOrderErrorDTO)

        with UnitOfWork(self.db) as uow:
            if dto_o is not None:
                acct = self.agents.route_inbound(link, dto_o.broker_account_id, dto_o.account_type)
                if acct is not None:
                    self.ingest_order(uow, acct, dto_o, obs, "CALLBACK")
            elif dto_t is not None:
                acct = self.agents.route_inbound(link, dto_t.broker_account_id, dto_t.account_type)
                if acct is not None:
                    self.ingest_trade(uow, acct, dto_t, "CALLBACK")
            elif dto_e is not None:
                acct = (
                    self.agents.route_inbound(link, dto_e.broker_account_id, dto_e.account_type)
                    if dto_e.broker_account_id
                    else None
                )
                self.ingest_order_error(uow, acct, dto_e)
            self.repo.set_ingest_aseq(uow, link.agent_id, link.instance_id, link.instance_gen, env.aseq, now_us)

        link.ingest_last = env.aseq
        link.ack_counter_tick(env.aseq, now_us)
        if gap:
            self.alerts.emit(
                "ASEQ_GAP",
                msg=f"agent {link.agent_id} aseq gap -> {env.aseq}",
                data={"agent_id": link.agent_id, "aseq": env.aseq},
            )
            if self._on_need_recon is not None:
                self._on_need_recon(link.agent_id, "aseq_gap")

    def _match_order(
        self,
        uow: UnitOfWork,
        acct: AccountRef,
        b: BrokerOrderObs,
        trading_day: str,
    ) -> Order | None:
        sysid = clean_sysid(b.order_sys_id)
        exch = b.exchange or "NA"
        if sysid is not None:
            bkey = (acct.account_id, trading_day, exch, sysid)
            uid = uow.working_by_broker.get(bkey)
            if uid is None:
                uid = self.by_broker.get(bkey)
            if uid is None:
                uid = self.repo.find_uid_by_broker(acct.account_id, trading_day, exch, sysid)
            if uid is not None:
                return self.get_in_uow(uow, uid)
        parsed = parse_tag(b.remark, self.config.orders.broker_tag_prefix)
        if parsed is not None:
            uid = uow.working_by_tag.get(parsed.raw)
            if uid is None:
                uid = self.by_tag.get(parsed.raw)
            if uid is None:
                uid = self.repo.find_uid_by_tag(parsed.raw)
            if uid is not None:
                o = self.get_in_uow(uow, uid)
                if o is not None and o.account_id == acct.account_id:
                    return o
        return None

    def _check_remark_truncation_or_missing_echo(self, acct: AccountRef, b: BrokerOrderObs) -> None:
        rem = (b.remark or "").strip().upper()
        prefix_node = (self.config.orders.broker_tag_prefix + self.config.node_id).upper()
        today = self._clock.trading_day()
        # Require at least prefix(1)+node(1)+day(3)=5 chars and matching prefix+node to avoid false
        # positives on unrelated short external remarks like "Q" or "Q1" (Opus P2-3).
        if 5 <= len(rem) < 11 and rem.startswith(prefix_node):
            for o in self.orders.values():
                if (
                    o.account_id == acct.account_id
                    and o.trading_day == today
                    and not o.is_terminal
                    and o.broker_tag.startswith(rem)
                ):
                    self.alerts.emit(
                        "REMARK_TRUNCATED",
                        level="CRITICAL",
                        msg=f"broker remark {rem!r} is a proper prefix of broker_tag {o.broker_tag}",
                        data={"account_id": acct.account_id, "remark": rem, "tag": o.broker_tag},
                    )
                    self.agents.set_account_state(acct.account_id, AccountReadiness.DEGRADED, reason="remark_truncated")
                    return

        # REMARK_NOT_ECHOED detection (§14): DONE_OK/SUBMITTED >10s unclaimed order matching symbol/side/qty
        now_us = self._clock.now_us()
        for o in self.orders.values():
            if (
                o.account_id == acct.account_id
                and o.broker_order_id is None
                and o.state is OrderState.SUBMITTED
                and o.dispatched_us is not None
                and (now_us - o.dispatched_us) >= 10_000_000
                and b.symbol == o.symbol
                and (b.side is None or b.side is o.side)
                and b.volume == o.qty
                and rem != o.broker_tag
            ):
                self.alerts.emit(
                    "REMARK_NOT_ECHOED",
                    level="ERROR",
                    msg=f"order {o.order_uid} unclaimed >10s while matching external order has remark={rem!r}",
                    data={"order_uid": o.order_uid, "broker_tag": o.broker_tag, "remark": rem},
                )
                return

    def _on_sysid_claimed(
        self,
        uow: UnitOfWork,
        old: Order,
        new: Order,
        *,
        now_us: int,
    ) -> Order:
        """Unified sysid-claim side effects (Opus P0-4): orphan linking (R2) and DEFERRED cancel flush (R11).

        Invoked on BOTH ingest_order and ingest_trade paths whenever old.broker_order_id is None
        and new.broker_order_id is not None.
        """
        if old.broker_order_id is not None or new.broker_order_id is None:
            return new

        claimed_sysid = new.broker_order_id
        orphans = self.repo.find_orphan_trades(
            uow,
            account_id=new.account_id,
            trading_day=new.trading_day,
            exchange=new.exchange,
            broker_order_id=claimed_sysid,
        )
        cur = new
        target_version = new.version
        for row in orphans:
            self.repo.link_orphan_trade(uow, int(row["trade_uid"]), cur.order_uid, cur.side, cur.biz)
            t_obs = BrokerTradeObs(
                trade_id=str(row["broker_trade_id"]),
                order_sys_id=claimed_sysid,
                exchange=cur.exchange,
                symbol=str(row["symbol"]),
                price_e4=int(row["price_e4"]),
                volume=int(row["qty"]),
                amount_e4=int(row["amount_e4"]),
                commission_e4=int(row["commission_e4"]) if row["commission_e4"] is not None else None,
                side=cur.side,
                remark=str(row["remark"]) if row["remark"] is not None else None,
                trade_time=str(row["trade_time"]) if row["trade_time"] is not None else None,
            )
            cur = apply_trade(cur, t_obs, now_us=now_us)
            for acode in cur.alerts:
                uow.after_commit_io(
                    partial(
                        self.alerts.emit,
                        acode,
                        msg=f"order {cur.order_uid}: {acode}",
                        data={"order_uid": cur.order_uid},
                    )
                )
            tr = TradeReport(
                trade_uid=int(row["trade_uid"]),
                order_uid=cur.order_uid,
                strategy_id=cur.strategy_id,
                client_order_id=cur.client_order_id,
                account_id=cur.account_id,
                symbol=t_obs.symbol or cur.symbol,
                exchange=cur.exchange,
                trading_day=cur.trading_day,
                side=cur.side,
                biz=cur.biz,
                price_e4=t_obs.price_e4,
                qty=t_obs.volume,
                amount_e4=t_obs.amount_e4,
                commission_e4=t_obs.commission_e4,
                broker_trade_id=t_obs.trade_id,
                broker_order_id=claimed_sysid,
                trade_time=t_obs.trade_time,
                source=str(row["source"]),
                recv_us=int(row["recv_us"]),
            )
            self.bus.emit(uow, cur.account_id, cur.strategy_id, "trade", cur.order_uid, tr)
        # Keep single contiguous version increment for the single order_update emitted by caller
        cur.version = target_version

        if old.cancel_state is CancelState.DEFERRED or cur.cancel_state is CancelState.DEFERRED:
            uid_ref = cur.order_uid
            uow.after_commit_io(lambda: self.flush_deferred_cancels_for_order(uid_ref))

        return cur

    def ingest_order(
        self,
        uow: UnitOfWork,
        acct: AccountRef,
        dto: BrokerOrderDTO,
        obs: ObsKey,
        source: str,
        *,
        matched_uids: set[int] | None = None,
    ) -> None:
        b = broker_order_dto_to_obs(dto)
        tday = dto.insert_date if (dto.insert_date and len(dto.insert_date) == 8) else self._clock.trading_day()
        now_us = self._clock.now_us()
        sysid = clean_sysid(b.order_sys_id)
        exch = b.exchange or "NA"

        o = self._match_order(uow, acct, b, tday)
        if o is None:
            if sysid is not None:
                self.repo.upsert_external_order(
                    uow,
                    account_id=acct.account_id,
                    trading_day=tday,
                    exchange=exch,
                    broker_order_id=sysid,
                    symbol=b.symbol,
                    remark=b.remark,
                    status=b.status,
                    volume=b.volume,
                    traded_volume=b.traded_volume,
                    price_e4=b.price_e4,
                    op_name=dto.op_name,
                    conflict=False,
                    last_obs_json=msgspec.json.encode(dto).decode("utf-8"),
                    now_us=now_us,
                )
                # Reclassify any earlier ORPHAN trades belonging to this external order as EXTERNAL (Opus P2-9)
                self.repo.mark_orphan_trades_external(
                    uow,
                    account_id=acct.account_id,
                    trading_day=tday,
                    exchange=exch,
                    broker_order_id=sysid,
                )
                self._update_digest_after_commit(uow, acct.account_id, tday, exch, sysid, dto)
            uow.after_commit_io(lambda: self._check_remark_truncation_or_missing_echo(acct, b))
            return

        try:
            check_claim_consistency(o, b)
            updated, obs_alerts = apply_order_obs_ex(o, b, obs, now_us=now_us)
        except TagConflict as exc:
            conflict_msg = str(exc)
            if sysid is not None:
                self.repo.upsert_external_order(
                    uow,
                    account_id=acct.account_id,
                    trading_day=tday,
                    exchange=exch,
                    broker_order_id=sysid,
                    symbol=b.symbol,
                    remark=b.remark,
                    status=b.status,
                    volume=b.volume,
                    traded_volume=b.traded_volume,
                    price_e4=b.price_e4,
                    op_name=dto.op_name,
                    conflict=True,
                    last_obs_json=msgspec.json.encode(dto).decode("utf-8"),
                    now_us=now_us,
                )
                # Update digest on conflict too so periodic recon does not alert repeatedly (Opus P2-4)
                self._update_digest_after_commit(uow, acct.account_id, tday, exch, sysid, dto)
            uow.after_commit_io(
                partial(
                    self.alerts.emit,
                    "TAG_CONFLICT",
                    level="ERROR",
                    msg=conflict_msg,
                    data={"order_uid": o.order_uid, "broker_order_id": sysid, "remark": b.remark},
                )
            )
            return

        if matched_uids is not None:
            matched_uids.add(o.order_uid)

        if sysid is not None:
            self._update_digest_after_commit(uow, acct.account_id, o.trading_day, o.exchange, sysid, dto)

        for acode in obs_alerts:
            uow.after_commit_io(
                partial(self.alerts.emit, acode, msg=f"order {o.order_uid}: {acode}", data={"order_uid": o.order_uid})
            )

        tgt = STATUS_MAP.get(b.status) if b.status is not None else None
        is_explicit_terminal_report = b.traded_volume is not None and tgt is not None and tgt.is_terminal

        if updated is None:
            # §4.2 (B4-04): even when an explicit terminal volume (e.g. 0 after write-off of 100) changes no
            # visible Order field, run the SETTLE_CONFLICT check if manual write-off exists on a shared order.
            if (
                is_explicit_terminal_report
                and self.allocation is not None
                and o.fee_ver is not None
                and o.manual_qty > 0
                and o.is_terminal
                and o.state_source is StateSource.BROKER
                and o.unproven_qty == 0
            ):
                self.allocation.post_order_change_in_uow(
                    uow,
                    o,
                    now_us=now_us,
                    broker_final_complete=True,
                )
            return

        updated = self._on_sysid_claimed(uow, o, updated, now_us=now_us)
        broker_final_complete = (
            is_explicit_terminal_report
            and updated.is_terminal
            and updated.state_source is StateSource.BROKER
            and updated.unproven_qty == 0
        )
        self._commit_order_change(
            uow, o, updated, emit_update=True, broker_final_complete=broker_final_complete
        )

    def ingest_trade(
        self,
        uow: UnitOfWork,
        acct: AccountRef,
        dto: BrokerTradeDTO,
        source: str,
    ) -> None:
        t_obs = broker_trade_dto_to_obs(dto)
        tday = dto.trade_date if (dto.trade_date and len(dto.trade_date) == 8) else self._clock.trading_day()
        exch = t_obs.exchange or "NA"
        sysid = clean_sysid(t_obs.order_sys_id) or ""
        now_us = self._clock.now_us()

        # Match order by broker_order_id (overlay -> memory -> DB) or broker_tag (overlay -> memory -> DB)
        o: Order | None = None
        matched_by_tag = False
        if sysid:
            bkey = (acct.account_id, tday, exch, sysid)
            uid = uow.working_by_broker.get(bkey)
            if uid is None:
                uid = self.by_broker.get(bkey)
            if uid is None:
                uid = self.repo.find_uid_by_broker(acct.account_id, tday, exch, sysid)
            if uid is not None:
                o = self.get_in_uow(uow, uid)
        if o is None:
            parsed = parse_tag(t_obs.remark, self.config.orders.broker_tag_prefix)
            if parsed is not None:
                uid = uow.working_by_tag.get(parsed.raw)
                if uid is None:
                    uid = self.by_tag.get(parsed.raw)
                if uid is None:
                    uid = self.repo.find_uid_by_tag(parsed.raw)
                if uid is not None:
                    cand = self.get_in_uow(uow, uid)
                    if cand is not None and cand.account_id == acct.account_id:
                        try:
                            check_trade_claim_consistency(cand, t_obs)
                            o = cand
                            matched_by_tag = True
                        except TagConflict as exc:
                            conflict_msg = str(exc)
                            uow.after_commit_io(
                                partial(
                                    self.alerts.emit,
                                    "TAG_CONFLICT",
                                    level="ERROR",
                                    msg=conflict_msg,
                                    data={
                                        "order_uid": cand.order_uid,
                                        "broker_order_id": sysid,
                                        "remark": t_obs.remark,
                                    },
                                )
                            )

        _ = matched_by_tag
        if o is not None:
            link_state = "LINKED"
        elif sysid and self.repo.has_external_order(
            uow,
            account_id=acct.account_id,
            trading_day=tday,
            exchange=exch,
            broker_order_id=sysid,
        ):
            link_state = "EXTERNAL"
        else:
            link_state = "ORPHAN"

        eff_amt = (
            t_obs.amount_e4
            if t_obs.amount_e4 > 0
            else (t_obs.price_e4 * t_obs.volume if t_obs.price_e4 > 0 and t_obs.volume > 0 else 0)
        )
        is_priced = t_obs.price_e4 > 0 or eff_amt > 0

        trade_uid = self.repo.insert_trade_or_ignore(
            uow,
            account_id=acct.account_id,
            trading_day=tday,
            exchange=exch,
            broker_trade_id=t_obs.trade_id,
            broker_order_id=sysid,
            order_uid=o.order_uid if o is not None else None,
            link_state=link_state,
            symbol=t_obs.symbol or (o.symbol if o is not None else ""),
            side=o.side if o is not None else t_obs.side,
            biz=o.biz if o is not None else None,
            price_e4=t_obs.price_e4,
            qty=t_obs.volume,
            amount_e4=eff_amt,
            commission_e4=t_obs.commission_e4,
            remark=t_obs.remark,
            trade_time=t_obs.trade_time,
            source=source,
            recv_us=now_us,
        )
        tkey = (acct.account_id, tday, exch, t_obs.trade_id, sysid)
        # Unpriced keys are NEVER added to seen_trades so RECON does not skip later repriced replays (§4.2)
        if is_priced:
            uow.after_commit_state(lambda: self.seen_trades.add(tkey))
        if trade_uid is None:
            # Conditional repricing for an existing unpriced trade (at most once across restarts, §4.2)
            if is_priced:
                repriced = self.repo.reprice_trade_if_unpriced(
                    uow,
                    account_id=acct.account_id,
                    trading_day=tday,
                    exchange=exch,
                    broker_trade_id=t_obs.trade_id,
                    broker_order_id=sysid,
                    price_e4=t_obs.price_e4,
                    amount_e4=eff_amt,
                )
                if (
                    repriced is not None
                    and str(repriced["link_state"]) == "LINKED"
                    and repriced["order_uid"] is not None
                ):
                    target_o = self.get_in_uow(uow, int(repriced["order_uid"]))
                    if target_o is not None:
                        updated_rp = apply_trade_reprice(
                            target_o,
                            qty=int(repriced["qty"]),
                            price_e4=int(repriced["price_e4"]),
                            amount_e4=int(repriced["amount_e4"]),
                            now_us=now_us,
                        )
                        self._commit_order_change(uow, target_o, updated_rp, emit_update=True)
            return  # Duplicate trade

        if o is None:
            return  # Stored as ORPHAN (or EXTERNAL)

        updated = apply_trade(o, t_obs, now_us=now_us)
        for acode in updated.alerts:
            uow.after_commit_io(
                partial(self.alerts.emit, acode, msg=f"order {o.order_uid}: {acode}", data={"order_uid": o.order_uid})
            )

        tr = TradeReport(
            trade_uid=trade_uid,
            order_uid=updated.order_uid,
            strategy_id=updated.strategy_id,
            client_order_id=updated.client_order_id,
            account_id=acct.account_id,
            symbol=t_obs.symbol or updated.symbol,
            exchange=updated.exchange,
            trading_day=tday,
            side=updated.side,
            biz=updated.biz,
            price_e4=t_obs.price_e4,
            qty=t_obs.volume,
            amount_e4=t_obs.amount_e4,
            commission_e4=t_obs.commission_e4,
            broker_trade_id=t_obs.trade_id,
            broker_order_id=sysid or (updated.broker_order_id or ""),
            trade_time=t_obs.trade_time,
            source=source,
            recv_us=now_us,
        )
        self.bus.emit(uow, acct.account_id, updated.strategy_id, "trade", updated.order_uid, tr)
        # Unified sysid-claim side effects: orphan trade linking & deferred cancel flush (Opus P0-4)
        updated = self._on_sysid_claimed(uow, o, updated, now_us=now_us)
        self._commit_order_change(uow, o, updated, emit_update=True, trade_date=dto.trade_date)

    def ingest_order_error(
        self,
        uow: UnitOfWork,
        acct: AccountRef | None,
        dto: BrokerOrderErrorDTO,
    ) -> None:
        parsed = parse_tag(dto.remark, self.config.orders.broker_tag_prefix)
        if parsed is None:
            uow.after_commit_io(
                lambda: self.alerts.emit(
                    "ORDER_ERROR_UNMATCHED",
                    msg=f"unmatched order_error: {dto.err_msg}",
                    data={"remark": dto.remark, "raw": dto.raw},
                )
            )
            return
        uid = uow.working_by_tag.get(parsed.raw)
        if uid is None:
            uid = self.by_tag.get(parsed.raw)
        if uid is None:
            uid = self.repo.find_uid_by_tag(parsed.raw)
        if uid is None:
            return
        old = self.get_in_uow(uow, uid)
        if old is None:
            return
        if acct is not None and old.account_id != acct.account_id:
            return

        # Opus P1-1: only apply order_error when order is SUBMITTING/SUBMITTED/UNKNOWN or GATEWAY terminal,
        # AND has no broker_order_id AND filled_qty == 0. Never reject ACCEPTED/PARTIALLY_FILLED/CANCEL_PENDING.
        can_reject = (
            (
                old.state in (OrderState.SUBMITTING, OrderState.SUBMITTED, OrderState.UNKNOWN)
                or (old.is_terminal and old.state_source is StateSource.GATEWAY)
            )
            and old.broker_order_id is None
            and old.filled_qty == 0
        )
        if not can_reject:
            uow.after_commit_io(
                partial(
                    self.alerts.emit,
                    "ORDER_ERROR_IGNORED",
                    level="WARNING",
                    msg=(
                        f"ignoring order_error on order {old.order_uid} "
                        f"(state={old.state.value}, sysid={old.broker_order_id}, filled={old.filled_qty})"
                    ),
                    data={
                        "order_uid": old.order_uid,
                        "state": old.state.value,
                        "broker_order_id": old.broker_order_id,
                        "filled_qty": old.filled_qty,
                        "err_msg": dto.err_msg,
                        "raw": dto.raw,
                    },
                )
            )
            return

        now_us = self._clock.now_us()
        n = old.evolve()
        n.set_state(OrderState.REJECTED, StateSource.BROKER, now_us=now_us)
        n.reject_code = E_QMT_REJECTED
        n.reject_msg = dto.err_msg
        n.recon_flag = None
        n.version = old.version + 1
        n.updated_us = now_us
        self._commit_order_change(uow, old, n, emit_update=True)

    def _commit_order_change(
        self,
        uow: UnitOfWork,
        old: Order,
        new: Order,
        *,
        emit_update: bool = True,
        broker_final_complete: bool = False,
        trade_date: str | None = None,
    ) -> None:
        """Persist order mutation with optimistic locking and UoW overlay (Opus P0-1, alloc §5).

        Guarantees subsequent reads in the same UoW see `new`, posts shared-account fills atomically
        in the same UoW, and `after_commit_state` invokes `_index_order`, `risk.apply_delta`, and
        `allocation.apply_order_reserve_delta` exactly ONCE per order_uid using (first_old -> final_new).
        """
        uid = new.order_uid
        first_for_uid = uid not in uow.working_first_old
        if first_for_uid:
            uow.working_first_old[uid] = old
        self.repo.update_order(uow, new, expected_version=old.version)
        self.risk.on_order_committed_in_uow(uow, new)
        if self.allocation is not None and new.fee_ver is not None:
            post_res = self.allocation.post_order_change_in_uow(
                uow,
                new,
                now_us=new.updated_us or self._clock.now_us(),
                trade_date=trade_date,
                broker_final_complete=broker_final_complete,
            )
            if post_res.posted and self.strategy_registry is not None:
                aa = self.strategy_registry.generation.alloc_accounts.get(new.account_id)
                if aa is not None and aa.state == "DISABLED":
                    uow.after_commit_io(
                        partial(
                            self.alerts.emit,
                            "ALLOC_LATE_FILL_AFTER_DISABLE",
                            level="WARNING",
                            msg=f"late fill posted on DISABLED shared account {new.account_id} for {new.strategy_id}",
                            data={"account_id": new.account_id, "owner": new.strategy_id, "order_uid": uid},
                        )
                    )
            # Sign-off C3: strictly scoped zero-fill broker-terminal auto-FINAL inside the SAME UoW
            # (shared CREDIT WAIT/PARTIAL only, NEVER 32 DIRECT_REPAY; STOCK & exclusive CREDIT byte-identical!)
            if (
                new.credit_phase in ("WAIT", "PARTIAL")
                and new.account_type is AccountType.CREDIT
                and new.biz is not OrderBiz.DIRECT_REPAY
                and new.state.is_terminal
                and new.state_source is StateSource.BROKER
                and order_eff_qty(new) == 0
                and new.unproven_qty == 0
                and order_price_gap(new) == 0
            ):
                sched = self.allocation.require_fee_schedule(new.fee_ver, conn=self.db.conn)
                fm, _mb = parse_credit_terms(new.credit_terms_json)
                p_row = uow.execute(
                    "SELECT COALESCE(net_generated_e4, 0) FROM alloc_order_posted WHERE order_uid = ?",
                    (uid,),
                ).fetchone()
                net_gen = int(p_row[0]) if p_row is not None else 0
                l_row = uow.execute(
                    "SELECT COALESCE(SUM(pending_delta_e4), 0) FROM alloc_credit_leg WHERE order_uid = ?",
                    (uid,),
                ).fetchone()
                pend_net = net_gen + (int(l_row[0]) if l_row is not None else 0)
                ok_zero, _why = is_credit_order_settleable(
                    new,
                    sched,
                    fee_mode=fm,
                    proved_debit_e4=new.proved_debit_e4,
                    proved_not_exec_e4=new.proved_not_exec_e4,
                    proved_financed_e4=new.proved_financed_e4,
                    pending_net_e4=pend_net,
                )
                if ok_zero:
                    fin_res = self.credit_ledger.apply_credit_fact_uow(
                        uow,
                        account_id=new.account_id,
                        fact_key=f"auto_zero_final:{uid}",
                        kind="FINAL",
                        source={"auto_zero_fill": True, "state": new.state.value, "biz": new.biz.value},
                        legs=(),
                        order_uid=uid,
                        settle_order=True,
                        actor="system:oms",
                        ts_us=new.updated_us or self._clock.now_us(),
                    )
                    new.credit_phase = "SETTLED"
                    new.settle_fact_id = fin_res.fact_id
        uow.working[uid] = new
        uow.working_by_tag[new.broker_tag] = uid
        if new.broker_order_id is not None:
            uow.working_by_broker[(new.account_id, new.trading_day, new.exchange, new.broker_order_id)] = uid
        if emit_update:
            self.bus.emit(uow, new.account_id, new.strategy_id, "order_update", uid, new.snapshot())
        if first_for_uid:
            def _commit_uid(u: UnitOfWork = uow, order_uid: int = uid) -> None:
                orig = u.working_first_old[order_uid]
                final = u.working[order_uid]
                self._index_order(final)
                self.risk.apply_delta(orig, final)
                if self.allocation is not None:
                    self.allocation.apply_order_reserve_delta(orig, final)

            uow.after_commit_state(_commit_uid)

    def _commit_state_only(self, old: Order, new: Order) -> None:
        self._index_order(new)
        self.risk.apply_delta(old, new)

    def _update_digest_after_commit(
        self,
        uow: UnitOfWork,
        account_id: str,
        trading_day: str,
        exchange: str,
        sysid: str,
        dto: BrokerOrderDTO,
    ) -> None:
        key = (account_id, trading_day, exchange, sysid)
        dig = broker_order_digest(dto)
        uow.after_commit_state(lambda: self.order_digests.__setitem__(key, dig))
