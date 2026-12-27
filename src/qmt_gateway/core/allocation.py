"""Single-UoW deterministic integer shared-account allocation engine (INV-12/INV-13/INV-19, B3).

Core invariants:
1. Reservations are pure total functions of ``Order`` fields + immutable ``FeeSchedule(order.fee_ver)``
   (never reading mutable ``alloc_order_posted.fee_e4``).
2. Realized ledger mutations occur exclusively in three UoW classes:
   (a) ``post_order_change_in_uow`` / ``settle_order``; (b) ``rollover_account_day``;
   (c) ``transfer_*`` / ``adjust_ledger`` / ``apply_corp_action``.
3. ``UNASSIGNED`` is derived on demand and never persisted; negative owner balances are isolated as
   deficits and never masked by netting against positive claims.
"""

from __future__ import annotations

import hashlib
import json
import logging
import sqlite3
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from types import MappingProxyType
from typing import Any, Literal

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.constants import (
    E_ALLOC_CASH,
    E_ALLOC_FROZEN,
    E_ALLOC_QTY,
    E_CONFLICT,
    E_INVALID_PARAM,
    E_NOT_FOUND,
    E_RISK_MARGIN_RATIO,
    E_SAFE_MODE,
)
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.credit_snapshot import (
    DEFAULT_R_MIN_BP,
    MAX_R_MIN_BP,
    MIN_R_MIN_BP,
    CreditReadSnapshot,
    calc_maint_ratio_bp,
    compute_credit_capacity_e4,
    derive_credit_capacity,
    safe_js_int,
)
from qmt_gateway.core.strategy_registry import AllocConfig, FeeSchedule, canonical_json
from qmt_gateway.domain.enums import OrderBiz, OrderState, Side, StateSource
from qmt_gateway.domain.models import (
    Order,
    fee_est_e4,
    order_eff_amount_e4,
    order_eff_qty,
    order_filled_qty,
    order_open_qty,
)
from qmt_gateway.errors import GatewayError
from qmt_gateway.storage.db import Database, UnitOfWork
from qmt_gateway.storage.repos import GatewayRepo

log = logging.getLogger("qmt_gateway.core.allocation")

UNASSIGNED_OWNER = "UNASSIGNED"
CASH_SYMBOL = "*"
LOT_SIZE = 100

ALERT_REPEAT_S: float = 1800.0  # unchanged drift and monitoring alerts repeat every 30 minutes
ALERT_WORSENED_MIN_S: float = 300.0  # a growing gap may repeat sooner, but no faster than webhooks forward it
# CREDIT capacity moves with prices, amplified by 1/(R-1), so the STOCK cash tolerance would alert constantly.
CREDIT_BUDGET_TOL_MIN_E4: int = 500_000
CREDIT_BUDGET_TOL_PCT: int = 5


# ------------------------------------------------------------------------------------- pure formulas (INV-13)


@dataclass(frozen=True, slots=True)
class OrderReserve:
    """Pure reservation of one shared-account order derived solely from Order + FeeSchedule."""

    cash_e4: int = 0
    sell_qty: int = 0
    repay32_e4: int = 0

    def __add__(self, other: OrderReserve) -> OrderReserve:
        return OrderReserve(
            self.cash_e4 + other.cash_e4,
            self.sell_qty + other.sell_qty,
            self.repay32_e4 + other.repay32_e4,
        )

    def __sub__(self, other: OrderReserve) -> OrderReserve:
        return OrderReserve(
            self.cash_e4 - other.cash_e4,
            self.sell_qty - other.sell_qty,
            self.repay32_e4 - other.repay32_e4,
        )


ZERO_RESERVE = OrderReserve()


def fee_for_schedule(side: Side, amount_e4: int, schedule: FeeSchedule) -> int:
    """Deterministic integer fee using an immutable ``FeeSchedule`` snapshot (§4.1)."""
    return fee_est_e4(
        side,
        amount_e4,
        commission_ppm=schedule.commission_ppm,
        min_commission_e4=schedule.min_commission_e4,
        stamp_duty_ppm=schedule.stamp_duty_ppm,
        transfer_fee_ppm=schedule.transfer_fee_ppm,
    )


def cost_out_e4(cost_e4: int, dq: int, total_before: int) -> int:
    """Deterministic proportional cost transfer on sell / outbound position transfer (§5)."""
    if total_before <= 0 or dq <= 0:
        return 0
    if dq >= total_before:
        return cost_e4
    return (cost_e4 * dq) // total_before


def order_reserve(order: Order | None, schedule: FeeSchedule | None) -> OrderReserve:
    """Pure total function computing cash / sellable / repay32 reservation from Order + immutable FeeSchedule.

    Never reads mutable ``alloc_order_posted``; includes overnight ``unproven_qty > 0`` via ``order_open_qty``.
    """
    if order is None or order.fee_ver is None:
        return ZERO_RESERVE
    if order.biz is OrderBiz.DIRECT_REPAY:
        if order.is_terminal:
            return ZERO_RESERVE
        return OrderReserve(repay32_e4=max(0, order.amount_e4 or 0))
    open_q = order_open_qty(order)
    if open_q <= 0:
        return ZERO_RESERVE
    if order.side is Side.SELL:
        return OrderReserve(cash_e4=0, sell_qty=open_q)
    if order.side is Side.BUY:
        ref_px = order.ref_price_e4 or 0
        if schedule is not None:
            full_fee = fee_for_schedule(Side.BUY, ref_px * order.qty, schedule)
            eff_fee = fee_for_schedule(Side.BUY, order_eff_amount_e4(order), schedule)
            rem_fee = max(0, full_fee - eff_fee)
        else:
            rem_fee = 0
        return OrderReserve(cash_e4=ref_px * open_q + rem_fee, sell_qty=0)
    return ZERO_RESERVE


@dataclass(frozen=True, slots=True)
class AllocMemberHoldingInit:
    symbol: str
    qty: int
    sellable_qty: int
    cost_e4: int | None = None


@dataclass(frozen=True, slots=True)
class AllocMemberInit:
    sid: str
    cash_e4: int = 0
    holdings: tuple[AllocMemberHoldingInit, ...] = ()


@dataclass(frozen=True, slots=True)
class AllocPrecheckItem:
    code: str
    ok: bool
    need_e4: int
    have_e4: int
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "ok": self.ok,
            "need_e4": safe_js_int(self.need_e4),
            "have_e4": safe_js_int(self.have_e4),
            "detail": self.detail,
        }


@dataclass(frozen=True, slots=True)
class AllocPrecheckResult:
    ok: bool
    account_type: str
    items: tuple[AllocPrecheckItem, ...]
    warnings: tuple[str, ...] = ()
    available_cash_e4: int | None = None
    delta_l_max_e4: int = 0
    capacity_e4: int | None = None
    total_requested_cash_e4: int = 0
    existing_claimed_cash_e4: int = 0
    remaining_capacity_e4: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "account_type": self.account_type,
            "items": [it.to_dict() for it in self.items],
            "warnings": list(self.warnings),
            "available_cash_e4": safe_js_int(self.available_cash_e4),
            "delta_l_max_e4": safe_js_int(self.delta_l_max_e4),
            "capacity_e4": safe_js_int(self.capacity_e4),
            "total_requested_cash_e4": safe_js_int(self.total_requested_cash_e4),
            "existing_claimed_cash_e4": safe_js_int(self.existing_claimed_cash_e4),
            "remaining_capacity_e4": safe_js_int(self.remaining_capacity_e4),
        }


def run_alloc_precheck(
    *,
    account_type: str,
    members: Sequence[AllocMemberInit],
    phys_snap: PhysicalSnapshot,
    credit_snap: CreditReadSnapshot | None = None,
    r_min_bp: int = DEFAULT_R_MIN_BP,
    existing_owners: Sequence[OwnerLedger] = (),
    existing_positions: Sequence[PosLedger] = (),
) -> AllocPrecheckResult:
    """Pure one-time pre-start check for unified STOCK & CREDIT shared-account enablement & member join (v2)."""
    if account_type == "CREDIT" and (r_min_bp < MIN_R_MIN_BP or r_min_bp > MAX_R_MIN_BP):
        raise GatewayError(
            E_INVALID_PARAM,
            f"credit r_min_bp must be in [{MIN_R_MIN_BP}, {MAX_R_MIN_BP}], got {r_min_bp}",
            data={"field": "config.credit.r_min_bp"},
        )

    items: list[AllocPrecheckItem] = []
    warnings: list[str] = []

    existing_cash_claims = sum(max(0, o.cash_e4) for o in existing_owners)
    existing_qty_by_sym: dict[str, int] = {}
    existing_sell_by_sym: dict[str, int] = {}
    for ep in existing_positions:
        sym_e = ep.symbol.strip().upper()
        existing_qty_by_sym[sym_e] = existing_qty_by_sym.get(sym_e, 0) + max(0, ep.total_qty)
        existing_sell_by_sym[sym_e] = existing_sell_by_sym.get(sym_e, 0) + max(0, ep.sellable_qty)

    req_cash_total = 0
    req_qty_by_sym: dict[str, int] = {}
    req_sell_by_sym: dict[str, int] = {}
    for m in members:
        if m.cash_e4 < 0:
            raise GatewayError(E_INVALID_PARAM, f"member {m.sid} cash_e4 must be >= 0", data={"field": "members"})
        req_cash_total += m.cash_e4
        for h in m.holdings:
            sym = h.symbol.strip().upper()
            if not sym or h.qty < 0 or h.sellable_qty < 0 or h.sellable_qty > h.qty:
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"invalid holding for {m.sid}/{sym}: qty={h.qty}, sellable={h.sellable_qty}",
                    data={"field": "members.holdings"},
                )
            req_qty_by_sym[sym] = req_qty_by_sym.get(sym, 0) + h.qty
            req_sell_by_sym[sym] = req_sell_by_sym.get(sym, 0) + h.sellable_qty

    for sym in sorted(req_qty_by_sym):
        p_phys = phys_snap.positions.get(sym)
        have_tot = p_phys.total_qty if p_phys is not None else 0
        have_sell = p_phys.available_qty if p_phys is not None else 0
        rem_tot = max(0, have_tot - existing_qty_by_sym.get(sym, 0))
        rem_sell = max(0, min(rem_tot, have_sell - existing_sell_by_sym.get(sym, 0)))
        need_tot = req_qty_by_sym[sym]
        need_sell = req_sell_by_sym[sym]
        items.append(
            AllocPrecheckItem(
                code=f"HOLDING_TOTAL:{sym}",
                ok=need_tot <= rem_tot,
                need_e4=need_tot,
                have_e4=rem_tot,
                detail=f"{sym} total qty need={need_tot}, remaining={rem_tot} (broker={have_tot})",
            )
        )
        items.append(
            AllocPrecheckItem(
                code=f"HOLDING_SELLABLE:{sym}",
                ok=need_sell <= rem_sell,
                need_e4=need_sell,
                have_e4=rem_sell,
                detail=f"{sym} sellable qty need={need_sell}, remaining={rem_sell} (broker={have_sell})",
            )
        )

    avail_cash = phys_snap.available_cash_e4
    delta_l_max = 0
    capacity: int | None = None
    rem_capacity: int | None = None

    if account_type == "STOCK":
        if avail_cash is None:
            items.append(
                AllocPrecheckItem(
                    code="CASH_UNKNOWN",
                    ok=False,
                    need_e4=req_cash_total,
                    have_e4=0,
                    detail="broker available cash is unknown",
                )
            )
        else:
            capacity = max(0, avail_cash)
            rem_capacity = max(0, capacity - existing_cash_claims)
            items.append(
                AllocPrecheckItem(
                    code="CASH_SUFFICIENT",
                    ok=req_cash_total <= rem_capacity,
                    need_e4=req_cash_total,
                    have_e4=rem_capacity,
                    detail=(
                        f"requested cash={req_cash_total}, remaining={rem_capacity} "
                        f"(broker available={capacity}, existing={existing_cash_claims})"
                    ),
                )
            )
    else:
        asset = credit_snap.asset if credit_snap is not None else None
        if asset is None or asset.total_asset_e4 is None or asset.total_debt_e4 is None:
            items.append(
                AllocPrecheckItem(
                    code="CREDIT_ASSET_UNKNOWN",
                    ok=False,
                    need_e4=req_cash_total,
                    have_e4=0,
                    detail="broker CREDIT total_asset or total_debt is unknown",
                )
            )
        else:
            avail_cash = asset.available_cash_e4
            if asset.fin_quota_available_e4 is None:
                warnings.append("FIN_QUOTA_UNKNOWN")
            if credit_snap is not None and credit_snap.has_slo:
                warnings.append("SLO_PRESENT")
            if (
                credit_snap is not None
                and credit_snap.computed_maint_bp is not None
                and credit_snap.computed_maint_bp < r_min_bp
            ):
                warnings.append("MAINT_BELOW_R_MIN")
            delta_l_max, capacity = compute_credit_capacity_e4(
                available_cash_e4=asset.available_cash_e4,
                total_asset_e4=asset.total_asset_e4,
                total_debt_e4=asset.total_debt_e4,
                r_min_bp=r_min_bp,
                fin_quota_available_e4=asset.fin_quota_available_e4,
            )
            rem_capacity = max(0, capacity - existing_cash_claims)
            items.append(
                AllocPrecheckItem(
                    code="CREDIT_CAPACITY",
                    ok=req_cash_total <= rem_capacity,
                    need_e4=req_cash_total,
                    have_e4=rem_capacity,
                    detail=(
                        f"requested={req_cash_total}, remaining={rem_capacity} "
                        f"(capacity={capacity}, existing={existing_cash_claims}, delta_l_max={delta_l_max})"
                    ),
                )
            )

    ok_all = all(it.ok for it in items)
    return AllocPrecheckResult(
        ok=ok_all,
        account_type=account_type,
        items=tuple(items),
        warnings=tuple(warnings),
        available_cash_e4=avail_cash,
        delta_l_max_e4=delta_l_max,
        capacity_e4=capacity,
        total_requested_cash_e4=req_cash_total,
        existing_claimed_cash_e4=existing_cash_claims,
        remaining_capacity_e4=rem_capacity,
    )


# ------------------------------------------------------------------------------------- ledger & snapshot DTOs


@dataclass(frozen=True, slots=True)
class OwnerLedger:
    account_id: str
    owner: str
    state: str
    trade_suspended: bool
    cash_e4: int
    version: int
    updated_us: int
    fin_debt_e4: int = 0


@dataclass(frozen=True, slots=True)
class PosLedger:
    account_id: str
    owner: str
    symbol: str
    total_qty: int
    sellable_qty: int
    cost_e4: int
    pos_epoch: int
    updated_us: int


@dataclass(frozen=True, slots=True)
class PhysicalPosition:
    symbol: str
    total_qty: int
    available_qty: int
    cost_price_e4: int | None = None


@dataclass(frozen=True, slots=True)
class PhysicalSnapshot:
    account_id: str
    req_start_us: int
    available_cash_e4: int | None
    frozen_cash_e4: int | None
    positions: Mapping[str, PhysicalPosition] = field(default_factory=lambda: MappingProxyType({}))


@dataclass(frozen=True, slots=True)
class UnassignedView:
    """Real-time derived UNASSIGNED equity and isolated deficits (never persisted, §7.1)."""

    claims_cash_e4: int
    deficit_cash_e4: int
    phys_cash_e4: int | None
    u_cash_e4: int | None
    claims_qty: Mapping[str, int]
    claims_sell: Mapping[str, int]
    deficit_qty: Mapping[str, int]
    u_qty: Mapping[str, int]
    u_sell: Mapping[str, int]
    u_locked: Mapping[str, int]


@dataclass(frozen=True, slots=True)
class PostResult:
    posted: bool = False
    dq: int = 0
    da: int = 0
    df: int = 0
    alerts_emitted: tuple[str, ...] = ()
    overdraft: bool = False


@dataclass(frozen=True, slots=True)
class DriftResult:
    skipped_stale: bool = False
    cash_unknown: bool = False
    cash_warn_tolerance: bool = False
    drifted_dims: tuple[str, ...] = ()
    alerts_emitted: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class SelfAuditReport:
    ok: bool
    failures: tuple[str, ...] = ()


def derive_unassigned(
    owners: Iterable[OwnerLedger],
    positions: Iterable[PosLedger],
    snap: PhysicalSnapshot,
) -> UnassignedView:
    """Derive ``UNASSIGNED`` and positive claims / isolated deficits (§7.1).

    Negative owner balances are isolated into ``deficit_*`` and NEVER net against positive claims.
    Cash here is physical cash (``available + frozen``) for every account type; ``derive_budget`` decides how much
    may be assigned to strategies.
    """
    claims_cash = 0
    deficit_cash = 0
    for o in owners:
        if o.cash_e4 >= 0:
            claims_cash += o.cash_e4
        else:
            deficit_cash += -o.cash_e4

    claims_qty: dict[str, int] = {}
    claims_sell: dict[str, int] = {}
    deficit_qty: dict[str, int] = {}
    for p in positions:
        sym = p.symbol
        if p.total_qty >= 0:
            claims_qty[sym] = claims_qty.get(sym, 0) + p.total_qty
        else:
            deficit_qty[sym] = deficit_qty.get(sym, 0) + (-p.total_qty)
            claims_qty.setdefault(sym, 0)
        if p.sellable_qty >= 0:
            claims_sell[sym] = claims_sell.get(sym, 0) + p.sellable_qty
        else:
            claims_sell.setdefault(sym, 0)

    phys_cash: int | None
    u_cash: int | None
    if snap.available_cash_e4 is not None and snap.frozen_cash_e4 is not None:
        phys_cash = snap.available_cash_e4 + snap.frozen_cash_e4
        u_cash = phys_cash - claims_cash
    else:
        phys_cash = None
        u_cash = None

    all_syms = sorted(set(snap.positions.keys()) | set(claims_qty.keys()) | set(claims_sell.keys()))
    u_qty: dict[str, int] = {}
    u_sell: dict[str, int] = {}
    u_locked: dict[str, int] = {}
    for sym in all_syms:
        p_phys = snap.positions.get(sym)
        ptot = p_phys.total_qty if p_phys is not None else 0
        pavail = p_phys.available_qty if p_phys is not None else 0
        cq = claims_qty.get(sym, 0)
        cs = claims_sell.get(sym, 0)
        uq = ptot - cq
        us = min(uq, pavail - cs)
        ul = min(uq, (ptot - pavail) - (cq - cs))
        u_qty[sym] = uq
        u_sell[sym] = us
        u_locked[sym] = ul

    return UnassignedView(
        claims_cash_e4=claims_cash,
        deficit_cash_e4=deficit_cash,
        phys_cash_e4=phys_cash,
        u_cash_e4=u_cash,
        claims_qty=MappingProxyType(claims_qty),
        claims_sell=MappingProxyType(claims_sell),
        deficit_qty=MappingProxyType(deficit_qty),
        u_qty=MappingProxyType(u_qty),
        u_sell=MappingProxyType(u_sell),
        u_locked=MappingProxyType(u_locked),
    )


@dataclass(frozen=True, slots=True)
class BudgetView:
    """What strategies hold against what the account can back: physical cash (STOCK) or capacity (CREDIT)."""

    account_type: str
    claims_cash_e4: int
    capacity_e4: int | None  # None = unknown
    assignable_e4: int | None  # may be negative; None = unknown, nothing may be assigned
    unassigned: UnassignedView
    delta_l_max_e4: int | None = None
    missing: tuple[str, ...] = ()
    maint_below_r_min: bool = False


def config_r_min_bp(cfg: AllocConfig) -> int:
    return cfg.credit.r_min_bp if cfg.credit is not None else DEFAULT_R_MIN_BP


def derive_budget(
    account_type: str,
    owners: Iterable[OwnerLedger],
    positions: Iterable[PosLedger],
    snap: PhysicalSnapshot,
    *,
    credit_snap: CreditReadSnapshot | None = None,
    r_min_bp: int = DEFAULT_R_MIN_BP,
) -> BudgetView:
    """The one budget rule shared by drift checks, transfers, ADJUST, Web and northbound.

    CREDIT never falls back to physical cash: without a usable ``credit_snap`` the capacity is unknown. When only
    the quota is missing, the account can still back its cash, so amounts within that stay assignable, as in the
    precheck.
    """
    uv = derive_unassigned(owners, positions, snap)
    claims = uv.claims_cash_e4
    if account_type != "CREDIT":
        return BudgetView(account_type, claims, uv.phys_cash_e4, uv.u_cash_e4, uv)
    cc = derive_credit_capacity(credit_snap, r_min_bp)
    assignable: int | None = None
    if cc.capacity_e4 is not None:
        assignable = cc.capacity_e4 - claims
    elif cc.floor_e4 is not None and cc.floor_e4 > claims:
        assignable = cc.floor_e4 - claims
    return BudgetView(
        account_type=account_type,
        claims_cash_e4=claims,
        capacity_e4=cc.capacity_e4,
        assignable_e4=assignable,
        unassigned=uv,
        delta_l_max_e4=cc.delta_l_max_e4,
        missing=cc.missing,
        maint_below_r_min=cc.maint_below_r_min,
    )


def _require_assignable(budget: BudgetView) -> int:
    if budget.assignable_e4 is not None:
        return budget.assignable_e4
    if budget.account_type != "CREDIT":
        raise GatewayError(E_CONFLICT, "physical cash is unknown")
    raise GatewayError(
        E_CONFLICT,
        f"CREDIT capacity is unknown (missing: {', '.join(budget.missing)}); refresh the account and retry",
        data={"reason": "credit_capacity_unknown", "missing": list(budget.missing)},
    )


def credit_budget_tolerance_e4(claims_e4: int) -> int:
    return max(CREDIT_BUDGET_TOL_MIN_E4, claims_e4 * CREDIT_BUDGET_TOL_PCT // 100)


CreditBudgetVerdict = Literal["maint_low", "unknown", "exceeded", "ok"]


def judge_credit_budget(budget: BudgetView, open_buy_e4: int) -> tuple[CreditBudgetVerdict, int]:
    """Return ``(verdict, gap_e4)``. Below r_min nothing can be financed, so that verdict comes first."""
    if budget.maint_below_r_min:
        return "maint_low", 0
    if budget.capacity_e4 is None:
        return "unknown", 0
    gap = budget.claims_cash_e4 - budget.capacity_e4 - open_buy_e4
    return ("exceeded" if gap > credit_budget_tolerance_e4(budget.claims_cash_e4) else "ok"), gap


_CREDIT_FIELD_NAMES: Mapping[str, str] = {
    "asset": "信用账户资产",
    "total_asset_e4": "总资产",
    "total_debt_e4": "总负债",
    "fin_quota_available_e4": "可融资额度",
    "available_cash_e4": "可用资金",
}


def _yuan(v_e4: int | None) -> str:
    return "未知" if v_e4 is None else f"{Decimal(v_e4) / 10_000:,.2f}"


def _inflight_text(open_buy_e4: int) -> str:
    return f"，在途买单 {_yuan(open_buy_e4)} 元" if open_buy_e4 > 0 else ""


def _top_owners(owners: Sequence[OwnerLedger]) -> list[dict[str, Any]]:
    top = sorted((o for o in owners if o.cash_e4 > 0), key=lambda o: -o.cash_e4)[:5]
    return [{"owner": o.owner, "cash_e4": o.cash_e4} for o in top]


@dataclass(slots=True)
class _AlertEpisode:
    """One ongoing drift condition, from the first bad check until it has recovered."""

    first_seen_us: int
    bad_runs: int = 0
    ok_runs: int = 0
    last_mono: float | None = None  # None until the first alert
    peak_gap: int = 0  # largest gap already alerted
    alert_count: int = 0


def _params_digest(params: Mapping[str, Any]) -> str:
    return hashlib.sha256(canonical_json(dict(params)).encode("utf-8")).hexdigest()


def _is_valid_lot_transfer(qty: int, source_total: int) -> bool:
    """Whole lots (multiple of 100) OR includes ALL odd-lot shares of the source (§8.1)."""
    if qty <= 0:
        return False
    rem = qty % LOT_SIZE
    if rem == 0:
        return True
    return source_total >= 0 and rem == (source_total % LOT_SIZE)


# ------------------------------------------------------------------------------------- engine


class AllocationEngine:
    """Single-UoW shared-account allocation ledger, pure-delta reservation tracker, and 5-check self-audit."""

    def __init__(
        self,
        db: Database,
        repo: GatewayRepo,
        *,
        clock: Clock | None = None,
        alerts: AlertSink | None = None,
    ) -> None:
        self.db = db
        self.repo = repo
        self._clock = clock or SystemClock()
        self._alerts = alerts

        # Immutable fee schedule cache: fee_ver -> FeeSchedule
        self._fee_schedules: dict[int, FeeSchedule] = {}
        # Pure-delta in-memory reservation accumulators (updated strictly in after_commit_state)
        self._cash_reserve: dict[tuple[str, str], int] = {}  # (account_id, owner) -> cash_e4
        self._sell_reserve: dict[tuple[str, str, str], int] = {}  # (account_id, owner, symbol) -> qty
        self._repay32_reserve: dict[tuple[str, str], int] = {}  # (account_id, owner) -> pending DIRECT_REPAY amt_e4
        # Alert deduplication throttle: (account_id, code, dimension) -> last monotonic timestamp
        self._alert_last_mono: dict[tuple[str, str, str], float] = {}
        # Ongoing drift conditions, same key
        self._episodes: dict[tuple[str, str, str], _AlertEpisode] = {}
        # Optional hook invoked in after_commit_state when settle_order commits (keeps OMS/Risk in sync)
        self._on_order_settled: Callable[[Order, Order], None] | None = None

    def _emit_throttled_alert(
        self,
        *,
        account_id: str,
        code: str,
        dimension: str,
        level: str,
        msg: str,
        data: dict[str, Any],
        throttle_s: float = 300.0,
    ) -> bool:
        """Emit an alert via AlertSink with per-(account, code, dimension) throttle; never freezes strategies."""
        now_m = self._clock.mono()
        key = (account_id, code, dimension)
        last = self._alert_last_mono.get(key)
        if last is not None and (now_m - last) < throttle_s:
            return False
        self._alert_last_mono[key] = now_m
        self._emit_alert(key, level, msg, data)
        return True

    def _emit_alert(self, key: tuple[str, str, str], level: str, msg: str, data: dict[str, Any]) -> None:
        if self._alerts is not None:
            account_id, code, dimension = key
            self._alerts.emit(code, level=level, msg=msg, data=data, dedupe_key=f"{code}:{account_id}:{dimension}")

    def _raise_condition(
        self,
        *,
        account_id: str,
        code: str,
        dimension: str,
        gap: int,
        step: int,
        confirm_runs: int,
        msg: str,
        data: dict[str, Any],
    ) -> bool:
        """Record one bad check and alert when due: once confirmed, then every 30 minutes.

        A gap that outgrows the largest one already alerted by ``max(step, 10%)`` is reported sooner. Comparing with
        that peak, not the last gap, keeps a capacity that swings with prices from alerting on every swing.
        """
        key = (account_id, code, dimension)
        now_m = self._clock.mono()
        ep = self._episodes.get(key)
        if ep is None:
            ep = self._episodes[key] = _AlertEpisode(first_seen_us=self._clock.now_us())
        ep.bad_runs += 1
        ep.ok_runs = 0
        if ep.last_mono is None:
            if ep.bad_runs < confirm_runs:
                return False
        else:
            worsened = gap > ep.peak_gap + max(step, ep.peak_gap // 10)
            if now_m - ep.last_mono < (ALERT_WORSENED_MIN_S if worsened else ALERT_REPEAT_S):
                return False
        ep.last_mono = now_m
        ep.peak_gap = max(ep.peak_gap, gap)
        ep.alert_count += 1
        self._emit_alert(
            key, "WARNING", msg, {**data, "first_seen_us": ep.first_seen_us, "alert_count": ep.alert_count}
        )
        return True

    def _clear_condition(self, account_id: str, code: str, dimension: str, confirm_runs: int) -> None:
        """Record one good check; after ``confirm_runs`` in a row forget the condition and log the recovery."""
        key = (account_id, code, dimension)
        ep = self._episodes.get(key)
        if ep is None:
            return
        ep.ok_runs += 1
        if ep.last_mono is not None and ep.ok_runs < confirm_runs:
            return
        del self._episodes[key]
        if ep.last_mono is None:
            return
        what = "资金" if dimension == CASH_SYMBOL else f" {dimension} 持仓"
        self._emit_alert(
            (account_id, "ALLOC_DRIFT_RECOVERED", f"{code}:{dimension}"),
            "INFO",
            f"共享账户 {account_id} 的{what}核对已恢复正常（{code}）。",
            {
                "account_id": account_id,
                "recovered_code": code,
                "dimension": dimension,
                "first_seen_us": ep.first_seen_us,
                "alert_count": ep.alert_count,
            },
        )

    def bind_order_settled_hook(self, fn: Callable[[Order, Order], None]) -> None:
        self._on_order_settled = fn

    # ------------------------------------------------------------------ fee schedule lookup

    def get_fee_schedule(self, fee_ver: int, conn: sqlite3.Connection | None = None) -> FeeSchedule | None:
        cached = self._fee_schedules.get(fee_ver)
        if cached is not None:
            return cached
        c = conn if conn is not None else self.db.conn
        row = c.execute("SELECT params_json, name FROM alloc_fee_schedules WHERE fee_ver = ?", (fee_ver,)).fetchone()
        if row is None:
            return None
        sched = FeeSchedule.from_row(fee_ver, str(row[0]), name=row[1])
        self._fee_schedules[fee_ver] = sched
        return sched

    def require_fee_schedule(self, fee_ver: int, conn: sqlite3.Connection | None = None) -> FeeSchedule:
        sched = self.get_fee_schedule(fee_ver, conn=conn)
        if sched is None:
            self.db.enter_safe_mode(f"alloc_missing_fee_schedule: fee_ver={fee_ver}")
            raise GatewayError(E_SAFE_MODE, f"missing immutable fee schedule fee_ver={fee_ver}")
        return sched

    # ------------------------------------------------------------------ pure-delta reservations (zero drift)

    def rebuild_reserves_from_orders(self, orders: Iterable[Order]) -> None:
        """Rebuild all cash, sellable & DIRECT_REPAY reservations from scratch."""
        self._cash_reserve.clear()
        self._sell_reserve.clear()
        self._repay32_reserve.clear()
        for o in orders:
            if o.fee_ver is None:
                continue
            sched = self.get_fee_schedule(o.fee_ver)
            res = order_reserve(o, sched)
            if res.cash_e4:
                k = (o.account_id, o.strategy_id)
                self._cash_reserve[k] = self._cash_reserve.get(k, 0) + res.cash_e4
            if res.sell_qty:
                ks = (o.account_id, o.strategy_id, o.symbol)
                self._sell_reserve[ks] = self._sell_reserve.get(ks, 0) + res.sell_qty
            if res.repay32_e4:
                kr = (o.account_id, o.strategy_id)
                self._repay32_reserve[kr] = self._repay32_reserve.get(kr, 0) + res.repay32_e4

    def apply_order_reserve_delta(self, old: Order | None, new: Order) -> None:
        """Incremental pure-function reservation update (called strictly in ``after_commit_state``)."""
        if new.fee_ver is None and (old is None or old.fee_ver is None):
            return
        old_sched = self.get_fee_schedule(old.fee_ver) if (old is not None and old.fee_ver is not None) else None
        new_sched = self.get_fee_schedule(new.fee_ver) if new.fee_ver is not None else None
        r_old = order_reserve(old, old_sched)
        r_new = order_reserve(new, new_sched)
        delta = r_new - r_old
        if delta.cash_e4:
            k = (new.account_id, new.strategy_id)
            v = self._cash_reserve.get(k, 0) + delta.cash_e4
            if v == 0:
                self._cash_reserve.pop(k, None)
            else:
                self._cash_reserve[k] = v
        if delta.sell_qty:
            ks = (new.account_id, new.strategy_id, new.symbol)
            vs = self._sell_reserve.get(ks, 0) + delta.sell_qty
            if vs == 0:
                self._sell_reserve.pop(ks, None)
            else:
                self._sell_reserve[ks] = vs
        if delta.repay32_e4:
            kr = (new.account_id, new.strategy_id)
            vr = self._repay32_reserve.get(kr, 0) + delta.repay32_e4
            if vr == 0:
                self._repay32_reserve.pop(kr, None)
            else:
                self._repay32_reserve[kr] = vr

    def reserved_cash_e4(self, account_id: str, owner: str) -> int:
        return self._cash_reserve.get((account_id, owner), 0)

    def reserved_sell_qty(self, account_id: str, owner: str, symbol: str) -> int:
        return self._sell_reserve.get((account_id, owner, symbol), 0)

    def reserved_repay32_e4(self, account_id: str, owner: str) -> int:
        return self._repay32_reserve.get((account_id, owner), 0)

    def total_open_buy_reserve_e4(self, account_id: str) -> int:
        return sum(v for (acc, _own), v in self._cash_reserve.items() if acc == account_id)

    def total_open_sell_reserve_by_symbol(self, account_id: str) -> dict[str, int]:
        out: dict[str, int] = {}
        for (acc, _own, sym), v in self._sell_reserve.items():
            if acc == account_id and v > 0:
                out[sym] = out.get(sym, 0) + v
        return out

    # ------------------------------------------------------------------ ledger reads & freeze helpers

    def _require_writable(self) -> None:
        if self.db.safe_mode:
            raise GatewayError(E_SAFE_MODE, "database is in SAFE_MODE; allocation writes refused")

    def read_account_meta(self, conn: sqlite3.Connection, account_id: str) -> tuple[str, int, int, AllocConfig]:
        """Return ``(account_day, last_post_us, fee_ver, AllocConfig)`` for ``account_id``."""
        row = conn.execute(
            "SELECT a.account_day, a.last_post_us, r.fee_ver, r.config_json "
            "FROM alloc_accounts a "
            "JOIN alloc_config_revs r ON a.account_id = r.account_id AND a.config_rev = r.rev "
            "WHERE a.account_id = ?",
            (account_id,),
        ).fetchone()
        if row is None:
            raise GatewayError(E_NOT_FOUND, f"shared account {account_id} not found")
        return str(row[0]), int(row[1]), int(row[2]), AllocConfig.from_json(str(row[3]))

    def account_type(self, account_id: str) -> str:
        row = self.db.conn.execute(
            "SELECT account_type FROM alloc_accounts WHERE account_id = ?", (account_id,)
        ).fetchone()
        return str(row[0]) if row is not None else "STOCK"

    def list_owners(self, account_id: str, conn: sqlite3.Connection | None = None) -> list[OwnerLedger]:
        c = conn if conn is not None else self.db.conn
        rows = c.execute(
            "SELECT account_id, owner, state, trade_suspended, cash_e4, version, updated_us, fin_debt_e4 "
            "FROM alloc_owners WHERE account_id = ? ORDER BY owner ASC",
            (account_id,),
        ).fetchall()
        return [
            OwnerLedger(
                account_id=str(r[0]),
                owner=str(r[1]),
                state=str(r[2]),
                trade_suspended=bool(int(r[3])),
                cash_e4=int(r[4]),
                version=int(r[5]),
                updated_us=int(r[6]),
                fin_debt_e4=int(r[7]),
            )
            for r in rows
        ]

    def get_owner(self, account_id: str, owner: str, conn: sqlite3.Connection | None = None) -> OwnerLedger | None:
        c = conn if conn is not None else self.db.conn
        r = c.execute(
            "SELECT account_id, owner, state, trade_suspended, cash_e4, version, updated_us, fin_debt_e4 "
            "FROM alloc_owners WHERE account_id = ? AND owner = ?",
            (account_id, owner),
        ).fetchone()
        if r is None:
            return None
        return OwnerLedger(
            str(r[0]), str(r[1]), str(r[2]), bool(int(r[3])), int(r[4]), int(r[5]), int(r[6]), int(r[7])
        )

    def list_positions(
        self,
        account_id: str,
        *,
        owner: str | None = None,
        symbol: str | None = None,
        conn: sqlite3.Connection | None = None,
    ) -> list[PosLedger]:
        c = conn if conn is not None else self.db.conn
        clauses = ["account_id = ?"]
        params: list[Any] = [account_id]
        if owner is not None:
            clauses.append("owner = ?")
            params.append(owner)
        if symbol is not None:
            clauses.append("symbol = ?")
            params.append(symbol)
        rows = c.execute(
            f"SELECT account_id, owner, symbol, total_qty, sellable_qty, cost_e4, pos_epoch, updated_us "
            f"FROM alloc_pos WHERE {' AND '.join(clauses)} ORDER BY owner ASC, symbol ASC",
            params,
        ).fetchall()
        return [
            PosLedger(str(r[0]), str(r[1]), str(r[2]), int(r[3]), int(r[4]), int(r[5]), int(r[6]), int(r[7]))
            for r in rows
        ]

    def get_pos(
        self, account_id: str, owner: str, symbol: str, conn: sqlite3.Connection | None = None
    ) -> PosLedger | None:
        c = conn if conn is not None else self.db.conn
        r = c.execute(
            "SELECT account_id, owner, symbol, total_qty, sellable_qty, cost_e4, pos_epoch, updated_us "
            "FROM alloc_pos WHERE account_id = ? AND owner = ? AND symbol = ?",
            (account_id, owner, symbol),
        ).fetchone()
        if r is None:
            return None
        return PosLedger(str(r[0]), str(r[1]), str(r[2]), int(r[3]), int(r[4]), int(r[5]), int(r[6]), int(r[7]))

    # ------------------------------------------------------------------ pre-trade 6b & 6c check (§6.2)

    def check_pretrade(
        self,
        *,
        account_id: str,
        owner: str,
        symbol: str,
        side: Side,
        qty: int,
        ref_price_e4: int,
        fee_ver: int,
        phys_total_qty: int | None = None,
        biz: OrderBiz | None = None,
        amount_e4: int | None = None,
        credit_snap: CreditReadSnapshot | None = None,
        r_min_bp: int | None = None,
        snapshot_stale: bool = False,
    ) -> tuple[bool, str | None, str]:
        """Per-strategy concurrent pre-trade checks for shared STOCK & CREDIT accounts (v2)."""
        own = self.get_owner(account_id, owner)
        if own is None:
            return False, E_ALLOC_FROZEN, f"owner {owner} not found on shared account {account_id}"
        if own.state != "ACTIVE" or own.trade_suspended:
            return False, E_ALLOC_FROZEN, f"owner {owner} is not active on shared account {account_id}"

        if biz is OrderBiz.DIRECT_REPAY:
            amt = amount_e4 or 0
            avail_debt = own.fin_debt_e4 - self.reserved_repay32_e4(account_id, owner)
            if amt <= 0 or amt > avail_debt:
                return (
                    False,
                    E_INVALID_PARAM if amt <= 0 else E_ALLOC_CASH,
                    f"DIRECT_REPAY amount={amt} exceeds strategy repayable fin_debt={avail_debt}",
                )
            return True, None, ""

        if side is Side.BUY:
            if r_min_bp is not None:
                asset = credit_snap.asset if credit_snap is not None else None
                if (
                    snapshot_stale
                    or asset is None
                    or asset.total_asset_e4 is None
                    or asset.total_debt_e4 is None
                ):
                    return (
                        False,
                        E_RISK_MARGIN_RATIO,
                        f"credit maintenance ratio unknown or snapshot stale on {account_id}",
                    )
                if asset.total_debt_e4 > 0:
                    ratio_bp = calc_maint_ratio_bp(asset.total_asset_e4, asset.total_debt_e4)
                    if ratio_bp is None or ratio_bp < r_min_bp:
                        return (
                            False,
                            E_RISK_MARGIN_RATIO,
                            f"credit maintenance ratio {ratio_bp}bp < r_min {r_min_bp}bp (buy blocked)",
                        )
            sched = self.require_fee_schedule(fee_ver)
            need_e4 = ref_price_e4 * qty + fee_for_schedule(Side.BUY, ref_price_e4 * qty, sched)
            free_e4 = own.cash_e4 - self.reserved_cash_e4(account_id, owner)
            if free_e4 < need_e4:
                return False, E_ALLOC_CASH, f"insufficient alloc cash: free={free_e4} < need={need_e4}"
            return True, None, ""

        if side is Side.SELL:
            if biz is OrderBiz.SELL_TO_REPAY and own.fin_debt_e4 <= 0:
                return (
                    False,
                    E_INVALID_PARAM,
                    f"owner {owner} has fin_debt_e4=0; use COLLATERAL_SELL(34) instead of SELL_TO_REPAY(31)",
                )
            pos = self.get_pos(account_id, owner, symbol)
            sellable = pos.sellable_qty if pos is not None else 0
            free_sell = sellable - self.reserved_sell_qty(account_id, owner, symbol)
            if free_sell < qty:
                return False, E_ALLOC_QTY, f"insufficient alloc sellable: free={free_sell} < qty={qty}"
            # Rule 6c: odd-lot sell must equal physical account's entire odd-lot shares
            rem = qty % LOT_SIZE
            if rem != 0 and phys_total_qty is not None and rem != (phys_total_qty % LOT_SIZE):
                return (
                    False,
                    E_ALLOC_QTY,
                    f"odd-lot sell {rem} must match physical account odd-lot {phys_total_qty % LOT_SIZE}",
                )
            return True, None, ""

        return False, E_INVALID_PARAM, f"unsupported side {side.value} on shared account"

    # ------------------------------------------------------------------ single-UoW order posting (§5)

    def init_order_posted_in_uow(self, uow: UnitOfWork, order_uid: int) -> None:
        """Create zero ``alloc_order_posted`` row atomically with shared-account order placement (§3.3)."""
        uow.execute(
            "INSERT OR IGNORE INTO alloc_order_posted(order_uid, fill_qty, principal_e4, fee_e4, pos_epoch) "
            "VALUES(?, 0, 0, 0, 0)",
            (order_uid,),
        )

    def _ensure_pos_row_in_uow(
        self, uow: UnitOfWork, account_id: str, owner: str, symbol: str, now_us: int
    ) -> PosLedger:
        pos = self.get_pos(account_id, owner, symbol, conn=self.db.conn)
        if pos is not None:
            return pos
        uow.execute(
            "INSERT INTO alloc_pos(account_id, owner, symbol, total_qty, sellable_qty, cost_e4, pos_epoch, updated_us) "
            "VALUES(?, ?, ?, 0, 0, 0, 0, ?)",
            (account_id, owner, symbol, now_us),
        )
        return PosLedger(account_id, owner, symbol, 0, 0, 0, 0, now_us)

    def post_order_change_in_uow(
        self,
        uow: UnitOfWork,
        order: Order,
        *,
        now_us: int,
        trade_date: str | None = None,
        actor: str = "system:fill",
        broker_final_complete: bool = False,
    ) -> PostResult:
        """Post incremental realized fill / manual-write-off deltas in caller's existing UoW (§5).

        ``broker_final_complete=True`` must be passed ONLY on a broker terminal order report carrying an
        explicit final traded volume (never by ``settle_order`` itself or by a partial late trade, §4.2).
        """
        if order.fee_ver is None:
            return PostResult()

        sched = self.require_fee_schedule(order.fee_ver, conn=self.db.conn)
        self.init_order_posted_in_uow(uow, order.order_uid)
        p_row = uow.execute(
            "SELECT fill_qty, principal_e4, fee_e4, pos_epoch, debt_posted_e4 "
            "FROM alloc_order_posted WHERE order_uid = ?",
            (order.order_uid,),
        ).fetchone()
        assert p_row is not None
        posted_qty = int(p_row[0])
        posted_princ = int(p_row[1])
        posted_fee = int(p_row[2])
        posted_epoch = int(p_row[3])
        posted_debt = int(p_row[4])

        # DIRECT_REPAY (32): QMT emits NO BrokerTradeDTO; reduce fin_debt_e4 on broker-terminal FILLED (never touch B)
        if order.biz is OrderBiz.DIRECT_REPAY:
            is_filled_broker = order.state is OrderState.FILLED and order.state_source is StateSource.BROKER
            if not is_filled_broker and order.manual_amount_e4 <= 0:
                return PostResult()
            target_amt = (
                order.manual_amount_e4
                if order.manual_amount_e4 > 0
                else (order.filled_amount_e4 if order.filled_amount_e4 > 0 else (order.amount_e4 or 0))
            )
            rem = target_amt - posted_debt
            if rem <= 0:
                return PostResult()
            own = self.get_owner(order.account_id, order.strategy_id, conn=self.db.conn)
            if own is None:
                raise GatewayError(
                    E_SAFE_MODE, f"alloc_owners row missing for ({order.account_id}, {order.strategy_id})"
                )
            repay = min(own.fin_debt_e4, rem)
            new_debt = own.fin_debt_e4 - repay
            alerts_32: list[str] = []
            uow.execute(
                "UPDATE alloc_owners SET fin_debt_e4 = ?, version = version + 1, updated_us = ? "
                "WHERE account_id = ? AND owner = ?",
                (new_debt, now_us, order.account_id, order.strategy_id),
            )
            uow.execute(
                "UPDATE alloc_order_posted SET debt_posted_e4 = ? WHERE order_uid = ?",
                (posted_debt + rem, order.order_uid),
            )
            uow.execute(
                "UPDATE alloc_accounts SET last_post_us = ? WHERE account_id = ?",
                (now_us, order.account_id),
            )
            uow.execute(
                "INSERT INTO alloc_journal("
                "account_id, owner, trading_day, kind, symbol, "
                "qty_delta, sellable_delta, cash_delta_e4, debt_delta_e4, cost_delta_e4, "
                "fill_qty_delta, principal_delta_e4, fee_delta_e4, "
                "order_uid, request_id, actor, note, ts_us) "
                "VALUES(?, ?, ?, 'FILL', NULL, 0, 0, 0, ?, 0, 0, 0, 0, ?, NULL, ?, NULL, ?)",
                (
                    order.account_id,
                    order.strategy_id,
                    order.trading_day,
                    -repay,
                    order.order_uid,
                    actor,
                    now_us,
                ),
            )
            if rem > own.fin_debt_e4:
                excess_32 = rem - own.fin_debt_e4
                alerts_32.append("ALLOC_REPAY32_EXCESS")
                if self._alerts is not None:
                    alerts_ref = self._alerts
                    acc_id, sid_ref, uid_ref = order.account_id, order.strategy_id, order.order_uid

                    def _emit_32(
                        a: AlertSink = alerts_ref,
                        ac: str = acc_id,
                        s: str = sid_ref,
                        u: int = uid_ref,
                        ex: int = excess_32,
                    ) -> None:
                        a.emit(
                            "ALLOC_REPAY32_EXCESS",
                            level="WARNING",
                            msg=f"shared account {ac} owner {s} DIRECT_REPAY #{u} exceeded fin_debt by {ex}",
                            data={"account_id": ac, "owner": s, "order_uid": u, "excess_e4": ex},
                        )

                    uow.after_commit_io(_emit_32)
            return PostResult(posted=True, da=repay, alerts_emitted=tuple(alerts_32))

        q = order_eff_qty(order)
        a = order_eff_amount_e4(order)
        f = fee_for_schedule(order.side, a, sched)
        dq = q - posted_qty
        da = a - posted_princ
        df = f - posted_fee

        alerts_emitted: list[str] = []
        overdraft = False
        posted_any = False

        if dq != 0 or da != 0 or df != 0:
            posted_any = True
            acct_day, _lp, _fv, _acfg = self.read_account_meta(self.db.conn, order.account_id)
            own = self.get_owner(order.account_id, order.strategy_id, conn=self.db.conn)
            if own is None:
                raise GatewayError(
                    E_SAFE_MODE, f"alloc_owners row missing for ({order.account_id}, {order.strategy_id})"
                )
            pos = self._ensure_pos_row_in_uow(uow, order.account_id, order.strategy_id, order.symbol, now_us)
            orig_total = pos.total_qty
            new_posted_epoch = posted_epoch

            qty_delta = 0
            sellable_delta = 0
            cash_delta_e4 = 0
            debt_delta_e4 = 0
            new_debt_posted = posted_debt
            cost_delta_e4 = 0

            if order.side is Side.BUY:
                qty_delta = dq
                cash_delta_e4 = -(da + df)
                if order.biz is OrderBiz.MARGIN_BUY and da != 0:
                    debt_delta_e4 = max(-own.fin_debt_e4, da)
                    new_debt_posted = posted_debt + debt_delta_e4
                if trade_date and len(trade_date) == 8 and trade_date != order.trading_day:
                    # Mismatched trade_date -> do NOT credit sellable_qty; alert only (no global freeze)
                    sellable_delta = 0
                    alerts_emitted.append("ALLOC_ROLLOVER_WARN")
                    if self._alerts is not None:
                        alerts_ref = self._alerts
                        acc_id, sym_ref, td_ref = order.account_id, order.symbol, trade_date
                        uow.after_commit_io(
                            lambda: alerts_ref.emit(
                                "ALLOC_ROLLOVER_WARN",
                                level="WARNING",
                                msg=f"shared account {acc_id} {sym_ref} fill trade_date={td_ref} != order day",
                                data={"account_id": acc_id, "symbol": sym_ref, "trade_date": td_ref},
                            )
                        )
                elif order.trading_day < acct_day:
                    sellable_delta = dq

                if dq != 0:
                    cost_delta_e4 = da + df
                    new_posted_epoch = pos.pos_epoch
                else:
                    # dq == 0 (late reprice / fee adjustment): only adjust cost if position has NOT closed out
                    cost_delta_e4 = (da + df) if posted_epoch == pos.pos_epoch else 0

            elif order.side is Side.SELL:
                qty_delta = -dq
                sellable_delta = -dq
                cash_delta_e4 = da - df
                if order.biz is OrderBiz.SELL_TO_REPAY:
                    delta_net = (a - f) - (posted_princ - posted_fee)
                    if delta_net > 0:
                        repay = min(own.fin_debt_e4, delta_net)
                        debt_delta_e4 = -repay
                        new_debt_posted = posted_debt + repay
                        if delta_net > own.fin_debt_e4:
                            excess_31 = delta_net - own.fin_debt_e4
                            alerts_emitted.append("ALLOC_REPAY31_EXCESS")
                            if self._alerts is not None:
                                alerts_31 = self._alerts
                                acc_31, sid_31, uid_31 = order.account_id, order.strategy_id, order.order_uid

                                def _emit_31(
                                    a: AlertSink = alerts_31,
                                    ac: str = acc_31,
                                    s: str = sid_31,
                                    u: int = uid_31,
                                    ex: int = excess_31,
                                ) -> None:
                                    a.emit(
                                        "ALLOC_REPAY31_EXCESS",
                                        level="WARNING",
                                        msg=(
                                            f"shared account {ac} owner {s} SELL_TO_REPAY #{u} net proceeds "
                                            f"exceeded strategy fin_debt by {ex}; broker FIFO may repay legacy debt"
                                        ),
                                        data={"account_id": ac, "owner": s, "order_uid": u, "excess_e4": ex},
                                    )

                                uow.after_commit_io(_emit_31)
                if dq != 0:
                    cost_delta_e4 = -cost_out_e4(pos.cost_e4, dq, orig_total)
                    new_posted_epoch = pos.pos_epoch
                else:
                    cost_delta_e4 = 0

            new_total = orig_total + qty_delta
            new_sellable = pos.sellable_qty + sellable_delta
            new_cost = pos.cost_e4 + cost_delta_e4
            new_pos_epoch = pos.pos_epoch

            # Zero cost whenever resulting position is <= 0 (no residual cost on zero/negative rows);
            # bump pos_epoch whenever total crosses from positive to <= 0.
            if new_total <= 0:
                cost_delta_e4 = -pos.cost_e4
                new_cost = 0
                if orig_total > 0:
                    new_pos_epoch = pos.pos_epoch + 1

            new_cash = own.cash_e4 + cash_delta_e4
            new_fin_debt = own.fin_debt_e4 + debt_delta_e4

            uow.execute(
                "UPDATE alloc_owners SET cash_e4 = ?, fin_debt_e4 = ?, version = version + 1, updated_us = ? "
                "WHERE account_id = ? AND owner = ?",
                (new_cash, new_fin_debt, now_us, order.account_id, order.strategy_id),
            )
            uow.execute(
                "UPDATE alloc_pos SET total_qty = ?, sellable_qty = ?, cost_e4 = ?, pos_epoch = ?, updated_us = ? "
                "WHERE account_id = ? AND owner = ? AND symbol = ?",
                (
                    new_total,
                    new_sellable,
                    new_cost,
                    new_pos_epoch,
                    now_us,
                    order.account_id,
                    order.strategy_id,
                    order.symbol,
                ),
            )
            uow.execute(
                "UPDATE alloc_order_posted "
                "SET fill_qty = ?, principal_e4 = ?, fee_e4 = ?, pos_epoch = ?, debt_posted_e4 = ? "
                "WHERE order_uid = ?",
                (q, a, f, new_posted_epoch, new_debt_posted, order.order_uid),
            )
            uow.execute(
                "UPDATE alloc_accounts SET last_post_us = ? WHERE account_id = ?",
                (now_us, order.account_id),
            )
            uow.execute(
                "INSERT INTO alloc_journal("
                "account_id, owner, trading_day, kind, symbol, "
                "qty_delta, sellable_delta, cash_delta_e4, debt_delta_e4, cost_delta_e4, "
                "fill_qty_delta, principal_delta_e4, fee_delta_e4, "
                "order_uid, request_id, actor, note, ts_us) "
                "VALUES(?, ?, ?, 'FILL', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, NULL, ?)",
                (
                    order.account_id,
                    order.strategy_id,
                    order.trading_day,
                    order.symbol,
                    qty_delta,
                    sellable_delta,
                    cash_delta_e4,
                    debt_delta_e4,
                    cost_delta_e4,
                    dq,
                    da,
                    df,
                    order.order_uid,
                    actor,
                    now_us,
                ),
            )

            # Anomaly notifications (v2: alert-only, NEVER freeze other strategies or roll back broker facts)
            if new_total < 0 or new_sellable < 0:
                alerts_emitted.append("ALLOC_NEGATIVE_POS")
                if self._alerts is not None:
                    alerts = self._alerts
                    acc_id, sid_ref, sym_ref = order.account_id, order.strategy_id, order.symbol
                    nt_ref, ns_ref = new_total, new_sellable
                    uow.after_commit_io(
                        lambda: alerts.emit(
                            "ALLOC_NEGATIVE_POS",
                            level="CRITICAL",
                            msg=f"shared account {acc_id} owner {sid_ref} negative pos {sym_ref} "
                            f"(total={nt_ref}, sellable={ns_ref})",
                            data={
                                "account_id": acc_id,
                                "owner": sid_ref,
                                "symbol": sym_ref,
                                "total_qty": nt_ref,
                                "sellable_qty": ns_ref,
                            },
                        )
                    )

            if new_cash < 0:
                overdraft = True
                alerts_emitted.append("ALLOC_OVERDRAFT")
                if self._alerts is not None:
                    alerts = self._alerts
                    acc_id, sid_ref = order.account_id, order.strategy_id
                    uow.after_commit_io(
                        lambda: alerts.emit(
                            "ALLOC_OVERDRAFT",
                            level="CRITICAL",
                            msg=f"shared account {acc_id} owner {sid_ref} cash overdraft ({new_cash})",
                            data={"account_id": acc_id, "owner": sid_ref, "cash_e4": new_cash},
                        )
                    )

        if q > order.qty and order.qty > 0:
            alerts_emitted.append("ALLOC_OVERFILL")
            if self._alerts is not None:
                alerts_of = self._alerts
                acc_of, sid_of, sym_of, uid_of = order.account_id, order.strategy_id, order.symbol, order.order_uid
                q_of, oq_of = q, order.qty
                uow.after_commit_io(
                    lambda: alerts_of.emit(
                        "ALLOC_OVERFILL",
                        level="CRITICAL",
                        msg=f"shared account {acc_of} order {uid_of} overfill ({q_of} > {oq_of}) on {sym_of}",
                        data={
                            "account_id": acc_of,
                            "owner": sid_of,
                            "symbol": sym_of,
                            "order_uid": uid_of,
                            "filled_qty": q_of,
                            "order_qty": oq_of,
                        },
                    )
                )

        # Broker terminal volume < manual write-off qty -> alert-only (no global freeze)
        if (
            broker_final_complete
            and order.manual_qty > 0
            and order.is_terminal
            and order.state_source is StateSource.BROKER
            and order.unproven_qty == 0
            and order_filled_qty(order) < order.manual_qty
        ):
            alerts_emitted.append("ALLOC_SETTLE_CONFLICT")
            if self._alerts is not None:
                alerts_sc = self._alerts
                acc_sc, sym_sc, uid_sc = order.account_id, order.symbol, order.order_uid
                bf_sc, mq_sc = order_filled_qty(order), order.manual_qty
                uow.after_commit_io(
                    lambda: alerts_sc.emit(
                        "ALLOC_SETTLE_CONFLICT",
                        level="CRITICAL",
                        msg=f"shared account {acc_sc} order {uid_sc} settle conflict "
                        f"(broker={bf_sc} < manual={mq_sc})",
                        data={
                            "account_id": acc_sc,
                            "symbol": sym_sc,
                            "order_uid": uid_sc,
                            "broker_filled_qty": bf_sc,
                            "manual_qty": mq_sc,
                        },
                    )
                )

        return PostResult(
            posted=posted_any,
            dq=dq,
            da=da,
            df=df,
            alerts_emitted=tuple(alerts_emitted),
            overdraft=overdraft,
        )

    # ------------------------------------------------------------------ idempotency header (offline replay!)

    def _check_idempotency(
        self,
        conn: sqlite3.Connection,
        *,
        request_id: str,
        op: str,
        params_sha256: str,
    ) -> dict[str, Any] | None:
        row = conn.execute(
            "SELECT op, params_sha256, result_json FROM alloc_requests WHERE request_id = ?",
            (request_id,),
        ).fetchone()
        if row is None:
            return None
        if str(row[0]) != op or str(row[1]) != params_sha256:
            raise GatewayError(
                E_CONFLICT,
                f"request_id {request_id} reused with different operation or parameters",
                data={"reason": "request_id_reused"},
            )
        parsed = json.loads(str(row[2]))
        assert isinstance(parsed, dict)
        return parsed

    def _record_request_and_audit_in_uow(
        self,
        uow: UnitOfWork,
        *,
        request_id: str,
        op: str,
        params_sha256: str,
        result: dict[str, Any],
        actor: str,
        target: str,
        now_us: int,
    ) -> None:
        res_json = canonical_json(result)
        uow.execute(
            "INSERT INTO alloc_requests(request_id, op, params_sha256, result_json, actor, ts_us) "
            "VALUES(?, ?, ?, ?, ?, ?)",
            (request_id, op, params_sha256, res_json, actor, now_us),
        )
        self.repo.insert_audit(
            uow,
            now_us=now_us,
            actor=actor,
            action=f"ALLOC_{op}",
            target=target,
            detail=result,
        )

    # ------------------------------------------------------------------ manual write-off settle_order (§4.2)

    def settle_order(
        self,
        order_uid: int,
        *,
        manual_qty: int,
        manual_amount_e4: int,
        request_id: str,
        actor: str,
        note: str,
        now_us: int | None = None,
    ) -> dict[str, Any]:
        """Manual write-off separating ``manual_qty``/``manual_amount_e4`` from broker counts (§4.2)."""
        self._require_writable()
        if not note.strip():
            raise GatewayError(E_INVALID_PARAM, "note is required for settle_order", data={"field": "note"})
        if manual_qty < 0 or manual_amount_e4 < 0:
            raise GatewayError(E_INVALID_PARAM, "manual_qty and manual_amount_e4 must be non-negative")

        params_sha = _params_digest(
            {
                "order_uid": order_uid,
                "manual_qty": manual_qty,
                "manual_amount_e4": manual_amount_e4,
                "note": note.strip(),
            }
        )
        replay = self._check_idempotency(
            self.db.conn, request_id=request_id, op="SETTLE_ORDER", params_sha256=params_sha
        )
        if replay is not None:
            return replay

        ts_us = now_us if now_us is not None else self._clock.now_us()
        with UnitOfWork(self.db) as uow:
            replay2 = self._check_idempotency(
                self.db.conn, request_id=request_id, op="SETTLE_ORDER", params_sha256=params_sha
            )
            if replay2 is not None:
                return replay2

            old = self.repo.get_order(order_uid)
            if old is None:
                raise GatewayError(E_NOT_FOUND, f"order {order_uid} not found")
            if old.fee_ver is None:
                raise GatewayError(E_INVALID_PARAM, f"order {order_uid} is not a shared-account order")
            if manual_qty < old.manual_qty or manual_amount_e4 < old.manual_amount_e4:
                raise GatewayError(E_CONFLICT, "manual write-off values cannot decrease")

            new = old.evolve()
            new.manual_qty = manual_qty
            new.manual_amount_e4 = manual_amount_e4
            new.unproven_qty = 0
            new.unproven_reason = None
            new.version = old.version + 1
            new.updated_us = ts_us

            self.repo.update_order(uow, new, expected_version=old.version)
            post_res = self.post_order_change_in_uow(uow, new, now_us=ts_us, actor=actor)
            result: dict[str, Any] = {
                "order_uid": order_uid,
                "manual_qty": manual_qty,
                "manual_amount_e4": manual_amount_e4,
                "dq": post_res.dq,
                "da": post_res.da,
                "df": post_res.df,
                "version": new.version,
            }
            self._record_request_and_audit_in_uow(
                uow,
                request_id=request_id,
                op="SETTLE_ORDER",
                params_sha256=params_sha,
                result=result,
                actor=actor,
                target=f"{new.account_id}:{order_uid}",
                now_us=ts_us,
            )
            def _post_settle() -> None:
                if self._on_order_settled is not None:
                    self._on_order_settled(old, new)
                self.apply_order_reserve_delta(old, new)

            uow.after_commit_state(_post_settle)
        return result

    # ------------------------------------------------------------------ alert-only drift evaluation (v2)

    def evaluate_drift(
        self,
        account_id: str,
        snap: PhysicalSnapshot,
        *,
        credit_snap: CreditReadSnapshot | None = None,
        now_us: int | None = None,
    ) -> DriftResult:
        """Compare the physical snapshot against derived claims; emit alerts ONLY (never freezes).

        STOCK compares claims with physical cash, CREDIT with the financing capacity of ``credit_snap``.
        """
        _acct_day, last_post_us, _fv, acfg = self.read_account_meta(self.db.conn, account_id)
        if snap.req_start_us <= last_post_us:
            return DriftResult(skipped_stale=True)

        _ = now_us
        owners = self.list_owners(account_id)
        budget = derive_budget(
            self.account_type(account_id),
            owners,
            self.list_positions(account_id),
            snap,
            credit_snap=credit_snap,
            r_min_bp=config_r_min_bp(acfg),
        )
        uv = budget.unassigned
        runs = acfg.drift_confirm_runs
        drifted: list[str] = []
        alerts_emitted: list[str] = []
        cash_warn_tol = False
        if budget.account_type == "CREDIT":
            self._check_credit_budget(account_id, budget, credit_snap, owners, runs, drifted, alerts_emitted)
        else:
            cash_warn_tol = self._check_stock_cash(
                account_id, budget, snap, owners, acfg.cash_drift_tolerance_e4, runs, drifted, alerts_emitted
            )

        open_sell_by_sym = self.total_open_sell_reserve_by_symbol(account_id)
        bad_syms: set[str] = set()
        for sym in sorted(set(uv.claims_qty) | set(uv.claims_sell) | set(snap.positions)):
            p_phys = snap.positions.get(sym)
            ptot = p_phys.total_qty if p_phys is not None else 0
            pavail = p_phys.available_qty if p_phys is not None else 0
            osell = open_sell_by_sym.get(sym, 0)
            cqty, csell = uv.claims_qty.get(sym, 0), uv.claims_sell.get(sym, 0)
            gap = max(cqty - ptot - osell, csell - pavail - osell)
            if gap <= 0:
                continue
            drifted.append(sym)
            bad_syms.add(sym)
            pending = f"，在途卖单 {osell} 股" if osell > 0 else ""
            if self._raise_condition(
                account_id=account_id,
                code="ALLOC_DRIFT_ALERT",
                dimension=sym,
                gap=gap,
                step=LOT_SIZE,
                confirm_runs=1,
                msg=(
                    f"共享账户 {account_id} 的 {sym} 实际持仓少于策略份额：份额 总 {cqty} / 可卖 {csell} 股，"
                    f"实际 总 {ptot} / 可卖 {pavail} 股{pending}，差额 {gap} 股。"
                    "请核对是否有手工卖出或公司行为，并用人工调整校准。"
                ),
                data={
                    "account_id": account_id,
                    "account_type": budget.account_type,
                    "dimension": sym,
                    "phys_total": ptot,
                    "phys_avail": pavail,
                    "claims_qty": cqty,
                    "claims_sell": csell,
                    "inflight_sell_qty": osell,
                    "gap_qty": gap,
                    "suggested_actions": ["核对手工卖出或公司行为", "用人工调整校准策略持仓"],
                },
            ):
                alerts_emitted.append("ALLOC_DRIFT_ALERT")
        for acc, code, dim in list(self._episodes):
            if acc == account_id and code == "ALLOC_DRIFT_ALERT" and dim != CASH_SYMBOL and dim not in bad_syms:
                self._clear_condition(account_id, code, dim, runs)

        return DriftResult(
            skipped_stale=False,
            cash_unknown=budget.capacity_e4 is None,
            cash_warn_tolerance=cash_warn_tol,
            drifted_dims=tuple(drifted),
            alerts_emitted=tuple(alerts_emitted),
        )

    def _check_stock_cash(
        self,
        account_id: str,
        budget: BudgetView,
        snap: PhysicalSnapshot,
        owners: Sequence[OwnerLedger],
        tol: int,
        runs: int,
        drifted: list[str],
        emitted: list[str],
    ) -> bool:
        """Check physical cash against claims; True when it is short but within ``tol``."""
        claims, cash, u_cash = budget.claims_cash_e4, budget.capacity_e4, budget.unassigned.u_cash_e4
        if cash is None or u_cash is None:
            if self._raise_condition(
                account_id=account_id,
                code="ALLOC_CASH_UNKNOWN",
                dimension=CASH_SYMBOL,
                gap=0,
                step=0,
                confirm_runs=1,
                msg=(
                    f"共享账户 {account_id} 的券商资金未知，无法核对策略份额合计 {_yuan(claims)} 元。"
                    "请检查交易端连接并执行全量对账。"
                ),
                data={
                    "account_id": account_id,
                    "account_type": budget.account_type,
                    "claims_e4": claims,
                    "suggested_actions": ["检查交易端连接", "执行全量对账"],
                },
            ):
                emitted.append("ALLOC_CASH_UNKNOWN")
            return False
        self._clear_condition(account_id, "ALLOC_CASH_UNKNOWN", CASH_SYMBOL, runs)

        open_buy = self.total_open_buy_reserve_e4(account_id)
        gap = claims - cash - open_buy
        if gap > tol:
            drifted.append(CASH_SYMBOL)
            if self._raise_condition(
                account_id=account_id,
                code="ALLOC_DRIFT_ALERT",
                dimension=CASH_SYMBOL,
                gap=gap,
                step=tol,
                confirm_runs=1,
                msg=(
                    f"共享账户 {account_id} 的实际资金少于策略份额：份额合计 {_yuan(claims)} 元，"
                    f"实际资金 {_yuan(cash)} 元{_inflight_text(open_buy)}，差额 {_yuan(gap)} 元。"
                    "请核对是否有出金或手工交易，并调减份额或补足资金。"
                ),
                data={
                    "account_id": account_id,
                    "account_type": budget.account_type,
                    "dimension": CASH_SYMBOL,
                    "claims_e4": claims,
                    "actual_e4": cash,
                    "available_cash_e4": snap.available_cash_e4,
                    "frozen_cash_e4": snap.frozen_cash_e4,
                    "inflight_buy_e4": open_buy,
                    "gap_e4": gap,
                    "tolerance_e4": tol,
                    "u_cash_e4": u_cash,
                    "top_owners": _top_owners(owners),
                    "suggested_actions": ["核对出金或手工交易", "调减策略份额", "补足账户资金"],
                },
            ):
                emitted.append("ALLOC_DRIFT_ALERT")
            return False
        self._clear_condition(account_id, "ALLOC_DRIFT_ALERT", CASH_SYMBOL, runs)
        if not -tol <= u_cash < 0:
            return False
        if self._emit_throttled_alert(
            account_id=account_id,
            code="ALLOC_CASH_DRIFT_WARN",
            dimension=CASH_SYMBOL,
            level="WARNING",
            msg=(
                f"共享账户 {account_id} 的实际资金 {_yuan(cash)} 元略少于策略份额合计 {_yuan(claims)} 元，"
                f"差额 {_yuan(-u_cash)} 元，仍在容差 {_yuan(tol)} 元内，暂不需处理。"
            ),
            data={
                "account_id": account_id,
                "account_type": budget.account_type,
                "claims_e4": claims,
                "actual_e4": cash,
                "u_cash_e4": u_cash,
                "tol_e4": tol,
            },
            throttle_s=ALERT_REPEAT_S,
        ):
            emitted.append("ALLOC_CASH_DRIFT_WARN")
        return True

    def _check_credit_budget(
        self,
        account_id: str,
        budget: BudgetView,
        credit_snap: CreditReadSnapshot | None,
        owners: Sequence[OwnerLedger],
        runs: int,
        drifted: list[str],
        emitted: list[str],
    ) -> None:
        open_buy = self.total_open_buy_reserve_e4(account_id)
        verdict, gap = judge_credit_budget(budget, open_buy)
        if verdict == "maint_low":
            # ALLOC_MAINT_BELOW_R_MIN already reports this; both conditions stay as they are until it recovers.
            return
        claims, cap = budget.claims_cash_e4, budget.capacity_e4
        asset = credit_snap.asset if credit_snap is not None else None
        cash = asset.available_cash_e4 if asset is not None else None
        data: dict[str, Any] = {
            "account_id": account_id,
            "account_type": budget.account_type,
            "dimension": CASH_SYMBOL,
            "claims_e4": claims,
            "actual_e4": cap,
            "available_cash_e4": cash,
            "delta_l_max_e4": budget.delta_l_max_e4,
            "fin_quota_available_e4": asset.fin_quota_available_e4 if asset is not None else None,
            "available_margin_e4": asset.available_margin_e4 if asset is not None else None,
            "total_asset_e4": asset.total_asset_e4 if asset is not None else None,
            "total_debt_e4": asset.total_debt_e4 if asset is not None else None,
            "inflight_buy_e4": open_buy,
        }
        if verdict == "unknown":
            names = "、".join(_CREDIT_FIELD_NAMES.get(m, m) for m in budget.missing)
            if self._raise_condition(
                account_id=account_id,
                code="ALLOC_CREDIT_CAPACITY_UNKNOWN",
                dimension=CASH_SYMBOL,
                gap=0,
                step=0,
                confirm_runs=runs,
                msg=(
                    f"两融账户 {account_id} 的可分配容量未知（券商未返回：{names}），"
                    f"无法核对策略份额合计 {_yuan(claims)} 元。请检查交易端信用账户查询并执行全量对账。"
                ),
                data={
                    **data,
                    "missing": list(budget.missing),
                    "suggested_actions": ["检查交易端信用账户查询", "执行全量对账"],
                },
            ):
                emitted.append("ALLOC_CREDIT_CAPACITY_UNKNOWN")
            return
        self._clear_condition(account_id, "ALLOC_CREDIT_CAPACITY_UNKNOWN", CASH_SYMBOL, runs)
        if verdict == "ok":
            self._clear_condition(account_id, "ALLOC_CREDIT_BUDGET_EXCEEDED", CASH_SYMBOL, runs)
            return
        drifted.append(CASH_SYMBOL)
        tol = credit_budget_tolerance_e4(claims)
        if self._raise_condition(
            account_id=account_id,
            code="ALLOC_CREDIT_BUDGET_EXCEEDED",
            dimension=CASH_SYMBOL,
            gap=gap,
            step=tol,
            confirm_runs=runs,
            msg=(
                f"两融账户 {account_id} 的策略份额超过可分配容量：份额合计 {_yuan(claims)} 元，"
                f"当前容量 {_yuan(cap)} 元（现金 {_yuan(cash)} 元 + "
                f"可新增融资 {_yuan(budget.delta_l_max_e4)} 元）{_inflight_text(open_buy)}，差额 {_yuan(gap)} 元。"
                "请调减策略份额，或还款、补充担保品。"
            ),
            data={
                **data,
                "gap_e4": gap,
                "tolerance_e4": tol,
                "top_owners": _top_owners(owners),
                "suggested_actions": ["调减策略份额", "偿还融资负债", "补充担保品"],
            },
        ):
            emitted.append("ALLOC_CREDIT_BUDGET_EXCEEDED")

    # ------------------------------------------------------------------ transfers, ADJUST, CORP_ACTION (§8.1)

    def transfer_cash(
        self,
        account_id: str,
        *,
        from_owner: str,
        to_owner: str,
        amount_e4: int,
        request_id: str,
        actor: str,
        snap: PhysicalSnapshot | None = None,
        credit_snap: CreditReadSnapshot | None = None,
        note: str | None = None,
        has_orphans: bool = True,
        has_unproven_cash: bool = True,
        now_us: int | None = None,
    ) -> dict[str, Any]:
        """Cash transfer between UNASSIGNED and owners or between two owners (§8.1)."""
        self._require_writable()
        if amount_e4 <= 0 or from_owner == to_owner:
            raise GatewayError(E_INVALID_PARAM, "amount_e4 must be > 0 and from_owner != to_owner")

        params_sha = _params_digest(
            {
                "account_id": account_id,
                "from_owner": from_owner,
                "to_owner": to_owner,
                "amount_e4": amount_e4,
                "note": note,
            }
        )
        # Step 1 (§8.1): check alloc_requests idempotency BEFORE requiring snapshot (offline replay!)
        replay = self._check_idempotency(
            self.db.conn, request_id=request_id, op="TRANSFER_CASH", params_sha256=params_sha
        )
        if replay is not None:
            return replay

        ts_us = now_us if now_us is not None else self._clock.now_us()
        with UnitOfWork(self.db) as uow:
            replay2 = self._check_idempotency(
                self.db.conn, request_id=request_id, op="TRANSFER_CASH", params_sha256=params_sha
            )
            if replay2 is not None:
                return replay2

            acct_day, last_post_us, _fv, acfg = self.read_account_meta(self.db.conn, account_id)

            if from_owner == UNASSIGNED_OWNER:
                if snap is None or snap.req_start_us <= last_post_us:
                    raise GatewayError(
                        E_CONFLICT, "fresh physical snapshot required for UNASSIGNED -> owner cash transfer"
                    )
                if has_orphans or has_unproven_cash:
                    raise GatewayError(E_CONFLICT, "cannot claim UNASSIGNED cash with orphans or unproven cash orders")
                owners = self.list_owners(account_id, conn=self.db.conn)
                budget = derive_budget(
                    self.account_type(account_id),
                    owners,
                    (),
                    snap,
                    credit_snap=credit_snap,
                    r_min_bp=config_r_min_bp(acfg),
                )
                cap = _require_assignable(budget)
                if budget.account_type != "CREDIT":
                    if snap.available_cash_e4 is None:
                        raise GatewayError(E_CONFLICT, "physical cash is unknown")
                    sum_free_owners = sum(
                        max(0, o.cash_e4 - self.reserved_cash_e4(account_id, o.owner)) for o in owners
                    )
                    cap = min(cap, snap.available_cash_e4 - sum_free_owners)
                if amount_e4 > cap:
                    raise GatewayError(
                        E_ALLOC_CASH,
                        f"transfer {amount_e4} exceeds UNASSIGNED cap {cap}",
                        data={"cap_e4": cap, "u_cash_e4": budget.assignable_e4},
                    )
            else:
                src = self.get_owner(account_id, from_owner, conn=self.db.conn)
                if src is None:
                    raise GatewayError(E_NOT_FOUND, f"owner {from_owner} not found on {account_id}")
                free_src = src.cash_e4 - self.reserved_cash_e4(account_id, from_owner)
                if amount_e4 > free_src:
                    raise GatewayError(E_ALLOC_CASH, f"transfer {amount_e4} exceeds free cash {free_src}")

            if to_owner != UNASSIGNED_OWNER:
                dst = self.get_owner(account_id, to_owner, conn=self.db.conn)
                if dst is None:
                    raise GatewayError(E_NOT_FOUND, f"owner {to_owner} not found on {account_id}")

            if from_owner != UNASSIGNED_OWNER:
                uow.execute(
                    "UPDATE alloc_owners SET cash_e4 = cash_e4 - ?, version = version + 1, updated_us = ? "
                    "WHERE account_id = ? AND owner = ?",
                    (amount_e4, ts_us, account_id, from_owner),
                )
                uow.execute(
                    "INSERT INTO alloc_journal("
                    "account_id, owner, trading_day, kind, symbol, cash_delta_e4, request_id, actor, note, ts_us) "
                    "VALUES(?, ?, ?, 'TRANSFER', NULL, ?, ?, ?, ?, ?)",
                    (account_id, from_owner, acct_day, -amount_e4, request_id, actor, note, ts_us),
                )
            if to_owner != UNASSIGNED_OWNER:
                uow.execute(
                    "UPDATE alloc_owners SET cash_e4 = cash_e4 + ?, version = version + 1, updated_us = ? "
                    "WHERE account_id = ? AND owner = ?",
                    (amount_e4, ts_us, account_id, to_owner),
                )
                uow.execute(
                    "INSERT INTO alloc_journal("
                    "account_id, owner, trading_day, kind, symbol, cash_delta_e4, request_id, actor, note, ts_us) "
                    "VALUES(?, ?, ?, 'TRANSFER', NULL, ?, ?, ?, ?, ?)",
                    (account_id, to_owner, acct_day, amount_e4, request_id, actor, note, ts_us),
                )

            result = {
                "account_id": account_id,
                "from_owner": from_owner,
                "to_owner": to_owner,
                "amount_e4": amount_e4,
            }
            self._record_request_and_audit_in_uow(
                uow,
                request_id=request_id,
                op="TRANSFER_CASH",
                params_sha256=params_sha,
                result=result,
                actor=actor,
                target=f"{account_id}:cash",
                now_us=ts_us,
            )
        return result

    def transfer_position(
        self,
        account_id: str,
        *,
        symbol: str,
        from_owner: str,
        to_owner: str,
        sellable_qty: int,
        locked_qty: int = 0,
        request_id: str,
        actor: str,
        snap: PhysicalSnapshot | None = None,
        cost_e4: int | None = None,
        note: str | None = None,
        has_open_orders: bool = True,
        now_us: int | None = None,
    ) -> dict[str, Any]:
        """Position transfer between UNASSIGNED and owners or between two owners with pos_epoch conservation (§8.1)."""
        self._require_writable()
        total_xfer = sellable_qty + locked_qty
        if sellable_qty < 0 or locked_qty < 0 or total_xfer <= 0 or from_owner == to_owner:
            raise GatewayError(E_INVALID_PARAM, "invalid transfer quantities or owners")

        params_sha = _params_digest(
            {
                "account_id": account_id,
                "symbol": symbol,
                "from_owner": from_owner,
                "to_owner": to_owner,
                "sellable_qty": sellable_qty,
                "locked_qty": locked_qty,
                "cost_e4": cost_e4,
                "note": note,
            }
        )
        replay = self._check_idempotency(
            self.db.conn, request_id=request_id, op="TRANSFER_POS", params_sha256=params_sha
        )
        if replay is not None:
            return replay

        ts_us = now_us if now_us is not None else self._clock.now_us()
        with UnitOfWork(self.db) as uow:
            replay2 = self._check_idempotency(
                self.db.conn, request_id=request_id, op="TRANSFER_POS", params_sha256=params_sha
            )
            if replay2 is not None:
                return replay2

            if has_open_orders:
                raise GatewayError(E_CONFLICT, f"cannot transfer {symbol} while non-terminal orders exist")

            acct_day, last_post_us, _fv, _acfg = self.read_account_meta(self.db.conn, account_id)
            moved_cost_e4: int

            if from_owner == UNASSIGNED_OWNER:
                if snap is None or snap.req_start_us <= last_post_us:
                    raise GatewayError(E_CONFLICT, "fresh physical snapshot required for UNASSIGNED -> owner transfer")
                owners = self.list_owners(account_id, conn=self.db.conn)
                positions = self.list_positions(account_id, symbol=symbol, conn=self.db.conn)
                uv = derive_unassigned(owners, positions, snap)
                uq = uv.u_qty.get(symbol, 0)
                us = uv.u_sell.get(symbol, 0)
                ul = uv.u_locked.get(symbol, 0)
                if (sellable_qty > 0 and sellable_qty > us) or (locked_qty > 0 and locked_qty > ul) or total_xfer > uq:
                    raise GatewayError(
                        E_ALLOC_QTY,
                        f"UNASSIGNED transfer ({sellable_qty}+{locked_qty}) exceeds caps "
                        f"(U_sell={us}, U_locked={ul}, U_qty={uq})",
                    )
                if not _is_valid_lot_transfer(total_xfer, uq):
                    raise GatewayError(E_ALLOC_QTY, "odd-lot transfer must include all odd-lot shares of UNASSIGNED")
                if cost_e4 is not None:
                    if cost_e4 < 0:
                        raise GatewayError(E_INVALID_PARAM, "cost_e4 must be non-negative")
                    moved_cost_e4 = cost_e4
                else:
                    p_phys = snap.positions.get(symbol)
                    if p_phys is None or p_phys.cost_price_e4 is None or p_phys.cost_price_e4 < 0:
                        raise GatewayError(E_INVALID_PARAM, "cost_e4 or broker cost_price_e4 is required")
                    moved_cost_e4 = p_phys.cost_price_e4 * total_xfer
            else:
                src_pos = self.get_pos(account_id, from_owner, symbol, conn=self.db.conn)
                if src_pos is None:
                    raise GatewayError(E_ALLOC_QTY, f"owner {from_owner} has no position in {symbol}")
                pos_total_cap = max(0, src_pos.total_qty)
                free_sell = max(0, src_pos.sellable_qty - self.reserved_sell_qty(account_id, from_owner, symbol))
                src_locked = max(0, min(pos_total_cap, src_pos.total_qty - max(0, src_pos.sellable_qty)))
                if sellable_qty > free_sell or locked_qty > src_locked or total_xfer > pos_total_cap:
                    raise GatewayError(
                        E_ALLOC_QTY,
                        f"transfer ({sellable_qty}+{locked_qty}) exceeds available "
                        f"({free_sell}+{src_locked}, total={pos_total_cap})",
                    )
                if not _is_valid_lot_transfer(total_xfer, src_pos.total_qty):
                    raise GatewayError(E_ALLOC_QTY, "odd-lot transfer must include all odd-lot shares of source owner")
                moved_cost_e4 = cost_out_e4(src_pos.cost_e4, total_xfer, src_pos.total_qty)

            if to_owner != UNASSIGNED_OWNER and self.get_owner(account_id, to_owner, conn=self.db.conn) is None:
                raise GatewayError(E_NOT_FOUND, f"owner {to_owner} not found on {account_id}")

            # Apply outbound mutation with pos_epoch closeout bump!
            if from_owner != UNASSIGNED_OWNER:
                src_pos = self.get_pos(account_id, from_owner, symbol, conn=self.db.conn)
                assert src_pos is not None
                new_tot = src_pos.total_qty - total_xfer
                new_sell = src_pos.sellable_qty - sellable_qty
                new_cost = src_pos.cost_e4 - moved_cost_e4
                new_epoch = src_pos.pos_epoch
                out_cost_delta = -moved_cost_e4
                if src_pos.total_qty > 0 and new_tot <= 0:
                    out_cost_delta = -src_pos.cost_e4
                    moved_cost_e4 = src_pos.cost_e4
                    new_cost = 0
                    new_epoch = src_pos.pos_epoch + 1
                uow.execute(
                    "UPDATE alloc_pos SET total_qty = ?, sellable_qty = ?, cost_e4 = ?, pos_epoch = ?, updated_us = ? "
                    "WHERE account_id = ? AND owner = ? AND symbol = ?",
                    (new_tot, new_sell, new_cost, new_epoch, ts_us, account_id, from_owner, symbol),
                )
                uow.execute(
                    "UPDATE alloc_owners SET version = version + 1, updated_us = ? WHERE account_id = ? AND owner = ?",
                    (ts_us, account_id, from_owner),
                )
                uow.execute(
                    "INSERT INTO alloc_journal("
                    "account_id, owner, trading_day, kind, symbol, qty_delta, sellable_delta, cost_delta_e4, "
                    "request_id, actor, note, ts_us) VALUES(?, ?, ?, 'TRANSFER', ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        account_id,
                        from_owner,
                        acct_day,
                        symbol,
                        -total_xfer,
                        -sellable_qty,
                        out_cost_delta,
                        request_id,
                        actor,
                        note,
                        ts_us,
                    ),
                )

            # Apply inbound mutation (zero residual cost if resulting total_qty <= 0!)
            if to_owner != UNASSIGNED_OWNER:
                dst_pos = self._ensure_pos_row_in_uow(uow, account_id, to_owner, symbol, ts_us)
                dst_new_tot = dst_pos.total_qty + total_xfer
                dst_new_sell = dst_pos.sellable_qty + sellable_qty
                if dst_new_tot <= 0:
                    in_cost_delta = -dst_pos.cost_e4
                    dst_new_cost = 0
                else:
                    in_cost_delta = moved_cost_e4
                    dst_new_cost = dst_pos.cost_e4 + moved_cost_e4
                uow.execute(
                    "UPDATE alloc_pos SET total_qty = ?, sellable_qty = ?, "
                    "cost_e4 = ?, updated_us = ? WHERE account_id = ? AND owner = ? AND symbol = ?",
                    (dst_new_tot, dst_new_sell, dst_new_cost, ts_us, account_id, to_owner, symbol),
                )
                uow.execute(
                    "UPDATE alloc_owners SET version = version + 1, updated_us = ? WHERE account_id = ? AND owner = ?",
                    (ts_us, account_id, to_owner),
                )
                uow.execute(
                    "INSERT INTO alloc_journal("
                    "account_id, owner, trading_day, kind, symbol, qty_delta, sellable_delta, cost_delta_e4, "
                    "request_id, actor, note, ts_us) VALUES(?, ?, ?, 'TRANSFER', ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        account_id,
                        to_owner,
                        acct_day,
                        symbol,
                        total_xfer,
                        sellable_qty,
                        in_cost_delta,
                        request_id,
                        actor,
                        note,
                        ts_us,
                    ),
                )

            result = {
                "account_id": account_id,
                "symbol": symbol,
                "from_owner": from_owner,
                "to_owner": to_owner,
                "sellable_qty": sellable_qty,
                "locked_qty": locked_qty,
                "cost_e4": moved_cost_e4,
            }
            self._record_request_and_audit_in_uow(
                uow,
                request_id=request_id,
                op="TRANSFER_POS",
                params_sha256=params_sha,
                result=result,
                actor=actor,
                target=f"{account_id}:{symbol}",
                now_us=ts_us,
            )
        return result

    def adjust_ledger(
        self,
        account_id: str,
        *,
        owner: str,
        symbol: str | None = None,
        cash_delta_e4: int = 0,
        debt_delta_e4: int = 0,
        qty_delta: int = 0,
        sellable_delta: int = 0,
        cost_delta_e4: int = 0,
        request_id: str,
        actor: str,
        note: str,
        snap: PhysicalSnapshot | None = None,
        credit_snap: CreditReadSnapshot | None = None,
        has_open_orders: bool = True,
        now_us: int | None = None,
    ) -> dict[str, Any]:
        """Explicit operator ADJUST (supports cash, position, and CREDIT logical debt_delta_e4; v2)."""
        self._require_writable()
        if not note.strip():
            raise GatewayError(E_INVALID_PARAM, "note is required for ADJUST", data={"field": "note"})
        if cash_delta_e4 == 0 and debt_delta_e4 == 0 and qty_delta == 0 and sellable_delta == 0 and cost_delta_e4 == 0:
            raise GatewayError(E_INVALID_PARAM, "ADJUST requires at least one non-zero delta")
        has_pos_delta = qty_delta != 0 or sellable_delta != 0 or cost_delta_e4 != 0
        if has_pos_delta and not symbol:
            raise GatewayError(E_INVALID_PARAM, "symbol is required for position ADJUST")
        # B3-03: cash/debt-only ADJUST stores symbol=NULL so check 1 never sees orphan pos rows.
        eff_symbol: str | None = symbol if has_pos_delta else None

        params_sha = _params_digest(
            {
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
        )
        replay = self._check_idempotency(self.db.conn, request_id=request_id, op="ADJUST", params_sha256=params_sha)
        if replay is not None:
            return replay

        ts_us = now_us if now_us is not None else self._clock.now_us()
        with UnitOfWork(self.db) as uow:
            replay2 = self._check_idempotency(
                self.db.conn, request_id=request_id, op="ADJUST", params_sha256=params_sha
            )
            if replay2 is not None:
                return replay2

            acct_day, last_post_us, _fv, acfg = self.read_account_meta(self.db.conn, account_id)
            own = self.get_owner(account_id, owner, conn=self.db.conn)
            if own is None:
                raise GatewayError(E_NOT_FOUND, f"owner {owner} not found on {account_id}")
            if own.fin_debt_e4 + debt_delta_e4 < 0:
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"debt_delta_e4={debt_delta_e4} would make fin_debt_e4 negative (current={own.fin_debt_e4})",
                    data={"field": "debt_delta_e4"},
                )

            owners = self.list_owners(account_id, conn=self.db.conn)
            positions = self.list_positions(account_id, symbol=eff_symbol, conn=self.db.conn) if eff_symbol else []
            uv = derive_unassigned(owners, positions, snap) if snap is not None else None

            # B3-02: cap positive-claim increase max(0, new) - max(0, old) so negative rows can repair back to 0!
            if cash_delta_e4 > 0:
                cash_claim_inc = max(0, own.cash_e4 + cash_delta_e4) - max(0, own.cash_e4)
                if cash_claim_inc > 0:
                    if snap is None or snap.req_start_us <= last_post_us:
                        raise GatewayError(E_CONFLICT, "fresh physical snapshot required for positive cash ADJUST")
                    cap_cash = _require_assignable(
                        derive_budget(
                            self.account_type(account_id),
                            owners,
                            (),
                            snap,
                            credit_snap=credit_snap,
                            r_min_bp=config_r_min_bp(acfg),
                        )
                    )
                    if cash_claim_inc > cap_cash:
                        raise GatewayError(
                            E_ALLOC_CASH,
                            f"cash ADJUST positive-claim increase +{cash_claim_inc} exceeds UNASSIGNED cap {cap_cash}",
                        )
            elif cash_delta_e4 < 0:
                if own.cash_e4 < 0:
                    raise GatewayError(
                        E_ALLOC_CASH, "negative cash ADJUST cannot make a negative balance more negative"
                    )
                free_c = own.cash_e4 - self.reserved_cash_e4(account_id, owner)
                if -cash_delta_e4 > free_c:
                    raise GatewayError(E_ALLOC_CASH, f"cash ADJUST {cash_delta_e4} exceeds free cash {free_c}")

            # Position validation
            eff_cost_delta = cost_delta_e4
            if eff_symbol is not None:
                pos = self._ensure_pos_row_in_uow(uow, account_id, owner, eff_symbol, ts_us)
                is_locked_to_sellable = qty_delta == 0 and sellable_delta > 0 and cost_delta_e4 == 0
                new_tot = pos.total_qty + qty_delta
                new_sell = pos.sellable_qty + sellable_delta

                if is_locked_to_sellable:
                    # §8.1: exempt from U_qty cap; capped by min(own locked, phys.available - claims_sell)
                    if has_open_orders:
                        raise GatewayError(E_CONFLICT, f"cannot unlock {eff_symbol} while non-terminal orders exist")
                    if snap is None or snap.req_start_us <= last_post_us or uv is None:
                        raise GatewayError(E_CONFLICT, "fresh physical snapshot required for locked->sellable ADJUST")
                    own_locked = max(0, min(max(0, pos.total_qty), pos.total_qty - max(0, pos.sellable_qty)))
                    p_phys = snap.positions.get(eff_symbol)
                    pavail = p_phys.available_qty if p_phys is not None else 0
                    phys_net_sell = pavail - uv.claims_sell.get(eff_symbol, 0)
                    cap = min(own_locked, phys_net_sell)
                    sell_claim_inc = max(0, new_sell) - max(0, pos.sellable_qty)
                    if sell_claim_inc > cap:
                        raise GatewayError(
                            E_ALLOC_QTY,
                            f"locked->sellable ADJUST {sellable_delta} exceeds cap {cap} "
                            f"(own_locked={own_locked}, phys_net_sell={phys_net_sell})",
                        )
                else:
                    qty_claim_inc = max(0, new_tot) - max(0, pos.total_qty)
                    sell_claim_inc = max(0, new_sell) - max(0, pos.sellable_qty)
                    old_locked_claim = max(0, pos.total_qty) - max(0, pos.sellable_qty)
                    new_locked_claim = max(0, new_tot) - max(0, new_sell)
                    locked_claim_inc = new_locked_claim - old_locked_claim
                    # B3 R2 carry-over: when ADJUST only lowers sellable (e.g. repairing ROLLOVER_UNCONFIRMED),
                    # total claim does not grow; cap locked claim check by min(locked_claim_inc, max(0, qty_claim_inc)).
                    eff_locked_claim_inc = min(locked_claim_inc, max(0, qty_claim_inc))

                    if qty_claim_inc > 0 or sell_claim_inc > 0 or eff_locked_claim_inc > 0:
                        if snap is None or snap.req_start_us <= last_post_us or uv is None:
                            raise GatewayError(E_CONFLICT, "fresh snapshot required for positive position ADJUST")
                        if qty_claim_inc > 0 and qty_claim_inc > uv.u_qty.get(eff_symbol, 0):
                            raise GatewayError(E_ALLOC_QTY, f"qty ADJUST claim increase +{qty_claim_inc} exceeds U_qty")
                        if sell_claim_inc > 0 and sell_claim_inc > uv.u_sell.get(eff_symbol, 0):
                            raise GatewayError(
                                E_ALLOC_QTY, f"sellable ADJUST claim increase +{sell_claim_inc} exceeds U_sell"
                            )
                        if eff_locked_claim_inc > 0 and eff_locked_claim_inc > uv.u_locked.get(eff_symbol, 0):
                            raise GatewayError(
                                E_ALLOC_QTY, f"locked ADJUST claim increase +{eff_locked_claim_inc} exceeds U_locked"
                            )
                    if qty_delta < 0:
                        if pos.total_qty < 0:
                            raise GatewayError(E_ALLOC_QTY, "negative qty ADJUST cannot worsen a negative position")
                        if new_tot < 0:
                            raise GatewayError(E_ALLOC_QTY, "negative qty ADJUST exceeds position total_qty")
                    if sellable_delta < 0:
                        if pos.sellable_qty < 0:
                            raise GatewayError(E_ALLOC_QTY, "negative sellable ADJUST cannot worsen negative sellable")
                        free_s = pos.sellable_qty - self.reserved_sell_qty(account_id, owner, eff_symbol)
                        if -sellable_delta > free_s:
                            raise GatewayError(
                                E_ALLOC_QTY, f"sellable ADJUST {sellable_delta} exceeds free sellable {free_s}"
                            )

                if new_sell > new_tot and new_tot >= 0:
                    raise GatewayError(E_INVALID_PARAM, "sellable_qty cannot exceed total_qty")
                new_cost = pos.cost_e4 + eff_cost_delta
                new_epoch = pos.pos_epoch
                if new_tot <= 0:
                    eff_cost_delta = -pos.cost_e4
                    new_cost = 0
                    if pos.total_qty > 0:
                        new_epoch = pos.pos_epoch + 1

                uow.execute(
                    "UPDATE alloc_pos SET total_qty = ?, sellable_qty = ?, cost_e4 = ?, pos_epoch = ?, updated_us = ? "
                    "WHERE account_id = ? AND owner = ? AND symbol = ?",
                    (new_tot, new_sell, new_cost, new_epoch, ts_us, account_id, owner, eff_symbol),
                )

            uow.execute(
                "UPDATE alloc_owners SET cash_e4 = cash_e4 + ?, fin_debt_e4 = fin_debt_e4 + ?, "
                "version = version + 1, updated_us = ? WHERE account_id = ? AND owner = ?",
                (cash_delta_e4, debt_delta_e4, ts_us, account_id, owner),
            )
            uow.execute(
                "INSERT INTO alloc_journal("
                "account_id, owner, trading_day, kind, symbol, qty_delta, sellable_delta, cash_delta_e4, "
                "debt_delta_e4, cost_delta_e4, request_id, actor, note, ts_us) "
                "VALUES(?, ?, ?, 'ADJUST', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    account_id,
                    owner,
                    acct_day,
                    eff_symbol,
                    qty_delta,
                    sellable_delta,
                    cash_delta_e4,
                    debt_delta_e4,
                    eff_cost_delta,
                    request_id,
                    actor,
                    note.strip(),
                    ts_us,
                ),
            )

            result = {
                "account_id": account_id,
                "owner": owner,
                "symbol": eff_symbol,
                "cash_delta_e4": cash_delta_e4,
                "debt_delta_e4": debt_delta_e4,
                "qty_delta": qty_delta,
                "sellable_delta": sellable_delta,
                "cost_delta_e4": eff_cost_delta,
            }
            self._record_request_and_audit_in_uow(
                uow,
                request_id=request_id,
                op="ADJUST",
                params_sha256=params_sha,
                result=result,
                actor=actor,
                target=f"{account_id}:{owner}:{eff_symbol or '*'}",
                now_us=ts_us,
            )
        return result

    def apply_corp_action(
        self,
        account_id: str,
        *,
        symbol: str,
        record_day: str,
        bonus_num: int = 0,
        bonus_den: int = 1,
        dividend_e4_per_share: int = 0,
        request_id: str,
        actor: str,
        note: str = "",
        now_us: int | None = None,
    ) -> dict[str, Any]:
        """Proportional corporate action distribution by record-date EOD positions from journal (§8.1)."""
        self._require_writable()
        if bonus_num < 0 or bonus_den <= 0 or dividend_e4_per_share < 0:
            raise GatewayError(E_INVALID_PARAM, "invalid corporate action parameters")
        if bonus_num == 0 and dividend_e4_per_share == 0:
            raise GatewayError(E_INVALID_PARAM, "CORP_ACTION requires non-zero bonus or dividend")

        params_sha = _params_digest(
            {
                "account_id": account_id,
                "symbol": symbol,
                "record_day": record_day,
                "bonus_num": bonus_num,
                "bonus_den": bonus_den,
                "dividend_e4_per_share": dividend_e4_per_share,
                "note": note,
            }
        )
        replay = self._check_idempotency(
            self.db.conn, request_id=request_id, op="CORP_ACTION", params_sha256=params_sha
        )
        if replay is not None:
            return replay

        ts_us = now_us if now_us is not None else self._clock.now_us()
        with UnitOfWork(self.db) as uow:
            replay2 = self._check_idempotency(
                self.db.conn, request_id=request_id, op="CORP_ACTION", params_sha256=params_sha
            )
            if replay2 is not None:
                return replay2

            acct_day, _lp, _fv, _acfg = self.read_account_meta(self.db.conn, account_id)
            if len(record_day) != 8 or not record_day.isdigit() or record_day >= acct_day:
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"record_day {record_day!r} must be a YYYYMMDD date strictly earlier than account_day {acct_day}",
                    data={"field": "record_day"},
                )
            min_day_row = uow.execute(
                "SELECT MIN(COALESCE(o.trading_day, j.trading_day)) "
                "FROM alloc_journal j LEFT JOIN orders o ON j.order_uid = o.order_uid "
                "WHERE j.account_id = ?",
                (account_id,),
            ).fetchone()
            if min_day_row is None or min_day_row[0] is None or str(min_day_row[0]) > record_day:
                raise GatewayError(
                    E_CONFLICT,
                    f"CORP_ACTION disabled: journal history starts after record_day {record_day}",
                )

            # Recompute record-day EOD positions per owner strictly from alloc_journal (attributing FILLs by order day)
            rec_rows = uow.execute(
                "SELECT j.owner, SUM(j.qty_delta) "
                "FROM alloc_journal j LEFT JOIN orders o ON j.order_uid = o.order_uid "
                "WHERE j.account_id = ? AND j.symbol = ? AND COALESCE(o.trading_day, j.trading_day) <= ? "
                "GROUP BY j.owner ORDER BY j.owner ASC",
                (account_id, symbol, record_day),
            ).fetchall()

            distributed: dict[str, dict[str, int]] = {}
            for r in rec_rows:
                own_id = str(r[0])
                rec_qty = int(r[1] or 0)
                if rec_qty <= 0:
                    continue
                add_qty = (rec_qty * bonus_num) // bonus_den if bonus_num > 0 else 0
                add_cash = rec_qty * dividend_e4_per_share if dividend_e4_per_share > 0 else 0
                if add_qty == 0 and add_cash == 0:
                    continue
                if add_qty > 0:
                    self._ensure_pos_row_in_uow(uow, account_id, own_id, symbol, ts_us)
                    uow.execute(
                        "UPDATE alloc_pos SET total_qty = total_qty + ?, sellable_qty = sellable_qty + ?, "
                        "updated_us = ? WHERE account_id = ? AND owner = ? AND symbol = ?",
                        (add_qty, add_qty, ts_us, account_id, own_id, symbol),
                    )
                uow.execute(
                    "UPDATE alloc_owners SET cash_e4 = cash_e4 + ?, version = version + 1, updated_us = ? "
                    "WHERE account_id = ? AND owner = ?",
                    (add_cash, ts_us, account_id, own_id),
                )
                uow.execute(
                    "INSERT INTO alloc_journal("
                    "account_id, owner, trading_day, kind, symbol, qty_delta, sellable_delta, cash_delta_e4, "
                    "cost_delta_e4, request_id, actor, note, ts_us) "
                    "VALUES(?, ?, ?, 'CORP_ACTION', ?, ?, ?, ?, 0, ?, ?, ?, ?)",
                    (
                        account_id,
                        own_id,
                        acct_day,
                        symbol,
                        add_qty,
                        add_qty,
                        add_cash,
                        request_id,
                        actor,
                        note or f"record_day={record_day}",
                        ts_us,
                    ),
                )
                distributed[own_id] = {"record_qty": rec_qty, "bonus_qty": add_qty, "cash_e4": add_cash}

            result = {
                "account_id": account_id,
                "symbol": symbol,
                "record_day": record_day,
                "distributed": distributed,
            }
            self._record_request_and_audit_in_uow(
                uow,
                request_id=request_id,
                op="CORP_ACTION",
                params_sha256=params_sha,
                result=result,
                actor=actor,
                target=f"{account_id}:{symbol}",
                now_us=ts_us,
            )
        return result

    # ------------------------------------------------------------------ day rollover (§7.2)

    def rollover_account_day(
        self,
        account_id: str,
        *,
        new_day: str,
        snap: PhysicalSnapshot,
        actor: str = "system:rollover",
        now_us: int | None = None,
    ) -> int:
        """Advance ``alloc_accounts.account_day`` to ``new_day``, writing per-position ROLLOVER journal rows (§7.2)."""
        self._require_writable()
        ts_us = now_us if now_us is not None else self._clock.now_us()
        rolled_rows = 0
        with UnitOfWork(self.db) as uow:
            cur_day, last_post_us, _fv, _acfg = self.read_account_meta(self.db.conn, account_id)
            if new_day <= cur_day:
                return 0
            if snap.req_start_us <= last_post_us:
                raise GatewayError(E_CONFLICT, "fresh physical snapshot required for account_day rollover")

            positions = self.list_positions(account_id, conn=self.db.conn)
            claims_sell_after: dict[str, int] = {}
            for p in positions:
                if p.sellable_qty != p.total_qty:
                    s_delta = p.total_qty - p.sellable_qty
                    uow.execute(
                        "INSERT INTO alloc_journal("
                        "account_id, owner, trading_day, kind, symbol, sellable_delta, actor, note, ts_us) "
                        "VALUES(?, ?, ?, 'ROLLOVER', ?, ?, ?, ?, ?)",
                        (account_id, p.owner, new_day, p.symbol, s_delta, actor, f"{cur_day}->{new_day}", ts_us),
                    )
                    uow.execute(
                        "UPDATE alloc_pos SET sellable_qty = total_qty, updated_us = ? "
                        "WHERE account_id = ? AND owner = ? AND symbol = ?",
                        (ts_us, account_id, p.owner, p.symbol),
                    )
                    uow.execute(
                        "UPDATE alloc_owners SET version = version + 1, updated_us = ? "
                        "WHERE account_id = ? AND owner = ?",
                        (ts_us, account_id, p.owner),
                    )
                    rolled_rows += 1
                if p.total_qty > 0:
                    claims_sell_after[p.symbol] = claims_sell_after.get(p.symbol, 0) + p.total_qty

            # Alert-only if broker physical available_qty is insufficient after T+1 unlock (v2: no freeze)
            for sym, need_sell in claims_sell_after.items():
                p_phys = snap.positions.get(sym)
                pavail = p_phys.available_qty if p_phys is not None else 0
                if pavail < need_sell:
                    def _emit_ro(s: str = sym, av: int = pavail, nd: int = need_sell) -> None:
                        self._emit_throttled_alert(
                            account_id=account_id,
                            code="ALLOC_ROLLOVER_WARN",
                            dimension=s,
                            level="WARNING",
                            msg=f"shared account {account_id} {s} broker available_qty={av} < unlocked={nd}",
                            data={"account_id": account_id, "symbol": s, "available_qty": av, "need_sell": nd},
                        )

                    uow.after_commit_io(_emit_ro)

            uow.execute(
                "UPDATE alloc_accounts SET account_day = ? WHERE account_id = ?",
                (new_day, account_id),
            )
        return rolled_rows

    # ------------------------------------------------------------------ 5-check startup self-audit (INV-19, §8.2)

    def run_self_audit(self, *, enter_safe_mode_on_failure: bool = True) -> SelfAuditReport:
        """Execute all 5 INV-19 internal ledger self-audit checks; corruption enters SAFE_MODE."""
        c = self.db.conn
        failures: list[str] = []

        # ---- Check 1: Ledger (alloc_owners / alloc_pos) == SUM(alloc_journal) ----
        owner_cash: dict[tuple[str, str], tuple[int, int]] = {
            (str(r[0]), str(r[1])): (int(r[2]), int(r[3]))
            for r in c.execute("SELECT account_id, owner, cash_e4, fin_debt_e4 FROM alloc_owners")
        }
        jrn_owner: dict[tuple[str, str], tuple[int, int]] = {
            (str(r[0]), str(r[1])): (int(r[2] or 0), int(r[3] or 0))
            for r in c.execute(
                "SELECT account_id, owner, SUM(cash_delta_e4), SUM(debt_delta_e4) "
                "FROM alloc_journal GROUP BY account_id, owner"
            )
        }
        for key in sorted(set(owner_cash) | set(jrn_owner)):
            exp_c, exp_d = jrn_owner.get(key, (0, 0))
            if key not in owner_cash:
                failures.append(f"check1: journal owner {key} missing from alloc_owners")
            else:
                got_c, got_d = owner_cash[key]
                if got_c != exp_c:
                    failures.append(f"check1: alloc_owners{key}.cash_e4={got_c} != ledger_sum={exp_c}")
                if got_d != exp_d:
                    failures.append(f"check1: alloc_owners{key}.fin_debt_e4={got_d} != ledger_sum={exp_d}")

        pos_map: dict[tuple[str, str, str], tuple[int, int, int]] = {
            (str(r[0]), str(r[1]), str(r[2])): (int(r[3]), int(r[4]), int(r[5]))
            for r in c.execute("SELECT account_id, owner, symbol, total_qty, sellable_qty, cost_e4 FROM alloc_pos")
        }
        jrn_pos: dict[tuple[str, str, str], tuple[int, int, int]] = {
            (str(r[0]), str(r[1]), str(r[2])): (int(r[3] or 0), int(r[4] or 0), int(r[5] or 0))
            for r in c.execute(
                "SELECT account_id, owner, symbol, SUM(qty_delta), SUM(sellable_delta), SUM(cost_delta_e4) "
                "FROM alloc_journal WHERE symbol IS NOT NULL GROUP BY account_id, owner, symbol"
            )
        }
        for pkey in sorted(set(pos_map) | set(jrn_pos)):
            if pkey not in pos_map:
                failures.append(f"check1: journal pos {pkey} missing from alloc_pos")
            elif pos_map[pkey] != jrn_pos.get(pkey, (0, 0, 0)):
                failures.append(
                    f"check1: alloc_pos{pkey}={pos_map[pkey]} != journal_sum={jrn_pos.get(pkey, (0, 0, 0))}"
                )

        # ---- Check 2: alloc_order_posted == SUM(alloc_journal FILL deltas) ----
        posted_map: dict[int, tuple[int, int, int]] = {
            int(r[0]): (int(r[1]), int(r[2]), int(r[3]))
            for r in c.execute("SELECT order_uid, fill_qty, principal_e4, fee_e4 FROM alloc_order_posted")
        }
        jrn_fill_map: dict[int, tuple[int, int, int]] = {
            int(r[0]): (int(r[1] or 0), int(r[2] or 0), int(r[3] or 0))
            for r in c.execute(
                "SELECT order_uid, SUM(fill_qty_delta), SUM(principal_delta_e4), SUM(fee_delta_e4) "
                "FROM alloc_journal WHERE kind = 'FILL' GROUP BY order_uid"
            )
        }
        for uid in sorted(set(posted_map) | set(jrn_fill_map)):
            if posted_map.get(uid, (0, 0, 0)) != jrn_fill_map.get(uid, (0, 0, 0)):
                failures.append(
                    f"check2: order {uid} posted={posted_map.get(uid)} != journal_fill_sum={jrn_fill_map.get(uid)}"
                )

        # ---- Check 3 & Check 5: alloc_order_posted <-> orders (fee_ver IS NOT NULL) ----
        alloc_order_rows = c.execute("SELECT * FROM orders WHERE fee_ver IS NOT NULL ORDER BY order_uid ASC").fetchall()
        alloc_uids: set[int] = set()
        from qmt_gateway.storage.repos import _row_to_order

        for r in alloc_order_rows:
            o = _row_to_order(r)
            alloc_uids.add(o.order_uid)
            if o.order_uid not in posted_map:
                failures.append(f"check5: alloc order {o.order_uid} missing from alloc_order_posted")
                continue
            assert o.fee_ver is not None
            sched = self.get_fee_schedule(o.fee_ver, conn=c)
            if sched is None:
                failures.append(f"check3: order {o.order_uid} references missing fee_ver={o.fee_ver}")
                continue
            if o.biz is OrderBiz.DIRECT_REPAY:
                exp_q, exp_a, exp_f = 0, 0, 0
            else:
                exp_q = order_eff_qty(o)
                exp_a = order_eff_amount_e4(o)
                exp_f = fee_for_schedule(o.side, exp_a, sched)
            if posted_map[o.order_uid] != (exp_q, exp_a, exp_f):
                failures.append(
                    f"check3: order {o.order_uid} posted={posted_map[o.order_uid]} != expected={(exp_q, exp_a, exp_f)}"
                )

        for uid, vals in sorted(posted_map.items()):
            if uid not in alloc_uids:
                failures.append(f"check5: orphan alloc_order_posted row for non-alloc order_uid={uid}")
            if vals != (0, 0, 0) and uid not in jrn_fill_map:
                failures.append(f"check5: non-zero alloc_order_posted order_uid={uid} has no FILL journal row")

        for uid in sorted(jrn_fill_map):
            if uid not in alloc_uids:
                failures.append(f"check5: FILL journal row references non-alloc order_uid={uid}")

        # ---- Check 4: FILL intra-row identity ----
        order_meta: dict[int, tuple[str, str]] = {
            int(r[0]): (str(r[1]), str(r[2]))
            for r in c.execute("SELECT order_uid, side, biz FROM orders WHERE fee_ver IS NOT NULL")
        }
        for r in c.execute(
            "SELECT jid, order_uid, qty_delta, cash_delta_e4, fill_qty_delta, principal_delta_e4, fee_delta_e4 "
            "FROM alloc_journal WHERE kind = 'FILL'"
        ):
            jid = int(r[0])
            uid = int(r[1])
            q_d, c_d, fq_d, pr_d, f_d = int(r[2]), int(r[3]), int(r[4]), int(r[5]), int(r[6])
            meta_row = order_meta.get(uid)
            if meta_row is None:
                failures.append(f"check4: FILL jid={jid} references unknown alloc order {uid}")
                continue
            side_s, biz_s = meta_row
            if biz_s == "DIRECT_REPAY":
                if c_d != 0 or q_d != 0 or fq_d != 0 or pr_d != 0 or f_d != 0:
                    failures.append(f"check4: DIRECT_REPAY FILL jid={jid} non-zero cash/qty/fee")
            elif side_s == "BUY":
                if c_d != -(pr_d + f_d) or q_d != fq_d:
                    failures.append(
                        f"check4: BUY FILL jid={jid} identity mismatch "
                        f"(cash={c_d} vs -{pr_d}+{f_d}, qty={q_d} vs {fq_d})"
                    )
            elif side_s == "SELL":
                if c_d != (pr_d - f_d) or q_d != -fq_d:
                    failures.append(
                        f"check4: SELL FILL jid={jid} identity mismatch "
                        f"(cash={c_d} vs {pr_d}-{f_d}, qty={q_d} vs -{fq_d})"
                    )
            else:
                failures.append(f"check4: FILL jid={jid} invalid order side {side_s!r}")

        ok = not failures
        if not ok and enter_safe_mode_on_failure:
            self.db.enter_safe_mode(f"alloc_ledger_mismatch: {failures[0]}")
        return SelfAuditReport(ok=ok, failures=tuple(failures))
