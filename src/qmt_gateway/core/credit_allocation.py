"""Deterministic int64 CREDIT shared-account formulas, fact projection, and 8-check self-audit (R7.5-C rev5, C2).

Pure functions reuse ``domain/models.py`` (``fee_est_e4``, ``order_eff_qty``, ``order_eff_amount_e4``,
``order_price_gap``, ``order_open_qty``) with checked wide intermediates (no float arithmetic, INV-13).
Feature-gated behind ``CreditCapabilities.credit_enabled`` (default OFF); never modifies STOCK or
exclusive CREDIT behavior.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, timedelta
import json
import sqlite3
from typing import Any, Literal

from qmt_gateway.constants import (
    E_ACCOUNT_NOT_READY,
    E_ALLOC_CASH,
    E_ALLOC_FROZEN,
    E_ALLOC_QTY,
    E_CONFLICT,
    E_FORBIDDEN,
    E_INVALID_PARAM,
    E_NOT_FOUND,
    E_RISK_MARGIN_RATIO,
)
from qmt_gateway.core.credit_snapshot import CreditCapabilities, CreditSnapshotResult, compute_own_cash_e4
from qmt_gateway.core.strategy_registry import FeeSchedule, canonical_json
from qmt_gateway.domain.enums import OrderBiz, PriceType, Side, StateSource
from qmt_gateway.domain.mapping import CREDIT_SHORT_SELL_BIZ, SHARED_CREDIT_WHITELIST_BIZ, NormalizedOrder
from qmt_gateway.domain.models import (
    Order,
    fee_est_e4,
    order_eff_amount_e4,
    order_eff_qty,
    order_open_qty,
    order_price_gap,
)
from qmt_gateway.errors import GatewayError
from qmt_gateway.storage.db import Database, UnitOfWork
import hashlib

INT64_MIN: int = -(1 << 63)
INT64_MAX: int = (1 << 63) - 1
JS_SAFE_INT_MAX: int = (1 << 53) - 1
ZERO_DEBT_RATIO_BP: int = 10**12  # +inf sentinel when zero-debt evidence holds (§5.5)

FeeMode = Literal["CASH", "FINANCED"]
CreditBiz = Literal["COLLATERAL_BUY", "COLLATERAL_SELL", "MARGIN_BUY", "SELL_TO_REPAY", "DIRECT_REPAY"]

CREDIT_SHARED_BIZ: frozenset[str] = frozenset(
    {"COLLATERAL_BUY", "COLLATERAL_SELL", "MARGIN_BUY", "SELL_TO_REPAY", "DIRECT_REPAY"}
)
CREDIT_LOCK_BIZ: frozenset[str] = frozenset({"MARGIN_BUY", "SELL_TO_REPAY", "DIRECT_REPAY"})
# Batch E3: SA-4 fact projector & audited settlement are now live (Sign-off C2 removed)
CREDIT_FACT_PROJECTOR_READY: bool = True


# ------------------------------------------------------------------ §5.6 Checked int64 arithmetic & rounding


def check_i64(val: int, label: str = "value") -> int:
    if val < INT64_MIN or val > INT64_MAX:
        raise OverflowError(f"{label} overflows int64: {val}")
    return val


def checked_add_i64(a: int, b: int) -> int:
    return check_i64(a + b, "add")


def checked_mul_i64(a: int, b: int) -> int:
    return check_i64(a * b, "mul")


def floor_div(num: int, den: int) -> int:
    if den <= 0:
        raise ValueError(f"denominator must be > 0, got {den}")
    return check_i64(num // den, "floor_div")


def ceil_div(num: int, den: int) -> int:
    if den <= 0:
        raise ValueError(f"denominator must be > 0, got {den}")
    return check_i64(-((-num) // den), "ceil_div")


def ceil_bp(amount_e4: int, bp: int) -> int:
    """``ceil(amount_e4 * bp / 10000)`` with wide intermediate and checked int64 output (§5.6)."""
    if bp < 0:
        raise ValueError(f"bp must be >= 0, got {bp}")
    return ceil_div(amount_e4 * bp, 10_000)


def floor_bp(amount_e4: int, bp: int) -> int:
    """``floor(amount_e4 * bp / 10000)`` with wide intermediate and checked int64 output (§5.6)."""
    if bp < 0:
        raise ValueError(f"bp must be >= 0, got {bp}")
    return floor_div(amount_e4 * bp, 10_000)


def safe_js_int(val: int | None) -> int | None:
    """ADV.1: return ``None`` if value exceeds JS safe integer range ``±(2^53 - 1)``."""
    if val is None:
        return None
    return val if -JS_SAFE_INT_MAX <= val <= JS_SAFE_INT_MAX else None


def _fee(side: Side, amount_e4: int, schedule: FeeSchedule) -> int:
    if amount_e4 <= 0:
        return 0
    return check_i64(
        fee_est_e4(
            side,
            amount_e4,
            commission_ppm=schedule.commission_ppm,
            min_commission_e4=schedule.min_commission_e4,
            stamp_duty_ppm=schedule.stamp_duty_ppm,
            transfer_fee_ppm=schedule.transfer_fee_ppm,
        ),
        "fee",
    )


# ------------------------------------------------------------------ §5.1 Order metrics & §5.2 5D reserves


@dataclass(frozen=True, slots=True)
class CreditOrderMetrics:
    r: int
    q: int
    overfill: int
    a: int
    a_up: int
    b_exec: int
    b_open: int
    fee_gap: int
    fin_exec: int
    h_e4: int
    overproved_e4: int


def compute_credit_order_metrics(
    order: Order,
    schedule: FeeSchedule,
    *,
    fee_mode: FeeMode = "CASH",
    proved_financed_e4: int = 0,
) -> CreditOrderMetrics:
    """Deterministic §5.1 quantity/amount/fee/H metrics (B3.1, B3.2, B3.3)."""
    r = order_open_qty(order)
    q = order_eff_qty(order)
    overfill = max(0, q - order.qty)
    a = order_eff_amount_e4(order)
    p = order.ref_price_e4 if order.ref_price_e4 is not None else (order.price_e4 or 0)
    gap = order_price_gap(order)
    a_up = max(a, check_i64(order.trade_amount_sum_e4 + checked_mul_i64(gap, p), "a_up"))

    f_buy_a = _fee(Side.BUY, a, schedule)
    f_buy_a_up = _fee(Side.BUY, a_up, schedule)
    b_exec = max(0, f_buy_a_up - f_buy_a)
    a_up_plus_pr = check_i64(a_up + checked_mul_i64(p, r), "a_up+p*r")
    b_open = max(0, _fee(Side.BUY, a_up_plus_pr, schedule) - f_buy_a_up)

    if r == 0:
        fee_gap = 0
    else:
        g1 = _fee(Side.SELL, check_i64(a + p, "a+p"), schedule) - _fee(Side.SELL, a, schedule) - p
        fee_gap = max(0, g1 + 3)

    fin_exec = check_i64(a_up + (f_buy_a_up if fee_mode == "FINANCED" else 0), "fin_exec")
    h_e4 = max(0, fin_exec - proved_financed_e4)
    overproved_e4 = max(0, proved_financed_e4 - fin_exec)
    return CreditOrderMetrics(
        r=r,
        q=q,
        overfill=overfill,
        a=a,
        a_up=a_up,
        b_exec=b_exec,
        b_open=b_open,
        fee_gap=fee_gap,
        fin_exec=fin_exec,
        h_e4=h_e4,
        overproved_e4=overproved_e4,
    )


@dataclass(frozen=True, slots=True)
class CreditOrderReserve:
    """5-dimensional credit order reservation (§5.2)."""

    limit_e4: int = 0
    cash_e4: int = 0
    margin_e4: int = 0
    sell_qty: int = 0
    buy_notional_e4: int = 0

    def __add__(self, other: CreditOrderReserve) -> CreditOrderReserve:
        return CreditOrderReserve(
            limit_e4=checked_add_i64(self.limit_e4, other.limit_e4),
            cash_e4=checked_add_i64(self.cash_e4, other.cash_e4),
            margin_e4=checked_add_i64(self.margin_e4, other.margin_e4),
            sell_qty=checked_add_i64(self.sell_qty, other.sell_qty),
            buy_notional_e4=checked_add_i64(self.buy_notional_e4, other.buy_notional_e4),
        )


ZERO_CREDIT_RESERVE = CreditOrderReserve()


def credit_order_reserve(
    order: Order,
    schedule: FeeSchedule,
    *,
    fee_mode: FeeMode = "CASH",
    margin_bp: int = 10_000,
    credit_phase: str | None = "WAIT",
    proved_debit_e4: int = 0,
    proved_not_exec_e4: int = 0,
    proved_financed_e4: int = 0,
) -> CreditOrderReserve:
    """Compute exact 5D reservation for one shared CREDIT order (§5.2)."""
    biz = order.biz.value
    p = order.ref_price_e4 if order.ref_price_e4 is not None else (order.price_e4 or 0)
    m = compute_credit_order_metrics(order, schedule, fee_mode=fee_mode, proved_financed_e4=proved_financed_e4)
    pr = checked_mul_i64(p, m.r)

    if biz == OrderBiz.COLLATERAL_BUY.value:
        cash = check_i64((m.a_up - m.a) + pr + m.b_exec + m.b_open, "33_cash")
        return CreditOrderReserve(cash_e4=cash, buy_notional_e4=pr)

    if biz == OrderBiz.MARGIN_BUY.value:
        cash = check_i64(m.b_exec + m.b_open, "27_cash") if fee_mode == "CASH" else 0
        lim = check_i64(pr + (m.b_open if fee_mode == "FINANCED" else 0), "27_limit")
        margin = ceil_bp(check_i64(m.h_e4 + lim, "27_h+lim"), margin_bp)
        return CreditOrderReserve(limit_e4=lim, cash_e4=cash, margin_e4=margin, buy_notional_e4=pr)

    if biz in (OrderBiz.COLLATERAL_SELL.value, OrderBiz.SELL_TO_REPAY.value):
        return CreditOrderReserve(cash_e4=m.fee_gap, sell_qty=m.r)

    if biz == OrderBiz.DIRECT_REPAY.value:
        if credit_phase == "SETTLED":
            return ZERO_CREDIT_RESERVE
        amt = order.amount_e4 or 0
        cash = max(0, amt - proved_debit_e4 - proved_not_exec_e4)
        return CreditOrderReserve(cash_e4=cash)

    raise GatewayError(E_INVALID_PARAM, f"unsupported shared CREDIT biz: {biz}")


# ------------------------------------------------------------------ §5.3 Owner checks & relief_lb


def contract_need_e4(principal_e4: int, interest_e4: int, fee_e4: int, margin_bp: int) -> int:
    """Per-contract margin requirement ``ceil((Pc + I + F) * margin_bp / 10000)`` (§5.3)."""
    bal = check_i64(principal_e4 + interest_e4 + fee_e4, "contract_bal")
    if bal <= 0:
        return 0
    return ceil_bp(bal, margin_bp)


def relief_lb_e4(repay_x_e4: int, contracts: Sequence[tuple[int, int]]) -> int:
    """Sound lower bound on margin relief from repaying ``repay_x_e4`` across contracts ``(bal_e4, margin_bp)`` (B4.2).

    ``relief_lb(x) = max(0, floor(min(x, sum(B)) * m_min / 10000) - (n - 1))``.
    """
    active = [(b, m) for b, m in contracts if b > 0]
    if repay_x_e4 <= 0 or not active:
        return 0
    sum_b = check_i64(sum(b for b, _ in active), "sum_b")
    m_min = min(m for _, m in active)
    n = len(active)
    return max(0, floor_bp(min(repay_x_e4, sum_b), m_min) - (n - 1))


def owner_cover_e4(
    *,
    cash_e4: int,
    reserved_cash_e4: int,
    contract_needs_e4: Iterable[int],
    order_needs_e4: Iterable[int],
    buffer_e4: int = 0,
) -> int:
    """S1 owner cover: own cash minus cash reserves, per-contract needs, per-order 27 needs, and buffer (§5.3)."""
    total_c = sum(contract_needs_e4)
    total_o = sum(order_needs_e4)
    return check_i64(cash_e4 - reserved_cash_e4 - total_c - total_o - buffer_e4, "cover")


# ------------------------------------------------------------------ §5.4 Account consumption & §5.5 Maint gate


@dataclass(frozen=True, slots=True)
class CreditConsumption:
    """Account-dimension resource consumption of one credit order (§5.4)."""

    buy_power_e4: int = 0
    repay_cash_e4: int = 0
    margin_e4: int = 0
    fin_quota_e4: int = 0
    sell_qty: int = 0


def credit_order_consumption(
    order: Order,
    schedule: FeeSchedule,
    *,
    fee_mode: FeeMode = "CASH",
    margin_bp: int = 10_000,
    px_mark_e4: int = 0,
    reflected: bool = False,
    debit_reflected: bool = False,
    proved_debit_e4: int = 0,
    proved_not_exec_e4: int = 0,
    proved_financed_e4: int = 0,
) -> CreditConsumption:
    """Single source-of-truth account resource consumption ``consumption(o)`` (§5.4, B4.4, R3.3-R3.5, ADV.2)."""
    biz = order.biz.value
    p = order.ref_price_e4 if order.ref_price_e4 is not None else (order.price_e4 or 0)
    m = compute_credit_order_metrics(order, schedule, fee_mode=fee_mode, proved_financed_e4=proved_financed_e4)
    exe = 0 if (reflected or m.q == 0) else 1
    pr = checked_mul_i64(p, m.r)

    if biz == OrderBiz.COLLATERAL_BUY.value:
        f_up = _fee(Side.BUY, m.a_up, schedule)
        u = check_i64(pr + m.b_open + exe * check_i64(m.a_up + f_up, "33_exe"), "33_u")
        return CreditConsumption(buy_power_e4=u, repay_cash_e4=u, margin_e4=u)

    if biz == OrderBiz.MARGIN_BUY.value:
        fin = check_i64(pr + (m.b_open if fee_mode == "FINANCED" else 0) + exe * m.fin_exec, "27_fin")
        f_up = _fee(Side.BUY, m.a_up, schedule)
        cashfee = check_i64(m.b_open + exe * f_up, "27_cashfee") if fee_mode == "CASH" else 0
        margin = check_i64(ceil_bp(fin, margin_bp) + cashfee, "27_margin")
        return CreditConsumption(repay_cash_e4=cashfee, margin_e4=margin, fin_quota_e4=fin)

    if biz in (OrderBiz.COLLATERAL_SELL.value, OrderBiz.SELL_TO_REPAY.value):
        qn = check_i64(m.r + exe * m.q, "sell_qn")
        margin = checked_mul_i64(qn, max(p, px_mark_e4))
        f_sell_a = _fee(Side.SELL, m.a, schedule)
        repay_cash = check_i64(m.fee_gap + exe * max(0, f_sell_a - m.a), "sell_repay_cash")
        return CreditConsumption(repay_cash_e4=repay_cash, margin_e4=margin, sell_qty=qn)

    if biz == OrderBiz.DIRECT_REPAY.value:
        amt = order.amount_e4 or 0
        ref_debit = proved_debit_e4 if debit_reflected else 0
        x = max(0, amt - proved_not_exec_e4 - ref_debit)
        return CreditConsumption(repay_cash_e4=x, margin_e4=x)

    raise GatewayError(E_INVALID_PARAM, f"unsupported shared CREDIT biz: {biz}")


def calc_maint_ratio_bp(asset_e4: int, debt_e4: int, *, zero_debt_verified: bool = False) -> int | None:
    """``floor(A * 10000 / L)``; ``L == 0`` returns ``ZERO_DEBT_RATIO_BP`` iff ``zero_debt_verified`` else ``None``."""
    if debt_e4 < 0:
        return None
    if debt_e4 == 0:
        return ZERO_DEBT_RATIO_BP if zero_debt_verified else None
    return floor_div(asset_e4 * 10_000, debt_e4)


def apply_adverse_projection(
    asset_e4: int,
    debt_e4: int,
    order: Order,
    schedule: FeeSchedule,
    *,
    fee_mode: FeeMode = "CASH",
    margin_bp: int = 10_000,
    px_mark_e4: int = 0,
    reflected: bool = False,
    proved_financed_e4: int = 0,
) -> tuple[int, int]:
    """Apply §5.5 adverse projection ``adverse(A, L, o)`` (ignores in-flight repayment gains, B4.5, R3.5)."""
    biz = order.biz.value
    if biz == OrderBiz.DIRECT_REPAY.value:
        return asset_e4, debt_e4

    cons = credit_order_consumption(
        order,
        schedule,
        fee_mode=fee_mode,
        margin_bp=margin_bp,
        px_mark_e4=px_mark_e4,
        reflected=reflected,
        proved_financed_e4=proved_financed_e4,
    )
    if biz == OrderBiz.COLLATERAL_BUY.value:
        return check_i64(asset_e4 - cons.buy_power_e4, "adv_33_A"), debt_e4

    if biz == OrderBiz.MARGIN_BUY.value:
        return (
            check_i64(asset_e4 - cons.repay_cash_e4, "adv_27_A"),
            check_i64(debt_e4 + cons.fin_quota_e4, "adv_27_L"),
        )

    if biz in (OrderBiz.COLLATERAL_SELL.value, OrderBiz.SELL_TO_REPAY.value):
        p = order.ref_price_e4 if order.ref_price_e4 is not None else (order.price_e4 or 0)
        m = compute_credit_order_metrics(order, schedule, fee_mode=fee_mode, proved_financed_e4=proved_financed_e4)
        exe = 0 if (reflected or m.q == 0) else 1
        f_a = _fee(Side.SELL, m.a, schedule)
        f_a_pr = _fee(Side.SELL, check_i64(m.a + checked_mul_i64(p, m.r), "a+p*r"), schedule)
        exec_drag = exe * check_i64(max(0, checked_mul_i64(m.q, px_mark_e4) - m.a) + f_a, "sell_exec_drag")
        open_drag = check_i64(checked_mul_i64(m.r, max(0, px_mark_e4 - p)) + (f_a_pr - f_a), "sell_open_drag")
        return check_i64(asset_e4 - exec_drag - open_drag, "adv_sell_A"), debt_e4

    raise GatewayError(E_INVALID_PARAM, f"unsupported shared CREDIT biz: {biz}")


def apply_own_effect_31(
    asset_e4: int,
    debt_e4: int,
    order: Order,
    schedule: FeeSchedule,
    *,
    px_mark_e4: int = 0,
    reflected: bool = False,
) -> tuple[int, int]:
    """§5.5 rev5 R4.1 own_effect for SELL_TO_REPAY (31): adverse then ``y = min(max(0, p*r - f(SELL,p*r)), L)``."""
    a1, l1 = apply_adverse_projection(
        asset_e4,
        debt_e4,
        order,
        schedule,
        px_mark_e4=px_mark_e4,
        reflected=reflected,
    )
    p = order.ref_price_e4 if order.ref_price_e4 is not None else (order.price_e4 or 0)
    r = order_open_qty(order)
    pr = checked_mul_i64(p, r)
    net_open = pr - _fee(Side.SELL, pr, schedule)
    y = min(max(0, net_open), max(0, l1))
    return check_i64(a1 - y, "own31_A"), check_i64(l1 - y, "own31_L")


def apply_own_effect_32(asset_e4: int, debt_e4: int, x_e4: int) -> tuple[int, int]:
    """§5.5 own_effect for DIRECT_REPAY (32): ``A -= x, L -= min(x, L)``."""
    x = max(0, x_e4)
    return check_i64(asset_e4 - x, "own32_A"), check_i64(debt_e4 - min(x, max(0, debt_e4)), "own32_L")


def evaluate_maint_gate(
    *,
    biz: str,
    before_asset_e4: int,
    before_debt_e4: int,
    after_asset_e4: int,
    after_debt_e4: int,
    emergency_bp: int,
    block_bp: int,
    zero_debt_verified: bool = False,
) -> tuple[bool, str, int | None, int | None]:
    """Evaluate §5.5 maintenance ratio gate (EMERGENCY / block_bp / non-worsening for 34/31/32)."""
    before_bp = calc_maint_ratio_bp(before_asset_e4, before_debt_e4, zero_debt_verified=zero_debt_verified)
    if before_bp is None:
        return False, "debt_unknown", None, None
    if before_bp < emergency_bp:
        return False, "emergency", before_bp, None

    after_zero_ok = after_debt_e4 == 0 and (zero_debt_verified or before_debt_e4 > 0)
    after_bp = calc_maint_ratio_bp(after_asset_e4, after_debt_e4, zero_debt_verified=after_zero_ok)
    if after_bp is None:
        return False, "debt_unknown", before_bp, None

    if biz in (OrderBiz.MARGIN_BUY.value, OrderBiz.COLLATERAL_BUY.value):
        if after_bp < block_bp:
            return False, "maint_block", before_bp, after_bp
        return True, "ok", before_bp, after_bp

    if biz in (OrderBiz.COLLATERAL_SELL.value, OrderBiz.SELL_TO_REPAY.value, OrderBiz.DIRECT_REPAY.value):
        if after_bp >= block_bp or after_bp >= before_bp:
            return True, "ok", before_bp, after_bp
        return False, "maint_block", before_bp, after_bp

    return False, "unsupported_biz", before_bp, after_bp


# ------------------------------------------------------------------ §13 exec_qty (6c) & live_exit (R3.7, R4.2)


def exec_qty_6c(avail_qty: int, phys_total_qty: int) -> int:
    """Closed-form Rule 6c executable sell quantity (rev5 R4.2, matches ``allocation.py:611-619``)."""
    if avail_qty <= 0 or phys_total_qty <= 0:
        return 0
    o = phys_total_qty % 100
    whole = (avail_qty // 100) * 100
    if o > 0 and avail_qty >= o:
        with_odd = ((avail_qty - o) // 100) * 100 + o
        return max(whole, with_odd)
    return whole


@dataclass(frozen=True, slots=True)
class SellableExitHolding:
    """Per-symbol holding input for VC-9 ``live_exit`` evaluation."""

    symbol: str
    sellable_qty: int
    reserved_sell_qty: int
    headroom_sell_qty: int
    phys_total_qty: int
    p_floor_e4: int


def evaluate_live_exit(
    *,
    need_due_e4: int,
    vc7_enabled: bool,
    free_cash_e4: int,
    headroom_repay_cash_e4: int,
    vc9_enabled: bool,
    sellable_holdings: Sequence[SellableExitHolding],
    schedule: FeeSchedule,
) -> bool:
    """Evaluate §13 ``live_exit`` for MARGIN_BUY (27) gate (rev5 R3.7 + R4.2)."""
    if need_due_e4 <= 0:
        return vc7_enabled or vc9_enabled
    if vc7_enabled:
        repay_cap = min(max(0, free_cash_e4), max(0, headroom_repay_cash_e4))
        if repay_cap >= need_due_e4:
            return True
    if vc9_enabled:
        total_net = 0
        for h in sellable_holdings:
            avail = min(max(0, h.sellable_qty - max(0, h.reserved_sell_qty)), max(0, h.headroom_sell_qty))
            eq = exec_qty_6c(avail, h.phys_total_qty)
            if eq <= 0 or h.p_floor_e4 <= 0:
                continue
            gross = checked_mul_i64(eq, h.p_floor_e4)
            net = max(0, gross - _fee(Side.SELL, gross, schedule))
            total_net = check_i64(total_net + net, "live_exit_net")
        if total_net >= need_due_e4:
            return True
    return False


# ------------------------------------------------------------------ §6.2-§6.3 31 two-leg FILL & settlement checks


def compute_sell_to_repay_fill_legs(
    old_amount_e4: int,
    new_amount_e4: int,
    schedule: FeeSchedule,
) -> tuple[int, int, int, int]:
    """Two-leg posting for SELL_TO_REPAY (31) FILL (rev5 R3.6/R4.1).

    Returns ``(delta_cash_e4, delta_net_generated_e4, old_fee_e4, new_fee_e4)`` such that:
    ``delta_cash_e4 + delta_net_generated_e4 == (new_amount_e4 - old_amount_e4) - (new_fee_e4 - old_fee_e4)``.
    """
    old_fee = _fee(Side.SELL, old_amount_e4, schedule)
    new_fee = _fee(Side.SELL, new_amount_e4, schedule)
    net_old = old_amount_e4 - old_fee
    net_new = new_amount_e4 - new_fee
    delta_cash = min(0, net_new) - min(0, net_old)
    delta_net_gen = max(0, net_new) - max(0, net_old)
    return delta_cash, delta_net_gen, old_fee, new_fee


def is_credit_order_settleable(
    order: Order,
    schedule: FeeSchedule,
    *,
    fee_mode: FeeMode = "CASH",
    proved_debit_e4: int = 0,
    proved_not_exec_e4: int = 0,
    proved_financed_e4: int = 0,
    pending_net_e4: int = 0,
) -> tuple[bool, str]:
    """Check §6.2 preconditions before writing a FINAL fact / SETTLED phase (B8.1)."""
    biz = order.biz.value
    if biz == OrderBiz.DIRECT_REPAY.value:
        amt = order.amount_e4 or 0
        if proved_debit_e4 + proved_not_exec_e4 != amt:
            return False, "32_amount_unclosed"
        return True, "ok"

    if not order.state.is_terminal:
        return False, "order_not_terminal"
    if order.unproven_qty > 0:
        return False, "order_has_unproven_qty"
    if order_price_gap(order) != 0:
        return False, "order_price_gap_nonzero"

    if biz == OrderBiz.MARGIN_BUY.value:
        m = compute_credit_order_metrics(order, schedule, fee_mode=fee_mode, proved_financed_e4=proved_financed_e4)
        if m.h_e4 != 0 or m.overproved_e4 != 0:
            return False, f"27_unproved_debt(H={m.h_e4},overproved={m.overproved_e4})"
        return True, "ok"

    if biz == OrderBiz.SELL_TO_REPAY.value:
        if pending_net_e4 != 0:
            return False, f"31_pending_net_nonzero({pending_net_e4})"
        return True, "ok"

    return True, "ok"


# ------------------------------------------------------------------ §8 Signed UNASSIGNED (display-only)


@dataclass(frozen=True, slots=True)
class CreditUnassignedView:
    """Signed display-only UNASSIGNED view for CREDIT accounts (§8; unknown -> None)."""

    u_cash_e4: int | None
    u_limit_e4: int | None
    u_principal_e4: int
    u_interest_e4: int
    u_fee_e4: int
    missing_broker_contracts: tuple[str, ...]


def derive_credit_unassigned(
    *,
    own_cash_e4: int | None,
    owner_cash_e4s: Iterable[int],
    fin_quota_max_e4: int | None,
    owner_limit_e4s: Iterable[int],
    external_contracts: Iterable[tuple[int, int, int]],
    broker_open_compact_ids: Iterable[str] = (),
    projected_open_compact_ids: Iterable[str] = (),
) -> CreditUnassignedView:
    """Derive §8 signed display-only CREDIT UNASSIGNED figures."""
    pos_claims = sum(c for c in owner_cash_e4s if c > 0)
    u_cash = check_i64(own_cash_e4 - pos_claims, "U_C") if own_cash_e4 is not None else None
    sum_limits = sum(owner_limit_e4s)
    u_limit = check_i64(fin_quota_max_e4 - sum_limits, "U_L") if fin_quota_max_e4 is not None else None

    u_pc = u_int = u_fee = 0
    for pc, it, fe in external_contracts:
        u_pc = check_i64(u_pc + pc, "U_Pc")
        u_int = check_i64(u_int + it, "U_I")
        u_fee = check_i64(u_fee + fe, "U_F")

    proj_set = set(projected_open_compact_ids)
    missing = tuple(sorted(cid for cid in broker_open_compact_ids if cid not in proj_set))
    return CreditUnassignedView(
        u_cash_e4=u_cash,
        u_limit_e4=u_limit,
        u_principal_e4=u_pc,
        u_interest_e4=u_int,
        u_fee_e4=u_fee,
        missing_broker_contracts=missing,
    )


# ------------------------------------------------------------------ §6.4 Fact dedup, projection & ledger engine


@dataclass(frozen=True, slots=True)
class CreditLegSpec:
    """One atomic ledger leg produced by ``project_credit_fact``."""

    contract_key: str | None = None
    owner: str | None = None
    order_uid: int | None = None
    principal_delta_e4: int = 0
    interest_delta_e4: int = 0
    fee_delta_e4: int = 0
    cash_delta_e4: int = 0
    limit_delta_e4: int = 0
    pending_delta_e4: int = 0
    debit_delta_e4: int = 0
    not_exec_delta_e4: int = 0
    financed_delta_e4: int = 0
    financed_qty_delta: int = 0


@dataclass(frozen=True, slots=True)
class CreditFactResult:
    fact_id: int
    replayed: bool = False
    conflict: bool = False
    legs_written: int = 0


def adopted_outstanding_principal_e4(conn: sqlite3.Connection, account_id: str) -> int:
    """Sum remaining principal_e4 of non-CLOSED contracts created via genesis adoption (``RULE`` + ``$.adopt=1``)."""
    row = conn.execute(
        "SELECT COALESCE(SUM(c.principal_e4), 0) "
        "FROM alloc_fin_contract c "
        "WHERE c.account_id = ? AND c.state <> 'CLOSED' "
        "AND EXISTS ("
        "  SELECT 1 FROM alloc_credit_leg l "
        "  JOIN alloc_credit_fact f ON f.fact_id = l.fact_id "
        "  WHERE l.account_id = c.account_id AND l.contract_key = c.contract_key "
        "    AND f.kind = 'RULE' AND json_extract(f.source_json, '$.adopt') = 1"
        ")",
        (account_id,),
    ).fetchone()
    return int(row[0]) if row is not None else 0


def non_adopted_outstanding_principal_e4(conn: sqlite3.Connection, account_id: str, owner: str) -> int:
    """Sum remaining principal_e4 of non-CLOSED strategy-opened (non-adopted) contracts for ``owner``."""
    row = conn.execute(
        "SELECT COALESCE(SUM(c.principal_e4), 0) "
        "FROM alloc_fin_contract c "
        "WHERE c.account_id = ? AND c.owner = ? AND c.state <> 'CLOSED' "
        "AND NOT EXISTS ("
        "  SELECT 1 FROM alloc_credit_leg l "
        "  JOIN alloc_credit_fact f ON f.fact_id = l.fact_id "
        "  WHERE l.account_id = c.account_id AND l.contract_key = c.contract_key "
        "    AND f.kind = 'RULE' AND json_extract(f.source_json, '$.adopt') = 1"
        ")",
        (account_id, owner),
    ).fetchone()
    return int(row[0]) if row is not None else 0


class CreditLedgerEngine:
    """Single-UoW credit fact deduplication, contract projection, and balance update engine (§6.4)."""

    def __init__(self, db: Database) -> None:
        self.db = db

    def apply_credit_fact_uow(
        self,
        uow: UnitOfWork,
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
        close_contract_keys: Sequence[str] = (),
        settle_order: bool = False,
        actor: str = "system",
        ts_us: int = 0,
    ) -> CreditFactResult:
        """Insert fact idempotently (same key+payload -> replay; same key+diff payload -> EXTERNAL conflict + block),
        apply contract/owner/order projections, and append legs inside caller's ``UnitOfWork``."""
        # C2 R1 advisory 1: REPAY facts must explicitly declare non-negative integer source.repaid_e4 matching legs
        if kind == "REPAY":
            raw_rep = source.get("repaid_e4")
            if not isinstance(raw_rep, int) or isinstance(raw_rep, bool) or raw_rep < 0:
                raise GatewayError(
                    E_INVALID_PARAM,
                    "REPAY fact requires non-negative integer source.repaid_e4",
                    data={"field": "source.repaid_e4"},
                )
            got_rep = sum(-(lg.principal_delta_e4 + lg.interest_delta_e4 + lg.fee_delta_e4) for lg in legs)
            if got_rep != raw_rep:
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"REPAY fact legs repaid={got_rep} != source.repaid_e4={raw_rep}",
                    data={"leg_repaid_e4": got_rep, "repaid_e4": raw_rep},
                )

        if settle_order and kind != "FINAL":
            raise GatewayError(
                E_INVALID_PARAM,
                f"settle_order=True requires kind='FINAL', got {kind!r}",
            )

        src_json = canonical_json(dict(source))
        existing = uow.execute(
            "SELECT fact_id, kind, order_uid, corrects_fact_id, source_json "
            "FROM alloc_credit_fact WHERE account_id = ? AND fact_key = ?",
            (account_id, fact_key),
        ).fetchone()
        if existing is not None:
            ex_id = int(existing[0])
            same = (
                str(existing[1]) == kind
                and existing[2] == order_uid
                and existing[3] == corrects_fact_id
                and str(existing[4]) == src_json
            )
            if same:
                return CreditFactResult(fact_id=ex_id, replayed=True, conflict=False, legs_written=0)
            uow.execute(
                "INSERT INTO alloc_credit_conflict(account_id, order_uid, fact_id, scope, reason, ts_us) "
                "VALUES(?, ?, ?, 'EXTERNAL', ?, ?)",
                (account_id, order_uid, ex_id, f"fact_key_mismatch:{fact_key}", ts_us),
            )
            uow.execute(
                "INSERT OR IGNORE INTO alloc_credit_block("
                "account_id, reason, scope_key, severity, blocked_ops, evidence_key, actor, ts_us) "
                "VALUES(?, 'REPAY_CONFLICT', '*', 'MANUAL', '[\"TRADE\"]', ?, ?, ?)",
                (account_id, f"fact:{ex_id}", actor, ts_us),
            )
            return CreditFactResult(fact_id=ex_id, replayed=False, conflict=True, legs_written=0)

        # C2 R1 advisory 2: Python lock pre-check before LIMIT / CORRECTION / MANUAL_EVIDENCE writes
        # (SQLite triggers remain the final line of defense)
        has_limit_delta = any(lg.limit_delta_e4 != 0 for lg in legs)
        if kind == "LIMIT" or has_limit_delta:
            lk = uow.execute(
                "SELECT kind FROM alloc_credit_lock WHERE account_id = ?",
                (account_id,),
            ).fetchone()
            if lk is None or str(lk[0]) != "ADMIN":
                raise GatewayError(
                    E_CONFLICT,
                    f"LIMIT write on {account_id} requires ADMIN credit lock",
                    data={"reason": "admin_lock_required"},
                )
        elif kind in ("CORRECTION", "MANUAL_EVIDENCE") and legs:
            lk = uow.execute(
                "SELECT kind, holder_order_uid FROM alloc_credit_lock WHERE account_id = ?",
                (account_id,),
            ).fetchone()
            ok_lock = lk is not None and (
                str(lk[0]) == "ADMIN"
                or (str(lk[0]) == "ORDER" and order_uid is not None and lk[1] == order_uid)
            )
            if not ok_lock:
                raise GatewayError(
                    E_CONFLICT,
                    f"{kind} write on {account_id} requires ADMIN lock or same-order ORDER lock",
                    data={"reason": "credit_lock_required"},
                )

        cur = uow.execute(
            "INSERT INTO alloc_credit_fact("
            "account_id, fact_key, kind, order_uid, corrects_fact_id, source_json, ts_us) "
            "VALUES(?, ?, ?, ?, ?, ?, ?)",
            (account_id, fact_key, kind, order_uid, corrects_fact_id, src_json, ts_us),
        )
        fact_id = int(cur.lastrowid or 0)

        if new_contract is not None:
            uow.execute(
                "INSERT INTO alloc_fin_contract("
                "account_id, contract_key, owner, symbol, open_day, due_day, state, "
                "principal_e4, interest_e4, fee_e4, margin_bp, version, last_fact_id) "
                "VALUES(?, ?, ?, ?, ?, ?, 'OPEN', 0, 0, 0, ?, 1, ?)",
                (
                    account_id,
                    str(new_contract["contract_key"]),
                    new_contract.get("owner"),
                    str(new_contract["symbol"]),
                    new_contract.get("open_day"),
                    new_contract.get("due_day"),
                    new_contract.get("margin_bp"),
                    fact_id,
                ),
            )

        for leg in legs:
            uow.execute(
                "INSERT INTO alloc_credit_leg("
                "account_id, fact_id, contract_key, owner, order_uid, "
                "principal_delta_e4, interest_delta_e4, fee_delta_e4, cash_delta_e4, limit_delta_e4, "
                "pending_delta_e4, debit_delta_e4, not_exec_delta_e4, financed_delta_e4, financed_qty_delta) "
                "VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    account_id,
                    fact_id,
                    leg.contract_key,
                    leg.owner,
                    leg.order_uid,
                    leg.principal_delta_e4,
                    leg.interest_delta_e4,
                    leg.fee_delta_e4,
                    leg.cash_delta_e4,
                    leg.limit_delta_e4,
                    leg.pending_delta_e4,
                    leg.debit_delta_e4,
                    leg.not_exec_delta_e4,
                    leg.financed_delta_e4,
                    leg.financed_qty_delta,
                ),
            )
            if leg.contract_key is not None and (
                leg.principal_delta_e4 or leg.interest_delta_e4 or leg.fee_delta_e4
            ):
                uow.execute(
                    "UPDATE alloc_fin_contract "
                    "SET principal_e4 = principal_e4 + ?, interest_e4 = interest_e4 + ?, fee_e4 = fee_e4 + ?, "
                    "version = version + 1, last_fact_id = ? "
                    "WHERE account_id = ? AND contract_key = ?",
                    (
                        leg.principal_delta_e4,
                        leg.interest_delta_e4,
                        leg.fee_delta_e4,
                        fact_id,
                        account_id,
                        leg.contract_key,
                    ),
                )
            if leg.owner is not None and (leg.cash_delta_e4 or leg.limit_delta_e4):
                uow.execute(
                    "UPDATE alloc_owners "
                    "SET cash_e4 = cash_e4 + ?, fin_limit_e4 = fin_limit_e4 + ?, "
                    "version = version + 1, updated_us = ? "
                    "WHERE account_id = ? AND owner = ?",
                    (leg.cash_delta_e4, leg.limit_delta_e4, ts_us, account_id, leg.owner),
                )
            if leg.owner is not None and kind not in ("LIMIT", "CORRECTION"):
                st_row = uow.execute(
                    "SELECT state FROM alloc_owners WHERE account_id = ? AND owner = ?",
                    (account_id, leg.owner),
                ).fetchone()
                if st_row is not None and str(st_row[0]) == "RETIRED":
                    record_credit_block_in_uow(
                        uow,
                        account_id=account_id,
                        reason="EXTERNAL_ACTIVITY",
                        scope_key=f"owner:{leg.owner}",
                        severity="MANUAL",
                        blocked_ops_json='["TRADE"]',
                        evidence_key=f"retired_owner_fact:{fact_id}",
                        actor=actor,
                        ts_us=ts_us,
                    )
            if leg.order_uid is not None and (
                leg.debit_delta_e4 or leg.not_exec_delta_e4 or leg.financed_delta_e4 or leg.financed_qty_delta
            ):
                uow.execute(
                    "UPDATE orders "
                    "SET proved_debit_e4 = proved_debit_e4 + ?, "
                    "proved_not_exec_e4 = proved_not_exec_e4 + ?, "
                    "proved_financed_e4 = proved_financed_e4 + ?, "
                    "proved_financed_qty = proved_financed_qty + ? "
                    "WHERE order_uid = ? AND account_id = ?",
                    (
                        leg.debit_delta_e4,
                        leg.not_exec_delta_e4,
                        leg.financed_delta_e4,
                        leg.financed_qty_delta,
                        leg.order_uid,
                        account_id,
                    ),
                )

        keys_to_close: list[str] = list(close_contract_keys)
        if close_contract_key is not None and close_contract_key not in keys_to_close:
            keys_to_close.append(close_contract_key)
        for ck in keys_to_close:
            row = uow.execute(
                "SELECT principal_e4, interest_e4, fee_e4 FROM alloc_fin_contract "
                "WHERE account_id = ? AND contract_key = ?",
                (account_id, ck),
            ).fetchone()
            if row is None:
                raise GatewayError(E_CONFLICT, f"contract {ck} not found on {account_id}")
            if int(row[0]) == 0 and int(row[1]) == 0 and int(row[2]) == 0:
                uow.execute(
                    "UPDATE alloc_fin_contract SET state = 'CLOSED', version = version + 1, last_fact_id = ? "
                    "WHERE account_id = ? AND contract_key = ?",
                    (fact_id, account_id, ck),
                )
            else:
                uow.execute(
                    "UPDATE alloc_fin_contract SET state = 'DISPUTED', version = version + 1, last_fact_id = ? "
                    "WHERE account_id = ? AND contract_key = ?",
                    (fact_id, account_id, ck),
                )
                uow.execute(
                    "INSERT OR IGNORE INTO alloc_credit_block("
                    "account_id, reason, scope_key, severity, blocked_ops, evidence_key, actor, ts_us) "
                    "VALUES(?, 'CONTRACT_DISPUTED', ?, 'MANUAL', '[\"TRADE\"]', ?, ?, ?)",
                    (account_id, f"contract:{ck}", f"fact:{fact_id}", actor, ts_us),
                )

        if settle_order and order_uid is not None:
            uow.execute(
                "UPDATE orders SET credit_phase = 'SETTLED', settle_fact_id = ? "
                "WHERE order_uid = ? AND account_id = ?",
                (fact_id, order_uid, account_id),
            )

        return CreditFactResult(fact_id=fact_id, replayed=False, conflict=False, legs_written=len(legs))

    # ------------------------------------------------------------------ §9 Credit Admin Gate (ADMIN lock + CAS)

    @staticmethod
    def _check_req_replay(
        conn: sqlite3.Connection, *, request_id: str, op: str, params_sha: str
    ) -> dict[str, Any] | None:
        row = conn.execute(
            "SELECT op, params_sha256, result_json FROM alloc_requests WHERE request_id = ?",
            (request_id,),
        ).fetchone()
        if row is None:
            return None
        if str(row[0]) != op or str(row[1]) != params_sha:
            raise GatewayError(
                E_CONFLICT,
                f"request_id {request_id!r} already used with different parameters",
                data={"reason": "request_id_reused", "request_id": request_id},
            )
        parsed: dict[str, Any] = json.loads(str(row[2]))
        return parsed

    @staticmethod
    def _acquire_admin_lock(uow: UnitOfWork, account_id: str, request_id: str, ts_us: int) -> None:
        lk = uow.execute(
            "SELECT kind, holder_order_uid, admin_request_id FROM alloc_credit_lock WHERE account_id = ?",
            (account_id,),
        ).fetchone()
        if lk is not None:
            raise GatewayError(
                E_CONFLICT,
                f"credit lock held on {account_id} (kind={lk[0]}, order={lk[1]})",
                data={"reason": "credit_lock_held", "kind": str(lk[0]), "holder_order_uid": lk[1]},
            )
        uow.execute(
            "INSERT INTO alloc_credit_lock(account_id, kind, holder_order_uid, admin_request_id, acquired_us) "
            "VALUES(?, 'ADMIN', NULL, ?, ?)",
            (account_id, request_id, ts_us),
        )

    @staticmethod
    def _release_admin_lock(uow: UnitOfWork, account_id: str, request_id: str) -> None:
        uow.execute(
            "DELETE FROM alloc_credit_lock WHERE account_id = ? AND kind = 'ADMIN' AND admin_request_id = ?",
            (account_id, request_id),
        )

    @staticmethod
    def _check_gate_cas(
        uow: UnitOfWork,
        account_id: str,
        *,
        expected_risk_rev: int | None,
        expected_snapshot_key: str | None,
        op_name: str,
        owner: str | None = None,
    ) -> CreditGateState:
        gate = load_credit_gate(uow.db.conn, account_id)
        if gate is None:
            raise GatewayError(E_NOT_FOUND, f"alloc_credit_gate missing for {account_id}")
        if expected_risk_rev is not None and gate.risk_rev != expected_risk_rev:
            raise GatewayError(
                E_CONFLICT,
                f"risk_rev mismatch on {account_id}: expected={expected_risk_rev}, actual={gate.risk_rev}",
                data={"reason": "risk_rev_mismatch", "actual_risk_rev": gate.risk_rev},
            )
        if expected_snapshot_key is not None and gate.snapshot_key != expected_snapshot_key:
            raise GatewayError(
                E_CONFLICT,
                f"snapshot_key mismatch on {account_id}: "
                f"expected={expected_snapshot_key!r}, actual={gate.snapshot_key!r}",
                data={"reason": "snapshot_key_mismatch", "actual_snapshot_key": gate.snapshot_key},
            )
        blk_ok, blk_msg = check_credit_op_blocks(uow.db.conn, account_id, op_name=op_name, owner=owner)
        if not blk_ok:
            raise GatewayError(E_ALLOC_FROZEN, blk_msg or f"credit op {op_name} blocked")
        return gate

    @staticmethod
    def _record_admin_req(
        uow: UnitOfWork,
        *,
        request_id: str,
        op: str,
        params_sha: str,
        result: Mapping[str, Any],
        actor: str,
        ts_us: int,
    ) -> None:
        uow.execute(
            "INSERT INTO alloc_requests(request_id, op, params_sha256, result_json, actor, ts_us) "
            "VALUES(?, ?, ?, ?, ?, ?)",
            (request_id, op, params_sha, canonical_json(dict(result)), actor, ts_us),
        )

    def transfer_fin_limit(
        self,
        account_id: str,
        *,
        from_owner: str,
        to_owner: str,
        amount_e4: int,
        request_id: str,
        actor: str,
        ts_us: int,
        expected_risk_rev: int | None = None,
        expected_snapshot_key: str | None = None,
        fin_quota_max_e4: int | None = None,
        fin_quota_available_e4: int | None = None,
        active_orders: Sequence[Order] = (),
        schedule: FeeSchedule | None = None,
        note: str | None = None,
    ) -> dict[str, Any]:
        """ADMIN-locked ``fin_limit_e4`` transfer between ``UNASSIGNED`` and the S1 ``debt_owner`` (§9)."""
        if amount_e4 <= 0 or from_owner == to_owner:
            raise GatewayError(E_INVALID_PARAM, "amount_e4 must be > 0 and from_owner != to_owner")
        if "UNASSIGNED" not in (from_owner, to_owner):
            raise GatewayError(
                E_INVALID_PARAM,
                "fin_limit_e4 transfer must involve UNASSIGNED (UNASSIGNED <-> debt_owner)",
            )
        op = "TRANSFER_FIN_LIMIT"
        p_sha = _credit_params_sha(
            {
                "account_id": account_id,
                "from_owner": from_owner,
                "to_owner": to_owner,
                "amount_e4": amount_e4,
                "note": note,
            }
        )
        if (replay := self._check_req_replay(self.db.conn, request_id=request_id, op=op, params_sha=p_sha)) is not None:
            return replay

        is_in = from_owner == "UNASSIGNED"
        sid = to_owner if is_in else from_owner
        op_name = "LIMIT_IN" if is_in else "LIMIT_OUT"

        with UnitOfWork(self.db) as uow:
            if (
                replay2 := self._check_req_replay(uow.db.conn, request_id=request_id, op=op, params_sha=p_sha)
            ) is not None:
                return replay2
            self._acquire_admin_lock(uow, account_id, request_id, ts_us)
            try:
                gate = self._check_gate_cas(
                    uow,
                    account_id,
                    expected_risk_rev=expected_risk_rev,
                    expected_snapshot_key=expected_snapshot_key,
                    op_name=op_name,
                    owner=sid,
                )
                own_row = uow.execute(
                    "SELECT state, fin_limit_e4 FROM alloc_owners WHERE account_id = ? AND owner = ?",
                    (account_id, sid),
                ).fetchone()
                if own_row is None:
                    raise GatewayError(E_NOT_FOUND, f"owner {sid} not found on {account_id}")
                cur_limit = int(own_row[1])

                if is_in:
                    if str(own_row[0]) != "ACTIVE":
                        raise GatewayError(E_CONFLICT, f"owner {sid} is not ACTIVE on {account_id}")
                    if gate.stage != "S1" or gate.debt_owner != sid:
                        raise GatewayError(
                            E_FORBIDDEN,
                            f"S1 fin_limit_e4 allocation only allowed for debt_owner={gate.debt_owner!r}",
                            data={"debt_owner": gate.debt_owner},
                        )
                    # H2 fail-closed: LIMIT_IN MUST have proven broker fin_quota_max_e4 & fin_quota_available_e4!
                    if fin_quota_max_e4 is None or fin_quota_available_e4 is None:
                        raise GatewayError(
                            E_ACCOUNT_NOT_READY,
                            "VALID CreditSnapshot with broker fin_quota_max_e4 and fin_quota_available_e4 "
                            "is required for LIMIT_IN",
                            data={"reason": "credit_snapshot_required"},
                        )
                    sum_l_row = uow.execute(
                        "SELECT COALESCE(SUM(fin_limit_e4), 0) FROM alloc_owners WHERE account_id = ?",
                        (account_id,),
                    ).fetchone()
                    sum_l = int(sum_l_row[0]) if sum_l_row is not None else 0
                    if sum_l + amount_e4 > fin_quota_max_e4:
                        raise GatewayError(
                            E_ALLOC_CASH,
                            f"fin_limit allocation {amount_e4} exceeds U_L={fin_quota_max_e4 - sum_l}",
                            data={"u_l_e4": fin_quota_max_e4 - sum_l},
                        )
                    used_q = 0
                    if schedule is not None:
                        for o in active_orders:
                            if o.account_id != account_id or o.credit_phase not in ("WAIT", "PARTIAL"):
                                continue
                            fm, mb = parse_credit_terms(o.credit_terms_json)
                            used_q = checked_add_i64(
                                used_q,
                                credit_order_consumption(
                                    o,
                                    schedule,
                                    fee_mode=fm,
                                    margin_bp=mb,
                                    proved_debit_e4=o.proved_debit_e4,
                                    proved_not_exec_e4=o.proved_not_exec_e4,
                                    proved_financed_e4=o.proved_financed_e4,
                                ).fin_quota_e4,
                            )
                    if amount_e4 > fin_quota_available_e4 - used_q:
                        raise GatewayError(
                            E_ALLOC_CASH,
                            f"fin_limit allocation {amount_e4} exceeds broker quota headroom "
                            f"{fin_quota_available_e4 - used_q}",
                        )
                    if gate.caps.test_mode is not None:
                        adopted_pc = adopted_outstanding_principal_e4(uow.db.conn, account_id)
                        max_allowed_lim = checked_add_i64(adopted_pc, gate.caps.test_mode.max_fin_limit_e4)
                        if cur_limit + amount_e4 > max_allowed_lim:
                            raise GatewayError(
                                E_ALLOC_CASH,
                                f"fin_limit {cur_limit + amount_e4} exceeds adopted_principal({adopted_pc}) + "
                                f"test_mode.max_fin_limit_e4({gate.caps.test_mode.max_fin_limit_e4})",
                                data={
                                    "reason": "test_mode_limit",
                                    "adopted_principal_e4": adopted_pc,
                                    "max_fin_limit_e4": gate.caps.test_mode.max_fin_limit_e4,
                                },
                            )
                    delta = amount_e4
                else:
                    c_rows = uow.execute(
                        "SELECT principal_e4, interest_e4, fee_e4 FROM alloc_fin_contract "
                        "WHERE account_id = ? AND owner = ? AND state <> 'CLOSED'",
                        (account_id, sid),
                    ).fetchall()
                    sum_pc = sum(int(r[0]) for r in c_rows)
                    sum_i = sum(int(r[1]) for r in c_rows)
                    sum_f = sum(int(r[2]) for r in c_rows)
                    res_lim = 0
                    sum_h = 0
                    if schedule is not None:
                        for o in active_orders:
                            if (
                                o.account_id != account_id
                                or o.strategy_id != sid
                                or o.credit_phase not in ("WAIT", "PARTIAL")
                            ):
                                continue
                            fm, mb = parse_credit_terms(o.credit_terms_json)
                            r5 = credit_order_reserve(
                                o,
                                schedule,
                                fee_mode=fm,
                                margin_bp=mb,
                                credit_phase=o.credit_phase,
                                proved_debit_e4=o.proved_debit_e4,
                                proved_not_exec_e4=o.proved_not_exec_e4,
                                proved_financed_e4=o.proved_financed_e4,
                            )
                            res_lim = checked_add_i64(res_lim, r5.limit_e4)
                            if o.biz is OrderBiz.MARGIN_BUY:
                                m_o = compute_credit_order_metrics(
                                    o, schedule, fee_mode=fm, proved_financed_e4=o.proved_financed_e4
                                )
                                sum_h = checked_add_i64(sum_h, m_o.h_e4)
                    free_limit = cur_limit - sum_pc - sum_h - res_lim
                    if amount_e4 > free_limit:
                        raise GatewayError(
                            E_ALLOC_CASH,
                            f"fin_limit reclaim {amount_e4} exceeds free_limit={free_limit}",
                            data={"free_limit_e4": free_limit},
                        )
                    l_after = cur_limit - amount_e4
                    if l_after == 0 and (len(c_rows) > 0 or sum_i != 0 or sum_f != 0):
                        raise GatewayError(
                            E_CONFLICT,
                            "cannot reduce fin_limit_e4 to 0 while owner has open contracts or unpaid interest/fee",
                        )
                    delta = -amount_e4

                fact_res = self.apply_credit_fact_uow(
                    uow,
                    account_id=account_id,
                    fact_key=f"limit:{request_id}",
                    kind="LIMIT",
                    source={
                        "request_id": request_id,
                        "from_owner": from_owner,
                        "to_owner": to_owner,
                        "amount_e4": amount_e4,
                        "note": note or "",
                    },
                    legs=[CreditLegSpec(owner=sid, limit_delta_e4=delta)],
                    actor=actor,
                    ts_us=ts_us,
                )
                new_gate = load_credit_gate(uow.db.conn, account_id)
                result: dict[str, Any] = {
                    "account_id": account_id,
                    "from_owner": from_owner,
                    "to_owner": to_owner,
                    "amount_e4": amount_e4,
                    "fin_limit_e4": cur_limit + delta,
                    "fact_id": fact_res.fact_id,
                    "risk_rev": new_gate.risk_rev if new_gate is not None else gate.risk_rev,
                }
                self._record_admin_req(
                    uow,
                    request_id=request_id,
                    op=op,
                    params_sha=p_sha,
                    result=result,
                    actor=actor,
                    ts_us=ts_us,
                )
                return result
            finally:
                self._release_admin_lock(uow, account_id, request_id)

    def resolve_credit_block(
        self,
        account_id: str,
        *,
        reason: str,
        scope_key: str,
        request_id: str,
        actor: str,
        ts_us: int,
        expected_risk_rev: int | None = None,
        expected_snapshot_key: str | None = None,
        note: str = "",
    ) -> dict[str, Any]:
        """CAS per-reason block resolution under ADMIN lock; NEVER blocked by active blocks (§9, B10.1)."""
        op = "CREDIT_UNBLOCK"
        p_sha = _credit_params_sha(
            {
                "account_id": account_id,
                "reason": reason,
                "scope_key": scope_key,
                "note": note,
            }
        )
        if (replay := self._check_req_replay(self.db.conn, request_id=request_id, op=op, params_sha=p_sha)) is not None:
            return replay

        with UnitOfWork(self.db) as uow:
            if (
                replay2 := self._check_req_replay(uow.db.conn, request_id=request_id, op=op, params_sha=p_sha)
            ) is not None:
                return replay2
            self._acquire_admin_lock(uow, account_id, request_id, ts_us)
            try:
                gate = self._check_gate_cas(
                    uow,
                    account_id,
                    expected_risk_rev=expected_risk_rev,
                    expected_snapshot_key=expected_snapshot_key,
                    op_name="UNBLOCK",
                )
                cur = uow.execute(
                    "DELETE FROM alloc_credit_block WHERE account_id = ? AND reason = ? AND scope_key = ?",
                    (account_id, reason, scope_key),
                )
                if cur.rowcount != 1:
                    raise GatewayError(
                        E_NOT_FOUND,
                        f"credit block ({reason}, {scope_key}) not found on {account_id}",
                        data={"reason": reason, "scope_key": scope_key},
                    )
                # H1: when explicitly unblocking EXTERNAL_ACTIVITY, acknowledge all currently observed same-day
                # external broker orders/trades so unchanged rows do NOT re-fire EXTERNAL_ACTIVITY every 60s.
                if reason == "EXTERNAL_ACTIVITY":
                    day_row = uow.execute(
                        "SELECT account_day FROM alloc_accounts WHERE account_id = ?",
                        (account_id,),
                    ).fetchone()
                    ack_day = str(day_row[0]) if (day_row is not None and day_row[0]) else ""
                    if ack_day:
                        snapshot_current_external_ids_in_uow(uow, account_id, ack_day)
                new_gate = load_credit_gate(uow.db.conn, account_id)
                result: dict[str, Any] = {
                    "account_id": account_id,
                    "reason": reason,
                    "scope_key": scope_key,
                    "resolved": True,
                    "risk_rev": new_gate.risk_rev if new_gate is not None else gate.risk_rev,
                }
                self._record_admin_req(
                    uow,
                    request_id=request_id,
                    op=op,
                    params_sha=p_sha,
                    result=result,
                    actor=actor,
                    ts_us=ts_us,
                )
                return result
            finally:
                self._release_admin_lock(uow, account_id, request_id)

    def switch_debt_owner(
        self,
        account_id: str,
        *,
        new_debt_owner: str | None,
        request_id: str,
        actor: str,
        ts_us: int,
        expected_risk_rev: int | None = None,
        expected_snapshot_key: str | None = None,
        note: str = "",
    ) -> dict[str, Any]:
        """ADMIN-locked S1 ``debt_owner`` transition (zero open contracts, zero limit, zero in-flight; §9)."""
        op = "SWITCH_DEBT_OWNER"
        p_sha = _credit_params_sha(
            {
                "account_id": account_id,
                "new_debt_owner": new_debt_owner,
                "note": note,
            }
        )
        if (replay := self._check_req_replay(self.db.conn, request_id=request_id, op=op, params_sha=p_sha)) is not None:
            return replay

        with UnitOfWork(self.db) as uow:
            if (
                replay2 := self._check_req_replay(uow.db.conn, request_id=request_id, op=op, params_sha=p_sha)
            ) is not None:
                return replay2
            self._acquire_admin_lock(uow, account_id, request_id, ts_us)
            try:
                gate = self._check_gate_cas(
                    uow,
                    account_id,
                    expected_risk_rev=expected_risk_rev,
                    expected_snapshot_key=expected_snapshot_key,
                    op_name="SWITCH_DEBT_OWNER",
                )
                if gate.stage != "S1":
                    raise GatewayError(E_CONFLICT, f"cannot switch debt_owner when stage={gate.stage}")
                old_owner = gate.debt_owner
                if old_owner is not None:
                    lim_row = uow.execute(
                        "SELECT fin_limit_e4 FROM alloc_owners WHERE account_id = ? AND owner = ?",
                        (account_id, old_owner),
                    ).fetchone()
                    if lim_row is not None and int(lim_row[0]) != 0:
                        raise GatewayError(
                            E_CONFLICT,
                            f"old debt_owner {old_owner} still has non-zero fin_limit_e4={lim_row[0]}",
                        )
                    c_cnt = int(
                        uow.execute(
                            "SELECT COUNT(*) FROM alloc_fin_contract "
                            "WHERE account_id = ? AND owner = ? AND state <> 'CLOSED'",
                            (account_id, old_owner),
                        ).fetchone()[0]
                    )
                    if c_cnt > 0:
                        raise GatewayError(
                            E_CONFLICT,
                            f"old debt_owner {old_owner} still has {c_cnt} non-CLOSED contract(s)",
                        )
                    o_cnt = int(
                        uow.execute(
                            "SELECT COUNT(*) FROM orders "
                            "WHERE account_id = ? AND strategy_id = ? "
                            "AND (credit_phase IN ('WAIT','PARTIAL') OR unproven_qty > 0)",
                            (account_id, old_owner),
                        ).fetchone()[0]
                    )
                    if o_cnt > 0:
                        raise GatewayError(
                            E_CONFLICT,
                            f"old debt_owner {old_owner} still has {o_cnt} unresolved credit/unproven order(s)",
                        )

                if new_debt_owner is not None:
                    n_row = uow.execute(
                        "SELECT state, trade_suspended FROM alloc_owners WHERE account_id = ? AND owner = ?",
                        (account_id, new_debt_owner),
                    ).fetchone()
                    if n_row is None or str(n_row[0]) != "ACTIVE" or int(n_row[1]) != 0:
                        raise GatewayError(
                            E_CONFLICT,
                            f"new debt_owner {new_debt_owner} must be an ACTIVE owner on {account_id}",
                        )

                uow.execute(
                    "UPDATE alloc_credit_gate SET debt_owner = ? WHERE account_id = ?",
                    (new_debt_owner, account_id),
                )
                new_gate = load_credit_gate(uow.db.conn, account_id)
                result: dict[str, Any] = {
                    "account_id": account_id,
                    "old_debt_owner": old_owner,
                    "new_debt_owner": new_debt_owner,
                    "risk_rev": new_gate.risk_rev if new_gate is not None else gate.risk_rev,
                }
                self._record_admin_req(
                    uow,
                    request_id=request_id,
                    op=op,
                    params_sha=p_sha,
                    result=result,
                    actor=actor,
                    ts_us=ts_us,
                )
                return result
            finally:
                self._release_admin_lock(uow, account_id, request_id)


# ------------------------------------------------------------------ §6.4 8-check credit self-audit


def run_credit_self_audit(conn: sqlite3.Connection) -> list[str]:
    """Run CREDIT self-audit checks 1..8 (§6.4); returns list of failure descriptions (empty on STOCK-only DBs)."""
    failures: list[str] = []

    # Check 7 (always run): STOCK alloc_accounts MUST have zero credit rows and zero fin_limit_e4
    stock_accs = {
        str(r[0])
        for r in conn.execute("SELECT account_id FROM alloc_accounts WHERE account_type = 'STOCK'")
    }
    if stock_accs:
        for tbl in (
            "alloc_credit_gate",
            "alloc_credit_fact",
            "alloc_credit_leg",
            "alloc_fin_contract",
            "alloc_credit_lock",
            "alloc_credit_block",
            "alloc_credit_conflict",
        ):
            for r in conn.execute(f"SELECT DISTINCT account_id FROM {tbl}"):
                aid = str(r[0])
                if aid in stock_accs:
                    failures.append(f"credit_check7: STOCK account {aid} has rows in {tbl}")
        for r in conn.execute(
            "SELECT o.account_id, o.owner, o.fin_limit_e4 FROM alloc_owners o "
            "JOIN alloc_accounts a ON a.account_id = o.account_id "
            "WHERE a.account_type = 'STOCK' AND o.fin_limit_e4 <> 0"
        ):
            failures.append(f"credit_check7: STOCK owner ({r[0]},{r[1]}) has fin_limit_e4={r[2]}")

    # Fast-path when no credit rows exist at all
    has_credit = any(
        conn.execute(f"SELECT 1 FROM {t} LIMIT 1").fetchone() is not None
        for t in (
            "alloc_credit_gate",
            "alloc_credit_fact",
            "alloc_credit_leg",
            "alloc_fin_contract",
            "alloc_credit_lock",
        )
    )
    if not has_credit:
        return failures

    # Check 1 (credit extension): alloc_owners.fin_limit_e4 == SUM(alloc_credit_leg.limit_delta_e4)
    owner_limits: dict[tuple[str, str], int] = {
        (str(r[0]), str(r[1])): int(r[2])
        for r in conn.execute(
            "SELECT o.account_id, o.owner, o.fin_limit_e4 FROM alloc_owners o "
            "JOIN alloc_accounts a ON a.account_id = o.account_id WHERE a.account_type = 'CREDIT'"
        )
    }
    leg_limits: dict[tuple[str, str], int] = {
        (str(r[0]), str(r[1])): int(r[2] or 0)
        for r in conn.execute(
            "SELECT account_id, owner, SUM(limit_delta_e4) FROM alloc_credit_leg "
            "WHERE owner IS NOT NULL GROUP BY account_id, owner"
        )
    }
    for key in sorted(set(owner_limits) | set(leg_limits)):
        if owner_limits.get(key, 0) != leg_limits.get(key, 0):
            failures.append(
                f"credit_check1: alloc_owners{key}.fin_limit_e4={owner_limits.get(key)} "
                f"!= leg_sum={leg_limits.get(key, 0)}"
            )

    # Check 2: alloc_fin_contract balances == SUM(alloc_credit_leg deltas)
    contracts: dict[tuple[str, str], tuple[int, int, int]] = {
        (str(r[0]), str(r[1])): (int(r[2]), int(r[3]), int(r[4]))
        for r in conn.execute(
            "SELECT account_id, contract_key, principal_e4, interest_e4, fee_e4 FROM alloc_fin_contract"
        )
    }
    leg_contracts: dict[tuple[str, str], tuple[int, int, int]] = {
        (str(r[0]), str(r[1])): (int(r[2] or 0), int(r[3] or 0), int(r[4] or 0))
        for r in conn.execute(
            "SELECT account_id, contract_key, SUM(principal_delta_e4), SUM(interest_delta_e4), SUM(fee_delta_e4) "
            "FROM alloc_credit_leg WHERE contract_key IS NOT NULL GROUP BY account_id, contract_key"
        )
    }
    for ckey in sorted(set(contracts) | set(leg_contracts)):
        if contracts.get(ckey) != leg_contracts.get(ckey, (0, 0, 0)):
            failures.append(
                f"credit_check2: contract{ckey}={contracts.get(ckey)} != leg_sum={leg_contracts.get(ckey, (0, 0, 0))}"
            )

    # Check 3: orders.proved_* == SUM(alloc_credit_leg.*_delta)
    order_proved: dict[int, tuple[int, int, int, int]] = {
        int(r[0]): (int(r[1]), int(r[2]), int(r[3]), int(r[4]))
        for r in conn.execute(
            "SELECT order_uid, proved_debit_e4, proved_not_exec_e4, proved_financed_e4, proved_financed_qty "
            "FROM orders WHERE credit_phase IS NOT NULL "
            "OR proved_debit_e4 <> 0 OR proved_not_exec_e4 <> 0 OR proved_financed_e4 <> 0 OR proved_financed_qty <> 0"
        )
    }
    leg_proved: dict[int, tuple[int, int, int, int]] = {
        int(r[0]): (int(r[1] or 0), int(r[2] or 0), int(r[3] or 0), int(r[4] or 0))
        for r in conn.execute(
            "SELECT order_uid, SUM(debit_delta_e4), SUM(not_exec_delta_e4), "
            "SUM(financed_delta_e4), SUM(financed_qty_delta) "
            "FROM alloc_credit_leg WHERE order_uid IS NOT NULL GROUP BY order_uid"
        )
    }
    for uid in sorted(set(order_proved) | set(leg_proved)):
        if order_proved.get(uid, (0, 0, 0, 0)) != leg_proved.get(uid, (0, 0, 0, 0)):
            failures.append(
                f"credit_check3: order {uid} proved={order_proved.get(uid)} != leg_sum={leg_proved.get(uid)}"
            )

    # Check 5: each REPAY fact sum(-(principal+interest+fee)) == source_json.repaid_e4 (when specified)
    for r in conn.execute("SELECT fact_id, source_json FROM alloc_credit_fact WHERE kind = 'REPAY'"):
        fid = int(r[0])
        try:
            src_obj = json.loads(str(r[1]))
        except ValueError:
            src_obj = {}
        if isinstance(src_obj, dict) and isinstance(src_obj.get("repaid_e4"), int):
            expected_rep = int(src_obj["repaid_e4"])
            row_sum = conn.execute(
                "SELECT COALESCE(SUM(-(principal_delta_e4 + interest_delta_e4 + fee_delta_e4)), 0) "
                "FROM alloc_credit_leg WHERE fact_id = ?",
                (fid,),
            ).fetchone()
            got_rep = int(row_sum[0]) if row_sum is not None else 0
            if got_rep != expected_rep:
                failures.append(
                    f"credit_check5: REPAY fact {fid} leg_repaid={got_rep} != source.repaid_e4={expected_rep}"
                )

    # Check 6: ORDER lock <-> exactly one WAIT/PARTIAL order of biz 27/31/32
    locks = {
        str(r[0]): (str(r[1]), int(r[2]) if r[2] is not None else None)
        for r in conn.execute("SELECT account_id, kind, holder_order_uid FROM alloc_credit_lock")
    }
    active_lock_orders: dict[str, list[int]] = {}
    for r in conn.execute(
        "SELECT account_id, order_uid FROM orders "
        "WHERE credit_phase IN ('WAIT','PARTIAL') AND biz IN ('MARGIN_BUY','SELL_TO_REPAY','DIRECT_REPAY')"
    ):
        active_lock_orders.setdefault(str(r[0]), []).append(int(r[1]))
    for aid, uids in sorted(active_lock_orders.items()):
        if len(uids) != 1:
            failures.append(f"credit_check6: account {aid} has {len(uids)} active lock-bearing orders: {uids}")
        lk = locks.get(aid)
        if lk is None or lk[0] != "ORDER" or lk[1] not in uids:
            failures.append(f"credit_check6: account {aid} lock={lk} does not match active order(s) {uids}")
    for aid, (lkind, holder_uid) in sorted(locks.items()):
        if lkind == "ORDER":
            uids = active_lock_orders.get(aid, [])
            if holder_uid not in uids:
                failures.append(f"credit_check6: orphan ORDER lock on {aid} holder={holder_uid} (active={uids})")

    # Check 8: every unsettled SELL_TO_REPAY (31) has P_o = net_generated_e4 + SUM(pending_delta_e4) >= 0
    for r in conn.execute(
        "SELECT o.order_uid, COALESCE(p.net_generated_e4, 0), "
        "COALESCE((SELECT SUM(l.pending_delta_e4) FROM alloc_credit_leg l WHERE l.order_uid = o.order_uid), 0) "
        "FROM orders o LEFT JOIN alloc_order_posted p ON p.order_uid = o.order_uid "
        "WHERE o.biz = 'SELL_TO_REPAY' AND o.credit_phase IN ('WAIT','PARTIAL')"
    ):
        uid, net_gen, sum_pend = int(r[0]), int(r[1]), int(r[2])
        p_o = net_gen + sum_pend
        if p_o < 0:
            failures.append(f"credit_check8: unsettled SELL_TO_REPAY order {uid} has negative P_o={p_o}")

    return failures


# ------------------------------------------------------------------ C3: Gate, Blocks, Admission & EOD Rollover

CREDIT_BIZ_CODES: dict[OrderBiz, str] = {
    OrderBiz.COLLATERAL_BUY: "33",
    OrderBiz.COLLATERAL_SELL: "34",
    OrderBiz.MARGIN_BUY: "27",
    OrderBiz.SELL_TO_REPAY: "31",
    OrderBiz.DIRECT_REPAY: "32",
}


def parse_credit_terms(credit_terms_json: str | None) -> tuple[FeeMode, int]:
    """Parse sealed ``credit_terms_json`` -> ``(fee_mode, margin_bp)`` (defaults: ``("CASH", 10_000)``)."""
    if not credit_terms_json:
        return "CASH", 10_000
    try:
        obj = json.loads(credit_terms_json)
    except Exception:
        return "CASH", 10_000
    if not isinstance(obj, Mapping):
        return "CASH", 10_000
    fm = obj.get("fee_mode")
    fee_mode: FeeMode = "FINANCED" if fm == "FINANCED" else "CASH"
    mb = obj.get("margin_bp")
    margin_bp = int(mb) if isinstance(mb, int) and not isinstance(mb, bool) and mb > 0 else 10_000
    return fee_mode, margin_bp


@dataclass(frozen=True, slots=True)
class CreditGateState:
    account_id: str
    stage: str
    debt_owner: str | None
    risk_rev: int
    caps_version: int
    caps: CreditCapabilities
    snapshot_key: str | None


@dataclass(frozen=True, slots=True)
class CreditAdmissionDecision:
    ok: bool
    code: str | None = None
    msg: str | None = None
    credit_terms_json: str | None = None
    risk_rev: int | None = None
    snapshot_key: str | None = None
    write_block: tuple[str, str, str, str] | None = None  # (reason, scope_key, severity, blocked_ops_json)


def load_credit_gate(conn: sqlite3.Connection, account_id: str) -> CreditGateState | None:
    row = conn.execute(
        "SELECT stage, debt_owner, risk_rev, caps_version, caps_json, snapshot_key "
        "FROM alloc_credit_gate WHERE account_id = ?",
        (account_id,),
    ).fetchone()
    if row is None:
        return None
    return CreditGateState(
        account_id=account_id,
        stage=str(row[0]),
        debt_owner=str(row[1]) if row[1] is not None else None,
        risk_rev=int(row[2]),
        caps_version=int(row[3]),
        caps=CreditCapabilities.from_json(str(row[4])),
        snapshot_key=str(row[5]) if row[5] is not None else None,
    )


def check_credit_blocks(
    conn: sqlite3.Connection,
    account_id: str,
    *,
    biz_code: str,
    owner: str,
) -> tuple[bool, str | None]:
    """Return ``(True, None)`` if no active ``alloc_credit_block`` blocks ``biz_code`` for ``owner``."""
    owner_scope = f"owner:{owner}"
    for r in conn.execute(
        "SELECT reason, scope_key, blocked_ops FROM alloc_credit_block "
        "WHERE account_id = ? AND (scope_key = '*' OR scope_key = ? OR scope_key GLOB 'order:*' "
        "OR scope_key GLOB 'contract:*')",
        (account_id, owner_scope),
    ):
        reason, scope_key, raw_ops = str(r[0]), str(r[1]), str(r[2])
        try:
            ops = json.loads(raw_ops)
        except Exception:
            ops = ["TRADE"]
        if not isinstance(ops, list):
            ops = ["TRADE"]
        if "TRADE" in ops or biz_code in ops:
            return False, f"credit blocked by {reason}({scope_key}): {ops}"
    return True, None


def load_acknowledged_credit_externals(
    conn: sqlite3.Connection, account_id: str, trading_day: str
) -> tuple[frozenset[str], frozenset[str]]:
    """Load acknowledged pre-enable / post-unblock external ``(order_ids, trade_ids)`` for ``(account_id, day)``."""
    row = conn.execute(
        "SELECT value FROM meta WHERE key = ?",
        (f"credit_ext_ack:{account_id}:{trading_day}",),
    ).fetchone()
    if row is None or not row[0]:
        return frozenset(), frozenset()
    try:
        obj = json.loads(str(row[0]))
    except Exception:
        return frozenset(), frozenset()
    if not isinstance(obj, dict):
        return frozenset(), frozenset()
    oids = frozenset(str(x) for x in (obj.get("order_ids") or []) if isinstance(x, str) and x)
    tids = frozenset(str(x) for x in (obj.get("trade_ids") or []) if isinstance(x, str) and x)
    return oids, tids


def record_acknowledged_credit_externals_in_uow(
    uow: UnitOfWork,
    account_id: str,
    trading_day: str,
    *,
    order_ids: Iterable[str] = (),
    trade_ids: Iterable[str] = (),
) -> tuple[frozenset[str], frozenset[str]]:
    """Idempotently union acknowledged external ``order_ids`` / ``trade_ids`` into ``meta`` inside caller's UoW."""
    key = f"credit_ext_ack:{account_id}:{trading_day}"
    old_o, old_t = load_acknowledged_credit_externals(uow.db.conn, account_id, trading_day)
    new_o = old_o | frozenset(str(x) for x in order_ids if x)
    new_t = old_t | frozenset(str(x) for x in trade_ids if x)
    if new_o or new_t:
        uow.execute(
            "INSERT INTO meta(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, canonical_json({"order_ids": sorted(new_o), "trade_ids": sorted(new_t)})),
        )
    return new_o, new_t


def snapshot_current_external_ids_in_uow(
    uow: UnitOfWork, account_id: str, trading_day: str
) -> tuple[frozenset[str], frozenset[str]]:
    """Snapshot all currently observed same-day external broker order & trade IDs into the acknowledged baseline."""
    ext_oids = [
        str(r[0])
        for r in uow.execute(
            "SELECT broker_order_id FROM broker_orders_external WHERE account_id = ? AND trading_day = ?",
            (account_id, trading_day),
        ).fetchall()
        if r[0]
    ]
    ext_tids = [
        str(r[0])
        for r in uow.execute(
            "SELECT broker_trade_id FROM trades "
            "WHERE account_id = ? AND trading_day = ? AND link_state IN ('EXTERNAL','ORPHAN')",
            (account_id, trading_day),
        ).fetchall()
        if r[0]
    ]
    return record_acknowledged_credit_externals_in_uow(
        uow, account_id, trading_day, order_ids=ext_oids, trade_ids=ext_tids
    )


def record_credit_block_in_uow(
    uow: UnitOfWork,
    *,
    account_id: str,
    reason: str,
    scope_key: str,
    severity: str,
    blocked_ops_json: str,
    evidence_key: str,
    actor: str,
    ts_us: int,
) -> None:
    """Insert an immutable ``alloc_credit_block`` row; ON CONFLICT DO NOTHING never downgrades ``MANUAL``."""
    uow.execute(
        "INSERT INTO alloc_credit_block("
        "account_id, reason, scope_key, severity, blocked_ops, evidence_key, actor, ts_us) "
        "VALUES(?, ?, ?, ?, ?, ?, ?, ?) "
        "ON CONFLICT(account_id, reason, scope_key) DO NOTHING",
        (account_id, reason, scope_key, severity, blocked_ops_json, evidence_key, actor, ts_us),
    )


def _credit_params_sha(params: Mapping[str, Any]) -> str:
    return hashlib.sha256(canonical_json(dict(params)).encode("utf-8")).hexdigest()


def list_credit_blocks(conn: sqlite3.Connection, account_id: str) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT reason, scope_key, severity, blocked_ops, evidence_key, actor, ts_us "
        "FROM alloc_credit_block WHERE account_id = ? ORDER BY ts_us ASC, reason ASC, scope_key ASC",
        (account_id,),
    ).fetchall()
    out: list[dict[str, Any]] = []
    for r in rows:
        try:
            ops = json.loads(str(r[3]))
        except Exception:
            ops = []
        out.append(
            {
                "reason": str(r[0]),
                "scope_key": str(r[1]),
                "severity": str(r[2]),
                "blocked_ops": ops if isinstance(ops, list) else [],
                "evidence_key": str(r[4]),
                "actor": str(r[5]),
                "ts_us": int(r[6]),
            }
        )
    return out


def list_credit_contracts(
    conn: sqlite3.Connection,
    account_id: str,
    *,
    owner: str | None = None,
    include_closed: bool = False,
) -> list[dict[str, Any]]:
    sql = (
        "SELECT contract_key, owner, symbol, open_day, due_day, state, "
        "principal_e4, interest_e4, fee_e4, margin_bp, version, last_fact_id "
        "FROM alloc_fin_contract WHERE account_id = ?"
    )
    args: list[Any] = [account_id]
    if owner is not None:
        sql += " AND owner = ?"
        args.append(owner)
    if not include_closed:
        sql += " AND state <> 'CLOSED'"
    sql += " ORDER BY open_day ASC, contract_key ASC"
    return [
        {
            "contract_key": str(r[0]),
            "owner": str(r[1]) if r[1] is not None else None,
            "symbol": str(r[2]),
            "open_day": str(r[3]) if r[3] is not None else None,
            "due_day": str(r[4]) if r[4] is not None else None,
            "state": str(r[5]),
            "principal_e4": int(r[6]),
            "interest_e4": int(r[7]),
            "fee_e4": int(r[8]),
            "margin_bp": int(r[9]) if r[9] is not None else None,
            "version": int(r[10]),
            "last_fact_id": int(r[11]),
        }
        for r in conn.execute(sql, tuple(args)).fetchall()
    ]


def check_credit_op_blocks(
    conn: sqlite3.Connection,
    account_id: str,
    *,
    op_name: str,
    owner: str | None = None,
) -> tuple[bool, str | None]:
    """Check ``alloc_credit_block`` for an admin/lifecycle operation (UNBLOCK & RESTORE_RESOLVE are never blocked)."""
    if op_name in ("UNBLOCK", "RESTORE_RESOLVE"):
        return True, None
    owner_scope = f"owner:{owner}" if owner is not None else None
    for r in conn.execute(
        "SELECT reason, scope_key, blocked_ops FROM alloc_credit_block WHERE account_id = ?",
        (account_id,),
    ):
        reason, scope_key, raw_ops = str(r[0]), str(r[1]), str(r[2])
        if scope_key != "*" and scope_key != owner_scope and not scope_key.startswith(("order:", "contract:")):
            continue
        try:
            ops = json.loads(raw_ops)
        except Exception:
            ops = []
        if isinstance(ops, list) and op_name in ops:
            return False, f"credit op {op_name} blocked by {reason}({scope_key})"
    return True, None


def verify_credit_cash_out_cover(
    conn: sqlite3.Connection,
    *,
    account_id: str,
    owner: str,
    cash_out_e4: int,
    op_name: str = "TRANSFER_OUT",
    active_orders: Sequence[Order] = (),
    schedule: FeeSchedule | None = None,
    margin_bp_default: int = 10_000,
    buffer_e4: int = 0,
) -> None:
    """Enforce §9 post-transfer ``cover_i >= 0``, block check, and ORDER-lock exclusion for shared CREDIT."""
    blk_ok, blk_msg = check_credit_op_blocks(conn, account_id, op_name=op_name, owner=owner)
    if not blk_ok:
        raise GatewayError(E_ALLOC_FROZEN, blk_msg or f"credit {op_name} blocked")

    lk = conn.execute(
        "SELECT kind, holder_order_uid FROM alloc_credit_lock WHERE account_id = ?",
        (account_id,),
    ).fetchone()
    if lk is not None and str(lk[0]) == "ORDER":
        raise GatewayError(
            E_CONFLICT,
            f"cannot execute {op_name} while ORDER credit lock is held (order={lk[1]})",
            data={"reason": "credit_lock_held", "holder_order_uid": lk[1]},
        )

    if cash_out_e4 <= 0:
        return

    own_row = conn.execute(
        "SELECT cash_e4 FROM alloc_owners WHERE account_id = ? AND owner = ?",
        (account_id, owner),
    ).fetchone()
    if own_row is None:
        raise GatewayError(E_NOT_FOUND, f"owner {owner} not found on {account_id}")
    own_cash = int(own_row[0])

    contract_needs = [
        contract_need_e4(int(r[0]), int(r[1]), int(r[2]), int(r[3]))
        for r in conn.execute(
            "SELECT principal_e4, interest_e4, fee_e4, COALESCE(margin_bp, ?) "
            "FROM alloc_fin_contract WHERE account_id = ? AND owner = ? AND state <> 'CLOSED'",
            (margin_bp_default, account_id, owner),
        )
    ]
    res_cash = 0
    order_27_needs: list[int] = []
    if schedule is not None:
        for o in active_orders:
            if o.account_id != account_id or o.strategy_id != owner or o.credit_phase not in ("WAIT", "PARTIAL"):
                continue
            fm, mb = parse_credit_terms(o.credit_terms_json)
            r5 = credit_order_reserve(
                o,
                schedule,
                fee_mode=fm,
                margin_bp=mb,
                credit_phase=o.credit_phase,
                proved_debit_e4=o.proved_debit_e4,
                proved_not_exec_e4=o.proved_not_exec_e4,
                proved_financed_e4=o.proved_financed_e4,
            )
            res_cash = checked_add_i64(res_cash, r5.cash_e4)
            if o.biz is OrderBiz.MARGIN_BUY and r5.margin_e4 > 0:
                order_27_needs.append(r5.margin_e4)

    cover_after = owner_cover_e4(
        cash_e4=own_cash - cash_out_e4,
        reserved_cash_e4=res_cash,
        contract_needs_e4=contract_needs,
        order_needs_e4=order_27_needs,
        buffer_e4=buffer_e4,
    )
    if cover_after < 0:
        raise GatewayError(
            E_ALLOC_CASH,
            f"shared CREDIT {op_name} breaches owner margin cover: cover_after={cover_after} < 0",
            data={"owner": owner, "cover_after_e4": cover_after},
        )


def _candidate_order_from_norm(norm: NormalizedOrder, *, credit_terms_json: str) -> Order:
    from qmt_gateway.domain.enums import CancelState, OrderState

    return Order(
        order_uid=0,
        strategy_id=norm.strategy_id,
        client_order_id=norm.client_order_id,
        account_id=norm.account_id,
        account_type=norm.account_type,
        trading_day="",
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
        ref_price_e4=norm.price_e4 if norm.price_e4 > 0 else 0,
        notional_e4=norm.amount_e4 or (norm.price_e4 * norm.qty),
        broker_tag="",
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
        req_fingerprint="",
        agent_id="",
        agent_instance_id=None,
        link_epoch=None,
        agent_req_id=None,
        last_obs_gen=0,
        last_obs_aseq=0,
        last_obs_qseq=0,
        ack_seq=None,
        tags=None,
        created_us=0,
        sent_us=None,
        dispatched_us=None,
        broker_ack_us=None,
        updated_us=0,
        terminal_us=None,
        version=0,
        credit_terms_json=credit_terms_json,
        credit_phase="WAIT",
    )


def _due_cutoff_day(today: str, due_warn_days: int) -> str:
    if len(today) == 8 and today.isdigit():
        d = date(int(today[0:4]), int(today[4:6]), int(today[6:8])) + timedelta(days=max(0, due_warn_days))
        return d.strftime("%Y%m%d")
    return today


def check_credit_admission(
    conn: sqlite3.Connection,
    *,
    account_id: str,
    norm: NormalizedOrder,
    snap_result: CreditSnapshotResult | None,
    active_orders: Sequence[Order],
    schedule: FeeSchedule,
    now_us: int,
    today: str,
    px_marks_e4: Mapping[str, int] | None = None,
    reflected_order_uids: Collection[int] = (),
    debit_reflected_order_uids: Collection[int] = (),
    margin_bp_default: int = 10_000,
    buffer_e4: int = 0,
    block_bp: int = 15_000,
    emergency_bp: int = 13_000,
    due_warn_days: int = 7,
    need_due_e4_override: int | None = None,
    phys_total_qty_by_symbol: Mapping[str, int] | None = None,
    allow_debt_biz: bool | None = None,
) -> CreditAdmissionDecision:
    """Full rev5 §2/§5/§7/§13 pre-trade admission gate for shared CREDIT orders.

    Runs BEFORE ``RiskEngine.check``'s ``NON_TRADE`` early return so ``DIRECT_REPAY(32)``
    can NEVER bypass credit admission checks.
    """
    # 1. Whitelist & LIMIT check
    if norm.biz in CREDIT_SHORT_SELL_BIZ:
        return CreditAdmissionDecision(
            ok=False,
            code=E_INVALID_PARAM,
            msg=f"SLO_PRESENT: short-selling biz {norm.biz.value} forbidden on shared CREDIT",
        )
    if norm.biz not in SHARED_CREDIT_WHITELIST_BIZ:
        return CreditAdmissionDecision(
            ok=False,
            code=E_INVALID_PARAM,
            msg=f"biz {norm.biz.value} is not whitelisted on shared CREDIT account",
        )
    if norm.price_type is not PriceType.LIMIT:
        return CreditAdmissionDecision(
            ok=False,
            code=E_INVALID_PARAM,
            msg=f"shared CREDIT accounts require LIMIT price_type, got {norm.price_type.value}",
        )

    # 2. Gate & capability check (credit_enabled + S1_open)
    gate = load_credit_gate(conn, account_id)
    if gate is None or not gate.caps.credit_enabled:
        return CreditAdmissionDecision(
            ok=False,
            code=E_ACCOUNT_NOT_READY,
            msg=f"shared CREDIT disabled on {account_id} (credit_enabled=false)",
        )
    if gate.stage != "S1" or not gate.caps.s1_open(now_us):
        return CreditAdmissionDecision(
            ok=False,
            code=E_ACCOUNT_NOT_READY,
            msg=f"shared CREDIT gate not open for S1 on {account_id} (stage={gate.stage})",
        )

    # Sign-off C2 mandatory boundary (until Batch E3 fact projector lands): hard-reject 27/31/32
    eff_allow_debt = CREDIT_FACT_PROJECTOR_READY if allow_debt_biz is None else allow_debt_biz
    if norm.biz.value in CREDIT_LOCK_BIZ and not eff_allow_debt:
        return CreditAdmissionDecision(
            ok=False,
            code=E_ACCOUNT_NOT_READY,
            msg=(
                f"CREDIT_FACT_PROJECTOR_MISSING: {norm.biz.value} is disabled until Batch E3 "
                "fact projector lands"
            ),
        )

    # SA-3: enforce test_mode single-order notional ceiling whenever test_mode is active
    if gate.caps.test_mode is not None:
        ord_notional = norm.amount_e4 if norm.amount_e4 is not None else checked_mul_i64(norm.price_e4, norm.qty)
        if ord_notional > gate.caps.test_mode.max_order_notional_e4:
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_CASH,
                msg=(
                    f"test_mode_limit: order notional {ord_notional} exceeds "
                    f"test_mode.max_order_notional_e4={gate.caps.test_mode.max_order_notional_e4}"
                ),
            )

    biz_code = CREDIT_BIZ_CODES[norm.biz]

    # 3. Active alloc_credit_block check
    blk_ok, blk_msg = check_credit_blocks(conn, account_id, biz_code=biz_code, owner=norm.strategy_id)
    if not blk_ok:
        return CreditAdmissionDecision(ok=False, code=E_ALLOC_FROZEN, msg=blk_msg)

    # 3b. Active alloc_freeze check (preserves HEAD allocation.py:590 freeze enforcement for direct callers)
    if norm.biz is OrderBiz.DIRECT_REPAY:
        frz = conn.execute(
            "SELECT reason, side FROM alloc_freeze WHERE account_id = ? AND symbol = '*' LIMIT 1",
            (account_id,),
        ).fetchone()
        if frz is not None:
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_FROZEN,
                msg=f"allocation frozen for {account_id}/* ({frz[0]}/{frz[1]})",
            )
    else:
        for frz_row in conn.execute(
            "SELECT symbol, reason, side FROM alloc_freeze WHERE account_id = ? AND (symbol = ? OR symbol = '*')",
            (account_id, norm.symbol),
        ):
            fsym, freason, fside = str(frz_row[0]), str(frz_row[1]), str(frz_row[2])
            if fsym == norm.symbol and (fside == "BOTH" or fside == norm.side.value):
                return CreditAdmissionDecision(
                    ok=False,
                    code=E_ALLOC_FROZEN,
                    msg=f"allocation frozen for {account_id}/{norm.symbol} ({freason}/{fside})",
                )
            if fsym == "*" and norm.side is Side.BUY and fside in ("BUY", "BOTH"):
                return CreditAdmissionDecision(
                    ok=False,
                    code=E_ALLOC_FROZEN,
                    msg=f"allocation frozen for {account_id}/* ({freason}/{fside})",
                )

    # 4. Per-biz capability, R15 (34), S1 debt_owner, and single-flight lock check
    if norm.biz is OrderBiz.COLLATERAL_SELL:
        if gate.caps.active_auto_repay_34(now_us) != "NEVER":
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_FROZEN,
                msg="COLLATERAL_SELL(34) requires caps.auto_repay_34=NEVER",
            )
    elif norm.biz is OrderBiz.DIRECT_REPAY:
        if not gate.caps.active_vc7(now_us):
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_FROZEN,
                msg="DIRECT_REPAY(32) requires verified VC-7 repay_cash_encoding",
            )
    elif norm.biz is OrderBiz.SELL_TO_REPAY:
        if not gate.caps.active_vc9(now_us):
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_FROZEN,
                msg="SELL_TO_REPAY(31) requires verified VC-9 repay_sell_order",
            )
    elif norm.biz is OrderBiz.MARGIN_BUY:
        if not gate.caps.active_vc3(now_us) or gate.caps.active_fee_mode(now_us) is None:
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_FROZEN,
                msg="MARGIN_BUY(27) requires verified VC-3 and VC-8 capabilities",
            )

    if norm.biz.value in CREDIT_LOCK_BIZ:
        if gate.debt_owner is None or norm.strategy_id != gate.debt_owner:
            return CreditAdmissionDecision(
                ok=False,
                code=E_FORBIDDEN,
                msg=f"{norm.biz.value} only allowed for S1 debt_owner={gate.debt_owner!r}",
            )
        lk = conn.execute(
            "SELECT kind, holder_order_uid FROM alloc_credit_lock WHERE account_id = ?",
            (account_id,),
        ).fetchone()
        if lk is not None:
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_FROZEN,
                msg=f"credit single-flight lock held on {account_id} (kind={lk[0]}, order={lk[1]})",
            )

    # 5. Snapshot VALID check
    if snap_result is None or not snap_result.ready or snap_result.snapshot is None:
        reason = (
            ",".join(snap_result.reasons)
            if snap_result is not None and snap_result.reasons
            else "snapshot_missing"
        )
        return CreditAdmissionDecision(
            ok=False,
            code=E_ACCOUNT_NOT_READY,
            msg=f"valid CreditSnapshot required on {account_id} ({reason})",
        )
    snap = snap_result.snapshot
    if snap.asset.total_asset_e4 is None or snap.asset.total_debt_e4 is None or snap.asset.available_cash_e4 is None:
        return CreditAdmissionDecision(
            ok=False,
            code=E_ACCOUNT_NOT_READY,
            msg=f"CreditSnapshot asset fields incomplete on {account_id}",
        )
    px_marks = px_marks_e4 if px_marks_e4 is not None else {}
    phys_totals = phys_total_qty_by_symbol if phys_total_qty_by_symbol is not None else {}

    # 6. Load owner ledger, positions, open contracts, and unsettled 31 P_o check
    own_row = conn.execute(
        "SELECT state, trade_suspended, cash_e4, fin_limit_e4 FROM alloc_owners WHERE account_id = ? AND owner = ?",
        (account_id, norm.strategy_id),
    ).fetchone()
    if own_row is None or str(own_row[0]) != "ACTIVE" or int(own_row[1]) != 0:
        return CreditAdmissionDecision(
            ok=False,
            code=E_FORBIDDEN,
            msg=f"owner {norm.strategy_id} not active on shared CREDIT account {account_id}",
        )
    own_cash = int(own_row[2])
    own_limit = int(own_row[3])

    sellable_by_sym: dict[str, int] = {
        str(r[0]): int(r[1])
        for r in conn.execute(
            "SELECT symbol, sellable_qty FROM alloc_pos WHERE account_id = ? AND owner = ?",
            (account_id, norm.strategy_id),
        )
    }

    open_contracts: list[tuple[int, int, int, int, str | None]] = []
    for r in conn.execute(
        "SELECT principal_e4, interest_e4, fee_e4, COALESCE(margin_bp, ?), due_day "
        "FROM alloc_fin_contract WHERE account_id = ? AND owner = ? AND state <> 'CLOSED'",
        (margin_bp_default, account_id, norm.strategy_id),
    ):
        open_contracts.append((int(r[0]), int(r[1]), int(r[2]), int(r[3]), str(r[4]) if r[4] is not None else None))

    # Reject if any unsettled 31 for this owner has P_o < 0
    for r in conn.execute(
        "SELECT o.order_uid, COALESCE(p.net_generated_e4, 0), "
        "COALESCE((SELECT SUM(l.pending_delta_e4) FROM alloc_credit_leg l WHERE l.order_uid = o.order_uid), 0) "
        "FROM orders o LEFT JOIN alloc_order_posted p ON p.order_uid = o.order_uid "
        "WHERE o.account_id = ? AND o.strategy_id = ? AND o.biz = 'SELL_TO_REPAY' "
        "AND o.credit_phase IN ('WAIT','PARTIAL')",
        (account_id, norm.strategy_id),
    ):
        if int(r[1]) + int(r[2]) < 0:
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_FROZEN,
                msg=f"unsettled SELL_TO_REPAY order {r[0]} has negative P_o",
            )

    # 7. Aggregate existing active orders (owner 5D reserves & account 5 consumptions)
    owner_res_cash = 0
    owner_res_limit = 0
    owner_res_sell: dict[str, int] = {}
    owner_order_27_needs: list[int] = []
    owner_sum_h = 0

    acct_used_buy_power = 0
    acct_used_repay_cash = 0
    acct_used_margin = 0
    acct_used_fin_quota = 0
    acct_used_sell: dict[str, int] = {}

    a_before: int = snap.asset.total_asset_e4
    l_before: int = snap.asset.total_debt_e4
    zero_debt_verified = l_before == 0 and len(snap.debts) == 0

    cash_flow_atomic = gate.caps.active_cash_flow_atomic(now_us)

    for o in active_orders:
        if o.account_id != account_id or o.credit_phase not in ("WAIT", "PARTIAL"):
            continue
        o_fm, o_mb = parse_credit_terms(o.credit_terms_json)
        o_px = px_marks.get(o.symbol, o.price_e4) if o.symbol else 0
        o_reflected = o.order_uid in reflected_order_uids
        o_debit_reflected = cash_flow_atomic and (o.order_uid in debit_reflected_order_uids)

        if o.strategy_id == norm.strategy_id:
            r5 = credit_order_reserve(
                o,
                schedule,
                fee_mode=o_fm,
                margin_bp=o_mb,
                credit_phase=o.credit_phase,
                proved_debit_e4=o.proved_debit_e4,
                proved_not_exec_e4=o.proved_not_exec_e4,
                proved_financed_e4=o.proved_financed_e4,
            )
            owner_res_cash = checked_add_i64(owner_res_cash, r5.cash_e4)
            owner_res_limit = checked_add_i64(owner_res_limit, r5.limit_e4)
            if r5.sell_qty > 0 and o.symbol:
                owner_res_sell[o.symbol] = owner_res_sell.get(o.symbol, 0) + r5.sell_qty
            if o.biz is OrderBiz.MARGIN_BUY:
                m_o = compute_credit_order_metrics(o, schedule, fee_mode=o_fm, proved_financed_e4=o.proved_financed_e4)
                owner_sum_h = checked_add_i64(owner_sum_h, m_o.h_e4)
                if r5.margin_e4 > 0:
                    owner_order_27_needs.append(r5.margin_e4)

        cons = credit_order_consumption(
            o,
            schedule,
            fee_mode=o_fm,
            margin_bp=o_mb,
            px_mark_e4=o_px,
            reflected=o_reflected,
            debit_reflected=o_debit_reflected,
            proved_debit_e4=o.proved_debit_e4,
            proved_not_exec_e4=o.proved_not_exec_e4,
            proved_financed_e4=o.proved_financed_e4,
        )
        acct_used_buy_power = checked_add_i64(acct_used_buy_power, cons.buy_power_e4)
        acct_used_repay_cash = checked_add_i64(acct_used_repay_cash, cons.repay_cash_e4)
        acct_used_margin = checked_add_i64(acct_used_margin, cons.margin_e4)
        acct_used_fin_quota = checked_add_i64(acct_used_fin_quota, cons.fin_quota_e4)
        if cons.sell_qty > 0 and o.symbol:
            acct_used_sell[o.symbol] = acct_used_sell.get(o.symbol, 0) + cons.sell_qty

        a_before, l_before = apply_adverse_projection(
            a_before,
            l_before,
            o,
            schedule,
            fee_mode=o_fm,
            margin_bp=o_mb,
            px_mark_e4=o_px,
            reflected=o_reflected,
            proved_financed_e4=o.proved_financed_e4,
        )

    # 8. live_exit pre-check BEFORE every MARGIN_BUY(27) (§13 R3.7 + R4.2)
    free_cash = own_cash - owner_res_cash
    broker_own_cash = compute_own_cash_e4(snap.asset, gate.caps, now_us=now_us)
    broker_repay_cash: int = snap.asset.available_cash_e4
    headroom_repay_cash = max(0, broker_repay_cash - acct_used_repay_cash)

    if norm.biz is OrderBiz.MARGIN_BUY:
        if need_due_e4_override is not None:
            need_due = max(0, need_due_e4_override)
        else:
            cutoff = _due_cutoff_day(today, due_warn_days)
            need_due = sum(
                pc + iv + fv
                for pc, iv, fv, _mb, dd in open_contracts
                if dd is not None and dd <= cutoff
            )
        vc9_holdings: list[SellableExitHolding] = []
        for sym, s_qty in sellable_by_sym.items():
            if s_qty <= 0:
                continue
            p_pos = snap.positions.get(sym)
            p_avail = p_pos.available_qty if p_pos is not None else 0
            p_tot = phys_totals.get(sym, p_pos.total_qty if p_pos is not None else 0)
            p_floor = px_marks.get(sym, norm.price_e4 if sym == norm.symbol else 0)
            if p_floor <= 0:
                continue
            vc9_holdings.append(
                SellableExitHolding(
                    symbol=sym,
                    sellable_qty=s_qty,
                    reserved_sell_qty=owner_res_sell.get(sym, 0),
                    headroom_sell_qty=max(0, p_avail - acct_used_sell.get(sym, 0)),
                    phys_total_qty=p_tot,
                    p_floor_e4=p_floor,
                )
            )
        if not evaluate_live_exit(
            need_due_e4=need_due,
            vc7_enabled=gate.caps.active_vc7(now_us),
            free_cash_e4=free_cash,
            headroom_repay_cash_e4=headroom_repay_cash,
            vc9_enabled=gate.caps.active_vc9(now_us),
            sellable_holdings=vc9_holdings,
            schedule=schedule,
        ):
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_FROZEN,
                msg=f"NO_REPAY_EXIT: no viable VC-7/VC-9 exit for need_due_e4={need_due}",
                write_block=("NO_REPAY_EXIT", "*", "TRANSIENT", '["27"]'),
            )

    # 9. Candidate order reserve, owner 4D checks (§5.3)
    raw_fm = gate.caps.active_fee_mode(now_us)
    eff_fee_mode: FeeMode = "FINANCED" if raw_fm == "FINANCED" else "CASH"
    eff_margin_bp = margin_bp_default
    terms_json = canonical_json({"fee_mode": eff_fee_mode, "margin_bp": eff_margin_bp})
    cand = _candidate_order_from_norm(norm, credit_terms_json=terms_json)
    cand_px = px_marks.get(norm.symbol, norm.price_e4) if norm.symbol else 0

    new_res = credit_order_reserve(
        cand,
        schedule,
        fee_mode=eff_fee_mode,
        margin_bp=eff_margin_bp,
        credit_phase="WAIT",
    )

    contract_needs = [contract_need_e4(pc, iv, fv, mb) for pc, iv, fv, mb, _dd in open_contracts]
    sum_pc = sum(pc for pc, _iv, _fv, _mb, _dd in open_contracts)
    total_owner_debt = sum(pc + iv + fv for pc, iv, fv, _mb, _dd in open_contracts)

    cover_before = owner_cover_e4(
        cash_e4=own_cash,
        reserved_cash_e4=owner_res_cash,
        contract_needs_e4=contract_needs,
        order_needs_e4=owner_order_27_needs,
        buffer_e4=buffer_e4,
    )
    free_limit = own_limit - sum_pc - owner_sum_h - owner_res_limit
    free_sell = sellable_by_sym.get(norm.symbol, 0) - owner_res_sell.get(norm.symbol, 0)

    if norm.biz is OrderBiz.COLLATERAL_BUY:
        cover_after = cover_before - new_res.cash_e4
        if cover_after < 0:
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_CASH,
                msg=f"owner cover insufficient for COLLATERAL_BUY: cover_after={cover_after} < 0",
            )
    elif norm.biz is OrderBiz.MARGIN_BUY:
        if gate.caps.test_mode is not None:
            non_adopted_pc = non_adopted_outstanding_principal_e4(conn, account_id, norm.strategy_id)
            new_exposure = checked_add_i64(checked_add_i64(non_adopted_pc, owner_sum_h), new_res.limit_e4)
            if new_exposure > gate.caps.test_mode.max_fin_limit_e4:
                return CreditAdmissionDecision(
                    ok=False,
                    code=E_ALLOC_CASH,
                    msg=(
                        f"test_mode_limit: incremental financing exposure {new_exposure} exceeds "
                        f"test_mode.max_fin_limit_e4={gate.caps.test_mode.max_fin_limit_e4}"
                    ),
                )
        if new_res.limit_e4 > free_limit:
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_CASH,
                msg=f"owner free_limit insufficient for MARGIN_BUY: need={new_res.limit_e4} > free={free_limit}",
            )
        cover_after = cover_before - new_res.cash_e4 - new_res.margin_e4
        if cover_after < 0:
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_CASH,
                msg=f"owner cover insufficient for MARGIN_BUY: cover_after={cover_after} < 0",
            )
    elif norm.biz is OrderBiz.COLLATERAL_SELL:
        if norm.qty > free_sell:
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_QTY,
                msg=f"owner free_sell insufficient for COLLATERAL_SELL: qty={norm.qty} > free={free_sell}",
            )
        if new_res.cash_e4 > free_cash:
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_CASH,
                msg=f"owner free_cash insufficient for COLLATERAL_SELL fee_gap={new_res.cash_e4} > {free_cash}",
            )
    elif norm.biz is OrderBiz.SELL_TO_REPAY:
        if total_owner_debt <= 0:
            return CreditAdmissionDecision(
                ok=False,
                code=E_INVALID_PARAM,
                msg="SELL_TO_REPAY requires positive owner debt (Pc+I+F > 0)",
            )
        if norm.qty > free_sell:
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_QTY,
                msg=f"owner free_sell insufficient for SELL_TO_REPAY: qty={norm.qty} > free={free_sell}",
            )
        if new_res.cash_e4 > free_cash:
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_CASH,
                msg=f"owner free_cash insufficient for SELL_TO_REPAY fee_gap={new_res.cash_e4} > {free_cash}",
            )
    elif norm.biz is OrderBiz.DIRECT_REPAY:
        amt = norm.amount_e4 or 0
        if amt <= 0 or amt > total_owner_debt:
            return CreditAdmissionDecision(
                ok=False,
                code=E_INVALID_PARAM,
                msg=f"DIRECT_REPAY amount_e4={amt} must be in (0, owner_debt={total_owner_debt}]",
            )
        if amt > free_cash:
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_CASH,
                msg=f"owner free_cash insufficient for DIRECT_REPAY: amount={amt} > free={free_cash}",
            )
        contract_pairs = [(pc + iv + fv, mb) for pc, iv, fv, mb, _dd in open_contracts if pc + iv + fv > 0]
        relief = relief_lb_e4(amt, contract_pairs)
        cover_after = cover_before - amt + relief
        if cover_after < 0 and cover_after < cover_before:
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_CASH,
                msg=f"DIRECT_REPAY worsens negative cover: before={cover_before}, after={cover_after}",
            )

    # 10. Account 5 headroom checks (§5.4)
    new_cons = credit_order_consumption(
        cand,
        schedule,
        fee_mode=eff_fee_mode,
        margin_bp=eff_margin_bp,
        px_mark_e4=cand_px,
        reflected=False,
        debit_reflected=False,
    )
    if new_cons.buy_power_e4 > 0:
        if broker_own_cash is None or acct_used_buy_power + new_cons.buy_power_e4 > broker_own_cash:
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_CASH,
                msg=(
                    f"account buy_power headroom exceeded: "
                    f"used={acct_used_buy_power}+need={new_cons.buy_power_e4} > broker={broker_own_cash}"
                ),
            )
    if new_cons.repay_cash_e4 > 0:
        if acct_used_repay_cash + new_cons.repay_cash_e4 > broker_repay_cash:
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_CASH,
                msg=(
                    f"account repay_cash headroom exceeded: "
                    f"used={acct_used_repay_cash}+need={new_cons.repay_cash_e4} > broker={broker_repay_cash}"
                ),
            )
    if new_cons.margin_e4 > 0:
        broker_margin = snap.asset.available_margin_e4
        if broker_margin is None or acct_used_margin + new_cons.margin_e4 > broker_margin:
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_CASH,
                msg=(
                    f"account margin headroom exceeded: "
                    f"used={acct_used_margin}+need={new_cons.margin_e4} > broker={broker_margin}"
                ),
            )
    if new_cons.fin_quota_e4 > 0:
        broker_quota = snap.asset.fin_quota_available_e4
        if broker_quota is None or acct_used_fin_quota + new_cons.fin_quota_e4 > broker_quota:
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_CASH,
                msg=(
                    f"account fin_quota headroom exceeded: "
                    f"used={acct_used_fin_quota}+need={new_cons.fin_quota_e4} > broker={broker_quota}"
                ),
            )
    if new_cons.sell_qty > 0 and norm.symbol:
        p_pos = snap.positions.get(norm.symbol)
        p_avail = p_pos.available_qty if p_pos is not None else 0
        used_s = acct_used_sell.get(norm.symbol, 0)
        if used_s + new_cons.sell_qty > p_avail:
            return CreditAdmissionDecision(
                ok=False,
                code=E_ALLOC_QTY,
                msg=(
                    f"account sell headroom exceeded for {norm.symbol}: "
                    f"used={used_s}+need={new_cons.sell_qty} > broker_avail={p_avail}"
                ),
            )

    # 11. 4-line maintenance ratio gate (§5.5)
    if norm.biz is OrderBiz.SELL_TO_REPAY:
        a_after, l_after = apply_own_effect_31(
            a_before, l_before, cand, schedule, px_mark_e4=cand_px, reflected=False
        )
    elif norm.biz is OrderBiz.DIRECT_REPAY:
        a_after, l_after = apply_own_effect_32(a_before, l_before, norm.amount_e4 or 0)
    else:
        a_after, l_after = apply_adverse_projection(
            a_before,
            l_before,
            cand,
            schedule,
            fee_mode=eff_fee_mode,
            margin_bp=eff_margin_bp,
            px_mark_e4=cand_px,
            reflected=False,
        )

    maint_ok, maint_reason, _bp_before, _bp_after = evaluate_maint_gate(
        biz=norm.biz.value,
        before_asset_e4=a_before,
        before_debt_e4=l_before,
        after_asset_e4=a_after,
        after_debt_e4=l_after,
        emergency_bp=emergency_bp,
        block_bp=block_bp,
        zero_debt_verified=zero_debt_verified,
    )
    if not maint_ok:
        return CreditAdmissionDecision(
            ok=False,
            code=E_RISK_MARGIN_RATIO,
            msg=f"credit maintenance ratio gate rejected {norm.biz.value}: {maint_reason}",
        )

    return CreditAdmissionDecision(
        ok=True,
        credit_terms_json=terms_json,
        risk_rev=gate.risk_rev,
        snapshot_key=gate.snapshot_key,
    )


def rollover_credit_account_day_in_uow(
    uow: UnitOfWork,
    *,
    account_id: str,
    cur_day: str,
    new_day: str,
    snap: Any,
    actor: str,
    ts_us: int,
) -> int:
    """Credit EOD rollover (§6.5 B8.3): verify broker sellable per symbol FIRST, all-or-nothing per symbol.

    For each symbol with locked positions (``total_qty > sellable_qty``):
      ``surplus = broker_available_qty - SUM(max(0, already_sellable_qty))``
      ``to_unlock = SUM(max(0, total_qty - sellable_qty))``
      - If ``to_unlock <= surplus``: unlock ALL owners on that symbol.
      - Else: unlock ZERO owners on that symbol and write ``ROLLOVER_UNCONFIRMED(SELL)`` freeze.
    """
    rows = uow.execute(
        "SELECT owner, symbol, total_qty, sellable_qty FROM alloc_pos "
        "WHERE account_id = ? ORDER BY symbol ASC, owner ASC",
        (account_id,),
    ).fetchall()

    by_symbol: dict[str, list[tuple[str, int, int]]] = {}
    for r in rows:
        by_symbol.setdefault(str(r[1]), []).append((str(r[0]), int(r[2]), int(r[3])))

    rolled_rows = 0
    for sym, entries in by_symbol.items():
        claims_sell_before = sum(max(0, s_qty) for _own, _t_qty, s_qty in entries)
        to_unlock = sum(max(0, t_qty - s_qty) for _own, t_qty, s_qty in entries)
        p_phys = snap.positions.get(sym)
        pavail = p_phys.available_qty if p_phys is not None else 0
        surplus = pavail - claims_sell_before

        if to_unlock > 0:
            if to_unlock <= surplus:
                for own, t_qty, s_qty in entries:
                    if s_qty != t_qty:
                        s_delta = t_qty - s_qty
                        uow.execute(
                            "INSERT INTO alloc_journal("
                            "account_id, owner, trading_day, kind, symbol, sellable_delta, actor, note, ts_us) "
                            "VALUES(?, ?, ?, 'ROLLOVER', ?, ?, ?, ?, ?)",
                            (account_id, own, new_day, sym, s_delta, actor, f"{cur_day}->{new_day}", ts_us),
                        )
                        uow.execute(
                            "UPDATE alloc_pos SET sellable_qty = total_qty, updated_us = ? "
                            "WHERE account_id = ? AND owner = ? AND symbol = ?",
                            (ts_us, account_id, own, sym),
                        )
                        uow.execute(
                            "UPDATE alloc_owners SET version = version + 1, updated_us = ? "
                            "WHERE account_id = ? AND owner = ?",
                            (ts_us, account_id, own),
                        )
                        rolled_rows += 1
            else:
                # All-or-nothing per symbol: unlock ZERO owners on this symbol, freeze SELL
                uow.execute(
                    "INSERT OR IGNORE INTO alloc_freeze("
                    "account_id, symbol, reason, side, actor, ts_us) "
                    "VALUES(?, ?, 'ROLLOVER_UNCONFIRMED', 'SELL', ?, ?)",
                    (account_id, sym, actor, ts_us),
                )
        elif claims_sell_before > pavail:
            uow.execute(
                "INSERT OR IGNORE INTO alloc_freeze("
                "account_id, symbol, reason, side, actor, ts_us) "
                "VALUES(?, ?, 'ROLLOVER_UNCONFIRMED', 'SELL', ?, ?)",
                (account_id, sym, actor, ts_us),
            )

    uow.execute(
        "UPDATE alloc_accounts SET account_day = ? WHERE account_id = ?",
        (new_day, account_id),
    )
    return rolled_rows


__all__ = [
    "CREDIT_BIZ_CODES",
    "CREDIT_LOCK_BIZ",
    "CREDIT_SHARED_BIZ",
    "INT64_MAX",
    "INT64_MIN",
    "JS_SAFE_INT_MAX",
    "ZERO_CREDIT_RESERVE",
    "ZERO_DEBT_RATIO_BP",
    "CreditAdmissionDecision",
    "CreditConsumption",
    "CreditFactResult",
    "CreditGateState",
    "CreditLedgerEngine",
    "CreditLegSpec",
    "CreditOrderMetrics",
    "CreditOrderReserve",
    "CreditUnassignedView",
    "FeeMode",
    "SellableExitHolding",
    "apply_adverse_projection",
    "apply_own_effect_31",
    "apply_own_effect_32",
    "calc_maint_ratio_bp",
    "ceil_bp",
    "ceil_div",
    "check_credit_admission",
    "check_credit_blocks",
    "check_credit_op_blocks",
    "check_i64",
    "checked_add_i64",
    "checked_mul_i64",
    "compute_credit_order_metrics",
    "compute_sell_to_repay_fill_legs",
    "contract_need_e4",
    "credit_order_consumption",
    "credit_order_reserve",
    "derive_credit_unassigned",
    "evaluate_live_exit",
    "evaluate_maint_gate",
    "exec_qty_6c",
    "floor_bp",
    "floor_div",
    "is_credit_order_settleable",
    "list_credit_blocks",
    "list_credit_contracts",
    "load_credit_gate",
    "owner_cover_e4",
    "parse_credit_terms",
    "record_credit_block_in_uow",
    "relief_lb_e4",
    "rollover_credit_account_day_in_uow",
    "run_credit_self_audit",
    "safe_js_int",
    "verify_credit_cash_out_cover",
]
