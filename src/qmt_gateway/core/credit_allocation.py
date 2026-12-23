"""Deterministic int64 CREDIT shared-account formulas, fact projection, and 8-check self-audit (R7.5-C rev5, C2).

Pure functions reuse ``domain/models.py`` (``fee_est_e4``, ``order_eff_qty``, ``order_eff_amount_e4``,
``order_price_gap``, ``order_open_qty``) with checked wide intermediates (no float arithmetic, INV-13).
Feature-gated behind ``CreditCapabilities.credit_enabled`` (default OFF); never modifies STOCK or
exclusive CREDIT behavior.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
import json
import sqlite3
from typing import Any, Literal

from qmt_gateway.constants import E_CONFLICT, E_INVALID_PARAM
from qmt_gateway.core.strategy_registry import FeeSchedule, canonical_json
from qmt_gateway.domain.enums import OrderBiz, Side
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

    after_zero_ok = zero_debt_verified and after_debt_e4 == 0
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
        settle_order: bool = False,
        actor: str = "system",
        ts_us: int = 0,
    ) -> CreditFactResult:
        """Insert fact idempotently (same key+payload -> replay; same key+diff payload -> EXTERNAL conflict + block),
        apply contract/owner/order projections, and append legs inside caller's ``UnitOfWork``."""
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

        if close_contract_key is not None:
            row = uow.execute(
                "SELECT principal_e4, interest_e4, fee_e4 FROM alloc_fin_contract "
                "WHERE account_id = ? AND contract_key = ?",
                (account_id, close_contract_key),
            ).fetchone()
            if row is None:
                raise GatewayError(E_CONFLICT, f"contract {close_contract_key} not found on {account_id}")
            if int(row[0]) == 0 and int(row[1]) == 0 and int(row[2]) == 0:
                uow.execute(
                    "UPDATE alloc_fin_contract SET state = 'CLOSED', version = version + 1, last_fact_id = ? "
                    "WHERE account_id = ? AND contract_key = ?",
                    (fact_id, account_id, close_contract_key),
                )
            else:
                uow.execute(
                    "UPDATE alloc_fin_contract SET state = 'DISPUTED', version = version + 1, last_fact_id = ? "
                    "WHERE account_id = ? AND contract_key = ?",
                    (fact_id, account_id, close_contract_key),
                )
                uow.execute(
                    "INSERT OR IGNORE INTO alloc_credit_block("
                    "account_id, reason, scope_key, severity, blocked_ops, evidence_key, actor, ts_us) "
                    "VALUES(?, 'CONTRACT_DISPUTED', ?, 'MANUAL', '[\"TRADE\"]', ?, ?, ?)",
                    (account_id, f"contract:{close_contract_key}", f"fact:{fact_id}", actor, ts_us),
                )

        if settle_order and order_uid is not None:
            uow.execute(
                "UPDATE orders SET credit_phase = 'SETTLED', settle_fact_id = ? "
                "WHERE order_uid = ? AND account_id = ?",
                (fact_id, order_uid, account_id),
            )

        return CreditFactResult(fact_id=fact_id, replayed=False, conflict=False, legs_written=len(legs))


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


__all__ = [
    "CREDIT_LOCK_BIZ",
    "CREDIT_SHARED_BIZ",
    "INT64_MAX",
    "INT64_MIN",
    "JS_SAFE_INT_MAX",
    "ZERO_CREDIT_RESERVE",
    "ZERO_DEBT_RATIO_BP",
    "CreditConsumption",
    "CreditFactResult",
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
    "owner_cover_e4",
    "relief_lb_e4",
    "run_credit_self_audit",
    "safe_js_int",
]
