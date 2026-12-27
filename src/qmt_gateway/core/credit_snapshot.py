"""Read-only CREDIT snapshot & integer sizing/monitoring helpers (Shared-Account v2).

Strictly pure read-only helpers:
- Exact integer maintenance ratio ``A * 10000 // L`` (no floats, zero dependence on broker scale quirks);
- Exact integer ΔL_max = min(Q, max(0, (A * 10000 - R_min * L) // (R_min - 10000))) for CREDIT precheck;
- Read-only broker debt / SLO / compact summary for account-level monitoring (never freezes strategies).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from qmt_gateway.domain.models import CreditAsset, CreditDebt

MAX_SAFE_INT: int = (1 << 53) - 1
MIN_R_MIN_BP: int = 11_000
MAX_R_MIN_BP: int = 100_000
DEFAULT_R_MIN_BP: int = 15_000
DEFAULT_WARN_BP: int = 16_000
DEFAULT_DUE_WARN_DAYS: int = 7


def safe_js_int(val: int | None) -> int | None:
    """Return ``val`` when within IEEE-754 safe integer bounds, else ``None``."""
    if val is None or isinstance(val, bool):
        return None
    if -MAX_SAFE_INT <= val <= MAX_SAFE_INT:
        return val
    return None


def calc_maint_ratio_bp(total_asset_e4: int | None, total_debt_e4: int | None) -> int | None:
    """Compute account maintenance ratio in bp (10000 = 100%) using pure integer arithmetic.

    Returns ``None`` when asset/debt is unknown or ``total_debt_e4 <= 0`` (zero debt => unbounded/no ratio limit).
    """
    if total_asset_e4 is None or total_debt_e4 is None or total_debt_e4 <= 0:
        return None
    return (total_asset_e4 * 10_000) // total_debt_e4


def compute_credit_delta_l_max(
    *,
    total_asset_e4: int | None,
    total_debt_e4: int | None,
    r_min_bp: int,
    fin_quota_available_e4: int | None,
) -> int:
    """Compute conservative integer ``ΔL_max`` financeable without dropping below ``r_min_bp``.

    Formula: ``ΔL_raw = max(0, (A * 10000 - R_min * L) // (R_min - 10000))`` capped by ``fin_quota_available_e4``.
    """
    if r_min_bp <= 10_000:
        raise ValueError(f"r_min_bp must be > 10000, got {r_min_bp}")
    if total_asset_e4 is None or total_debt_e4 is None or total_asset_e4 <= 0:
        return 0
    if fin_quota_available_e4 is None or fin_quota_available_e4 <= 0:
        return 0
    num = total_asset_e4 * 10_000 - r_min_bp * total_debt_e4
    if num <= 0:
        return 0
    raw = num // (r_min_bp - 10_000)
    return min(raw, fin_quota_available_e4)


def compute_credit_capacity_e4(
    *,
    available_cash_e4: int | None,
    total_asset_e4: int | None,
    total_debt_e4: int | None,
    r_min_bp: int,
    fin_quota_available_e4: int | None,
) -> tuple[int, int]:
    """Return ``(delta_l_max_e4, total_capacity_e4)`` where ``total_capacity = max(0, C) + ΔL_max``."""
    dl = compute_credit_delta_l_max(
        total_asset_e4=total_asset_e4,
        total_debt_e4=total_debt_e4,
        r_min_bp=r_min_bp,
        fin_quota_available_e4=fin_quota_available_e4,
    )
    cash = max(0, available_cash_e4) if available_cash_e4 is not None else 0
    return dl, cash + dl


def has_slo_exposure(asset: CreditAsset | None, debts: Sequence[CreditDebt] = ()) -> bool:
    """Return True if broker CREDIT asset or unclosed compacts report any SLO exposure (monitoring alert only)."""
    if asset is not None:
        for v in (
            asset.slo_debt_e4,
            asset.slo_market_value_e4,
            asset.slo_interest_e4,
            asset.slo_fee_e4,
        ):
            if v is not None and v != 0:
                return True
    return any(d.kind == "SLO" for d in debts)


@dataclass(frozen=True, slots=True)
class CreditCapacity:
    """Budget capacity of a CREDIT account; every field derives from one broker snapshot."""

    capacity_e4: int | None  # None while any input is unknown
    floor_e4: int | None  # proven lower bound: an unknown quota or cash counts as 0; None without assets and debt
    delta_l_max_e4: int | None
    missing: tuple[str, ...]
    maint_below_r_min: bool


def derive_credit_capacity(credit_snap: CreditReadSnapshot | None, r_min_bp: int) -> CreditCapacity:
    asset = credit_snap.asset if credit_snap is not None else None
    if credit_snap is None or asset is None:
        return CreditCapacity(None, None, None, ("asset",), False)
    missing = tuple(
        name
        for name in ("total_asset_e4", "total_debt_e4", "fin_quota_available_e4", "available_cash_e4")
        if getattr(asset, name) is None
    )
    dl, floor = compute_credit_capacity_e4(
        available_cash_e4=asset.available_cash_e4,
        total_asset_e4=asset.total_asset_e4,
        total_debt_e4=asset.total_debt_e4,
        r_min_bp=r_min_bp,
        fin_quota_available_e4=asset.fin_quota_available_e4,
    )
    balance_known = asset.total_asset_e4 is not None and asset.total_debt_e4 is not None
    maint = credit_snap.computed_maint_bp
    return CreditCapacity(
        capacity_e4=None if missing else floor,
        floor_e4=floor if balance_known else None,
        delta_l_max_e4=dl if balance_known and asset.fin_quota_available_e4 is not None else None,
        missing=missing,
        maint_below_r_min=maint is not None and maint < r_min_bp,
    )


@dataclass(frozen=True, slots=True)
class CreditReadSnapshot:
    """Read-only account-level CREDIT overview derived from ``AccountCache``."""

    account_id: str
    asset: CreditAsset | None
    debts: tuple[CreditDebt, ...]
    obs_us: int
    req_start_us: int
    computed_maint_bp: int | None
    has_slo: bool
    fin_compact_count: int
    fin_principal_sum_e4: int
    fin_interest_sum_e4: int


def build_credit_read_snapshot(
    account_id: str,
    *,
    asset: CreditAsset | None,
    debts: Sequence[CreditDebt] = (),
    obs_us: int = 0,
    req_start_us: int = 0,
) -> CreditReadSnapshot:
    """Build an immutable read-only CREDIT summary from cached broker asset & unclosed compacts."""
    fin_debts = [d for d in debts if d.kind == "FIN"]
    p_sum = sum(d.remaining_amount_e4 for d in fin_debts if d.remaining_amount_e4 is not None)
    i_sum = sum(d.interest_e4 for d in fin_debts if d.interest_e4 is not None)
    comp_bp = (
        calc_maint_ratio_bp(asset.total_asset_e4, asset.total_debt_e4)
        if asset is not None
        else None
    )
    return CreditReadSnapshot(
        account_id=account_id,
        asset=asset,
        debts=tuple(debts),
        obs_us=obs_us,
        req_start_us=req_start_us,
        computed_maint_bp=comp_bp,
        has_slo=has_slo_exposure(asset, debts),
        fin_compact_count=len(fin_debts),
        fin_principal_sum_e4=p_sum,
        fin_interest_sum_e4=i_sum,
    )
