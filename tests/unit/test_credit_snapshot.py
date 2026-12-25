"""Shared-Account v2 read-only CREDIT snapshot & integer sizing unit tests."""

from __future__ import annotations

import pytest

from qmt_gateway.core.credit_snapshot import (
    MAX_SAFE_INT,
    build_credit_read_snapshot,
    calc_maint_ratio_bp,
    compute_credit_capacity_e4,
    compute_credit_delta_l_max,
    has_slo_exposure,
    safe_js_int,
)
from qmt_gateway.domain.models import CreditAsset, CreditDebt


def test_calc_maint_ratio_bp_pure_integer() -> None:
    assert calc_maint_ratio_bp(150_000_000, 100_000_000) == 15_000
    assert calc_maint_ratio_bp(150_000_000, 0) is None
    assert calc_maint_ratio_bp(None, 100_000_000) is None
    assert calc_maint_ratio_bp(150_000_000, None) is None


def test_compute_credit_delta_l_max_and_capacity_vectors() -> None:
    # L=0, A=100w, R=150% -> ΔL_raw = 200w; capped by Q=150w -> 150w
    assert (
        compute_credit_delta_l_max(
            total_asset_e4=10_000_000_000,
            total_debt_e4=0,
            r_min_bp=15_000,
            fin_quota_available_e4=15_000_000_000,
        )
        == 15_000_000_000
    )
    # Exactly at R=150% (A=150, L=100) -> 0
    assert (
        compute_credit_delta_l_max(
            total_asset_e4=150,
            total_debt_e4=100,
            r_min_bp=15_000,
            fin_quota_available_e4=10_000,
        )
        == 0
    )
    # Already below R -> 0
    assert (
        compute_credit_delta_l_max(
            total_asset_e4=140,
            total_debt_e4=100,
            r_min_bp=15_000,
            fin_quota_available_e4=10_000,
        )
        == 0
    )
    # Missing A/L/Q -> 0
    assert (
        compute_credit_delta_l_max(
            total_asset_e4=None, total_debt_e4=0, r_min_bp=15_000, fin_quota_available_e4=100
        )
        == 0
    )
    assert (
        compute_credit_delta_l_max(
            total_asset_e4=100, total_debt_e4=None, r_min_bp=15_000, fin_quota_available_e4=100
        )
        == 0
    )
    assert (
        compute_credit_delta_l_max(
            total_asset_e4=100, total_debt_e4=0, r_min_bp=15_000, fin_quota_available_e4=None
        )
        == 0
    )
    # R <= 10000 -> ValueError
    with pytest.raises(ValueError, match="r_min_bp"):
        compute_credit_delta_l_max(total_asset_e4=100, total_debt_e4=0, r_min_bp=10_000, fin_quota_available_e4=100)

    dl, cap = compute_credit_capacity_e4(
        available_cash_e4=500_000_000,
        total_asset_e4=2_000_000_000,
        total_debt_e4=1_000_000_000,
        r_min_bp=15_000,
        fin_quota_available_e4=5_000_000_000,
    )
    # (200k*10000 - 15000*100k) // 5000 = 100k = 1_000_000_000
    assert dl == 1_000_000_000
    assert cap == 1_500_000_000


def test_build_credit_read_snapshot_and_slo_detection() -> None:
    asset = CreditAsset(
        account_id="acc_c",
        account_type="CREDIT",
        total_asset_e4=3_000_000_000,
        available_cash_e4=500_000_000,
        total_debt_e4=1_000_000_000,
        fin_debt_e4=1_000_000_000,
        slo_debt_e4=0,
        obs_us=10,
    )
    debts = [
        CreditDebt(
            compact_id="K1", kind="FIN", symbol="600519.SH", remaining_amount_e4=600_000_000, interest_e4=10_000
        ),
        CreditDebt(
            compact_id="K2", kind="FIN", symbol="000001.SZ", remaining_amount_e4=400_000_000, interest_e4=5_000
        ),
    ]
    snap = build_credit_read_snapshot("acc_c", asset=asset, debts=debts, obs_us=10, req_start_us=9)
    assert snap.computed_maint_bp == 30_000
    assert snap.has_slo is False
    assert snap.fin_compact_count == 2
    assert snap.fin_principal_sum_e4 == 1_000_000_000
    assert snap.fin_interest_sum_e4 == 15_000

    slo_debts = [*debts, CreditDebt(compact_id="S1", kind="SLO", symbol="600519.SH", remaining_amount_e4=100_000)]
    assert has_slo_exposure(asset, slo_debts) is True
    assert safe_js_int(MAX_SAFE_INT) == MAX_SAFE_INT
    assert safe_js_int(MAX_SAFE_INT + 1) is None


def test_broker_account_to_domain_total_debt_fallback() -> None:
    from qmt_gateway.core.account_cache import broker_account_to_domain
    from qmt_gateway.domain.accounts import AccountRef
    from qmt_gateway.domain.enums import AccountType
    from qmt_gateway.protocol.dto import BrokerAccountDTO

    acct = AccountRef(
        account_id="htsc_credit_01",
        provider="htsc",
        agent_id="htsc-01",
        broker_account_id="8880002",
        account_type=AccountType.CREDIT,
    )

    # HTSC case: dto.total_debt is None, fin_debt populated, slo_debt None -> fin_debt_e4
    a1 = broker_account_to_domain(
        acct,
        BrokerAccountDTO(
            broker_account_id="8880002",
            account_type="CREDIT",
            total_debt=None,
            fin_debt=896374.51,
            slo_debt=None,
        ),
        obs_us=1,
    )
    assert isinstance(a1, CreditAsset)
    assert a1.total_debt_e4 == 8_963_745_100
    assert a1.fin_debt_e4 == 8_963_745_100
    assert a1.slo_debt_e4 is None

    # Primary dto.total_debt wins (including 0.0)
    a2 = broker_account_to_domain(
        acct,
        BrokerAccountDTO(
            broker_account_id="8880002",
            account_type="CREDIT",
            total_debt=0.0,
            fin_debt=896374.51,
            slo_debt=10.0,
        ),
        obs_us=2,
    )
    assert isinstance(a2, CreditAsset)
    assert a2.total_debt_e4 == 0

    # Sum both fin_debt and slo_debt in integer e4 when total_debt is None
    a3 = broker_account_to_domain(
        acct,
        BrokerAccountDTO(
            broker_account_id="8880002",
            account_type="CREDIT",
            total_debt=None,
            fin_debt=896374.51,
            slo_debt=100.25,
        ),
        obs_us=3,
    )
    assert isinstance(a3, CreditAsset)
    assert a3.total_debt_e4 == 8_964_747_600

    # Zero fin_debt stays 0 (not None)
    a4 = broker_account_to_domain(
        acct,
        BrokerAccountDTO(
            broker_account_id="8880002",
            account_type="CREDIT",
            total_debt=None,
            fin_debt=0.0,
            slo_debt=None,
        ),
        obs_us=4,
    )
    assert isinstance(a4, CreditAsset)
    assert a4.total_debt_e4 == 0

    # Both None or non-finite -> total_debt_e4 stays None
    a5 = broker_account_to_domain(
        acct,
        BrokerAccountDTO(
            broker_account_id="8880002",
            account_type="CREDIT",
            total_debt=None,
            fin_debt=None,
            slo_debt=None,
        ),
        obs_us=5,
    )
    assert isinstance(a5, CreditAsset)
    assert a5.total_debt_e4 is None

    a6 = broker_account_to_domain(
        acct,
        BrokerAccountDTO(
            broker_account_id="8880002",
            account_type="CREDIT",
            total_debt=float("nan"),
            fin_debt=float("nan"),
            slo_debt=None,
        ),
        obs_us=6,
    )
    assert isinstance(a6, CreditAsset)
    assert a6.total_debt_e4 is None
