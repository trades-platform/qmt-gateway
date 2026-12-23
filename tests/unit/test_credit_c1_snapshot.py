"""Batch C1 unit & integration tests: CreditAsset.frozen_cash_e4, broker_op_type passthrough,
CreditCapabilities fail-closed defaults, AccountCache debt-degradation fix, CreditSnapshot Q1-Q7,
and external-activity / SLO / forced-liquidation detection hooks.
"""

from __future__ import annotations

from typing import Any

from qmt_agent.methods import m_query_account
from qmt_agent.normalize import (
    filter_open_compacts_with_closed_ids,
    normalize_order,
    normalize_order_error,
    normalize_trade,
)
from qmt_gateway.clock import FakeClock
from qmt_gateway.core.account_cache import AccountCache, broker_account_to_domain
from qmt_gateway.core.credit_snapshot import (
    CreditCapEntry,
    CreditCapabilities,
    CreditDebtEvidence,
    compute_own_cash_e4,
    detect_credit_external_signals,
    validate_credit_snapshot,
)
from qmt_gateway.core.oms import broker_order_dto_to_obs, broker_trade_dto_to_obs
from qmt_gateway.domain.accounts import AccountRef
from qmt_gateway.domain.enums import AccountType
from qmt_gateway.domain.models import CreditAsset, CreditDebt, Position
from qmt_gateway.protocol.dto import BrokerAccountDTO, BrokerOrderDTO, BrokerTradeDTO

CREDIT_ACCT = AccountRef(
    account_id="htsc_credit_01",
    agent_id="htsc-01",
    provider="htsc",
    broker_account_id="8880002",
    account_type=AccountType.CREDIT,
    maintenance_ratio_scale=1.0,
)

STOCK_ACCT = AccountRef(
    account_id="htsc_stock_01",
    agent_id="htsc-01",
    provider="htsc",
    broker_account_id="8880001",
    account_type=AccountType.STOCK,
)


def _verified_caps(
    *,
    now_us: int = 1_796_390_000_000_000,
    cash_formula: str = "available",
    debt_includes_interest: bool = False,
    maint_scale: float = 1.0,
    credit_enabled: bool = True,
) -> CreditCapabilities:
    def _cap(v: Any) -> CreditCapEntry:
        return CreditCapEntry(value=v, evidence_key="vc-test", broker="htsc", valid_until=now_us + 86_400_000_000)

    return CreditCapabilities(
        credit_enabled=credit_enabled,
        caps_version=1,
        cash_formula=_cap(cash_formula),
        cash_flow_atomic=_cap(False),
        asset_trade_atomic=_cap(False),
        maint_scale_verified=_cap(maint_scale),
        maint_zero_debt_sentinel_bp=_cap(0),
        debt_includes_interest=_cap(debt_includes_interest),
        contract_link_key=_cap("compact_id"),
        repay_cash_encoding=_cap("op32"),
        flow_retention_days=_cap(7),
        external_identify=_cap(True),
        exclusive_broker_entry=_cap(True),
        recovery_retention_days=_cap(7),
    )


def _valid_credit_asset(*, frozen_cash_e4: int | None = 50_000_000, fin_debt_e4: int = 100_000_000) -> CreditAsset:
    return CreditAsset(
        account_id=CREDIT_ACCT.account_id,
        account_type="CREDIT",
        total_asset_e4=300_000_000,
        available_cash_e4=150_000_000,
        frozen_cash_e4=frozen_cash_e4,
        market_value_e4=100_000_000,
        net_asset_e4=200_000_000,
        total_debt_e4=fin_debt_e4,
        fin_debt_e4=fin_debt_e4,
        slo_debt_e4=0,
        slo_market_value_e4=0,
        maintenance_ratio_bp=30_000,  # 300.00%
        available_margin_e4=120_000_000,
        fin_quota_available_e4=500_000_000,
        obs_us=1_796_390_000_000_000,
    )


def _valid_fin_debt(
    cid: str = "C-001",
    *,
    remaining_e4: int = 100_000_000,
    interest_e4: int = 500_000,
    compact_type_raw: int = 48,
) -> CreditDebtEvidence:
    return CreditDebtEvidence(
        debt=CreditDebt(
            compact_id=cid,
            kind="FIN",
            symbol="600519.SH",
            orig_amount_e4=remaining_e4,
            repaid_amount_e4=0,
            remaining_amount_e4=remaining_e4,
            total_interest_e4=interest_e4,
            repaid_interest_e4=0,
            interest_e4=interest_e4,
            rate_bp=500,
        ),
        compact_type_raw=compact_type_raw,
        compact_status=48,
    )


# ---- 1. Agent / Protocol / Domain passthrough (frozen_cash_e4, broker_op_type, closed_ids, placeholder) ----


def test_c1_agent_broker_op_type_closed_ids_placeholder_and_frozen_cash() -> None:
    # 1a. broker_op_type passthrough from qmt_agent normalize -> DTO -> OMS obs
    raw_ord = {
        "m_strAccountID": "8880002",
        "m_nAccountType": 3,
        "m_strOrderSysID": "S100",
        "m_strExchangeID": "SH",
        "m_strInstrumentID": "600519",
        "m_nOpType": 27,
        "m_nOrderStatus": 50,
    }
    no = normalize_order(raw_ord)
    assert no["op_type"] == 27 and no["broker_op_type"] == 27
    ord_fields = {k: v for k, v in no.items() if k in BrokerOrderDTO.__struct_fields__}
    ord_obs = broker_order_dto_to_obs(BrokerOrderDTO(**ord_fields))
    assert ord_obs.broker_op_type == 27

    raw_trd = {
        "m_strAccountID": "8880002",
        "m_nAccountType": 3,
        "m_strTradeID": "T100",
        "m_strOrderSysID": "S100",
        "m_strExchangeID": "SH",
        "m_strInstrumentID": "600519",
        "m_dPrice": 100.0,
        "m_nVolume": 100,
        "m_nOpType": 31,
    }
    nt = normalize_trade(raw_trd)
    assert nt["op_type"] == 31 and nt["broker_op_type"] == 31
    trd_fields = {k: v for k, v in nt.items() if k in BrokerTradeDTO.__struct_fields__}
    trd_obs = broker_trade_dto_to_obs(BrokerTradeDTO(**trd_fields))
    assert trd_obs.broker_op_type == 31

    ne = normalize_order_error({"accountID": "8880002", "accountType": 3, "opType": 32}, "rejected")
    assert ne["op_type"] == 32 and ne["broker_op_type"] == 32

    # 1b. filter_open_compacts_with_closed_ids preserves closed compact IDs (§4.2)
    kept, dropped, closed_ids = filter_open_compacts_with_closed_ids([
        {"compact_id": "C-OPEN", "compact_status": 48, "real_compact_balance": 1000.0, "real_compact_vol": 100},
        {"compact_id": "C-DONE-1", "compact_status": 50, "real_compact_balance": 0.0, "real_compact_vol": 0},
        {"compact_id": "C-DONE-2", "compact_status": None, "real_compact_balance": 0.0, "real_compact_vol": 0},
    ])
    assert [r["compact_id"] for r in kept] == ["C-OPEN"]
    assert dropped == 2 and closed_ids == ["C-DONE-1", "C-DONE-2"]

    # 1c. CreditAsset.frozen_cash_e4 preserves value when present and None when absent (never 0!)
    ca_with = broker_account_to_domain(
        CREDIT_ACCT,
        BrokerAccountDTO(broker_account_id="8880002", account_type="CREDIT", available=1000.0, frozen=250.5),
        obs_us=1,
    )
    assert isinstance(ca_with, CreditAsset) and ca_with.frozen_cash_e4 == 2_505_000
    ca_without = broker_account_to_domain(
        CREDIT_ACCT,
        BrokerAccountDTO(broker_account_id="8880002", account_type="CREDIT", available=1000.0, frozen=None),
        obs_us=1,
    )
    assert isinstance(ca_without, CreditAsset) and ca_without.frozen_cash_e4 is None

    # 1d. m_query_account marks empty ACCOUNT as account_placeholder=True and emits debts_closed_ids
    class _StubLink:
        def aseq_head(self) -> int:
            return 7

    class _StubCfg:
        def unique_account_type_for(self, _baid: str) -> str | None:
            return "CREDIT"

    class _StubBackend:
        def __init__(self, acct_rows: list[dict[str, Any]], debt_rows: list[dict[str, Any]]) -> None:
            self._acct_rows = acct_rows
            self._debt_rows = debt_rows

        def get_trade_detail_data(self, _baid: str, _atype: str, kind: str) -> list[dict[str, Any]]:
            return self._acct_rows if kind == "ACCOUNT" else []

        def get_credit_debts(self, _baid: str) -> list[dict[str, Any]]:
            return self._debt_rows

        def credit_debts_source(self) -> str:
            return "get_unclosed_compacts"

    class _StubRt:
        link = _StubLink()
        config = _StubCfg()
        _credit_debt_notes: set[str] = set()

        def __init__(self, backend: Any) -> None:
            self.backend = backend

    out_empty = m_query_account(
        _StubRt(_StubBackend([], [])),
        {"broker_account_id": "8880002", "account_type": "CREDIT", "include_debts": True},
    )
    assert out_empty.get("account_placeholder") is True
    assert out_empty.get("debts_source") == "get_unclosed_compacts"

    out_closed = m_query_account(
        _StubRt(
            _StubBackend(
                [{"m_strAccountID": "8880002", "m_nAccountType": 3, "m_dAvailable": 100.0, "m_dFinDebt": 0.0}],
                [{"m_strCompactId": "C-CLOSED-9", "m_eCompactStatus": 50, "m_dRealCompactBalance": 0.0}],
            )
        ),
        {"broker_account_id": "8880002", "account_type": "CREDIT", "include_debts": True},
    )
    assert "account_placeholder" not in out_closed
    assert out_closed.get("debts_closed_ids") == ["C-CLOSED-9"]


# ---- 2. CreditCapabilities default OFF / fail-closed & expiry ----


def test_c1_capabilities_default_off_fail_closed_and_expiry() -> None:
    now_us = 1_796_390_000_000_000
    default_caps = CreditCapabilities()
    assert default_caps.credit_enabled is False
    assert default_caps.s0_open(now_us) is False
    assert default_caps.s1_open(now_us) is False
    assert compute_own_cash_e4(_valid_credit_asset(), default_caps, now_us=now_us) is None

    # available_plus_frozen requires BOTH available_cash_e4 and frozen_cash_e4
    caps_af = _verified_caps(now_us=now_us, cash_formula="available_plus_frozen")
    assert compute_own_cash_e4(_valid_credit_asset(frozen_cash_e4=50_000_000), caps_af, now_us=now_us) == 200_000_000
    assert compute_own_cash_e4(_valid_credit_asset(frozen_cash_e4=None), caps_af, now_us=now_us) is None
    assert caps_af.s0_open(now_us) is True
    assert caps_af.s1_open(now_us) is True

    # JSON round-trip preserves exact caps; expiry reverts to fail-closed None
    reloaded = CreditCapabilities.from_json(caps_af.to_json())
    assert reloaded == caps_af
    expired_now = now_us + 90_000_000_000
    assert compute_own_cash_e4(_valid_credit_asset(), reloaded, now_us=expired_now) is None
    assert reloaded.s0_open(expired_now) is False

    # String "false" / "true" / 1 MUST NOT coerce credit_enabled to True!
    assert CreditCapabilities.from_json('{"credit_enabled": "false"}').credit_enabled is False
    assert CreditCapabilities.from_json('{"credit_enabled": "true"}').credit_enabled is False
    assert CreditCapabilities.from_json('{"credit_enabled": 1}').credit_enabled is False
    assert CreditCapabilities.from_json('{"credit_enabled": true}').credit_enabled is True


# ---- 3. AccountCache refresh debt-degradation / bad-row / placeholder / mixed-gen protection ----


async def test_c1_account_cache_refresh_blocks_full_snapshot_on_degraded_placeholder_bad_row_and_mixed_gen() -> None:
    clock = FakeClock(now_us=1_796_390_000_000_000)
    cache = AccountCache(clock=clock)
    caps = _verified_caps(now_us=clock.now_us(), debt_includes_interest=False)

    # First establish a VALID full credit snapshot
    good_acc_payload: dict[str, Any] = {
        "account": {
            "broker_account_id": "8880002",
            "account_type": "CREDIT",
            "total_asset": 30000.0,
            "available": 15000.0,
            "frozen": 5000.0,
            "net_asset": 20000.0,
            "total_debt": 10000.0,
            "fin_debt": 10000.0,
            "slo_debt": 0.0,
            "maintenance_ratio": 3.0,
        },
        "debts": [
            {
                "compact_id": "C-1",
                "compact_type": 48,
                "compact_status": 48,
                "symbol": "600519.SH",
                "business_balance": 10000.0,
                "repaid_balance": 0.0,
                "real_compact_balance": 10000.0,
                "real_compact_interest": 50.0,
                "year_rate": 0.05,
            }
        ],
        "debts_source": "get_unclosed_compacts",
    }
    good_pos_payload: dict[str, Any] = {"positions": []}
    cur_acc_payload: dict[str, Any] = good_acc_payload
    cur_epoch = 1

    async def _rpc(_acct: AccountRef, method: str, _params: dict[str, Any]) -> dict[str, Any]:
        if method == "query_account":
            return cur_acc_payload
        return good_pos_payload

    cache.set_rpc_caller(_rpc, link_epoch_lookup=lambda _aid: cur_epoch)
    await cache.refresh(CREDIT_ACCT, link_epoch=1, instance_id="inst-A")
    t_good = cache.full_snapshot_req_start_us(CREDIT_ACCT.account_id)
    assert t_good == clock.now_us()
    # Calling build_credit_snapshot with defaults (no T1/T2 digest, no flow_cutoff_us) MUST fail closed!
    res_default_missing = cache.build_credit_snapshot(
        CREDIT_ACCT, caps=caps, expected_link_epoch=1, expected_instance_id="inst-A"
    )
    assert res_default_missing.status == "BLOCK"
    assert "missing_sandwich_digest" in res_default_missing.reasons
    assert "FLOW_GAP" in res_default_missing.reasons

    res_ok = cache.build_credit_snapshot(
        CREDIT_ACCT,
        caps=caps,
        expected_link_epoch=1,
        expected_instance_id="inst-A",
        t1_digest=("d1",),
        t2_digest=("d1",),
        flow_cutoff_us=t_good,
    )
    assert res_ok.ready is True and res_ok.snapshot is not None
    assert res_ok.snapshot.own_cash_e4 == 150_000_000
    assert res_ok.snapshot.asset.frozen_cash_e4 == 50_000_000
    assert res_ok.snapshot.total_principal_e4 == 100_000_000

    # 3a. Debt degradation MUST NOT advance full_snapshot_req_start_us and MUST mark CreditSnapshot BLOCK!
    clock.advance_ms(2000)
    cur_acc_payload = {**good_acc_payload, "debts": [], "debts_degraded": True}
    await cache.refresh(CREDIT_ACCT, link_epoch=1, instance_id="inst-A")
    assert cache.full_snapshot_req_start_us(CREDIT_ACCT.account_id) == t_good  # unchanged!
    assert cache.debts_snapshot(CREDIT_ACCT) is not None and len(cache.debts_snapshot(CREDIT_ACCT)[0]) == 1  # preserved
    res_deg = cache.build_credit_snapshot(CREDIT_ACCT, caps=caps, expected_link_epoch=1, expected_instance_id="inst-A")
    assert res_deg.status == "BLOCK" and "Q2_debts_degraded" in res_deg.reasons

    # 3b. Bad debt row (Q3) invalidates entire batch & MUST NOT advance full_snapshot_req_start_us!
    clock.advance_ms(2000)
    cur_acc_payload = {**good_acc_payload, "debts": [good_acc_payload["debts"][0], "not-a-dict"]}
    await cache.refresh(CREDIT_ACCT, link_epoch=1, instance_id="inst-A")
    assert cache.full_snapshot_req_start_us(CREDIT_ACCT.account_id) == t_good
    res_bad = cache.build_credit_snapshot(CREDIT_ACCT, caps=caps, expected_link_epoch=1, expected_instance_id="inst-A")
    assert res_bad.status == "BLOCK" and "Q3_bad_contract_row" in res_bad.reasons

    # 3c. Empty ACCOUNT placeholder MUST NOT advance full_snapshot_req_start_us!
    clock.advance_ms(2000)
    cur_acc_payload = {
        "account": {"broker_account_id": "8880002", "account_type": "CREDIT"},
        "account_placeholder": True,
        "debts": [],
    }
    await cache.refresh(CREDIT_ACCT, link_epoch=1, instance_id="inst-A")
    assert cache.full_snapshot_req_start_us(CREDIT_ACCT.account_id) == t_good
    res_ph = cache.build_credit_snapshot(CREDIT_ACCT, caps=caps, expected_link_epoch=1, expected_instance_id="inst-A")
    assert res_ph.status == "BLOCK" and "Q1_placeholder_asset" in res_ph.reasons

    # 3d. Mixed link_epoch between query_account and query_positions MUST NOT advance full_snapshot_req_start_us!
    clock.advance_ms(2000)
    cur_acc_payload = good_acc_payload
    cur_epoch = 2

    async def _mixed_rpc(_acct: AccountRef, method: str, _params: dict[str, Any]) -> dict[str, Any]:
        nonlocal cur_epoch
        if method == "query_account":
            res = cur_acc_payload
            cur_epoch = 3  # link reconnected mid-refresh!
            return res
        return good_pos_payload

    cache.set_rpc_caller(_mixed_rpc, link_epoch_lookup=lambda _aid: cur_epoch)
    await cache.refresh(CREDIT_ACCT, instance_id="inst-A")
    assert cache.full_snapshot_req_start_us(CREDIT_ACCT.account_id) == t_good
    res_mix = cache.build_credit_snapshot(CREDIT_ACCT, caps=caps, expected_link_epoch=3, expected_instance_id="inst-A")
    assert res_mix.status == "BLOCK" and "stale_link_epoch" in res_mix.reasons

    # 3e. STOCK account refresh path remains 100% intact
    async def _stock_rpc(_acct: AccountRef, method: str, _params: dict[str, Any]) -> dict[str, Any]:
        if method == "query_account":
            return {
                "account": {
                    "broker_account_id": "8880001",
                    "account_type": "STOCK",
                    "available": 5000.0,
                    "frozen": 0.0,
                }
            }
        return {"positions": []}

    cache.set_rpc_caller(_stock_rpc, link_epoch_lookup=lambda _aid: 5)
    await cache.refresh(STOCK_ACCT, link_epoch=5)
    ps = cache.build_physical_snapshot(STOCK_ACCT.account_id)
    assert ps is not None and ps.available_cash_e4 == 50_000_000


# ---- 4. Full Q1-Q7 negative matrix & T1!=T2 RETRY vs BLOCK ----


def test_c1_q1_to_q7_negative_matrix_and_sandwich_retry() -> None:
    now_us = 1_796_390_000_000_000
    caps = _verified_caps(now_us=now_us, debt_includes_interest=False, maint_scale=1.0)
    pos_map = {
        "600519.SH": Position(
            account_id=CREDIT_ACCT.account_id,
            symbol="600519.SH",
            total_qty=100,
            available_qty=100,
            obs_us=now_us,
        )
    }
    base_kw: dict[str, Any] = {
        "asset": _valid_credit_asset(),
        "positions": pos_map,
        "debts": [_valid_fin_debt()],
        "debts_source": "get_unclosed_compacts",
        "req_start_us": now_us,
        "t1_digest": ("t1",),
        "t2_digest": ("t1",),
        "t2_us": now_us,
        "flow_cutoff_us": now_us,
        "trading_day": "20261223",
        "expected_trading_day": "20261223",
        "link_epoch": 1,
        "expected_link_epoch": 1,
        "instance_id": "inst-1",
        "expected_instance_id": "inst-1",
        "caps": caps,
        "now_us": now_us,
    }
    assert validate_credit_snapshot(CREDIT_ACCT, **base_kw).ready is True

    # H1 regressions: missing T1/T2 digest, missing flow_cutoff_us, legacy/None debts_source, None compact_type_raw
    r_no_dig = validate_credit_snapshot(CREDIT_ACCT, **{**base_kw, "t1_digest": None, "t2_digest": None})
    assert r_no_dig.status == "BLOCK" and "missing_sandwich_digest" in r_no_dig.reasons

    r_no_cut = validate_credit_snapshot(CREDIT_ACCT, **{**base_kw, "flow_cutoff_us": None})
    assert r_no_cut.status == "BLOCK" and "FLOW_GAP" in r_no_cut.reasons

    r_legacy_rows = validate_credit_snapshot(CREDIT_ACCT, **{**base_kw, "debts_source": "legacy_compact"})
    assert r_legacy_rows.status == "BLOCK" and "Q2_legacy_debt_source" in r_legacy_rows.reasons

    r_none_src = validate_credit_snapshot(CREDIT_ACCT, **{**base_kw, "debts_source": None})
    assert r_none_src.status == "BLOCK" and "Q2_missing_debt_source" in r_none_src.reasons

    none_ct_debt = CreditDebtEvidence(debt=_valid_fin_debt().debt, compact_type_raw=None, compact_status=48)
    r_none_ct = validate_credit_snapshot(CREDIT_ACCT, **{**base_kw, "debts": [none_ct_debt]})
    assert r_none_ct.status == "BLOCK" and "Q4_unknown_compact_type" in r_none_ct.reasons

    # T1 != T2 sandwich mismatch -> RETRY (not BLOCK!)
    r_retry = validate_credit_snapshot(CREDIT_ACCT, **{**base_kw, "t1_digest": ("a",), "t2_digest": ("b",)})
    assert r_retry.status == "RETRY" and not r_retry.ready

    # Flow coverage gap -> BLOCK("FLOW_GAP")
    r_gap = validate_credit_snapshot(CREDIT_ACCT, **{**base_kw, "flow_cutoff_us": now_us - 1, "t2_us": now_us})
    assert r_gap.status == "BLOCK" and "FLOW_GAP" in r_gap.reasons

    # Stale epoch & mixed instance generation
    r_ep = validate_credit_snapshot(CREDIT_ACCT, **{**base_kw, "link_epoch": 1, "expected_link_epoch": 2})
    assert r_ep.status == "BLOCK" and "stale_link_epoch" in r_ep.reasons
    r_inst = validate_credit_snapshot(
        CREDIT_ACCT,
        **{**base_kw, "instance_id": "inst-old", "expected_instance_id": "inst-new"},
    )
    assert r_inst.status == "BLOCK" and "mixed_instance_generation" in r_inst.reasons

    # Q1: wrong maint_scale unit (configured scale mismatch AND suspect bp < 100 / > 1_000_000)
    wrong_scale_acct = AccountRef(
        account_id=CREDIT_ACCT.account_id,
        agent_id="htsc-01",
        provider="htsc",
        broker_account_id="8880002",
        account_type=AccountType.CREDIT,
        maintenance_ratio_scale=0.01,
    )
    r_ms = validate_credit_snapshot(wrong_scale_acct, **base_kw)
    assert r_ms.status == "BLOCK" and "Q1_maint_scale_mismatch" in r_ms.reasons

    bad_unit_asset = CreditAsset(
        **{
            **{f: getattr(_valid_credit_asset(), f) for f in CreditAsset.__struct_fields__},
            "maintenance_ratio_bp": 25,  # 0.25% -> obvious wrong scale (2.5 * 0.01 * 1000)
        }
    )
    r_mu = validate_credit_snapshot(CREDIT_ACCT, **{**base_kw, "asset": bad_unit_asset})
    assert r_mu.status == "BLOCK" and "Q1_maint_ratio_unit_suspect" in r_mu.reasons

    # Q2: contract arithmetic identity mismatch & rate out of range
    bad_id_debt = CreditDebtEvidence(
        debt=CreditDebt(
            compact_id="C-BAD",
            kind="FIN",
            orig_amount_e4=100_000_000,
            repaid_amount_e4=10_000_000,
            remaining_amount_e4=100_000_000,  # 10000 - 1000 != 10000
            rate_bp=15_000,  # 150% out of range
        ),
        compact_type_raw=48,
    )
    r_q2 = validate_credit_snapshot(CREDIT_ACCT, **{**base_kw, "debts": [bad_id_debt]})
    assert r_q2.status == "BLOCK"
    assert "Q2_contract_balance_identity_mismatch" in r_q2.reasons
    assert "Q2_contract_rate_out_of_range" in r_q2.reasons

    # Q4: unknown compact_type & SLO compact / asset presence
    r_unk = validate_credit_snapshot(CREDIT_ACCT, **{**base_kw, "debts": [_valid_fin_debt(compact_type_raw=99)]})
    assert r_unk.status == "BLOCK" and "Q4_unknown_compact_type" in r_unk.reasons

    r_slo = validate_credit_snapshot(CREDIT_ACCT, **{**base_kw, "debts": [_valid_fin_debt(compact_type_raw=49)]})
    assert r_slo.status == "BLOCK" and "Q4_slo_compact_present" in r_slo.reasons
    assert any(s.kind == "SLO_DEBT_PRESENT" for s in r_slo.signals)

    # Q5: VC-4 debt_includes_interest unverified -> fail closed; verified True requires principal + interest + fee
    cap_fields = {f: getattr(caps, f) for f in CreditCapabilities.__dataclass_fields__}
    caps_no_vc4 = CreditCapabilities(**{**cap_fields, "debt_includes_interest": None})
    r_q5_unv = validate_credit_snapshot(CREDIT_ACCT, **{**base_kw, "caps": caps_no_vc4})
    assert r_q5_unv.status == "BLOCK" and "Q5_vc4_debt_includes_interest_unverified" in r_q5_unv.reasons

    caps_inc_int = _verified_caps(now_us=now_us, debt_includes_interest=True)
    # asset.fin_debt_e4=100_000_000 vs principal(100_000_000) + interest(500_000) -> mismatch!
    r_q5_mis = validate_credit_snapshot(CREDIT_ACCT, **{**base_kw, "caps": caps_inc_int})
    assert r_q5_mis.status == "BLOCK" and "Q5_asset_debt_sum_mismatch" in r_q5_mis.reasons
    # Matching principal + interest -> VALID!
    r_q5_ok = validate_credit_snapshot(
        CREDIT_ACCT,
        **{**base_kw, "caps": caps_inc_int, "asset": _valid_credit_asset(fin_debt_e4=100_500_000)},
    )
    assert r_q5_ok.ready is True

    # Q7: contract disappearance without CLOSE/RENEW fact fails even if Agent listed it in closed_compact_ids!
    r_q7 = validate_credit_snapshot(
        CREDIT_ACCT,
        **{
            **base_kw,
            "prev_open_compact_ids": frozenset({"C-001", "C-GONE"}),
            "closed_compact_ids": ("C-GONE",),
            "close_or_renew_fact_ids": frozenset(),
        },
    )
    assert r_q7.status == "BLOCK" and "Q7_unexplained_contract_disappearance" in r_q7.reasons
    assert any(s.kind == "UNEXPLAINED_CONTRACT_DISAPPEARANCE" for s in r_q7.signals)

    # With Gateway CLOSE/RENEW fact recorded -> VALID!
    r_q7_ok = validate_credit_snapshot(
        CREDIT_ACCT,
        **{
            **base_kw,
            "prev_open_compact_ids": frozenset({"C-001", "C-GONE"}),
            "closed_compact_ids": ("C-GONE",),
            "close_or_renew_fact_ids": frozenset({"C-GONE"}),
        },
    )
    assert r_q7_ok.ready is True


# ---- 5. External activity / net-zero debt swap / forced liquidation / SLO signals ----


def test_c1_external_activity_net_zero_swap_forced_liq_and_slo_hooks() -> None:
    signals = detect_credit_external_signals(
        CREDIT_ACCT.account_id,
        orders=[
            BrokerOrderDTO(
                broker_account_id="8880002",
                order_sys_id="S1",
                broker_op_type=28,  # short sell (SLO)
                op_name="融券卖出",
                remark="FOREIGN_TAG",
            ),
            BrokerOrderDTO(
                broker_account_id="8880002",
                order_sys_id="S2",
                broker_op_type=34,
                op_name="强制平仓卖出",
                remark="Q1_GW_TAG",
            ),
        ],
        known_broker_tags=frozenset({"Q1_GW_TAG"}),
        prev_debts=[CreditDebt(compact_id="C-OLD", kind="FIN", remaining_amount_e4=100_000_000)],
        cur_debts=[CreditDebt(compact_id="C-NEW", kind="FIN", remaining_amount_e4=100_000_000)],
    )
    kinds = {s.kind for s in signals}
    assert "SLO_DEBT_PRESENT" in kinds
    assert "EXTERNAL_CREDIT_ACTIVITY" in kinds
    assert "FORCED_LIQUIDATION" in kinds
    assert "NET_ZERO_DEBT_SWAP" in kinds

    # H2 regression 1: empty known_broker_tags + manual op 27 order (blank remark) -> EXTERNAL_CREDIT_ACTIVITY!
    sig_empty_tags = detect_credit_external_signals(
        CREDIT_ACCT.account_id,
        orders=[
            BrokerOrderDTO(broker_account_id="8880002", order_sys_id="S-MAN", broker_op_type=27, remark=""),
        ],
        known_broker_tags=frozenset(),
    )
    assert any(s.kind == "EXTERNAL_CREDIT_ACTIVITY" for s in sig_empty_tags)

    # H2 regression 2: empty known_open_fact_ids + new contract C2 -> EXTERNAL_CREDIT_ACTIVITY!
    sig_empty_facts = detect_credit_external_signals(
        CREDIT_ACCT.account_id,
        prev_debts=[],
        cur_debts=[CreditDebt(compact_id="C2", kind="FIN", remaining_amount_e4=500_000_000)],
        known_open_fact_ids=frozenset(),
    )
    assert any(s.kind == "EXTERNAL_CREDIT_ACTIVITY" for s in sig_empty_facts)

    # H2 regression 3: unequal-amount swap (C1 5万 removed, C3 6万 added without facts) -> EXTERNAL_CREDIT_ACTIVITY!
    sig_unequal = detect_credit_external_signals(
        CREDIT_ACCT.account_id,
        prev_debts=[CreditDebt(compact_id="C1", kind="FIN", remaining_amount_e4=500_000_000)],
        cur_debts=[CreditDebt(compact_id="C3", kind="FIN", remaining_amount_e4=600_000_000)],
    )
    assert {s.kind for s in sig_unequal} == {"EXTERNAL_CREDIT_ACTIVITY"}

    # Attributed Gateway order & attributed contract open/close produce ZERO false positives
    sig_clean = detect_credit_external_signals(
        CREDIT_ACCT.account_id,
        orders=[
            BrokerOrderDTO(broker_account_id="8880002", order_sys_id="S-OK", broker_op_type=27, remark="Q1_GW_TAG"),
        ],
        known_broker_tags=frozenset({"Q1_GW_TAG"}),
        prev_debts=[CreditDebt(compact_id="C1", kind="FIN", remaining_amount_e4=500_000_000)],
        cur_debts=[CreditDebt(compact_id="C2", kind="FIN", remaining_amount_e4=600_000_000)],
        known_open_fact_ids=frozenset({"C2"}),
        known_close_or_renew_ids=frozenset({"C1"}),
    )
    assert sig_clean == ()
