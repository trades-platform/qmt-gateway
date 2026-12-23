"""Batch C2 unit tests: rev5 §16 golden vectors, randomized fee_gap & relief_lb lemmas,
CreditLedgerEngine fact dedup/projection, UNASSIGNED derivation, and 8-check self-audit.
"""

from __future__ import annotations

import json
from pathlib import Path
import random

import pytest

from qmt_gateway.core.allocation import AllocationEngine
from qmt_gateway.core.credit_allocation import (
    INT64_MAX,
    JS_SAFE_INT_MAX,
    CreditLedgerEngine,
    CreditLegSpec,
    SellableExitHolding,
    apply_adverse_projection,
    apply_own_effect_31,
    apply_own_effect_32,
    calc_maint_ratio_bp,
    ceil_bp,
    checked_mul_i64,
    compute_credit_order_metrics,
    compute_sell_to_repay_fill_legs,
    credit_order_consumption,
    credit_order_reserve,
    derive_credit_unassigned,
    evaluate_live_exit,
    evaluate_maint_gate,
    exec_qty_6c,
    is_credit_order_settleable,
    owner_cover_e4,
    relief_lb_e4,
    run_credit_self_audit,
    safe_js_int,
)
from qmt_gateway.core.strategy_registry import FeeSchedule
from qmt_gateway.domain.enums import (
    AccountType,
    CancelState,
    OrderBiz,
    OrderState,
    PriceType,
    RiskClass,
    Side,
    StateSource,
)
from qmt_gateway.domain.models import Order, fee_est_e4
from qmt_gateway.storage.db import Database, UnitOfWork
from qmt_gateway.storage.migrate import migrate
from qmt_gateway.storage.repos import GatewayRepo

VECTORS_PATH = (
    Path(__file__).resolve().parent.parent / "fixtures" / "wire_golden" / "allocation" / "credit_vectors.json"
)


def _mk_order(
    *,
    uid: int = 1,
    biz: OrderBiz = OrderBiz.MARGIN_BUY,
    side: Side = Side.BUY,
    qty: int = 100,
    price_e4: int = 100_000,
    amount_e4: int | None = None,
    state: OrderState = OrderState.ACCEPTED,
    filled_qty: int = 0,
    filled_amount_e4: int = 0,
    status_filled_qty: int = 0,
    status_filled_amount_e4: int = 0,
    trade_qty_sum: int = 0,
    trade_amount_sum_e4: int = 0,
    unpriced_qty: int = 0,
    unproven_qty: int = 0,
) -> Order:
    risk_cls = (
        RiskClass.OPEN_LONG
        if side is Side.BUY
        else (RiskClass.REDUCE if side is Side.SELL else RiskClass.NON_TRADE)
    )
    return Order(
        order_uid=uid,
        strategy_id="sx",
        client_order_id=f"cid-{uid}",
        account_id="acc_c",
        account_type=AccountType.CREDIT,
        trading_day="20261223",
        exchange="SH",
        symbol="600519.SH",
        biz=biz,
        risk_class=risk_cls,
        side=side,
        price_type=PriceType.LIMIT,
        price_e4=price_e4,
        protect_price_e4=None,
        qty=qty,
        amount_e4=amount_e4,
        op_type=27,
        order_type=1101,
        pr_type=5,
        ref_price_e4=price_e4,
        notional_e4=price_e4 * qty,
        broker_tag=f"Q-{uid}",
        broker_order_id=None,
        state=state,
        state_source=StateSource.BROKER,
        broker_status=None,
        filled_qty=filled_qty,
        filled_amount_e4=filled_amount_e4,
        avg_price_e4=None,
        status_filled_qty=status_filled_qty,
        status_filled_amount_e4=status_filled_amount_e4,
        trade_qty_sum=trade_qty_sum,
        trade_amount_sum_e4=trade_amount_sum_e4,
        cancel_state=CancelState.NONE,
        reject_code=None,
        reject_msg=None,
        recon_flag=None,
        grace_enter_gen=None,
        grace_enter_aseq=None,
        grace_deadline_us=None,
        grace_misses=0,
        req_fingerprint="fp",
        agent_id="htsc-01",
        agent_instance_id="inst-1",
        link_epoch=1,
        agent_req_id=1,
        last_obs_gen=1,
        last_obs_aseq=1,
        last_obs_qseq=0,
        ack_seq=1,
        tags=None,
        created_us=1,
        sent_us=1,
        dispatched_us=1,
        broker_ack_us=1,
        updated_us=1,
        terminal_us=None,
        version=0,
        unpriced_qty=unpriced_qty,
        unproven_qty=unproven_qty,
        fee_ver=1,
    )


def test_c2_golden_vectors_exact_match() -> None:
    doc = json.loads(VECTORS_PATH.read_text(encoding="utf-8"))
    sched = FeeSchedule(fee_ver=1, **doc["default_schedule"])

    for v in doc["fee_gap_vectors"]:
        o = _mk_order(biz=OrderBiz.SELL_TO_REPAY, side=Side.SELL, qty=v["qty"], price_e4=v["price_e4"])
        m = compute_credit_order_metrics(o, sched)
        assert m.fee_gap == v["expected_fee_gap_e4"], v["name"]

    for v in doc["b_open_vectors"]:
        o = _mk_order(
            biz=OrderBiz.MARGIN_BUY,
            side=Side.BUY,
            qty=v["qty"],
            price_e4=v["price_e4"],
            filled_qty=v["eff_qty"],
            filled_amount_e4=v["eff_amount_e4"],
            status_filled_qty=v["eff_qty"],
            status_filled_amount_e4=v["eff_amount_e4"],
            trade_qty_sum=v["trade_qty_sum"],
            trade_amount_sum_e4=v["trade_amount_sum_e4"],
        )
        m = compute_credit_order_metrics(o, sched, fee_mode=v["fee_mode"])
        assert m.a_up == v["expected_a_up_e4"], v["name"]
        assert m.b_open == v["expected_b_open_e4"], v["name"]

    for v in doc["relief_lb_vectors"]:
        pairs = [(int(b), int(mbp)) for b, mbp in v["contracts"]]
        assert relief_lb_e4(v["repay_x_e4"], pairs) == v["expected_relief_e4"], v["name"]

    for v in doc["rounding_vectors"]:
        indiv = sum(ceil_bp(a, b) for a, b in v["items"])
        merged = ceil_bp(sum(a for a, _ in v["items"]), v["items"][0][1])
        assert indiv == v["expected_sum_individual"]
        assert merged == v["expected_merged"]

    for v in doc["maint_vectors"]:
        biz = OrderBiz(v["biz"])
        side = Side.BUY if biz in (OrderBiz.MARGIN_BUY, OrderBiz.COLLATERAL_BUY) else Side.SELL
        fq = int(v.get("filled_qty", 0))
        fa = int(v.get("filled_amount_e4", 0))
        o = _mk_order(
            biz=biz,
            side=side,
            qty=v["qty"],
            price_e4=v["price_e4"],
            filled_qty=fq,
            filled_amount_e4=fa,
            status_filled_qty=fq,
            status_filled_amount_e4=fa,
            trade_qty_sum=fq,
            trade_amount_sum_e4=fa,
        )
        if biz is OrderBiz.MARGIN_BUY:
            cons = credit_order_consumption(o, sched, fee_mode=v["fee_mode"], margin_bp=v["margin_bp"])
            assert cons.margin_e4 == v["expected_margin_e4"], v["name"]
            a2, l2 = apply_adverse_projection(
                v["asset_e4"],
                v["debt_e4"],
                o,
                sched,
                fee_mode=v["fee_mode"],
                margin_bp=v["margin_bp"],
            )
            assert calc_maint_ratio_bp(a2, l2) == v["expected_after_bp"], v["name"]
        elif biz is OrderBiz.SELL_TO_REPAY:
            a2, l2 = apply_own_effect_31(v["asset_e4"], v["debt_e4"], o, sched, px_mark_e4=v["px_mark_e4"])
            ok, _rsn, _bef, aft = evaluate_maint_gate(
                biz=biz.value,
                before_asset_e4=v["asset_e4"],
                before_debt_e4=v["debt_e4"],
                after_asset_e4=a2,
                after_debt_e4=l2,
                emergency_bp=v["emergency_bp"],
                block_bp=v["block_bp"],
            )
            assert aft == v["expected_after_bp"] and ok is v["expected_allowed"], v["name"]
        elif biz is OrderBiz.COLLATERAL_SELL:
            a2, _l2 = apply_adverse_projection(v["asset_e4"], v["debt_e4"], o, sched, px_mark_e4=v["px_mark_e4"])
            assert (v["asset_e4"] - a2) == v["expected_adverse_asset_drop_e4"], v["name"]

    for v in doc["sell_to_repay_two_leg_vectors"]:
        dc, dnet, _of, nf = compute_sell_to_repay_fill_legs(v["old_amount_e4"], v["new_amount_e4"], sched)
        assert dc == v["expected_delta_cash_e4"], v["name"]
        assert dnet == v["expected_delta_net_gen_e4"], v["name"]
        assert nf == v["expected_new_fee_e4"], v["name"]

    for v in doc["live_exit_vectors"]:
        holdings = [SellableExitHolding(**h) for h in v["holdings"]]
        got = evaluate_live_exit(
            need_due_e4=v["need_due_e4"],
            vc7_enabled=v["vc7_enabled"],
            free_cash_e4=v["free_cash_e4"],
            headroom_repay_cash_e4=v["headroom_repay_cash_e4"],
            vc9_enabled=v["vc9_enabled"],
            sellable_holdings=holdings,
            schedule=sched,
        )
        assert got is v["expected"], v["name"]


def test_c2_formula_edge_cases_lemmas_and_overflow() -> None:
    sched = FeeSchedule(
        fee_ver=1, commission_ppm=250, min_commission_e4=50_000, stamp_duty_ppm=500, transfer_fee_ppm=10
    )

    # Overflow checks & JS safe int (ADV.1)
    with pytest.raises(OverflowError):
        checked_mul_i64(INT64_MAX, 10_000)
    assert safe_js_int(JS_SAFE_INT_MAX) == JS_SAFE_INT_MAX
    assert safe_js_int(JS_SAFE_INT_MAX + 1) is None

    # B3.2 fee_gap lemma: randomized check max_k g(k) <= g(1) + 3
    rng = random.Random(42)
    for _ in range(300):
        a = rng.randint(0, 50_000_000)
        p = rng.randint(1_000, 500_000)
        r = rng.randint(1, 500)
        o = _mk_order(
            biz=OrderBiz.SELL_TO_REPAY,
            side=Side.SELL,
            qty=r,
            price_e4=p,
            filled_qty=0,
            filled_amount_e4=a,
            status_filled_amount_e4=a,
            trade_amount_sum_e4=a,
        )
        fg = compute_credit_order_metrics(o, sched).fee_gap
        fa = fee_est_e4(
            Side.SELL, a, commission_ppm=250, min_commission_e4=50_000, stamp_duty_ppm=500, transfer_fee_ppm=10
        )
        for k in (1, 2, min(r, 10), r):
            f_ap = fee_est_e4(
                Side.SELL,
                a + p * k,
                commission_ppm=250,
                min_commission_e4=50_000,
                stamp_duty_ppm=500,
                transfer_fee_ppm=10,
            )
            gk = f_ap - fa - p * k
            assert gk <= fg

    # B4.2 relief_lb soundness: randomized multi-contract allocations
    for _ in range(300):
        n = rng.randint(1, 5)
        contracts = [(rng.randint(1_000, 100_000), rng.randint(5_000, 12_000)) for _ in range(n)]
        x = rng.randint(1, sum(b for b, _ in contracts))
        lb = relief_lb_e4(x, contracts)
        rem = x
        actual_relief = 0
        for idx, (b, mbp) in enumerate(contracts):
            pay = min(b, rem) if idx < n - 1 else min(b, rem)
            rem -= pay
            actual_relief += ceil_bp(b, mbp) - ceil_bp(b - pay, mbp)
        assert lb <= actual_relief

    # B4.5 adverse ignores in-flight 31 repayment; B4.6 first borrow & emergency & zero_debt
    o31 = _mk_order(biz=OrderBiz.SELL_TO_REPAY, side=Side.SELL, qty=2000, price_e4=100_000)
    o33 = _mk_order(biz=OrderBiz.COLLATERAL_BUY, side=Side.BUY, qty=1000, price_e4=100_000)
    a1, l1 = apply_adverse_projection(1_650_000_000, 1_000_000_000, o31, sched, px_mark_e4=100_000)
    a2, l2 = apply_adverse_projection(a1, l1, o33, sched)
    assert calc_maint_ratio_bp(a2, l2) == 15_497

    ok_emg, rsn_emg, _, _ = evaluate_maint_gate(
        biz="DIRECT_REPAY",
        before_asset_e4=1_200_000_000,
        before_debt_e4=1_000_000_000,
        after_asset_e4=1_100_000_000,
        after_debt_e4=900_000_000,
        emergency_bp=13_000,
        block_bp=15_000,
    )
    assert not ok_emg and rsn_emg == "emergency"
    assert calc_maint_ratio_bp(1_000_000_000, 0, zero_debt_verified=False) is None
    assert calc_maint_ratio_bp(1_000_000_000, 0, zero_debt_verified=True) is not None

    # R4.4 32 debit reflection: reflected vs unreflected
    o32 = _mk_order(biz=OrderBiz.DIRECT_REPAY, side=Side.NONE, qty=0, price_e4=0, amount_e4=500_000_000)
    c_unref = credit_order_consumption(o32, sched, proved_debit_e4=500_000_000, debit_reflected=False)
    c_ref = credit_order_consumption(o32, sched, proved_debit_e4=500_000_000, debit_reflected=True)
    assert c_unref.repay_cash_e4 == 500_000_000
    assert c_ref.repay_cash_e4 == 0
    assert apply_own_effect_32(1_500_000_000, 1_000_000_000, 500_000_000) == (1_000_000_000, 500_000_000)

    # B8.1 unpriced 400-share cancel cannot settle (order_price_gap > 0)
    o_unp = _mk_order(
        biz=OrderBiz.COLLATERAL_BUY,
        side=Side.BUY,
        qty=400,
        price_e4=100_000,
        state=OrderState.CANCELLED,
        filled_qty=400,
        status_filled_qty=400,
        unpriced_qty=400,
    )
    ok_s, rsn_s = is_credit_order_settleable(o_unp, sched)
    assert not ok_s and rsn_s == "order_price_gap_nonzero"

    # §5.3 owner cover example: C=10万, Pc=8万@100%, 33 buy 3万 -> cover = -10,007.80 元 (-100_078_000 e4)
    o33_3w = _mk_order(biz=OrderBiz.COLLATERAL_BUY, side=Side.BUY, qty=3000, price_e4=100_000)
    res33 = credit_order_reserve(o33_3w, sched)
    cov = owner_cover_e4(
        cash_e4=1_000_000_000,
        reserved_cash_e4=res33.cash_e4,
        contract_needs_e4=[800_000_000],
        order_needs_e4=[],
    )
    assert cov == -100_078_000

    # exec_qty_6c edge checks
    assert exec_qty_6c(101, 200) == 100
    assert exec_qty_6c(101, 101) == 101
    assert exec_qty_6c(150, 250) == 150
    assert exec_qty_6c(49, 250) == 0

    # §8 UNASSIGNED signed display-only
    u = derive_credit_unassigned(
        own_cash_e4=500_000_000,
        owner_cash_e4s=[600_000_000, -10_000],
        fin_quota_max_e4=1_000_000_000,
        owner_limit_e4s=[1_200_000_000],
        external_contracts=[(50_000_000, 100_000, 0)],
        broker_open_compact_ids=["K1", "K_MISS"],
        projected_open_compact_ids=["K1"],
    )
    assert u.u_cash_e4 == -100_000_000  # signed!
    assert u.u_limit_e4 == -200_000_000
    assert u.u_principal_e4 == 50_000_000 and u.u_interest_e4 == 100_000
    assert u.missing_broker_contracts == ("K_MISS",)


def test_c2_credit_ledger_engine_projection_dedup_and_8check_self_audit(tmp_path: Path) -> None:
    from tests.unit.test_credit_c2_schema import _insert_order, _setup_credit_db

    db = _setup_credit_db(tmp_path)
    try:
        eng = CreditLedgerEngine(db)
        alloc_eng = AllocationEngine(db, GatewayRepo(db))
        now = 1_796_390_000_000_000

        # Seed initial cash journal matching setup's 1_000_000_000 so Check 1 is consistent
        with UnitOfWork(db) as uow:
            for sid in ("sx", "sy"):
                uow.execute(
                    "INSERT INTO alloc_journal(account_id, owner, trading_day, kind, cash_delta_e4, actor, ts_us) "
                    "VALUES('acc_c', ?, '20261223', 'TRANSFER', 1000000000, 'op', ?)",
                    (sid, now),
                )

        # 1. LIMIT grant under ADMIN lock
        with UnitOfWork(db) as uow:
            uow.execute(
                "INSERT INTO alloc_credit_lock(account_id, kind, admin_request_id, acquired_us) "
                "VALUES('acc_c', 'ADMIN', 'adm-1', ?)",
                (now,),
            )
            r_lim = eng.apply_credit_fact_uow(
                uow,
                account_id="acc_c",
                fact_key="lim-grant-1",
                kind="LIMIT",
                source={"delta": 500_000_000},
                legs=[CreditLegSpec(owner="sx", limit_delta_e4=500_000_000)],
                actor="op",
                ts_us=now,
            )
            assert not r_lim.replayed and not r_lim.conflict and r_lim.legs_written == 1
            # Same fact_key + same payload -> idempotent replay!
            r_rep = eng.apply_credit_fact_uow(
                uow,
                account_id="acc_c",
                fact_key="lim-grant-1",
                kind="LIMIT",
                source={"delta": 500_000_000},
                legs=[CreditLegSpec(owner="sx", limit_delta_e4=500_000_000)],
                actor="op",
                ts_us=now,
            )
            assert r_rep.replayed is True and r_rep.fact_id == r_lim.fact_id
            uow.execute("DELETE FROM alloc_credit_lock WHERE account_id = 'acc_c' AND kind = 'ADMIN'")

        # 2. MARGIN_BUY order -> OPEN contract + REPAY + CLOSE -> SETTLED -> 8-check self-audit PASS!
        uid27 = _insert_order(db.conn, cid="c2-27", sid="sx", biz="MARGIN_BUY", qty=100, price_e4=100_000)
        with UnitOfWork(db) as uow:
            alloc_eng.init_order_posted_in_uow(uow, uid27)
            eng.apply_credit_fact_uow(
                uow,
                account_id="acc_c",
                fact_key="open-c2",
                kind="OPEN",
                order_uid=uid27,
                source={"contract_key": "K-C2", "principal_e4": 10_000_000},
                new_contract={"contract_key": "K-C2", "owner": "sx", "symbol": "600519.SH", "margin_bp": 10_000},
                legs=[
                    CreditLegSpec(
                        contract_key="K-C2",
                        owner="sx",
                        order_uid=uid27,
                        principal_delta_e4=10_000_000,
                        financed_delta_e4=10_000_000,
                        financed_qty_delta=100,
                    )
                ],
                ts_us=now,
            )
            eng.apply_credit_fact_uow(
                uow,
                account_id="acc_c",
                fact_key="fin-c2",
                kind="FINAL",
                order_uid=uid27,
                source={"settled": True},
                settle_order=True,
                ts_us=now,
            )
        rep_ok = alloc_eng.run_self_audit(enter_safe_mode_on_failure=False)
        assert rep_ok.ok is True, rep_ok.failures

        # 3. Same fact_key with DIFFERENT payload -> records EXTERNAL conflict + REPAY_CONFLICT block
        with UnitOfWork(db) as uow:
            r_conf = eng.apply_credit_fact_uow(
                uow,
                account_id="acc_c",
                fact_key="open-c2",
                kind="OPEN",
                order_uid=uid27,
                source={"contract_key": "K-C2", "principal_e4": 99_999_999},
                ts_us=now,
            )
            assert r_conf.conflict is True
        assert db.conn.execute("SELECT scope FROM alloc_credit_conflict").fetchone()[0] == "EXTERNAL"

        # 4. Tampering with contract balance -> 8-check self-audit catches credit_check2!
        db.conn.execute("UPDATE alloc_fin_contract SET principal_e4 = 12345 WHERE contract_key = 'K-C2'")
        rep_bad = alloc_eng.run_self_audit(enter_safe_mode_on_failure=False)
        assert not rep_bad.ok and any("credit_check2" in f for f in rep_bad.failures)

        # 5. STOCK-only DB produces zero credit self-audit failures
        stock_db = Database(tmp_path / "stock_only.db")
        try:
            migrate(stock_db, node_id="1")
            assert run_credit_self_audit(stock_db.conn) == []
        finally:
            stock_db.close()
    finally:
        db.close()
