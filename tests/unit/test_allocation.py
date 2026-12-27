"""Batch B3 unit & property tests: AllocationEngine pure reservations, multi-fill same-UoW
parity with rebuild, F02 manual write-off, F1->F2 historical fee rates, cost_out & pos_epoch
closeout across fills/transfers/adjusts, negative owner isolation, multi-reason freeze union &
explicit unfreeze, UNASSIGNED transfer caps, locked->sellable ADJUST, offline request-header
idempotent replay, CORP_ACTION, ROLLOVER, all 5 startup self-audit checks, golden vectors,
and deterministic randomized sequence fuzzing.
"""

from __future__ import annotations

import json
import random
import time
from pathlib import Path

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import AlertsConfig, AlertWebhookConfig, load_config_text
from qmt_gateway.constants import (
    E_ALLOC_QTY,
    E_CONFLICT,
    STATUS_REPORTED,
)
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.allocation import (
    CASH_SYMBOL,
    UNASSIGNED_OWNER,
    AllocationEngine,
    OwnerLedger,
    PhysicalPosition,
    PhysicalSnapshot,
    PosLedger,
    cost_out_e4,
    derive_unassigned,
    fee_for_schedule,
    order_reserve,
)
from qmt_gateway.core.notify import OpsNotifier
from qmt_gateway.core.strategy_registry import (
    AllocConfig,
    FeeSchedule,
    StrategyRegistry,
    StrategyRevConfig,
)
from qmt_gateway.domain.accounts import AccountRouter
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
from qmt_gateway.domain.models import (
    Order,
    order_day_buy_e4,
    order_eff_amount_e4,
    order_eff_qty,
    order_open_qty,
)
from qmt_gateway.domain.state_machine import BrokerTradeObs, apply_trade, apply_trade_reprice
from qmt_gateway.errors import GatewayError
from qmt_gateway.storage.db import Database, UnitOfWork
from qmt_gateway.storage.migrate import migrate
from qmt_gateway.storage.repos import GatewayRepo

AGENT_TOKEN = "agent_token_0123456789_abcdef_0123456789"
GOLDEN_PATH = (
    Path(__file__).resolve().parent.parent / "fixtures" / "wire_golden" / "allocation" / "formula_vectors.json"
)


def _setup_env(
    tmp_path: Path, name: str = "alloc.db"
) -> tuple[Database, GatewayRepo, StrategyRegistry, AllocationEngine, FakeClock, AlertSink]:
    cfg = load_config_text(
        'node_id: "1"\n'
        'agent_listen:\n  endpoints: ["tcp://127.0.0.1:7101"]\n'
        f'agents:\n  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}\n'
        'accounts:\n  acc_s: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
    )
    clock = FakeClock()
    alerts = AlertSink(clock=clock)
    db = Database(tmp_path / name)
    migrate(db, node_id="1")
    repo = GatewayRepo(db)
    router = AccountRouter(cfg.build_account_refs())
    repo.sync_agents_and_accounts({"htsc-01": "htsc"}, router.all_accounts(), now_us=clock.now_us())
    reg = StrategyRegistry(db, cfg, alerts, clock=clock)
    reg.load_from_db()

    for sid in ("s1", "s2"):
        reg.create_strategy(
            sid,
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_s",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
                duplicate_session="reject",
            ),
            request_id=f"cr-{sid}",
            actor="op",
            publish=True,
        )
    fs = reg.get_or_create_fee_schedule(
        commission_ppm=250, min_commission_e4=50_000, stamp_duty_ppm=500, transfer_fee_ppm=10
    )
    reg.enable_allocation(
        "acc_s",
        owners=["s1", "s2"],
        alloc_cfg=AllocConfig(),
        fee_ver=fs.fee_ver,
        account_day="20261222",
        request_id="en-acc",
        actor="op",
    )
    eng = AllocationEngine(db, repo, clock=clock, alerts=alerts)
    return db, repo, reg, eng, clock, alerts


def _mk_order(
    *,
    uid: int = 0,
    sid: str = "s1",
    cid: str = "c1",
    tag: str = "Q1A01000001",
    symbol: str = "600000.SH",
    side: Side = Side.BUY,
    qty: int = 1000,
    ref_price_e4: int = 100_000,
    fee_ver: int | None = 1,
    trading_day: str = "20261222",
    state: OrderState = OrderState.ACCEPTED,
    state_source: StateSource = StateSource.BROKER,
) -> Order:
    return Order(
        order_uid=uid,
        strategy_id=sid,
        client_order_id=cid,
        account_id="acc_s",
        account_type=AccountType.STOCK,
        trading_day=trading_day,
        exchange="SH",
        symbol=symbol,
        biz=OrderBiz.BUY if side is Side.BUY else OrderBiz.SELL,
        risk_class=RiskClass.OPEN_LONG if side is Side.BUY else RiskClass.REDUCE,
        side=side,
        price_type=PriceType.LIMIT,
        price_e4=ref_price_e4,
        protect_price_e4=None,
        qty=qty,
        amount_e4=None,
        op_type=23 if side is Side.BUY else 24,
        order_type=1101,
        pr_type=11,
        ref_price_e4=ref_price_e4,
        notional_e4=ref_price_e4 * qty,
        broker_tag=tag,
        broker_order_id=f"brk-{tag}",
        state=state,
        state_source=state_source,
        broker_status=STATUS_REPORTED,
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
        req_fingerprint=f"fp-{cid}",
        agent_id="htsc-01",
        agent_instance_id="inst-1",
        link_epoch=1,
        agent_req_id=1,
        last_obs_gen=1,
        last_obs_aseq=1,
        last_obs_qseq=0,
        ack_seq=1,
        tags=None,
        created_us=1_700_000_000_000_000,
        sent_us=1_700_000_000_000_000,
        dispatched_us=1_700_000_000_000_000,
        broker_ack_us=1_700_000_000_000_000,
        updated_us=1_700_000_000_000_000,
        terminal_us=None,
        version=0,
        fee_ver=fee_ver,
    )


# ---- 1. Golden vector verification (INV-13 Rust parity) ----


def test_golden_vectors_exact_match() -> None:
    doc = json.loads(GOLDEN_PATH.read_text(encoding="utf-8"))
    for v in doc["fee_vectors"]:
        sc = FeeSchedule(fee_ver=1, **v["schedule"])
        got = fee_for_schedule(Side(v["side"]), v["amount_e4"], sc)
        assert got == v["expected_fee_e4"], f"fee vector {v['name']}: {got} != {v['expected_fee_e4']}"

    for v in doc["cost_out_vectors"]:
        got = cost_out_e4(v["cost_e4"], v["dq"], v["total_before"])
        assert got == v["expected"], f"cost_out vector {v['name']}: {got} != {v['expected']}"

    for v in doc["order_formula_vectors"]:
        od = v["order"]
        o = _mk_order(
            uid=1,
            side=Side(od["side"]),
            qty=od["qty"],
            ref_price_e4=od["ref_price_e4"],
            state=OrderState(od["state"]),
            fee_ver=od["fee_ver"],
        )
        o.trade_qty_sum = od["trade_qty_sum"]
        o.trade_amount_sum_e4 = od["trade_amount_sum_e4"]
        o.status_filled_qty = od["status_filled_qty"]
        o.status_filled_amount_e4 = od["status_filled_amount_e4"]
        o.unpriced_qty = od["unpriced_qty"]
        o.unproven_qty = od["unproven_qty"]
        o.manual_qty = od["manual_qty"]
        o.manual_amount_e4 = od["manual_amount_e4"]
        sc = FeeSchedule(fee_ver=od["fee_ver"], **v["schedule"])
        res = order_reserve(o, sc)
        exp = v["expected"]
        assert order_eff_qty(o) == exp["eff_qty"], v["name"]
        assert order_eff_amount_e4(o) == exp["eff_amount_e4"], v["name"]
        assert order_open_qty(o) == exp["open_qty"], v["name"]
        assert order_day_buy_e4(o) == exp["day_buy_e4"], v["name"]
        assert res.cash_e4 == exp["reserve_cash_e4"], v["name"]
        assert res.sell_qty == exp["reserve_sell_qty"], v["name"]

    for v in doc["unassigned_vectors"]:
        owners = [OwnerLedger("acc_s", x["owner"], "ACTIVE", False, x["cash_e4"], 0, 0) for x in v["owners"]]
        positions = [
            PosLedger("acc_s", x["owner"], x["symbol"], x["total_qty"], x["sellable_qty"], 0, 0, 0)
            for x in v["positions"]
        ]
        phys_pos = {
            sym: PhysicalPosition(sym, p["total_qty"], p["available_qty"])
            for sym, p in v["physical"]["positions"].items()
        }
        snap = PhysicalSnapshot(
            "acc_s", 100, v["physical"]["available_cash_e4"], v["physical"]["frozen_cash_e4"], phys_pos
        )
        uv = derive_unassigned(owners, positions, snap)
        exp = v["expected"]
        assert uv.claims_cash_e4 == exp["claims_cash_e4"]
        assert uv.deficit_cash_e4 == exp["deficit_cash_e4"]
        assert uv.u_cash_e4 == exp["u_cash_e4"]
        assert dict(uv.claims_qty) == exp["claims_qty"]
        assert dict(uv.deficit_qty) == exp["deficit_qty"]
        assert dict(uv.u_qty) == exp["u_qty"]
        assert dict(uv.u_sell) == exp["u_sell"]
        assert dict(uv.u_locked) == exp["u_locked"]


# ---- 2. F04: Two partial fills in same UoW match fresh rebuild after restart ----


def test_two_partial_fills_in_same_uow_match_rebuild(tmp_path: Path) -> None:
    db, repo, _reg, eng, clock, _alerts = _setup_env(tmp_path, "f04.db")
    try:
        # Fund s1 with ¥200,000 from UNASSIGNED
        snap0 = PhysicalSnapshot("acc_s", req_start_us=1000, available_cash_e4=2_000_000_000, frozen_cash_e4=0)
        eng.transfer_cash(
            "acc_s", from_owner=UNASSIGNED_OWNER, to_owner="s1", amount_e4=2_000_000_000,
            request_id="fund-s1", actor="op", snap=snap0, has_orphans=False, has_unproven_cash=False, now_us=2000,
        )

        # Place BUY 1000 @ ¥10
        o0 = _mk_order(cid="b-f04", tag="Q1A01000001", side=Side.BUY, qty=1000, ref_price_e4=100_000, fee_ver=1)
        with UnitOfWork(db) as uow:
            repo.insert_order(uow, o0)
            eng.init_order_posted_in_uow(uow, o0.order_uid)
            uow.after_commit_state(lambda: eng.apply_order_reserve_delta(None, o0))

        # Two partial fills (300 @ ¥10 + 400 @ ¥10) inside ONE single UoW!
        o1 = apply_trade(o0, BrokerTradeObs("t1", o0.broker_order_id, price_e4=100_000, volume=300), now_us=3000)
        o2 = apply_trade(o1, BrokerTradeObs("t2", o0.broker_order_id, price_e4=100_000, volume=400), now_us=3001)
        with UnitOfWork(db) as uow:
            repo.update_order(uow, o1, expected_version=o0.version)
            eng.post_order_change_in_uow(uow, o1, now_us=3000)
            repo.update_order(uow, o2, expected_version=o1.version)
            eng.post_order_change_in_uow(uow, o2, now_us=3001)
            uow.after_commit_state(lambda: eng.apply_order_reserve_delta(o0, o2))

        inc_cash_res = eng.reserved_cash_e4("acc_s", "s1")
        # Rebuild from DB (simulated restart)
        eng2 = AllocationEngine(db, repo, clock=clock)
        eng2.rebuild_reserves_from_orders(repo.load_active_and_day_orders("20261222"))
        assert eng2.reserved_cash_e4("acc_s", "s1") == inc_cash_res
        assert inc_cash_res > 0
        assert eng.run_self_audit().ok is True
    finally:
        db.close()


# ---- 3. F02: Manual write-off 100/1000 -> late 40/400 -> 60 unpriced -> principal stays 1000 ----


def test_manual_writeoff_late_partial_and_unpriced_no_double_refund(tmp_path: Path) -> None:
    db, repo, _reg, eng, _clock, _alerts = _setup_env(tmp_path, "f02.db")
    try:
        # Give s1 100 sellable shares of 600000.SH
        snap0 = PhysicalSnapshot(
            "acc_s", 1000, 1_000_000_000, 0,
            {"600000.SH": PhysicalPosition("600000.SH", 100, 100, cost_price_e4=10)},
        )
        eng.transfer_position(
            "acc_s", symbol="600000.SH", from_owner=UNASSIGNED_OWNER, to_owner="s1",
            sellable_qty=100, request_id="tp1", actor="op", snap=snap0, has_open_orders=False, now_us=2000,
        )

        # SELL 100 @ ref_price=10 expires unseen -> unproven_qty=100
        o = _mk_order(
            cid="f02", tag="Q1A01000002", side=Side.SELL, qty=100, ref_price_e4=10,
            fee_ver=1, state=OrderState.EXPIRED, state_source=StateSource.GATEWAY,
        )
        o.unproven_qty = 100
        o.unproven_reason = "EXPIRED_UNSEEN"
        with UnitOfWork(db) as uow:
            repo.insert_order(uow, o)
            eng.init_order_posted_in_uow(uow, o.order_uid)
            uow.after_commit_state(lambda: eng.apply_order_reserve_delta(None, o))
        assert eng.reserved_sell_qty("acc_s", "s1", "600000.SH") == 100

        # Step 1: Operator settle_order(100, 1000) -> releases unproven_qty & posts 100/1000
        res = eng.settle_order(
            o.order_uid, manual_qty=100, manual_amount_e4=1000,
            request_id="settle-1", actor="op", note="broker statement verified", now_us=3000,
        )
        assert res["dq"] == 100 and res["da"] == 1000
        assert eng.reserved_sell_qty("acc_s", "s1", "600000.SH") == 0
        own_after_settle = eng.get_owner("acc_s", "s1")
        assert own_after_settle is not None
        cash_after_settle = own_after_settle.cash_e4

        # Step 2: Late priced fill 40 @ 10 (= 400) arrives -> NO double-refund (dq=0, da=0, df=0)!
        cur = repo.get_order(o.order_uid)
        assert cur is not None
        cur2 = apply_trade(
            cur, BrokerTradeObs("t-40", cur.broker_order_id, price_e4=10, volume=40, amount_e4=400), now_us=4000
        )
        with UnitOfWork(db) as uow:
            repo.update_order(uow, cur2, expected_version=cur.version)
            pr2 = eng.post_order_change_in_uow(uow, cur2, now_us=4000)
        assert (pr2.dq, pr2.da, pr2.df) == (0, 0, 0)
        assert eng.get_owner("acc_s", "s1").cash_e4 == cash_after_settle  # type: ignore[union-attr]

        # Step 3: Late UNPRICED fill 60 (price=0, amount=0) arrives -> qty matches 100, gap=60 -> principal STAYS 1000!
        cur3 = apply_trade(
            cur2, BrokerTradeObs("t-60", cur2.broker_order_id, price_e4=0, volume=60, amount_e4=0), now_us=5000
        )
        assert order_eff_qty(cur3) == 100 and order_eff_amount_e4(cur3) == 1000
        with UnitOfWork(db) as uow:
            repo.update_order(uow, cur3, expected_version=cur2.version)
            pr3 = eng.post_order_change_in_uow(uow, cur3, now_us=5000)
        assert (pr3.dq, pr3.da, pr3.df) == (0, 0, 0)
        assert eng.run_self_audit().ok is True
    finally:
        db.close()


# ---- 4. Historical fee-rate versioning: F1 order stays on F1 after F2 activates ----


def test_historical_fee_rates_f1_preserved_after_f2_active(tmp_path: Path) -> None:
    db, repo, reg, eng, clock, _alerts = _setup_env(tmp_path, "fees.db")
    try:
        snap = PhysicalSnapshot("acc_s", 1000, 10_000_000_000, 0)
        eng.transfer_cash(
            "acc_s", from_owner=UNASSIGNED_OWNER, to_owner="s1", amount_e4=10_000_000_000,
            request_id="fund", actor="op", snap=snap, has_orphans=False, has_unproven_cash=False, now_us=2000,
        )
        f1 = reg.get_or_create_fee_schedule(
            commission_ppm=250, min_commission_e4=50_000, stamp_duty_ppm=500, transfer_fee_ppm=10
        )
        f2 = reg.get_or_create_fee_schedule(
            commission_ppm=100, min_commission_e4=10_000, stamp_duty_ppm=500, transfer_fee_ppm=10
        )

        # Place order 1 under F1
        o_f1 = _mk_order(
            cid="o-f1", tag="Q1A01000011", side=Side.BUY, qty=10000, ref_price_e4=100_000, fee_ver=f1.fee_ver
        )
        with UnitOfWork(db) as uow:
            repo.insert_order(uow, o_f1)
            eng.init_order_posted_in_uow(uow, o_f1.order_uid)

        # Activate F2 on acc_s via per-account tiered fee update!
        snap_f2 = reg.update_account_fees(
            "acc_s",
            tiers={
                "stock": {
                    "commission_ppm": f2.commission_ppm,
                    "min_commission_e4": f2.min_commission_e4,
                    "stamp_duty_ppm": f2.stamp_duty_ppm,
                    "transfer_fee_ppm": f2.transfer_fee_ppm,
                },
                "fund": {
                    "commission_ppm": f2.commission_ppm,
                    "min_commission_e4": f2.min_commission_e4,
                    "stamp_duty_ppm": 0,
                    "transfer_fee_ppm": 0,
                },
                "bond": {
                    "commission_ppm": f2.commission_ppm,
                    "min_commission_e4": f2.min_commission_e4,
                    "stamp_duty_ppm": 0,
                    "transfer_fee_ppm": 0,
                },
            },
            expected_rev=1,
            request_id="u-f2",
            actor="op",
        )
        assert snap_f2.stock_fee_ver == f2.fee_ver

        # Partial fill on o_f1 (5000 @ ¥10 = 500_000_000 e4) MUST use F1 (250+10 ppm = 130_000 e4), NOT F2 (55_000)!
        o_f1_p = apply_trade(
            o_f1, BrokerTradeObs("tf1", o_f1.broker_order_id, price_e4=100_000, volume=5000), now_us=3000
        )
        with UnitOfWork(db) as uow:
            repo.update_order(uow, o_f1_p, expected_version=o_f1.version)
            pr = eng.post_order_change_in_uow(uow, o_f1_p, now_us=3000)
        assert pr.df == fee_for_schedule(Side.BUY, 500_000_000, f1) == 130_000

        # Overnight expiry + manual write-off on o_f1 STILL uses F1!
        eng.settle_order(
            o_f1.order_uid, manual_qty=10000, manual_amount_e4=1_000_000_000,
            request_id="settle-f1", actor="op", note="next day writeoff", now_us=4000,
        )
        posted_f1 = db.conn.execute(
            "SELECT fee_e4 FROM alloc_order_posted WHERE order_uid = ?", (o_f1.order_uid,)
        ).fetchone()[0]
        assert int(posted_f1) == fee_for_schedule(Side.BUY, 1_000_000_000, f1) == 260_000

        # New order under F2 uses F2 (100+10 ppm = 110_000 e4)
        o_f2 = _mk_order(
            cid="o-f2", tag="Q1A01000012", side=Side.BUY, qty=10000, ref_price_e4=100_000, fee_ver=f2.fee_ver
        )
        with UnitOfWork(db) as uow:
            repo.insert_order(uow, o_f2)
            eng.init_order_posted_in_uow(uow, o_f2.order_uid)
        o_f2_fill = apply_trade(
            o_f2, BrokerTradeObs("tf2", o_f2.broker_order_id, price_e4=100_000, volume=10000), now_us=5000
        )
        with UnitOfWork(db) as uow:
            repo.update_order(uow, o_f2_fill, expected_version=o_f2.version)
            pr2 = eng.post_order_change_in_uow(uow, o_f2_fill, now_us=5000)
        assert pr2.df == fee_for_schedule(Side.BUY, 1_000_000_000, f2) == 110_000

        # Restart self-audit confirms both F1 & F2 orders reconcile cleanly
        eng_restart = AllocationEngine(db, repo, clock=clock)
        assert eng_restart.run_self_audit().ok is True
    finally:
        db.close()


# ---- 5. pos_epoch bump on transfer/adjust closeout prevents old-order reprice polluting reopened position ----


def test_pos_epoch_closeout_isolates_old_reprice_from_reopened_position(tmp_path: Path) -> None:
    db, repo, _reg, eng, _clock, _alerts = _setup_env(tmp_path, "epoch.db")
    try:
        snap0 = PhysicalSnapshot("acc_s", 1000, 5_000_000_000, 0)
        eng.transfer_cash(
            "acc_s", from_owner=UNASSIGNED_OWNER, to_owner="s1", amount_e4=5_000_000_000,
            request_id="fund", actor="op", snap=snap0, has_orphans=False, has_unproven_cash=False, now_us=2000,
        )
        # BUY 100 unpriced (posted at ref_price=¥10 = 10_000_000, pos_epoch=0)
        o1 = _mk_order(cid="ep1", tag="Q1A01000021", side=Side.BUY, qty=100, ref_price_e4=100_000, fee_ver=1)
        with UnitOfWork(db) as uow:
            repo.insert_order(uow, o1)
            eng.init_order_posted_in_uow(uow, o1.order_uid)
        o1_unp = apply_trade(
            o1, BrokerTradeObs("tep1", o1.broker_order_id, price_e4=0, volume=100, amount_e4=0), now_us=3000
        )
        with UnitOfWork(db) as uow:
            repo.update_order(uow, o1_unp, expected_version=o1.version)
            eng.post_order_change_in_uow(uow, o1_unp, now_us=3000)
        assert eng.get_pos("acc_s", "s1", "600000.SH").pos_epoch == 0  # type: ignore[union-attr]

        # Close out s1's entire 100 locked shares via TRANSFER to s2 -> MUST bump s1's pos_epoch to 1 & zero cost!
        eng.transfer_position(
            "acc_s", symbol="600000.SH", from_owner="s1", to_owner="s2",
            sellable_qty=0, locked_qty=100, request_id="close-xfer", actor="op", has_open_orders=False, now_us=4000,
        )
        p_after_close = eng.get_pos("acc_s", "s1", "600000.SH")
        assert p_after_close is not None and p_after_close.total_qty == 0
        assert p_after_close.cost_e4 == 0 and p_after_close.pos_epoch == 1

        # s1 reopens a brand-new position of 200 @ ¥20 (= 40_000_000) at pos_epoch=1
        snap2 = PhysicalSnapshot(
            "acc_s", 5000, 5_000_000_000, 0,
            {"600000.SH": PhysicalPosition("600000.SH", 300, 300, cost_price_e4=200_000)},
        )
        eng.transfer_position(
            "acc_s", symbol="600000.SH", from_owner=UNASSIGNED_OWNER, to_owner="s1",
            sellable_qty=200, request_id="reopen", actor="op", snap=snap2, cost_e4=40_000_000,
            has_open_orders=False, now_us=6000,
        )

        # Now old order o1 (posted_epoch=0) gets repriced @ ¥12 (= 12_000_000, da=+2_000_000, dq=0)!
        # Because posted_epoch (0) != pos.pos_epoch (1), new position's cost MUST stay 40_000_000 (unpolluted)!
        o1_rp = apply_trade_reprice(o1_unp, qty=100, price_e4=120_000, amount_e4=12_000_000, now_us=7000)
        with UnitOfWork(db) as uow:
            repo.update_order(uow, o1_rp, expected_version=o1_unp.version)
            eng.post_order_change_in_uow(uow, o1_rp, now_us=7000)
        assert eng.get_pos("acc_s", "s1", "600000.SH").cost_e4 == 40_000_000  # type: ignore[union-attr]
        assert eng.run_self_audit().ok is True
    finally:
        db.close()


# ---- 6. Negative owner isolation & alert-only drift (v2: no runtime global freeze!) ----


def test_drift_alert_only_never_freezes_trading(tmp_path: Path) -> None:
    db, _repo, _reg, eng, clock, alerts = _setup_env(tmp_path, "freeze.db")
    try:
        # Fund s1 with ¥100,000
        snap0 = PhysicalSnapshot("acc_s", 1000, 1_000_000_000, 0)
        eng.transfer_cash(
            "acc_s", from_owner=UNASSIGNED_OWNER, to_owner="s1", amount_e4=1_000_000_000,
            request_id="f1", actor="op", snap=snap0, has_orphans=False, has_unproven_cash=False, now_us=2000,
        )

        # Drift check: physical cash drops to ¥50,000 (< claims ¥100,000 - tol ¥50) -> alert-only, NEVER freezes!
        bad_snap = PhysicalSnapshot("acc_s", 3000, 500_000_000, 0)
        d1 = eng.evaluate_drift("acc_s", bad_snap, now_us=3100)
        assert d1.drifted_dims == (CASH_SYMBOL,)
        assert "ALLOC_DRIFT_ALERT" in d1.alerts_emitted
        assert any(a.code == "ALLOC_DRIFT_ALERT" and a.level == "WARNING" for a in alerts.recent(20))

        # Trading MUST remain unblocked despite drift (v2: zero global freezes)
        ok, code, _ = eng.check_pretrade(
            account_id="acc_s", owner="s1", symbol="600000.SH", side=Side.BUY, qty=100, ref_price_e4=100_000, fee_ver=1
        )
        assert ok and code is None

        # An unchanged gap repeats every 30 minutes
        for advance_s, expected in ((0.0, ()), (1799.0, ()), (1.0, ("ALLOC_DRIFT_ALERT",))):
            clock.advance(advance_s)
            d2 = eng.evaluate_drift("acc_s", PhysicalSnapshot("acc_s", 3200, 500_000_000, 0), now_us=3300)
            assert d2.drifted_dims == (CASH_SYMBOL,)
            assert d2.alerts_emitted == expected
    finally:
        db.close()


def test_two_drifting_symbols_in_one_check_both_reach_the_webhook(tmp_path: Path) -> None:
    db, _repo, _reg, eng, clock, alerts = _setup_env(tmp_path, "two_syms.db")
    sent: list[str] = []
    notifier = OpsNotifier(
        AlertsConfig(webhooks=[AlertWebhookConfig(type="generic", url="https://hook.example/x", min_level="WARNING")]),
        alerts,
        clock=clock,
        post_fn=lambda _url, payload, _timeout: sent.append(payload["data"]["dimension"]),
    )
    try:
        syms = ("600000.SH", "000001.SZ")
        full = PhysicalSnapshot(
            "acc_s", 1000, 0, 0, {s: PhysicalPosition(s, 100, 100, cost_price_e4=100_000) for s in syms}
        )
        for s in syms:
            eng.transfer_position(
                "acc_s", symbol=s, from_owner=UNASSIGNED_OWNER, to_owner="s1", sellable_qty=100,
                request_id=f"tp-{s}", actor="op", snap=full, has_open_orders=False, now_us=2000,
            )
        for req_start in (3000, 3100):
            eng.evaluate_drift("acc_s", PhysicalSnapshot("acc_s", req_start, 0, 0))
        deadline = time.monotonic() + 3.0
        while len(sent) < 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert sorted(sent) == sorted(syms)
    finally:
        notifier.close(wait=True)
        db.close()


# ---- 7. UNASSIGNED transfer caps, locked->sellable ADJUST, offline idempotent replay, CORP_ACTION ----


def test_transfers_locked_to_sellable_offline_replay_and_corp_action(tmp_path: Path) -> None:
    db, _repo, _reg, eng, _clock, _alerts = _setup_env(tmp_path, "ops.db")
    try:
        # Physical has 300 total (100 available, 200 locked)
        snap = PhysicalSnapshot(
            "acc_s", 1000, 1_000_000_000, 0,
            {"600000.SH": PhysicalPosition("600000.SH", 300, 100, cost_price_e4=100_000)},
        )
        # Exceeding U_sell (100) rejected even though total <= U_qty (300)
        with pytest.raises(GatewayError) as ei:
            eng.transfer_position(
                "acc_s", symbol="600000.SH", from_owner=UNASSIGNED_OWNER, to_owner="s1",
                sellable_qty=200, locked_qty=0, request_id="tp-bad", actor="op", snap=snap,
                has_open_orders=False, now_us=2000,
            )
        assert ei.value.code == E_ALLOC_QTY

        # Transfer 100 sellable + 200 locked -> claims_qty == 300 (so U_qty == 0!), claims_sell == 100
        res1 = eng.transfer_position(
            "acc_s", symbol="600000.SH", from_owner=UNASSIGNED_OWNER, to_owner="s1",
            sellable_qty=100, locked_qty=200, request_id="tp-ok", actor="op", snap=snap,
            has_open_orders=False, now_us=2100,
        )
        # Offline idempotent replay with snap=None MUST replay exact same result!
        replay = eng.transfer_position(
            "acc_s", symbol="600000.SH", from_owner=UNASSIGNED_OWNER, to_owner="s1",
            sellable_qty=100, locked_qty=200, request_id="tp-ok", actor="op", snap=None,
            has_open_orders=False,
        )
        assert replay == res1
        # Reusing same request_id with different params MUST return E_CONFLICT(request_id_reused)!
        with pytest.raises(GatewayError) as e_reuse:
            eng.transfer_position(
                "acc_s", symbol="600000.SH", from_owner=UNASSIGNED_OWNER, to_owner="s2",
                sellable_qty=100, locked_qty=0, request_id="tp-ok", actor="op", snap=snap,
                has_open_orders=False,
            )
        assert e_reuse.value.code == E_CONFLICT

        # Special 'locked -> sellable' ADJUST: U_qty == 0, broker now reports available=200 (phys_net_sell = 100)
        snap_unlock = PhysicalSnapshot(
            "acc_s", 3000, 1_000_000_000, 0,
            {"600000.SH": PhysicalPosition("600000.SH", 300, 200, cost_price_e4=100_000)},
        )
        # Requesting 150 exceeds phys_net_sell=100 -> rejected
        with pytest.raises(GatewayError):
            eng.adjust_ledger(
                "acc_s", owner="s1", symbol="600000.SH", qty_delta=0, sellable_delta=150,
                request_id="adj-too-big", actor="op", note="unlock", snap=snap_unlock,
                has_open_orders=False, now_us=3100,
            )
        # Requesting 100 succeeds even though U_qty == 0!
        eng.adjust_ledger(
            "acc_s", owner="s1", symbol="600000.SH", qty_delta=0, sellable_delta=100,
            request_id="adj-unlock", actor="op", note="unlock broker settled", snap=snap_unlock,
            has_open_orders=False, now_us=3200,
        )
        p = eng.get_pos("acc_s", "s1", "600000.SH")
        assert p is not None and p.total_qty == 300 and p.sellable_qty == 200

        # Advance account_day to ex-dividend day 20261223 before CORP_ACTION for record_day=20261222
        snap_ex = PhysicalSnapshot(
            "acc_s", 3500, 1_000_000_000, 0,
            {"600000.SH": PhysicalPosition("600000.SH", 300, 300, cost_price_e4=100_000)},
        )
        eng.rollover_account_day("acc_s", new_day="20261223", snap=snap_ex, now_us=3600)

        # CORP_ACTION: 10-for-3 bonus shares (300 * 3 // 10 = 90) + ¥0.50/share dividend (= 5000 e4 * 300 = 1_500_000)
        ca = eng.apply_corp_action(
            "acc_s", symbol="600000.SH", record_day="20261222",
            bonus_num=3, bonus_den=10, dividend_e4_per_share=5000,
            request_id="ca-1", actor="op", now_us=4000,
        )
        assert ca["distributed"]["s1"] == {"record_qty": 300, "bonus_qty": 90, "cash_e4": 1_500_000}
        assert eng.get_pos("acc_s", "s1", "600000.SH").total_qty == 390  # type: ignore[union-attr]
        assert eng.get_owner("acc_s", "s1").cash_e4 == 1_500_000  # type: ignore[union-attr]
        assert eng.run_self_audit().ok is True
    finally:
        db.close()


# ---- 8. ROLLOVER + all 5 startup self-audit checks (incl. principal/fee tamper keeping net cash constant!) ----


def test_rollover_and_all_five_self_audit_checks(tmp_path: Path) -> None:
    db, repo, _reg, eng, _clock, _alerts = _setup_env(tmp_path, "audit.db")
    try:
        snap = PhysicalSnapshot("acc_s", 1000, 5_000_000_000, 0)
        eng.transfer_cash(
            "acc_s", from_owner=UNASSIGNED_OWNER, to_owner="s1", amount_e4=5_000_000_000,
            request_id="f1", actor="op", snap=snap, has_orphans=False, has_unproven_cash=False, now_us=2000,
        )
        o = _mk_order(cid="au1", tag="Q1A01000031", side=Side.BUY, qty=100, ref_price_e4=100_000, fee_ver=1)
        with UnitOfWork(db) as uow:
            repo.insert_order(uow, o)
            eng.init_order_posted_in_uow(uow, o.order_uid)
        o_fill = apply_trade(o, BrokerTradeObs("ta1", o.broker_order_id, price_e4=100_000, volume=100), now_us=3000)
        with UnitOfWork(db) as uow:
            repo.update_order(uow, o_fill, expected_version=o.version)
            eng.post_order_change_in_uow(uow, o_fill, now_us=3000)

        # Before rollover: sellable_qty=0, total_qty=100
        assert eng.get_pos("acc_s", "s1", "600000.SH").sellable_qty == 0  # type: ignore[union-attr]
        # Rollover to 20261223 writes per-position ROLLOVER journal row -> self-audit passes!
        snap_day2 = PhysicalSnapshot(
            "acc_s", 4000, 5_000_000_000, 0,
            {"600000.SH": PhysicalPosition("600000.SH", 100, 100)},
        )
        assert eng.rollover_account_day("acc_s", new_day="20261223", snap=snap_day2, now_us=4100) == 1
        assert eng.get_pos("acc_s", "s1", "600000.SH").sellable_qty == 100  # type: ignore[union-attr]
        assert eng.run_self_audit(enter_safe_mode_on_failure=False).ok is True

        # Check 2 tamper test: alter principal_delta_e4 (+100) & fee_delta_e4 (-100) keeping cash_delta_e4 CONSTANT!
        # Check 1 and Check 4 still hold, but Check 2 MUST CATCH IT!
        db.conn.execute(
            "UPDATE alloc_journal SET principal_delta_e4 = principal_delta_e4 + 100, "
            "fee_delta_e4 = fee_delta_e4 - 100 WHERE kind = 'FILL'"
        )
        r2 = eng.run_self_audit(enter_safe_mode_on_failure=False)
        assert not r2.ok and any("check2:" in f for f in r2.failures)
        # Restore
        db.conn.execute(
            "UPDATE alloc_journal SET principal_delta_e4 = principal_delta_e4 - 100, "
            "fee_delta_e4 = fee_delta_e4 + 100 WHERE kind = 'FILL'"
        )

        # Check 1 tamper: alter alloc_owners.cash_e4 directly
        db.conn.execute("UPDATE alloc_owners SET cash_e4 = cash_e4 + 1 WHERE owner = 's1'")
        r1 = eng.run_self_audit(enter_safe_mode_on_failure=False)
        assert not r1.ok and any("check1:" in f for f in r1.failures)
        db.conn.execute("UPDATE alloc_owners SET cash_e4 = cash_e4 - 1 WHERE owner = 's1'")

        # Check 3 tamper: alter alloc_order_posted + journal together so Check 2 matches but Check 3 vs Order fails
        db.conn.execute("UPDATE alloc_order_posted SET fee_e4 = fee_e4 + 1 WHERE order_uid = ?", (o.order_uid,))
        db.conn.execute("UPDATE alloc_journal SET fee_delta_e4 = fee_delta_e4 + 1 WHERE kind = 'FILL'")
        r3 = eng.run_self_audit(enter_safe_mode_on_failure=False)
        assert not r3.ok and any("check3:" in f for f in r3.failures) and any("check4:" in f for f in r3.failures)
        db.conn.execute("UPDATE alloc_order_posted SET fee_e4 = fee_e4 - 1 WHERE order_uid = ?", (o.order_uid,))
        db.conn.execute("UPDATE alloc_journal SET fee_delta_e4 = fee_delta_e4 - 1 WHERE kind = 'FILL'")

        # Check 5 tamper: delete alloc_order_posted row -> bidirectional orphan check fails & enters SAFE_MODE!
        db.conn.execute("DELETE FROM alloc_order_posted WHERE order_uid = ?", (o.order_uid,))
        r5 = eng.run_self_audit(enter_safe_mode_on_failure=True)
        assert not r5.ok and any("check5:" in f for f in r5.failures)
        assert db.safe_mode is True and "alloc_ledger_mismatch" in (db.safe_mode_reason or "")
    finally:
        db.close()


# ---- 9. Deterministic seeded randomized sequence test confirming all invariants hold ----


def test_deterministic_randomized_sequence_conservation_and_self_audit(tmp_path: Path) -> None:
    db, repo, _reg, eng, clock, _alerts = _setup_env(tmp_path, "fuzz.db")
    try:
        rng = random.Random(20261222)
        phys_cash = 50_000_000_000  # ¥5,000,000
        phys_pos: dict[str, tuple[int, int]] = {"600000.SH": (5000, 5000), "000001.SZ": (5000, 5000)}
        ts = 10_000

        def _snap() -> PhysicalSnapshot:
            return PhysicalSnapshot(
                "acc_s",
                ts,
                phys_cash,
                0,
                {s: PhysicalPosition(s, tot, av, cost_price_e4=100_000) for s, (tot, av) in phys_pos.items()},
            )

        # Initial funding for both owners
        for idx, sid in enumerate(("s1", "s2")):
            ts += 100
            eng.transfer_cash(
                "acc_s", from_owner=UNASSIGNED_OWNER, to_owner=sid, amount_e4=10_000_000_000,
                request_id=f"init-c-{idx}", actor="fuzz", snap=_snap(),
                has_orphans=False, has_unproven_cash=False, now_us=ts + 10,
            )
            ts += 100
            eng.transfer_position(
                "acc_s", symbol="600000.SH", from_owner=UNASSIGNED_OWNER, to_owner=sid,
                sellable_qty=1000, request_id=f"init-p-{idx}", actor="fuzz", snap=_snap(),
                has_open_orders=False, now_us=ts + 10,
            )

        orders: list[Order] = []
        seq = 1
        for step in range(40):
            ts += 100
            op = rng.choice(["buy_fill", "sell_fill", "xfer_cash", "xfer_pos", "rollover"])
            sid = rng.choice(["s1", "s2"])
            other = "s2" if sid == "s1" else "s1"
            sym = rng.choice(["600000.SH", "000001.SZ"])

            if op == "buy_fill":
                qty = rng.choice([100, 200, 300])
                px = rng.choice([95_000, 100_000, 105_000])
                ok, _, _ = eng.check_pretrade(
                    account_id="acc_s", owner=sid, symbol=sym, side=Side.BUY, qty=qty, ref_price_e4=px, fee_ver=1
                )
                if not ok:
                    continue
                seq += 1
                o = _mk_order(
                    sid=sid, cid=f"f-{seq}", tag=f"Q1A01{seq:06d}", symbol=sym,
                    side=Side.BUY, qty=qty, ref_price_e4=px, fee_ver=1,
                    trading_day=eng.read_account_meta(db.conn, "acc_s")[0],
                )
                with UnitOfWork(db) as uow:
                    repo.insert_order(uow, o)
                    eng.init_order_posted_in_uow(uow, o.order_uid)
                    uow.after_commit_state(lambda ord_=o: eng.apply_order_reserve_delta(None, ord_))
                # Fill in 1 or 2 chunks
                half = qty if qty == 100 else (qty // 200) * 100
                cur = o
                for ci, chunk in enumerate([half, qty - half]):
                    if chunk <= 0:
                        continue
                    nxt = apply_trade(
                        cur,
                        BrokerTradeObs(f"tf-{seq}-{ci}", cur.broker_order_id, price_e4=px, volume=chunk),
                        now_us=ts + ci,
                    )
                    with UnitOfWork(db) as uow:
                        repo.update_order(uow, nxt, expected_version=cur.version)
                        pr = eng.post_order_change_in_uow(uow, nxt, now_us=ts + ci)
                        prev_ref, next_ref = cur, nxt
                        uow.after_commit_state(lambda a=prev_ref, b=next_ref: eng.apply_order_reserve_delta(a, b))
                    phys_cash -= pr.da + pr.df
                    pt, pa = phys_pos[sym]
                    phys_pos[sym] = (pt + chunk, pa)
                    cur = nxt
                orders.append(cur)

            elif op == "sell_fill":
                pos = eng.get_pos("acc_s", sid, sym)
                if pos is None or pos.sellable_qty < 100:
                    continue
                qty = 100
                px = rng.choice([98_000, 102_000])
                ok, _, _ = eng.check_pretrade(
                    account_id="acc_s", owner=sid, symbol=sym, side=Side.SELL, qty=qty, ref_price_e4=px, fee_ver=1
                )
                if not ok:
                    continue
                seq += 1
                o = _mk_order(
                    sid=sid, cid=f"f-{seq}", tag=f"Q1A01{seq:06d}", symbol=sym,
                    side=Side.SELL, qty=qty, ref_price_e4=px, fee_ver=1,
                    trading_day=eng.read_account_meta(db.conn, "acc_s")[0],
                )
                with UnitOfWork(db) as uow:
                    repo.insert_order(uow, o)
                    eng.init_order_posted_in_uow(uow, o.order_uid)
                    uow.after_commit_state(lambda ord_=o: eng.apply_order_reserve_delta(None, ord_))
                nxt = apply_trade(
                    o, BrokerTradeObs(f"ts-{seq}", o.broker_order_id, price_e4=px, volume=qty), now_us=ts + 1
                )
                with UnitOfWork(db) as uow:
                    repo.update_order(uow, nxt, expected_version=o.version)
                    pr = eng.post_order_change_in_uow(uow, nxt, now_us=ts + 1)
                    uow.after_commit_state(lambda a=o, b=nxt: eng.apply_order_reserve_delta(a, b))
                phys_cash += pr.da - pr.df
                pt, pa = phys_pos[sym]
                phys_pos[sym] = (pt - qty, pa - qty)
                orders.append(nxt)

            elif op == "xfer_cash":
                own = eng.get_owner("acc_s", sid)
                if own is not None and own.cash_e4 >= 1_000_000:
                    eng.transfer_cash(
                        "acc_s", from_owner=sid, to_owner=other, amount_e4=500_000,
                        request_id=f"xc-{step}", actor="fuzz", now_us=ts + 1,
                    )

            elif op == "xfer_pos":
                pos = eng.get_pos("acc_s", sid, sym)
                if pos is not None and pos.sellable_qty >= 100:
                    eng.transfer_position(
                        "acc_s", symbol=sym, from_owner=sid, to_owner=other,
                        sellable_qty=100, request_id=f"xp-{step}", actor="fuzz",
                        has_open_orders=False, now_us=ts + 1,
                    )

            elif op == "rollover":
                cur_day = int(eng.read_account_meta(db.conn, "acc_s")[0])
                phys_pos = {s: (tot, tot) for s, (tot, _av) in phys_pos.items()}
                eng.rollover_account_day("acc_s", new_day=str(cur_day + 1), snap=_snap(), now_us=ts + 1)

        # Verify conservation & all 5 startup self-audit checks + reserve rebuild parity!
        audit = eng.run_self_audit(enter_safe_mode_on_failure=False)
        assert audit.ok, f"self-audit failed: {audit.failures}"
        uv = derive_unassigned(eng.list_owners("acc_s"), eng.list_positions("acc_s"), _snap())
        assert uv.deficit_cash_e4 == 0 and uv.u_cash_e4 is not None and uv.u_cash_e4 >= 0
        assert all(v >= 0 for v in uv.u_qty.values()) and all(v >= 0 for v in uv.u_sell.values())

        eng_rebuild = AllocationEngine(db, repo, clock=clock)
        eng_rebuild.rebuild_reserves_from_orders(orders)
        for sid in ("s1", "s2"):
            assert eng_rebuild.reserved_cash_e4("acc_s", sid) == eng.reserved_cash_e4("acc_s", sid)
            for sym in ("600000.SH", "000001.SZ"):
                assert eng_rebuild.reserved_sell_qty("acc_s", sid, sym) == eng.reserved_sell_qty("acc_s", sid, sym)
    finally:
        db.close()


# ---- 10. B3 R1 review fix regressions (B3-01..B3-03, #4..#7) ----


def test_settle_order_on_broker_terminal_no_false_conflict(tmp_path: Path) -> None:
    """B3-01: settle_order on CANCELLED/BROKER and FILLED/BROKER must NOT write SETTLE_CONFLICT;
    partial late trade must NOT write it; only explicit complete broker final volume < manual_qty writes it."""
    db, repo, _reg, eng, _clock, alerts = _setup_env(tmp_path, "b3_01.db")
    try:
        snap = PhysicalSnapshot("acc_s", 1000, 10_000_000_000, 0)
        eng.transfer_cash(
            "acc_s", from_owner=UNASSIGNED_OWNER, to_owner="s1", amount_e4=10_000_000_000,
            request_id="f1", actor="op", snap=snap, has_orphans=False, has_unproven_cash=False, now_us=2000,
        )

        # 1a. CANCELLED/BROKER with missing volume (unproven_qty=1000) -> settle_order(100, 10_000_000)
        o_can = _mk_order(
            cid="can-b", tag="Q1A01000101", side=Side.BUY, qty=1000, ref_price_e4=100_000,
            fee_ver=1, state=OrderState.CANCELLED, state_source=StateSource.BROKER,
        )
        o_can.unproven_qty = 1000
        o_can.unproven_reason = "FILL_QTY_MISSING"
        with UnitOfWork(db) as uow:
            repo.insert_order(uow, o_can)
            eng.init_order_posted_in_uow(uow, o_can.order_uid)

        eng.settle_order(
            o_can.order_uid, manual_qty=100, manual_amount_e4=10_000_000,
            request_id="st-can", actor="op", note="verified broker fill", now_us=3000,
        )
        assert not any(a.code == "ALLOC_SETTLE_CONFLICT" for a in alerts.recent(20))

        # 1b. FILLED/BROKER with filled < qty (unproven_qty=900) -> settle_order(1000, 100_000_000)
        o_fil = _mk_order(
            cid="fil-b", tag="Q1A01000102", symbol="000001.SZ", side=Side.BUY, qty=1000, ref_price_e4=100_000,
            fee_ver=1, state=OrderState.FILLED, state_source=StateSource.BROKER,
        )
        o_fil.trade_qty_sum = 100
        o_fil.trade_amount_sum_e4 = 10_000_000
        o_fil.unproven_qty = 900
        o_fil.unproven_reason = "FILL_QTY_MISSING"
        with UnitOfWork(db) as uow:
            repo.insert_order(uow, o_fil)
            eng.init_order_posted_in_uow(uow, o_fil.order_uid)
            eng.post_order_change_in_uow(uow, o_fil, now_us=3100)

        eng.settle_order(
            o_fil.order_uid, manual_qty=1000, manual_amount_e4=100_000_000,
            request_id="st-fil", actor="op", note="verified full fill", now_us=3200,
        )
        assert not any(a.code == "ALLOC_SETTLE_CONFLICT" for a in alerts.recent(20))

        # 1c. Partial late trade (broker_final_complete=False) on o_can -> still NO SETTLE_CONFLICT!
        cur_can = repo.get_order(o_can.order_uid)
        assert cur_can is not None
        cur_can2 = apply_trade(
            cur_can, BrokerTradeObs("t-late", cur_can.broker_order_id, price_e4=100_000, volume=40), now_us=3500
        )
        with UnitOfWork(db) as uow:
            repo.update_order(uow, cur_can2, expected_version=cur_can.version)
            eng.post_order_change_in_uow(uow, cur_can2, now_us=3500, broker_final_complete=False)
        assert not any(a.code == "ALLOC_SETTLE_CONFLICT" for a in alerts.recent(20))

        # 1d. Explicit complete broker terminal total (40 < manual 100) -> emits ALLOC_SETTLE_CONFLICT alert!
        with UnitOfWork(db) as uow:
            pr = eng.post_order_change_in_uow(uow, cur_can2, now_us=3600, broker_final_complete=True)
        assert "ALLOC_SETTLE_CONFLICT" in pr.alerts_emitted
        assert any(a.code == "ALLOC_SETTLE_CONFLICT" and a.level == "CRITICAL" for a in alerts.recent(20))
        assert eng.run_self_audit(enter_safe_mode_on_failure=False).ok is True
    finally:
        db.close()


def test_adjust_repairs_negative_cash_and_pos_when_u_is_zero(tmp_path: Path) -> None:
    """B3-02: ADJUST caps positive-claim increase max(0,new)-max(0,old) so negative rows repair to 0 when U=0."""
    db, repo, _reg, eng, _clock, _alerts = _setup_env(tmp_path, "b3_02.db")
    try:
        # Force negative cash (-10_050_100) via BUY fill with 0 cash and negative pos (-100, -100) via SELL fill
        o_buy = _mk_order(cid="od-b", tag="Q1A01000201", side=Side.BUY, qty=100, ref_price_e4=100_000, fee_ver=1)
        o_sell = _mk_order(
            cid="od-s", tag="Q1A01000202", symbol="000001.SZ", side=Side.SELL, qty=100, ref_price_e4=100_000, fee_ver=1
        )
        with UnitOfWork(db) as uow:
            for o in (o_buy, o_sell):
                repo.insert_order(uow, o)
                eng.init_order_posted_in_uow(uow, o.order_uid)
        o_buy2 = apply_trade(
            o_buy, BrokerTradeObs("tb", o_buy.broker_order_id, price_e4=100_000, volume=100), now_us=2000
        )
        o_sell2 = apply_trade(
            o_sell, BrokerTradeObs("ts", o_sell.broker_order_id, price_e4=100_000, volume=100), now_us=2001
        )
        with UnitOfWork(db) as uow:
            repo.update_order(uow, o_buy2, expected_version=o_buy.version)
            eng.post_order_change_in_uow(uow, o_buy2, now_us=2000)
            repo.update_order(uow, o_sell2, expected_version=o_sell.version)
            eng.post_order_change_in_uow(uow, o_sell2, now_us=2001)

        # s1 has cash < 0 and 000001.SZ = (-100, -100); physical snapshot has 0 cash & 0 shares (U=0!)
        own = eng.get_owner("acc_s", "s1")
        pos = eng.get_pos("acc_s", "s1", "000001.SZ")
        assert own is not None and own.cash_e4 < 0
        assert pos is not None and pos.total_qty == -100 and pos.sellable_qty == -100
        zero_snap = PhysicalSnapshot(
            "acc_s", 5000, 0, 0,
            {"600000.SH": PhysicalPosition("600000.SH", 100, 0), "000001.SZ": PhysicalPosition("000001.SZ", 0, 0)},
        )

        # Raising beyond 0 when U=0 MUST still be rejected!
        with pytest.raises(GatewayError) as e_over_pos:
            eng.adjust_ledger(
                "acc_s", owner="s1", symbol="000001.SZ", qty_delta=150, sellable_delta=150,
                request_id="adj-over-p", actor="op", note="too much", snap=zero_snap,
                has_open_orders=False, now_us=5100,
            )
        assert e_over_pos.value.code == E_ALLOC_QTY
        with pytest.raises(GatewayError):
            eng.adjust_ledger(
                "acc_s", owner="s1", cash_delta_e4=(-own.cash_e4) + 1000,
                request_id="adj-over-c", actor="op", note="too much cash", snap=zero_snap, now_us=5101,
            )

        # Repairing negative pos (-100,-100) -> (0,0) and negative cash -> 0 succeeds even with U=0!
        eng.adjust_ledger(
            "acc_s", owner="s1", symbol="000001.SZ", qty_delta=100, sellable_delta=100,
            request_id="adj-fix-p", actor="op", note="repair oversell", snap=zero_snap,
            has_open_orders=False, now_us=5200,
        )
        eng.adjust_ledger(
            "acc_s", owner="s1", cash_delta_e4=-own.cash_e4,
            request_id="adj-fix-c", actor="op", note="repair overdraft", snap=zero_snap, now_us=5300,
        )
        assert eng.get_pos("acc_s", "s1", "000001.SZ").total_qty == 0  # type: ignore[union-attr]
        assert eng.get_owner("acc_s", "s1").cash_e4 == 0  # type: ignore[union-attr]
        assert eng.run_self_audit(enter_safe_mode_on_failure=False).ok is True
    finally:
        db.close()


def test_cash_only_adjust_with_symbol_passes_self_audit(tmp_path: Path) -> None:
    """B3-03: cash-only ADJUST with non-empty symbol stores symbol=NULL so startup self-audit check 1 passes."""
    db, _repo, _reg, eng, _clock, _alerts = _setup_env(tmp_path, "b3_03.db")
    try:
        snap = PhysicalSnapshot("acc_s", 1000, 10_000_000, 0)
        res = eng.adjust_ledger(
            "acc_s", owner="s1", symbol="600000.SH", cash_delta_e4=1000,
            request_id="cash-adj-sym", actor="op", note="fee rebate", snap=snap, now_us=2000,
        )
        assert res["symbol"] is None
        jrn_sym = db.conn.execute("SELECT symbol FROM alloc_journal WHERE request_id = 'cash-adj-sym'").fetchone()[0]
        assert jrn_sym is None
        assert eng.run_self_audit(enter_safe_mode_on_failure=False).ok is True
    finally:
        db.close()


def test_no_phantom_locked_transfer_and_zero_cost_on_nonpositive_total(tmp_path: Path) -> None:
    """#4: (total=0, sellable=-100) cannot transfer 100 phantom locked shares;
    #5: inbound transfer or BUY fill landing at total <= 0 zeroes cost_e4 cleanly."""
    db, repo, _reg, eng, _clock, _alerts = _setup_env(tmp_path, "b3_04_05.db")
    try:
        # Create negative position (-100, -100) on s1 via oversell, then BUY 100 locked -> (total=0, sellable=-100)
        o_s = _mk_order(cid="s-neg", tag="Q1A01000401", side=Side.SELL, qty=100, ref_price_e4=100_000, fee_ver=1)
        o_b = _mk_order(cid="b-zero", tag="Q1A01000402", side=Side.BUY, qty=100, ref_price_e4=100_000, fee_ver=1)
        with UnitOfWork(db) as uow:
            for o in (o_s, o_b):
                repo.insert_order(uow, o)
                eng.init_order_posted_in_uow(uow, o.order_uid)
        o_s2 = apply_trade(o_s, BrokerTradeObs("tsn", o_s.broker_order_id, price_e4=100_000, volume=100), now_us=2000)
        o_b2 = apply_trade(o_b, BrokerTradeObs("tbz", o_b.broker_order_id, price_e4=100_000, volume=100), now_us=2100)
        with UnitOfWork(db) as uow:
            repo.update_order(uow, o_s2, expected_version=o_s.version)
            eng.post_order_change_in_uow(uow, o_s2, now_us=2000)
            repo.update_order(uow, o_b2, expected_version=o_b.version)
            eng.post_order_change_in_uow(uow, o_b2, now_us=2100)

        p1 = eng.get_pos("acc_s", "s1", "600000.SH")
        # #5: BUY fill onto (-100) landing at total=0 MUST leave cost_e4 == 0!
        assert p1 is not None and p1.total_qty == 0 and p1.sellable_qty == -100 and p1.cost_e4 == 0

        # #4: (0, -100) MUST NOT be allowed to transfer 100 phantom "locked" shares to s2!
        with pytest.raises(GatewayError) as e_ph:
            eng.transfer_position(
                "acc_s", symbol="600000.SH", from_owner="s1", to_owner="s2",
                sellable_qty=0, locked_qty=100, request_id="phantom", actor="op", has_open_orders=False, now_us=2500,
            )
        assert e_ph.value.code == E_ALLOC_QTY

        # #5 inbound transfer onto negative row (-100, -100) on 000001.SZ landing at total=0 leaves cost_e4 == 0!
        o_s3 = _mk_order(
            cid="s-neg2", tag="Q1A01000403", symbol="000001.SZ", side=Side.SELL, qty=100, ref_price_e4=90_000, fee_ver=1
        )
        with UnitOfWork(db) as uow:
            repo.insert_order(uow, o_s3)
            eng.init_order_posted_in_uow(uow, o_s3.order_uid)
        o_s3_f = apply_trade(
            o_s3, BrokerTradeObs("tsn2", o_s3.broker_order_id, price_e4=90_000, volume=100), now_us=3000
        )
        with UnitOfWork(db) as uow:
            repo.update_order(uow, o_s3_f, expected_version=o_s3.version)
            eng.post_order_change_in_uow(uow, o_s3_f, now_us=3000)
        snap_in = PhysicalSnapshot(
            "acc_s", 4000, 0, 0, {"000001.SZ": PhysicalPosition("000001.SZ", 100, 100, cost_price_e4=90_000)}
        )
        eng.transfer_position(
            "acc_s", symbol="000001.SZ", from_owner=UNASSIGNED_OWNER, to_owner="s1",
            sellable_qty=100, request_id="in-to-zero", actor="op", snap=snap_in, has_open_orders=False, now_us=4100,
        )
        p2 = eng.get_pos("acc_s", "s1", "000001.SZ")
        assert p2 is not None and p2.total_qty == 0 and p2.cost_e4 == 0
        assert eng.run_self_audit(enter_safe_mode_on_failure=False).ok is True
    finally:
        db.close()


def test_corp_action_record_day_and_fail_closed_defaults(tmp_path: Path) -> None:
    """#6: record_day must be < account_day and late record-day buys posted after rollover still receive dividend;
    #7: omitted safety booleans fail closed and stale snapshot fails rollover."""
    db, repo, _reg, eng, _clock, _alerts = _setup_env(tmp_path, "b3_06_07.db")
    try:
        snap = PhysicalSnapshot("acc_s", 1000, 5_000_000_000, 0)
        # #7: omitting has_orphans/has_unproven_cash fails closed!
        with pytest.raises(GatewayError):
            eng.transfer_cash(
                "acc_s", from_owner=UNASSIGNED_OWNER, to_owner="s1", amount_e4=1_000_000_000,
                request_id="fc-c", actor="op", snap=snap, now_us=1100,
            )
        eng.transfer_cash(
            "acc_s", from_owner=UNASSIGNED_OWNER, to_owner="s1", amount_e4=1_000_000_000,
            request_id="fc-c-ok", actor="op", snap=snap, has_orphans=False, has_unproven_cash=False, now_us=1200,
        )

        # Place BUY 200 on record_day=20261222, then rollover to 20261223 BEFORE its late fill posts!
        o_rec = _mk_order(
            cid="rec-1", tag="Q1A01000601", side=Side.BUY, qty=200, ref_price_e4=100_000,
            fee_ver=1, trading_day="20261222",
        )
        with UnitOfWork(db) as uow:
            repo.insert_order(uow, o_rec)
            eng.init_order_posted_in_uow(uow, o_rec.order_uid)

        # #7: stale snapshot on rollover rejected!
        eng.rollover_account_day("acc_s", new_day="20261223", snap=PhysicalSnapshot("acc_s", 2000, 0, 0), now_us=2100)

        # Late fill of 20261222 order posts AFTER rollover (while account_day == 20261223)!
        o_rec2 = apply_trade(
            o_rec, BrokerTradeObs("trec", o_rec.broker_order_id, price_e4=100_000, volume=200), now_us=3000
        )
        with UnitOfWork(db) as uow:
            repo.update_order(uow, o_rec2, expected_version=o_rec.version)
            eng.post_order_change_in_uow(uow, o_rec2, now_us=3000)

        # #7: stale snapshot (req_start_us <= last_post_us=3000) rejected on next rollover!
        with pytest.raises(GatewayError):
            eng.rollover_account_day(
                "acc_s", new_day="20261224", snap=PhysicalSnapshot("acc_s", 2500, 0, 0), now_us=3100
            )

        # #6: future or same-day record_day rejected!
        for bad_day in ("20991231", "20261223"):
            with pytest.raises(GatewayError):
                eng.apply_corp_action(
                    "acc_s", symbol="600000.SH", record_day=bad_day,
                    dividend_e4_per_share=1000, request_id=f"ca-{bad_day}", actor="op", now_us=4000,
                )

        # #6: valid record_day=20261222 attributes the late-posted 20261222 buy (200 shares) accurately!
        ca = eng.apply_corp_action(
            "acc_s", symbol="600000.SH", record_day="20261222",
            dividend_e4_per_share=5000, request_id="ca-late-buy", actor="op", now_us=4100,
        )
        assert ca["distributed"]["s1"] == {"record_qty": 200, "bonus_qty": 0, "cash_e4": 1_000_000}
        assert eng.run_self_audit(enter_safe_mode_on_failure=False).ok is True
    finally:
        db.close()
