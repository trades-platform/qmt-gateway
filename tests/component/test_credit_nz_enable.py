"""SA-6 Genesis Adoption tests: enabling CREDIT shared-account allocation WITH non-zero
existing financing debt & open broker compacts.

Covers:
1. SQL trigger probes on ``tr_contract_open_terms`` genesis adoption branch (6 probes).
2. 2-compact adoption (30k+10, 20k+5): preflight ``existing_debt``, missing ``debt_owner`` -> 422,
   stale ``expected_adopt_ids`` -> 409, valid enable -> ``LIMIT = ΣP``, zero post-recon blocks,
   both self-audits clean -> daily ``INTEREST_ACCRUE`` -> ``DIRECT_REPAY(32)`` FIFO partial & full payoff to ``CLOSED``.
3. ``TEST`` mode incremental ceiling when existing debt (50k) > ``max_fin_limit_e4`` (10k): enable succeeds,
   ``LIMIT_IN`` 15k rejected, ``LIMIT_IN`` 5k succeeds, ``MARGIN_BUY(27)`` within incremental ceiling allowed.
4. Fail-closed blockers (``SLO_PRESENT`` on non-FIN compact, ``ADOPT_UNIDENTIFIABLE`` on blank compact_id)
   and overdue compact allowed with preflight warning.
"""

from __future__ import annotations

from pathlib import Path
import sqlite3
from typing import Any

import httpx
import pytest

from qmt_gateway.core.allocation import UNASSIGNED_OWNER
from qmt_gateway.core.credit_allocation import (
    list_credit_blocks,
    list_credit_contracts,
    run_credit_self_audit,
)
from qmt_gateway.core.credit_snapshot import CREDIT_ENABLE_ACK_BROKER, CREDIT_ENABLE_ACK_TEST
from qmt_gateway.domain.enums import OrderBiz, PriceType
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.storage.db import Database, UnitOfWork
from qmt_gateway.storage.migrate import migrate
from qmt_gateway.web.app import create_app
from tests.component.test_credit_e3_facts import (
    WEB_TOKEN,
    _broker_caps,
    _caller,
    _lock_row,
    _make_e3_env,
)


def _web_headers() -> dict[str, str]:
    return {
        "Authorization": f"Bearer {WEB_TOKEN}",
        "X-QGW-Confirm": "yes",
        "Origin": "http://127.0.0.1:8080",
    }


def _test_caps(now_us: int, exp_us: int) -> dict[str, Any]:
    caps = _broker_caps()
    for k, v in list(caps.items()):
        if isinstance(v, dict) and "evidence_class" in v:
            caps[k] = {**v, "evidence_class": "TEST", "valid_until": exp_us}
    return caps


# ---- 1. SQL trigger probes on tr_contract_open_terms genesis branch ----


def test_sa6_tr_contract_open_terms_genesis_adoption_trigger_probes(tmp_path: Path) -> None:
    db = Database(tmp_path / "sa6_trig.db")
    try:
        migrate(db, node_id="1")
        c = db.conn
        with UnitOfWork(db) as uow:
            uow.execute("INSERT INTO agents(agent_id, provider) VALUES('htsc-01', 'htsc')")
            uow.execute(
                "INSERT INTO accounts("
                "account_id, provider, agent_id, broker_account_id, account_type, enabled, created_us, updated_us) "
                "VALUES('acc_c', 'htsc', 'htsc-01', '9990001', 'CREDIT', 1, 1, 1)"
            )
            uow.execute("INSERT INTO alloc_fee_schedules(fee_ver, params_json, created_us) VALUES(1, '{}', 1)")
            for sid in ("s1", "s2"):
                uow.execute(
                    "INSERT INTO strategy_configs(sid, sid_norm, state, current_rev, effective_rev, restorable_rev, "
                    "auto_restore, auto_restore_version, created_us, updated_us) "
                    "VALUES(?, ?, 'ACTIVE', 1, 1, 1, 0, 1, 1, 1)",
                    (sid, sid),
                )
                uow.execute(
                    "INSERT INTO strategy_config_revs(sid, rev, kind, config_json, request_id, actor, created_us) "
                    "VALUES(?, 1, 'managed', '{}', ?, 'op', 1)",
                    (sid, f"req-{sid}"),
                )
            uow.execute(
                "INSERT INTO alloc_accounts(account_id, agent_id, broker_account_id, account_type, "
                "state, config_rev, members_version, account_day, last_post_us, enabled_us) "
                "VALUES('acc_c', 'htsc-01', '9990001', 'CREDIT', 'DISABLED', 1, 1, '20261221', 0, 1)"
            )
            uow.execute(
                "INSERT INTO alloc_config_revs("
                "account_id, rev, fee_ver, config_json, request_id, actor, note, created_us) "
                "VALUES('acc_c', 1, 1, '{}', 'sa6-cfg-1', 'op', 'test', 1)"
            )
        c.execute(
            "INSERT INTO alloc_owners("
            "account_id, owner, state, trade_suspended, cash_e4, fin_limit_e4, version, updated_us) "
            "VALUES('acc_c', 's1', 'ACTIVE', 0, 0, 0, 0, 1), ('acc_c', 's2', 'ACTIVE', 0, 0, 0, 0, 1)"
        )
        c.execute(
            "INSERT INTO alloc_credit_gate(account_id, stage, debt_owner, risk_rev, caps_version, caps_json) "
            "VALUES('acc_c', 'S1', 's1', 1, 1, '{\"credit_enabled\":true}')"
        )
        c.execute(
            "INSERT INTO alloc_credit_fact("
            "account_id, fact_key, kind, order_uid, corrects_fact_id, source_json, ts_us) "
            "VALUES('acc_c', 'f_rule_ok', 'RULE', NULL, NULL, '{\"adopt\":1,\"contract_key\":\"K1\"}', 1)"
        )
        f_ok = int(c.execute("SELECT fact_id FROM alloc_credit_fact WHERE fact_key='f_rule_ok'").fetchone()[0])
        c.execute(
            "INSERT INTO alloc_credit_fact("
            "account_id, fact_key, kind, order_uid, corrects_fact_id, source_json, ts_us) "
            "VALUES('acc_c', 'f_ext', 'EXTERNAL', NULL, NULL, '{\"adopt\":1,\"contract_key\":\"K2\"}', 1)"
        )
        f_ext = int(c.execute("SELECT fact_id FROM alloc_credit_fact WHERE fact_key='f_ext'").fetchone()[0])

        # Probe 1: missing ADMIN lock -> ABORT
        with pytest.raises(sqlite3.IntegrityError, match="genesis adoption"):
            c.execute(
                "INSERT INTO alloc_fin_contract VALUES('acc_c','K1','s1','600519.SH','20261201','20270601',"
                "'OPEN',0,0,0,10000,1,?)",
                (f_ok,),
            )

        # Acquire ADMIN lock
        c.execute(
            "INSERT INTO alloc_credit_lock(account_id, kind, holder_order_uid, admin_request_id, acquired_us) "
            "VALUES('acc_c', 'ADMIN', NULL, 'req-1', 1)"
        )

        # Probe 2: owner != debt_owner -> ABORT
        with pytest.raises(sqlite3.IntegrityError, match="genesis adoption"):
            c.execute(
                "INSERT INTO alloc_fin_contract VALUES('acc_c','K1','s2','600519.SH','20261201','20270601',"
                "'OPEN',0,0,0,10000,1,?)",
                (f_ok,),
            )

        # Probe 3: contract_key mismatch -> ABORT
        with pytest.raises(sqlite3.IntegrityError, match="genesis adoption"):
            c.execute(
                "INSERT INTO alloc_fin_contract VALUES('acc_c','K-OTHER','s1','600519.SH','20261201','20270601',"
                "'OPEN',0,0,0,10000,1,?)",
                (f_ok,),
            )

        # Probe 4: kind='EXTERNAL' (not RULE) -> ABORT
        with pytest.raises(sqlite3.IntegrityError, match="genesis adoption"):
            c.execute(
                "INSERT INTO alloc_fin_contract VALUES('acc_c','K2','s1','600519.SH','20261201','20270601',"
                "'OPEN',0,0,0,10000,1,?)",
                (f_ext,),
            )

        # Probe 5: valid genesis adoption while DISABLED under ADMIN lock -> PASS
        c.execute(
            "INSERT INTO alloc_fin_contract VALUES('acc_c','K1','s1','600519.SH','20261201','20270601',"
            "'OPEN',0,0,0,10000,1,?)",
            (f_ok,),
        )

        # Probe 6: post-enable CLAIM when state='ACTIVE' -> ABORT even with ADMIN lock & RULE(adopt=1)!
        c.execute("UPDATE alloc_accounts SET state='ACTIVE' WHERE account_id='acc_c'")
        c.execute(
            "INSERT INTO alloc_credit_fact("
            "account_id, fact_key, kind, order_uid, corrects_fact_id, source_json, ts_us) "
            "VALUES('acc_c', 'f_rule_post', 'RULE', NULL, NULL, '{\"adopt\":1,\"contract_key\":\"K3\"}', 2)"
        )
        f_post = int(c.execute("SELECT fact_id FROM alloc_credit_fact WHERE fact_key='f_rule_post'").fetchone()[0])
        with pytest.raises(sqlite3.IntegrityError, match="genesis adoption"):
            c.execute(
                "INSERT INTO alloc_fin_contract VALUES('acc_c','K3','s1','600519.SH','20261201','20270601',"
                "'OPEN',0,0,0,10000,1,?)",
                (f_post,),
            )
    finally:
        db.close()


# ---- 2. E2E 2-compact adoption -> recon -> daily interest -> 32 partial & full repay ----


@pytest.mark.asyncio
async def test_sa6_nonzero_debt_enable_reconcile_interest_and_fifo_repay(tmp_path: Path) -> None:
    state: dict[str, Any] = {
        "orders": [],
        "trades": [],
        "positions": [],
        "debts": [
            {
                "compact_id": "K-1",
                "compact_type": 48,
                "compact_status": 48,
                "symbol": "600519.SH",
                "open_date": "20261110",
                "due_date": "20270510",
                "business_balance": 30_000.0,
                "repaid_balance": 0.0,
                "real_compact_balance": 30_000.0,
                "real_compact_interest": 10.0,
            },
            {
                "compact_id": "K-2",
                "compact_type": 48,
                "compact_status": 48,
                "symbol": "000001.SZ",
                "open_date": "20261120",
                "due_date": "20270520",
                "business_balance": 20_000.0,
                "repaid_balance": 0.0,
                "real_compact_balance": 20_000.0,
                "real_compact_interest": 5.0,
            },
        ],
        "available": 200_000.0,
    }
    app, clock, svc = _make_e3_env(tmp_path, state)
    try:
        acct = app.router.get("acc_credit")
        await app.reconciler.reconcile(acct, "startup")

        web_app = create_app(svc, token=WEB_TOKEN)
        transport = httpx.ASGITransport(app=web_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8080") as client:
            # Preflight reports existing_debt and allows enable (no BROKER_DEBT_NONZERO!)
            r_pf = await client.get(
                "/api/v1/accounts/acc_credit/allocations/credit/preflight",
                headers=_web_headers(),
            )
            assert r_pf.status_code == 200
            pf = r_pf.json()
            assert pf["can_enable"] is True
            assert pf["blockers"] == []
            assert pf["existing_debt"]["adopt_ids"] == ["K-1", "K-2"]
            assert pf["existing_debt"]["requires_debt_owner"] is True
            assert len(pf["existing_debt"]["compacts"]) == 2

            # Missing debt_owner -> 422 DEBT_OWNER_REQUIRED
            r_nodo = await client.post(
                "/api/v1/accounts/acc_credit/allocations/credit/enable",
                headers=_web_headers(),
                json={
                    "confirm_account_id": "acc_credit",
                    "request_id": "nz-no-do",
                    "owners": ["s1"],
                    "debt_owner": None,
                    "fee_ver": 1,
                    "caps": _broker_caps(),
                    "expected_adopt_ids": ["K-1", "K-2"],
                    "ack_text": CREDIT_ENABLE_ACK_BROKER,
                },
            )
            assert r_nodo.status_code == 422

            # Stale expected_adopt_ids -> 409 ADOPT_SET_CHANGED
            r_stale = await client.post(
                "/api/v1/accounts/acc_credit/allocations/credit/enable",
                headers=_web_headers(),
                json={
                    "confirm_account_id": "acc_credit",
                    "request_id": "nz-stale-ids",
                    "owners": ["s1"],
                    "debt_owner": "s1",
                    "fee_ver": 1,
                    "caps": _broker_caps(),
                    "expected_adopt_ids": ["K-1"],
                    "ack_text": CREDIT_ENABLE_ACK_BROKER,
                },
            )
            assert r_stale.status_code == 409

            # Valid enable adopts both compacts & grants LIMIT = ΣP = 50,000 yuan
            r_ok = await client.post(
                "/api/v1/accounts/acc_credit/allocations/credit/enable",
                headers=_web_headers(),
                json={
                    "confirm_account_id": "acc_credit",
                    "request_id": "nz-ok-1",
                    "owners": ["s1"],
                    "debt_owner": "s1",
                    "fee_ver": 1,
                    "caps": _broker_caps(),
                    "expected_adopt_ids": ["K-1", "K-2"],
                    "ack_text": CREDIT_ENABLE_ACK_BROKER,
                },
            )
            assert r_ok.status_code == 200, r_ok.text
            body = r_ok.json()
            assert body["adopted_count"] == 2
            assert body["adopted_principal_e4"] == 500_000_000

        # Lock released, fin_limit_e4 == 500_000_000, contracts owned by s1
        assert _lock_row(app) is None
        lim = int(
            app.db.conn.execute(
                "SELECT fin_limit_e4 FROM alloc_owners WHERE account_id = 'acc_credit' AND owner = 's1'"
            ).fetchone()[0]
        )
        assert lim == 500_000_000
        contracts = list_credit_contracts(app.db.conn, "acc_credit")
        assert [(c["contract_key"], c["owner"], c["principal_e4"], c["interest_e4"]) for c in contracts] == [
            ("K-1", "s1", 300_000_000, 100_000),
            ("K-2", "s1", 200_000_000, 50_000),
        ]

        # Post-enable reconcile -> ZERO blocks, both self-audits clean!
        clock.advance_ms(2000)
        await app.reconciler.reconcile(acct, "periodic")
        assert list_credit_blocks(app.db.conn, "acc_credit") == []
        assert app.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True
        assert run_credit_self_audit(app.db.conn) == []

        # Daily interest accrual on K-1 (+1.0 yuan -> 11.0 yuan) -> INTEREST_ACCRUE cleanly
        state["debts"][0]["real_compact_interest"] = 11.0
        clock.advance_ms(2000)
        await app.reconciler.reconcile(acct, "periodic")
        assert list_credit_blocks(app.db.conn, "acc_credit") == []
        c_after_int = {c["contract_key"]: c for c in list_credit_contracts(app.db.conn, "acc_credit")}
        assert c_after_int["K-1"]["interest_e4"] == 110_000

        # Allocate cash to s1, then repay K-1 completely via DIRECT_REPAY(32) (FIFO: 30,011 yuan)
        ps = app.cache.build_physical_snapshot("acc_credit")
        assert ps is not None
        app.allocation.transfer_cash(
            "acc_credit",
            from_owner=UNASSIGNED_OWNER,
            to_owner="s1",
            amount_e4=1_000_000_000,
            request_id="nz-cash-1",
            actor="op",
            snap=ps,
            has_orphans=False,
            has_unproven_cash=False,
            now_us=clock.now_us() + 10,
        )
        r32_1 = app.oms.place_order(
            _caller(),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="nz-32-1",
                account_id="acc_credit",
                symbol="",
                biz=OrderBiz.DIRECT_REPAY,
                price_type=PriceType.LIMIT,
                amount_e4=300_110_000,
                takeover_id="tk-e3",
            ),
        )
        uid32_1 = r32_1.order.order_uid
        assert _lock_row(app)[1] == uid32_1
        state["debts"] = [state["debts"][1]]  # Broker closed K-1 via FIFO
        clock.advance_ms(2000)
        await app.reconciler.reconcile(acct, "periodic")
        assert app.oms.orders[uid32_1].credit_phase == "SETTLED"
        assert _lock_row(app) is None
        assert list_credit_blocks(app.db.conn, "acc_credit") == []
        assert [c["contract_key"] for c in list_credit_contracts(app.db.conn, "acc_credit")] == ["K-2"]

        # Pay off K-2 (20,005 yuan) -> both compacts CLOSED, audits clean!
        r32_2 = app.oms.place_order(
            _caller(),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="nz-32-2",
                account_id="acc_credit",
                symbol="",
                biz=OrderBiz.DIRECT_REPAY,
                price_type=PriceType.LIMIT,
                amount_e4=200_050_000,
                takeover_id="tk-e3",
            ),
        )
        uid32_2 = r32_2.order.order_uid
        state["debts"] = []
        clock.advance_ms(2000)
        await app.reconciler.reconcile(acct, "periodic")
        assert app.oms.orders[uid32_2].credit_phase == "SETTLED"
        assert _lock_row(app) is None
        assert list_credit_contracts(app.db.conn, "acc_credit", include_closed=False) == []
        all_c = list_credit_contracts(app.db.conn, "acc_credit", include_closed=True)
        assert len(all_c) == 2 and all(c["state"] == "CLOSED" for c in all_c)
        assert app.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True
        assert run_credit_self_audit(app.db.conn) == []
    finally:
        app.db.close()


# ---- 3. TEST mode incremental ceiling when adopted debt (50k) > max_fin_limit (10k) ----


@pytest.mark.asyncio
async def test_sa6_test_mode_incremental_limit_allows_existing_debt_above_cap(tmp_path: Path) -> None:
    state: dict[str, Any] = {
        "orders": [],
        "trades": [],
        "positions": [],
        "debts": [
            {
                "compact_id": "K-BIG",
                "compact_type": 48,
                "compact_status": 48,
                "symbol": "600519.SH",
                "open_date": "20261110",
                "due_date": "20270510",
                "business_balance": 50_000.0,
                "repaid_balance": 0.0,
                "real_compact_balance": 50_000.0,
                "real_compact_interest": 0.0,
            }
        ],
        "available": 200_000.0,
    }
    app, clock, svc = _make_e3_env(tmp_path, state)
    try:
        acct = app.router.get("acc_credit")
        await app.reconciler.reconcile(acct, "startup")

        now_us = clock.now_us()
        exp_us = now_us + 3 * 86_400 * 1_000_000
        res = svc.enable_credit_allocation_web(
            "acc_credit",
            payload={
                "request_id": "nz-test-en",
                "owners": ["s1"],
                "debt_owner": "s1",
                "fee_ver": 1,
                "caps": _test_caps(now_us, exp_us),
                "test_mode": {
                    "max_fin_limit_e4": 100_000_000,  # 10,000 yuan incremental cap < 50,000 yuan existing!
                    "max_order_notional_e4": 50_000_000,  # 5,000 yuan single-order cap
                    "expires_us": exp_us,
                },
                "expected_adopt_ids": ["K-BIG"],
                "ack_text": CREDIT_ENABLE_ACK_TEST,
            },
            actor="op",
        )
        assert res["adopted_count"] == 1
        assert res["adopted_principal_e4"] == 500_000_000

        clock.advance_ms(2000)
        await app.reconciler.reconcile(acct, "periodic")

        # LIMIT_IN 15,000 yuan -> exceeds adopted(50k) + cap(10k) = 60k -> REJECTED!
        from qmt_gateway.errors import GatewayError

        with pytest.raises(GatewayError, match="test_mode"):
            svc.alloc_credit_limit_transfer_web(
                "acc_credit",
                payload={
                    "request_id": "nz-lim-15k",
                    "from_owner": UNASSIGNED_OWNER,
                    "to_owner": "s1",
                    "amount_e4": 150_000_000,
                },
                actor="op",
            )

        # LIMIT_IN 5,000 yuan -> 55k <= 60k -> SUCCEEDS!
        ok_lim = svc.alloc_credit_limit_transfer_web(
            "acc_credit",
            payload={
                "request_id": "nz-lim-5k",
                "from_owner": UNASSIGNED_OWNER,
                "to_owner": "s1",
                "amount_e4": 50_000_000,
            },
            actor="op",
        )
        assert ok_lim["fin_limit_e4"] == 550_000_000

        # Transfer cash so cover_e4 >= 0, then MARGIN_BUY(27) for 4,000 yuan passes incremental TEST cap!
        ps = app.cache.build_physical_snapshot("acc_credit")
        assert ps is not None
        app.allocation.transfer_cash(
            "acc_credit",
            from_owner=UNASSIGNED_OWNER,
            to_owner="s1",
            amount_e4=1_000_000_000,
            request_id="nz-test-cash",
            actor="op",
            snap=ps,
            has_orphans=False,
            has_unproven_cash=False,
            now_us=clock.now_us() + 10,
        )
        r27 = app.oms.place_order(
            _caller(),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="nz-test-27-4k",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.MARGIN_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=400,  # 4,000 yuan <= 5k order cap & 10k incremental cap
                takeover_id="tk-e3",
            ),
        )
        assert r27.order.reject_code is None
        assert _lock_row(app)[1] == r27.order.order_uid
    finally:
        app.db.close()


# ---- 4. SLO / unidentifiable blockers & overdue compact warning ----


@pytest.mark.asyncio
async def test_sa6_preflight_blocks_slo_and_unidentifiable_allows_overdue_with_warning(tmp_path: Path) -> None:
    state: dict[str, Any] = {
        "orders": [],
        "trades": [],
        "positions": [],
        "debts": [
            {
                "compact_id": "K-SLO",
                "compact_type": 49,  # SLO
                "compact_status": 48,
                "symbol": "600519.SH",
                "open_date": "20261201",
                "business_balance": 5_000.0,
                "repaid_balance": 0.0,
                "real_compact_balance": 5_000.0,
                "real_compact_interest": 0.0,
            }
        ],
        "available": 200_000.0,
    }
    app, clock, svc = _make_e3_env(tmp_path, state)
    try:
        acct = app.router.get("acc_credit")
        await app.reconciler.reconcile(acct, "startup")

        pf_slo = svc.credit_preflight_web("acc_credit")
        assert pf_slo["can_enable"] is False
        assert "SLO_PRESENT" in pf_slo["blockers"]

        # Blank compact_id -> ADOPT_UNIDENTIFIABLE
        state["debts"] = [
            {
                "compact_id": "",
                "compact_type": 48,
                "compact_status": 48,
                "symbol": "600519.SH",
                "open_date": "20261201",
                "business_balance": 5_000.0,
                "repaid_balance": 0.0,
                "real_compact_balance": 5_000.0,
                "real_compact_interest": 0.0,
            }
        ]
        clock.advance_ms(2000)
        await app.reconciler.reconcile(acct, "periodic")
        pf_bad = svc.credit_preflight_web("acc_credit")
        assert pf_bad["can_enable"] is False
        assert "ADOPT_UNIDENTIFIABLE" in pf_bad["blockers"]

        # Overdue FIN compact (due_date < today) -> allowed with overdue=True warning!
        state["debts"] = [
            {
                "compact_id": "K-OVERDUE",
                "compact_type": 48,
                "compact_status": 48,
                "symbol": "600519.SH",
                "open_date": "20260501",
                "due_date": "20261101",
                "business_balance": 10_000.0,
                "repaid_balance": 0.0,
                "real_compact_balance": 10_000.0,
                "real_compact_interest": 0.0,
            }
        ]
        clock.advance_ms(2000)
        await app.reconciler.reconcile(acct, "periodic")
        pf_od = svc.credit_preflight_web("acc_credit")
        assert pf_od["can_enable"] is True
        assert pf_od["blockers"] == []
        assert pf_od["existing_debt"]["compacts"][0]["overdue"] is True
        assert pf_od["existing_debt"]["compacts"][0]["due_soon"] is True
    finally:
        app.db.close()
