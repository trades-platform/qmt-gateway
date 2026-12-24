"""Batch C2 SQLite DDL & trigger counter-example tests (R7.5-C rev5 §§3.1, 3.2, 16)."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from qmt_gateway.storage.db import Database
from qmt_gateway.storage.migrate import SCHEMA_VERSION, migrate


def _setup_credit_db(
    tmp_path: Path,
    *,
    stage: str = "S1",
    debt_owner: str | None = "sx",
    auto_repay_34: str = "NEVER",
    state: str = "ACTIVE",
) -> Database:
    db = Database(tmp_path / "credit_c2.db")
    migrate(db, node_id="1")
    c = db.conn
    assert int(c.execute("PRAGMA user_version").fetchone()[0]) == SCHEMA_VERSION == 1
    assert int(c.execute("PRAGMA foreign_keys").fetchone()[0]) == 1
    assert int(c.execute("PRAGMA recursive_triggers").fetchone()[0]) == 1

    now = 1_796_390_000_000_000
    c.execute("BEGIN IMMEDIATE")
    c.execute("INSERT INTO agents(agent_id, provider) VALUES('htsc-01', 'htsc')")
    c.execute(
        "INSERT INTO accounts("
        "account_id, provider, agent_id, broker_account_id, account_type, enabled, created_us, updated_us) "
        "VALUES('acc_c', 'htsc', 'htsc-01', '8880002', 'CREDIT', 1, ?, ?)",
        (now, now),
    )
    c.execute(
        "INSERT INTO accounts("
        "account_id, provider, agent_id, broker_account_id, account_type, enabled, created_us, updated_us) "
        "VALUES('acc_excl', 'htsc', 'htsc-01', '8880009', 'CREDIT', 1, ?, ?)",
        (now, now),
    )
    fs_json = json.dumps(
        {"schema": 1, "commission_ppm": 250, "min_commission_e4": 50_000, "stamp_duty_ppm": 500, "transfer_fee_ppm": 10}
    )
    c.execute("INSERT INTO alloc_fee_schedules(fee_ver, params_json, created_us) VALUES(1, ?, ?)", (fs_json, now))
    for sid in ("sx", "sy"):
        c.execute(
            "INSERT INTO strategy_configs(sid, sid_norm, state, current_rev, effective_rev, restorable_rev, "
            "auto_restore, auto_restore_version, created_us, updated_us) VALUES(?, ?, 'ACTIVE', 1, 1, 1, 0, 1, ?, ?)",
            (sid, sid, now, now),
        )
        c.execute(
            "INSERT INTO strategy_config_revs(sid, rev, kind, config_json, request_id, actor, created_us) "
            "VALUES(?, 1, 'managed', '{}', ?, 'op', ?)",
            (sid, f"req-{sid}", now),
        )
    init_state = "SHADOW" if state == "SHADOW" else "DISABLED"
    c.execute(
        "INSERT INTO alloc_accounts(account_id, agent_id, broker_account_id, account_type, state, "
        "config_rev, members_version, account_day, last_post_us, enabled_us) "
        "VALUES('acc_c', 'htsc-01', '8880002', 'CREDIT', ?, 1, 1, '20261223', 0, ?)",
        (init_state, now),
    )
    c.execute(
        "INSERT INTO alloc_config_revs(account_id, rev, fee_ver, config_json, request_id, actor, created_us) "
        "VALUES('acc_c', 1, 1, '{}', 'en-1', 'op', ?)",
        (now,),
    )
    for sid in ("sx", "sy"):
        c.execute(
            "INSERT INTO alloc_owners("
            "account_id, owner, state, trade_suspended, cash_e4, fin_limit_e4, version, updated_us) "
            "VALUES('acc_c', ?, 'ACTIVE', 0, 1000000000, 0, 1, ?)",
            (sid, now),
        )
    caps = json.dumps({"credit_enabled": True, "auto_repay_34": {"value": auto_repay_34}})
    c.execute(
        "INSERT INTO alloc_credit_gate(account_id, stage, debt_owner, risk_rev, caps_version, caps_json) "
        "VALUES('acc_c', ?, ?, 1, 1, ?)",
        (stage, debt_owner, caps),
    )
    if state != init_state:
        c.execute("UPDATE alloc_accounts SET state = ? WHERE account_id = 'acc_c'", (state,))
    c.execute("COMMIT")
    return db


def _insert_order(
    c: sqlite3.Connection,
    *,
    account_id: str = "acc_c",
    sid: str = "sx",
    cid: str = "cid-1",
    biz: str = "MARGIN_BUY",
    side: str = "BUY",
    qty: int = 100,
    price_e4: int = 100_000,
    amount_e4: int | None = None,
    op_type: int = 27,
    state: str = "ACCEPTED",
    state_source: str = "BROKER",
    fee_ver: int | None = 1,
    credit_terms_json: str | None = '{"margin_bp":10000,"fee_mode":"CASH"}',
    credit_phase: str | None = "WAIT",
    broker_order_id: str | None = None,
    sent_us: int | None = 1,
    tag: str | None = None,
    or_clause: str = "",
) -> int:
    now = 1_796_390_000_000_000
    risk_cls = "OPEN_LONG" if side == "BUY" else ("REDUCE" if side == "SELL" else "NON_TRADE")
    cur = c.execute(
        f"INSERT {or_clause} INTO orders("
        "strategy_id, client_order_id, account_id, account_type, trading_day, exchange, symbol, "
        "biz, risk_class, side, price_type, price_e4, qty, amount_e4, op_type, order_type, pr_type, "
        "broker_tag, broker_order_id, state, state_source, cancel_state, req_fingerprint, agent_id, "
        "created_us, sent_us, updated_us, fee_ver, credit_terms_json, credit_phase) "
        "VALUES(?, ?, ?, 'CREDIT', '20261223', 'SH', '600519.SH', "
        "?, ?, ?, 'LIMIT', ?, ?, ?, ?, 1101, 5, ?, ?, ?, ?, 'NONE', ?, 'htsc-01', ?, ?, ?, ?, ?, ?)",
        (
            sid,
            cid,
            account_id,
            biz,
            risk_cls,
            side,
            price_e4,
            qty,
            amount_e4,
            op_type,
            tag or f"Q-{cid}",
            broker_order_id,
            state,
            state_source,
            f"fp-{cid}",
            now,
            sent_us,
            now,
            fee_ver,
            credit_terms_json,
            credit_phase,
        ),
    )
    return int(cur.lastrowid or 0)


def test_c2_sql_triggers_orders_locks_phases_and_local_reject(tmp_path: Path) -> None:
    db = _setup_credit_db(tmp_path)
    c = db.conn
    try:
        # B1.5: local never-dispatched REJECTED is exempted, has no lock, and can NEVER be revived
        rej_uid = _insert_order(
            c,
            cid="local-rej",
            biz="MARGIN_BUY",
            state="REJECTED",
            state_source="GATEWAY",
            broker_order_id=None,
            sent_us=None,
            fee_ver=None,
            credit_terms_json=None,
            credit_phase=None,
        )
        assert c.execute("SELECT COUNT(*) FROM alloc_credit_lock").fetchone()[0] == 0
        with pytest.raises(sqlite3.IntegrityError, match="local credit reject is terminal"):
            c.execute("UPDATE orders SET state = 'ACCEPTED' WHERE order_uid = ?", (rej_uid,))
        with pytest.raises(
            sqlite3.IntegrityError, match="local credit reject is terminal|illegal credit_phase transition"
        ):
            c.execute("UPDATE orders SET credit_phase = 'WAIT' WHERE order_uid = ?", (rej_uid,))

        # Dispatched REJECTED is NOT exempt
        with pytest.raises(sqlite3.IntegrityError, match="sealed terms"):
            _insert_order(
                c,
                cid="disp-rej",
                state="REJECTED",
                state_source="GATEWAY",
                sent_us=10,
                credit_terms_json=None,
                credit_phase=None,
            )

        # Exclusive CREDIT account (no alloc_accounts row) allows SHORT_SELL freely!
        _insert_order(
            c,
            account_id="acc_excl",
            cid="excl-short",
            biz="SHORT_SELL",
            side="SELL",
            op_type=28,
            fee_ver=None,
            credit_terms_json=None,
            credit_phase=None,
        )

        # Shared CREDIT rejects non-whitelisted SHORT_SELL & non-debt_owner 27
        with pytest.raises(sqlite3.IntegrityError, match="biz not whitelisted"):
            _insert_order(c, cid="bad-short", biz="SHORT_SELL", side="SELL", op_type=28)
        with pytest.raises(sqlite3.IntegrityError, match="only by the S1 debt owner"):
            _insert_order(c, cid="y-27", sid="sy", biz="MARGIN_BUY")

        # Valid 27 acquires ORDER lock and bumps risk_rev
        rr0 = int(c.execute("SELECT risk_rev FROM alloc_credit_gate WHERE account_id='acc_c'").fetchone()[0])
        uid1 = _insert_order(c, cid="x-27-1", sid="sx", biz="MARGIN_BUY")
        lk_row = c.execute("SELECT kind, holder_order_uid FROM alloc_credit_lock WHERE account_id='acc_c'").fetchone()
        assert tuple(lk_row) == ("ORDER", uid1)
        rr1 = int(c.execute("SELECT risk_rev FROM alloc_credit_gate WHERE account_id='acc_c'").fetchone()[0])
        assert rr1 > rr0

        # B1.2: second lock-bearing order blocked EVEN WITH INSERT OR IGNORE / OR REPLACE!
        for clause in ("", "OR IGNORE", "OR REPLACE"):
            with pytest.raises(sqlite3.IntegrityError, match="account credit lock is held"):
                _insert_order(
                    c,
                    cid=f"x-31-{clause}",
                    sid="sx",
                    biz="SELL_TO_REPAY",
                    side="SELL",
                    op_type=31,
                    or_clause=clause,
                )

        # B1.1 / B1.3 / ADV-a: phase->NULL, biz/amount/op_type/order_type mutation, manual lock delete all rejected
        with pytest.raises(sqlite3.IntegrityError, match="illegal credit_phase transition"):
            c.execute("UPDATE orders SET credit_phase = NULL WHERE order_uid = ?", (uid1,))
        with pytest.raises(sqlite3.IntegrityError, match="identity/terms are immutable"):
            c.execute("UPDATE orders SET biz = 'COLLATERAL_BUY' WHERE order_uid = ?", (uid1,))
        with pytest.raises(sqlite3.IntegrityError, match="identity/terms are immutable"):
            c.execute("UPDATE orders SET op_type = 33 WHERE order_uid = ?", (uid1,))
        with pytest.raises(sqlite3.IntegrityError, match="identity/terms are immutable"):
            c.execute("UPDATE orders SET order_type = 1102 WHERE order_uid = ?", (uid1,))
        with pytest.raises(sqlite3.IntegrityError, match="released only by SETTLED"):
            c.execute("DELETE FROM alloc_credit_lock WHERE account_id = 'acc_c'")
        with pytest.raises(sqlite3.IntegrityError, match="FINAL fact"):
            c.execute("UPDATE orders SET credit_phase = 'SETTLED' WHERE order_uid = ?", (uid1,))

        # R4.1: Contract OPEN with matching terms succeeds; OR REPLACE / DELETE / mismatched margin rejected!
        f_open = int(
            c.execute(
                "INSERT INTO alloc_credit_fact(account_id, fact_key, kind, order_uid, source_json, ts_us) "
                "VALUES('acc_c', 'open-1', 'OPEN', ?, '{}', 1)",
                (uid1,),
            ).lastrowid
            or 0
        )
        with pytest.raises(sqlite3.IntegrityError, match="sealed margin_bp"):
            c.execute(
                "INSERT INTO alloc_fin_contract(account_id, contract_key, owner, symbol, state, "
                "principal_e4, interest_e4, fee_e4, margin_bp, version, last_fact_id) "
                "VALUES('acc_c', 'K-BAD', 'sx', '600519.SH', 'OPEN', 100, 0, 0, 8000, 1, ?)",
                (f_open,),
            )
        c.execute(
            "INSERT INTO alloc_fin_contract(account_id, contract_key, owner, symbol, state, "
            "principal_e4, interest_e4, fee_e4, margin_bp, version, last_fact_id) "
            "VALUES('acc_c', 'K1', 'sx', '600519.SH', 'OPEN', 10000000, 0, 0, 10000, 1, ?)",
            (f_open,),
        )
        with pytest.raises(sqlite3.IntegrityError, match="never deleted"):
            c.execute("DELETE FROM alloc_fin_contract WHERE account_id='acc_c' AND contract_key='K1'")
        with pytest.raises(sqlite3.IntegrityError, match="never deleted"):
            c.execute(
                "INSERT OR REPLACE INTO alloc_fin_contract(account_id, contract_key, owner, symbol, state, "
                "principal_e4, interest_e4, fee_e4, margin_bp, version, last_fact_id) "
                "VALUES('acc_c', 'K1', 'sx', '600519.SH', 'OPEN', 10000000, 0, 0, 10000, 2, ?)",
                (f_open,),
            )
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            c.execute("UPDATE alloc_fin_contract SET owner = 'sy' WHERE account_id='acc_c' AND contract_key='K1'")

        # R4.2: LIMIT leg requires ADMIN lock (rejected under ORDER lock);
        # CORRECTION of own order allowed under ORDER lock
        f_lim = int(
            c.execute(
                "INSERT INTO alloc_credit_fact(account_id, fact_key, kind, order_uid, source_json, ts_us) "
                "VALUES('acc_c', 'lim-1', 'LIMIT', NULL, '{}', 2)"
            ).lastrowid
            or 0
        )
        with pytest.raises(sqlite3.IntegrityError, match="ADMIN lock"):
            c.execute(
                "INSERT INTO alloc_credit_leg(account_id, fact_id, owner, limit_delta_e4) "
                "VALUES('acc_c', ?, 'sx', 1000)",
                (f_lim,),
            )

        # B2.1: leg order_uid must equal fact order_uid; B2.5: self/cross-order CORRECTION rejected
        with pytest.raises(sqlite3.IntegrityError, match="fact order_uid"):
            c.execute(
                "INSERT INTO alloc_credit_leg(account_id, fact_id, owner, order_uid, cash_delta_e4) "
                "VALUES('acc_c', ?, 'sx', NULL, 0)",
                (f_open,),
            )
        with pytest.raises(sqlite3.IntegrityError, match="same order"):
            c.execute(
                "INSERT INTO alloc_credit_fact("
                "account_id, fact_key, kind, order_uid, corrects_fact_id, source_json, ts_us) "
                "VALUES('acc_c', 'corr-bad', 'CORRECTION', NULL, ?, '{}', 3)",
                (f_open,),
            )
        f_corr_own = int(
            c.execute(
                "INSERT INTO alloc_credit_fact("
                "account_id, fact_key, kind, order_uid, corrects_fact_id, source_json, ts_us) "
                "VALUES('acc_c', 'corr-own', 'CORRECTION', ?, ?, '{}', 3)",
                (uid1, f_open),
            ).lastrowid
            or 0
        )
        c.execute(
            "INSERT INTO alloc_credit_leg(account_id, fact_id, contract_key, owner, order_uid, principal_delta_e4) "
            "VALUES('acc_c', ?, 'K1', 'sx', ?, 0)",
            (f_corr_own, uid1),
        )

        # Settle uid1 with FINAL fact -> lock released automatically!
        f_fin = int(
            c.execute(
                "INSERT INTO alloc_credit_fact(account_id, fact_key, kind, order_uid, source_json, ts_us) "
                "VALUES('acc_c', 'fin-1', 'FINAL', ?, '{}', 4)",
                (uid1,),
            ).lastrowid
            or 0
        )
        c.execute(
            "UPDATE orders SET credit_phase = 'SETTLED', settle_fact_id = ? WHERE order_uid = ?",
            (f_fin, uid1),
        )
        assert c.execute("SELECT COUNT(*) FROM alloc_credit_lock WHERE account_id='acc_c'").fetchone()[0] == 0

        # B1.4: DIRECT_REPAY (32) SETTLED requires proved_debit + proved_not_exec = amount_e4
        uid32 = _insert_order(
            c, cid="x-32", sid="sx", biz="DIRECT_REPAY", side="NONE", qty=0, price_e4=0, amount_e4=10000, op_type=32
        )
        f32 = int(
            c.execute(
                "INSERT INTO alloc_credit_fact(account_id, fact_key, kind, order_uid, source_json, ts_us) "
                "VALUES('acc_c', 'fin-32', 'FINAL', ?, '{}', 5)",
                (uid32,),
            ).lastrowid
            or 0
        )
        with pytest.raises(sqlite3.IntegrityError, match="proved_debit \\+ proved_not_exec = amount_e4"):
            c.execute(
                "UPDATE orders SET credit_phase = 'SETTLED', settle_fact_id = ? WHERE order_uid = ?",
                (f32, uid32),
            )
        c.execute(
            "UPDATE orders SET proved_debit_e4 = 10000, credit_phase = 'SETTLED', settle_fact_id = ? "
            "WHERE order_uid = ?",
            (f32, uid32),
        )
        assert c.execute("SELECT COUNT(*) FROM alloc_credit_lock WHERE account_id='acc_c'").fetchone()[0] == 0

        # B10.1: blocked_ops rejects 'ALL'; accepts concrete ops
        with pytest.raises(sqlite3.IntegrityError, match="unknown op"):
            c.execute(
                "INSERT INTO alloc_credit_block(account_id, reason, scope_key, severity, blocked_ops, "
                "evidence_key, actor, ts_us) VALUES('acc_c', 'MANUAL', '*', 'MANUAL', '[\"ALL\"]', 'e1', 'op', 1)"
            )
        c.execute(
            "INSERT INTO alloc_credit_block(account_id, reason, scope_key, severity, blocked_ops, "
            "evidence_key, actor, ts_us) VALUES('acc_c', 'RESTORE_PENDING', '*', 'MANUAL', "
            "'[\"TRADE\",\"TRANSFER_OUT\"]', 'e1', 'op', 1)"
        )

        # R4.1 RENEW: same owner + same margin_bp succeeds; changing margin_bp rejected
        f_ren = int(
            c.execute(
                "INSERT INTO alloc_credit_fact(account_id, fact_key, kind, source_json, ts_us) "
                "VALUES('acc_c', 'ren-1', 'RENEW', '{\"old_contract_key\":\"K1\"}', 6)"
            ).lastrowid
            or 0
        )
        with pytest.raises(sqlite3.IntegrityError, match="same-owner same-margin RENEW"):
            c.execute(
                "INSERT INTO alloc_fin_contract(account_id, contract_key, owner, symbol, state, "
                "principal_e4, interest_e4, fee_e4, margin_bp, version, last_fact_id) "
                "VALUES('acc_c', 'K2-BAD', 'sx', '600519.SH', 'OPEN', 10000000, 0, 0, 5000, 1, ?)",
                (f_ren,),
            )
        c.execute(
            "INSERT INTO alloc_fin_contract(account_id, contract_key, owner, symbol, state, "
            "principal_e4, interest_e4, fee_e4, margin_bp, version, last_fact_id) "
            "VALUES('acc_c', 'K2', 'sx', '600519.SH', 'OPEN', 10000000, 0, 0, 10000, 1, ?)",
            (f_ren,),
        )

        # S2 hard-disabled; non-debt_owner fin_limit_e4 > 0 rejected
        with pytest.raises(sqlite3.IntegrityError):
            c.execute("UPDATE alloc_credit_gate SET stage = 'S2' WHERE account_id = 'acc_c'")
        with pytest.raises(sqlite3.IntegrityError, match="only for gate debt_owner"):
            c.execute("UPDATE alloc_owners SET fin_limit_e4 = 1000 WHERE account_id = 'acc_c' AND owner = 'sy'")

        assert c.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert c.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        db.close()


def test_c2_sql_s0_to_s1_zero_debt_refute_b24_and_34_gate(tmp_path: Path) -> None:
    # B6.34_without_NEVER + REFUTE.B2.4 (S1 with debt_owner=NULL allows 33, rejects 27/31/32)
    db = _setup_credit_db(tmp_path, stage="S1", debt_owner=None, auto_repay_34="ALWAYS")
    c = db.conn
    try:
        with pytest.raises(sqlite3.IntegrityError, match="auto_repay_34=NEVER"):
            _insert_order(c, cid="s34-bad", biz="COLLATERAL_SELL", side="SELL", op_type=34)
        for sid in ("sx", "sy"):
            for biz, side, op in (
                ("MARGIN_BUY", "BUY", 27),
                ("SELL_TO_REPAY", "SELL", 31),
                ("DIRECT_REPAY", "NONE", 32),
            ):
                with pytest.raises(sqlite3.IntegrityError, match="S1 debt owner"):
                    _insert_order(c, cid=f"{sid}-{biz}", sid=sid, biz=biz, side=side, op_type=op)
        # 33 still allowed when debt_owner=NULL!
        _insert_order(c, cid="x-33-ok", sid="sx", biz="COLLATERAL_BUY", side="BUY", op_type=33)
        assert c.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert c.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        db.close()

    # B9.1: S0 -> S1 blocked if any non-CLOSED contract exists; succeeds with zero debt
    db2 = _setup_credit_db(tmp_path / "s0", stage="S0", debt_owner=None, state="SHADOW")
    c2 = db2.conn
    try:
        f_ext = int(
            c2.execute(
                "INSERT INTO alloc_credit_fact(account_id, fact_key, kind, source_json, ts_us) "
                "VALUES('acc_c', 'ext-1', 'EXTERNAL', '{}', 1)"
            ).lastrowid
            or 0
        )
        c2.execute(
            "INSERT INTO alloc_fin_contract(account_id, contract_key, owner, symbol, state, "
            "principal_e4, interest_e4, fee_e4, margin_bp, version, last_fact_id) "
            "VALUES('acc_c', 'EXT-1', NULL, '600519.SH', 'OPEN', 50000000, 0, 0, NULL, 1, ?)",
            (f_ext,),
        )
        with pytest.raises(sqlite3.IntegrityError, match="zero debt"):
            c2.execute("UPDATE alloc_credit_gate SET stage = 'S1' WHERE account_id = 'acc_c'")
        c2.execute(
            "UPDATE alloc_fin_contract SET principal_e4 = 0, state = 'CLOSED' "
            "WHERE account_id = 'acc_c' AND contract_key = 'EXT-1'"
        )
        c2.execute("UPDATE alloc_credit_gate SET stage = 'S1', debt_owner = 'sx' WHERE account_id = 'acc_c'")
        assert c2.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert c2.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        db2.close()
