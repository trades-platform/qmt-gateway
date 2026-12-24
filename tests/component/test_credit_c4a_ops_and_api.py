"""Batch C4a component & Web API tests: CREDIT admin gate (ADMIN lock + CAS), fin_limit transfer,
cash-cover transfer/adjust checks, block list & CAS unblock (incl. C3 R1 A3 no MANUAL downgrade),
retire & debt_owner switch, cancel_jobs skipping 31/32 & shutdown blocker, takeover/restore hooks,
northbound get_allocation nullable credit + safe-int guard, live snapshot wiring, and Web endpoints.
"""

from __future__ import annotations

import datetime
import json
from pathlib import Path
from typing import Any

import httpx
import msgspec
import pytest

from qmt_gateway.app import GatewayApp
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.constants import (
    E_ACCOUNT_NOT_READY,
    E_ALLOC_CASH,
    E_CONFLICT,
    E_FORBIDDEN,
    E_NOT_FOUND,
)
from qmt_gateway.core.account_cache import compute_credit_sandwich_digest
from qmt_gateway.core.allocation import UNASSIGNED_OWNER
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.cancel_jobs import enqueue_cancel_job, list_live_cancel_jobs
from qmt_gateway.core.credit_allocation import (
    JS_SAFE_INT_MAX,
    list_credit_blocks,
    record_credit_block_in_uow,
)
from qmt_gateway.core.credit_snapshot import (
    CreditCapEntry,
    CreditCapabilities,
)
from qmt_gateway.core.strategy_registry import AllocConfig, FeeSchedule, StrategyRevConfig
from qmt_gateway.core.takeover import TakeoverConfirmRequest
from qmt_gateway.domain.enums import AccountReadiness
from qmt_gateway.errors import GatewayError
from qmt_gateway.service import GatewayService
from qmt_gateway.storage.db import UnitOfWork
from qmt_gateway.web.app import create_app

AGENT_TOKEN = "credit_c4a_agent_token_0123456789_abcdef_01234"
WEB_TOKEN = "credit_c4a_web_token_0123456789_abcdef_0123456"


class _DummyFuture:
    def add_done_callback(self, _cb: Any) -> None:
        return None


class _FakeSession:
    closed: bool = False

    def send(self, *_args: Any, **_kwargs: Any) -> bool:
        return True

    def close(self, *_args: Any, **_kwargs: Any) -> None:
        self.closed = True


class _FakeRpc:
    def __init__(self) -> None:
        self._next_id = 1
        self.sent: list[tuple[str, dict[str, Any]]] = []

    def has_capacity(self) -> bool:
        return True

    def reserve_req_id(self) -> int:
        rid = self._next_id
        self._next_id += 1
        return rid

    def send_request(
        self,
        method: str,
        params: dict[str, Any],
        *,
        timeout_s: float,
        req_id: int | None = None,
        deliver_late: bool = False,
    ) -> tuple[int, Any]:
        rid = req_id if req_id is not None else self.reserve_req_id()
        self.sent.append((method, params))
        return rid, _DummyFuture()

    def fail_all(self, *_args: Any, **_kwargs: Any) -> None:
        return None


class _FakeLink:
    def __init__(self, agent_id: str = "htsc-01", link_epoch: int = 1) -> None:
        self.agent_id = agent_id
        self.instance_id = "inst-c4a"
        self.instance_gen = 1
        self.link_epoch = link_epoch
        self.codec = "json"
        self.session = _FakeSession()
        self.rpc = _FakeRpc()

    def p_acc(self, acct: Any) -> dict[str, Any]:
        return {"broker_account_id": acct.broker_account_id, "account_type": acct.account_type.value}


def _clock_at(day: int = 21, hour: int = 10, minute: int = 0) -> FakeClock:
    tz = datetime.timezone(datetime.timedelta(hours=8))
    dt = datetime.datetime(2026, 12, day, hour, minute, tzinfo=tz)
    return FakeClock(now_us=int(dt.timestamp() * 1_000_000))


def _verified_s1_caps(now_us: int, *, credit_enabled: bool = True) -> CreditCapabilities:
    exp = now_us + 86_400 * 1_000_000

    def _c(v: Any) -> CreditCapEntry:
        return CreditCapEntry(value=v, evidence_key="ev-c4a", valid_until=exp)

    return CreditCapabilities(
        credit_enabled=credit_enabled,
        caps_version=1,
        cash_formula=_c("available"),
        cash_flow_atomic=_c(True),
        asset_trade_atomic=_c(True),
        maint_scale_verified=_c(1.0),
        maint_zero_debt_sentinel_bp=_c(999_999),
        margin_ratio_source=_c("broker"),
        debt_includes_interest=_c(True),
        auto_repay_34=_c("NEVER"),
        contract_link_key=_c("compact_id"),
        repay_cash_encoding=_c("amount_float_1102"),
        fee_mode=_c("CASH"),
        repay_sell_order=_c("fifo"),
        flow_retention_days=_c(30),
        external_identify=_c(True),
        exclusive_broker_entry=_c(True),
        recovery_retention_days=_c(30),
    )


def _setup_c4a_app(
    tmp_path: Path,
    *,
    debt_owner: str | None = "s1",
    s1_cash_e4: int = 1_000_000_000,
    s1_limit_e4: int = 1_000_000_000,
    s2_cash_e4: int = 500_000_000,
    open_contract_principal_e4: int = 0,
    takeover_required: bool = False,
) -> tuple[GatewayApp, FakeClock]:
    clock = _clock_at(21, 10, 0)
    now_us = clock.now_us()
    today = clock.trading_day()
    db_path = tmp_path / "gw_c4a.db"
    cfg_text = (
        'node_id: "1"\n'
        "database:\n"
        f'  path: "{db_path.as_posix()}"\n'
        f'  backup_dir: "{(tmp_path / "backups").as_posix()}"\n'
        "logging:\n"
        f'  strategy_log_root: "{(tmp_path / "slogs").as_posix()}"\n'
        "agent_listen:\n"
        '  endpoints: ["tcp://127.0.0.1:0"]\n'
        "agents:\n"
        f'  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}\n'
        "accounts:\n"
        '  acc_credit: {agent_id: htsc-01, broker_account_id: "9990001", account_type: CREDIT}\n'
        '  acc_stock: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
        'calendar:\n  open_days: ["20261221", "20261222"]\n'
        "northbound:\n"
        '  gateway_id: "gw-c4a"\n'
        "  listeners:\n"
        '    - url: "tcp://127.0.0.1:0"\n'
    )
    cfg = load_config_text(cfg_text)
    app = GatewayApp(cfg, clock=clock)

    for sid in ("s1", "s2"):
        app.strategy_registry.create_strategy(
            sid,
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_credit", "acc_stock"),
                can_trade=True,
                exclusive_accounts=False,
                takeover_required=takeover_required,
            ),
            request_id=f"cr-{sid}",
            actor="test",
            publish=True,
        )

    caps = _verified_s1_caps(now_us)
    with UnitOfWork(app.db) as uow:
        uow.execute(
            "INSERT INTO alloc_fee_schedules(fee_ver, params_json, created_us) VALUES(1, ?, ?)",
            (FeeSchedule(fee_ver=1).params_json(), now_us),
        )
        # Shared CREDIT account (SA-5: INSERT DISABLED -> gate(credit_enabled=1) -> UPDATE ACTIVE)
        uow.execute(
            "INSERT INTO alloc_accounts("
            "account_id, agent_id, broker_account_id, account_type, state, config_rev, "
            "members_version, account_day, last_post_us, enabled_us) "
            "VALUES('acc_credit', 'htsc-01', '9990001', 'CREDIT', 'DISABLED', 1, 1, ?, 0, ?)",
            (today, now_us),
        )
        uow.execute(
            "INSERT INTO alloc_config_revs("
            "account_id, rev, fee_ver, config_json, request_id, actor, note, created_us) "
            "VALUES('acc_credit', 1, 1, ?, 'req-cfg-c', 'test', 'init', ?)",
            (AllocConfig().to_json(), now_us),
        )
        uow.execute(
            "INSERT INTO alloc_owners("
            "account_id, owner, state, trade_suspended, cash_e4, fin_limit_e4, version, updated_us) "
            "VALUES('acc_credit', 's1', 'ACTIVE', 0, ?, 0, 1, ?)",
            (s1_cash_e4, now_us),
        )
        uow.execute(
            "INSERT INTO alloc_owners("
            "account_id, owner, state, trade_suspended, cash_e4, fin_limit_e4, version, updated_us) "
            "VALUES('acc_credit', 's2', 'ACTIVE', 0, ?, 0, 1, ?)",
            (s2_cash_e4, now_us),
        )
        uow.execute(
            "INSERT INTO alloc_credit_gate("
            "account_id, stage, debt_owner, risk_rev, caps_version, caps_json, snapshot_key) "
            "VALUES('acc_credit', 'S1', ?, 1, 1, ?, 'snap-c4a-1')",
            (debt_owner, caps.to_json()),
        )
        uow.execute("UPDATE alloc_accounts SET state = 'ACTIVE' WHERE account_id = 'acc_credit'")
        if s1_cash_e4:
            uow.execute(
                "INSERT INTO alloc_journal("
                "account_id, owner, trading_day, kind, symbol, cash_delta_e4, actor, note, ts_us) "
                "VALUES('acc_credit', 's1', ?, 'TRANSFER', NULL, ?, 'test', 'seed', ?)",
                (today, s1_cash_e4, now_us),
            )
        if s2_cash_e4:
            uow.execute(
                "INSERT INTO alloc_journal("
                "account_id, owner, trading_day, kind, symbol, cash_delta_e4, actor, note, ts_us) "
                "VALUES('acc_credit', 's2', ?, 'TRANSFER', NULL, ?, 'test', 'seed', ?)",
                (today, s2_cash_e4, now_us),
            )
        if s1_limit_e4 > 0:
            uow.execute(
                "INSERT INTO alloc_credit_lock(account_id, kind, holder_order_uid, admin_request_id, acquired_us) "
                "VALUES('acc_credit', 'ADMIN', NULL, 'seed-lim', ?)",
                (now_us,),
            )
            cur = uow.execute(
                "INSERT INTO alloc_credit_fact("
                "account_id, fact_key, kind, order_uid, corrects_fact_id, source_json, ts_us) "
                "VALUES('acc_credit', 'seed-limit-s1', 'LIMIT', NULL, NULL, '{\"seed\":true}', ?)",
                (now_us,),
            )
            fid = int(cur.lastrowid or 0)
            uow.execute(
                "INSERT INTO alloc_credit_leg("
                "account_id, fact_id, contract_key, owner, order_uid, limit_delta_e4) "
                "VALUES('acc_credit', ?, NULL, 's1', NULL, ?)",
                (fid, s1_limit_e4),
            )
            uow.execute(
                "UPDATE alloc_owners SET fin_limit_e4 = ?, version = version + 1, updated_us = ? "
                "WHERE account_id = 'acc_credit' AND owner = 's1'",
                (s1_limit_e4, now_us),
            )
            uow.execute("DELETE FROM alloc_credit_lock WHERE account_id = 'acc_credit'")
        if open_contract_principal_e4 > 0:
            qty_seed = max(100, open_contract_principal_e4 // 100_000)
            px_seed = open_contract_principal_e4 // qty_seed
            cur_o = uow.execute(
                "INSERT INTO orders("
                "strategy_id, client_order_id, account_id, account_type, trading_day, "
                "exchange, symbol, biz, risk_class, side, price_type, price_e4, qty, "
                "op_type, order_type, pr_type, ref_price_e4, notional_e4, broker_tag, "
                "state, state_source, filled_qty, filled_amount_e4, trade_qty_sum, trade_amount_sum_e4, "
                "req_fingerprint, agent_id, created_us, sent_us, updated_us, version, fee_ver, "
                "credit_terms_json, credit_phase) "
                "VALUES('s1', 'seed-27-c4a', 'acc_credit', 'CREDIT', ?, "
                "'SH', '600519.SH', 'MARGIN_BUY', 'OPEN_LONG', 'BUY', 'LIMIT', ?, ?, "
                "27, 1101, 11, ?, ?, 'QGW1_SEEDC4A', "
                "'FILLED', 'BROKER', ?, ?, ?, ?, "
                "'fp-seed-c4a', 'htsc-01', ?, ?, ?, 1, 1, "
                "'{\"fee_mode\":\"CASH\",\"margin_bp\":10000}', 'WAIT')",
                (
                    today,
                    px_seed,
                    qty_seed,
                    px_seed,
                    open_contract_principal_e4,
                    qty_seed,
                    open_contract_principal_e4,
                    qty_seed,
                    open_contract_principal_e4,
                    now_us,
                    now_us,
                    now_us,
                ),
            )
            seed_uid = int(cur_o.lastrowid or 0)
            uow.execute(
                "INSERT INTO alloc_order_posted("
                "order_uid, fill_qty, principal_e4, fee_e4, pos_epoch, net_generated_e4) "
                "VALUES(?, 0, 0, 0, 0, 0)",
                (seed_uid,),
            )
            seed_order = app.repo.get_order(seed_uid)
            assert seed_order is not None
            app.allocation.post_order_change_in_uow(uow, seed_order, now_us=now_us, actor="test:seed")
            cur = uow.execute(
                "INSERT INTO alloc_credit_fact("
                "account_id, fact_key, kind, order_uid, corrects_fact_id, source_json, ts_us) "
                "VALUES('acc_credit', 'seed-open-k1', 'OPEN', ?, NULL, '{\"contract_key\":\"K-1\"}', ?)",
                (seed_uid, now_us),
            )
            fid_c = int(cur.lastrowid or 0)
            uow.execute(
                "INSERT INTO alloc_fin_contract("
                "account_id, contract_key, owner, symbol, open_day, due_day, state, "
                "principal_e4, interest_e4, fee_e4, margin_bp, version, last_fact_id) "
                "VALUES('acc_credit', 'K-1', 's1', '600519.SH', ?, '20270601', 'OPEN', ?, 0, 0, 10000, 1, ?)",
                (today, open_contract_principal_e4, fid_c),
            )
            uow.execute(
                "INSERT INTO alloc_credit_leg("
                "account_id, fact_id, contract_key, owner, order_uid, "
                "principal_delta_e4, financed_delta_e4, financed_qty_delta) "
                "VALUES('acc_credit', ?, 'K-1', 's1', ?, ?, ?, ?)",
                (fid_c, seed_uid, open_contract_principal_e4, open_contract_principal_e4, qty_seed),
            )
            uow.execute(
                "UPDATE orders SET proved_financed_e4 = ?, proved_financed_qty = ? WHERE order_uid = ?",
                (open_contract_principal_e4, qty_seed, seed_uid),
            )
            cur_fin = uow.execute(
                "INSERT INTO alloc_credit_fact("
                "account_id, fact_key, kind, order_uid, corrects_fact_id, source_json, ts_us) "
                "VALUES('acc_credit', 'seed-fin-k1', 'FINAL', ?, NULL, '{\"settled\":true}', ?)",
                (seed_uid, now_us),
            )
            fid_fin = int(cur_fin.lastrowid or 0)
            uow.execute(
                "UPDATE orders SET credit_phase = 'SETTLED', settle_fact_id = ? WHERE order_uid = ?",
                (fid_fin, seed_uid),
            )

        # Also enable a shared STOCK account so we prove STOCK stays 100% unchanged!
        uow.execute(
            "INSERT INTO alloc_accounts("
            "account_id, agent_id, broker_account_id, account_type, state, config_rev, "
            "members_version, account_day, last_post_us, enabled_us) "
            "VALUES('acc_stock', 'htsc-01', '8880001', 'STOCK', 'ACTIVE', 1, 1, ?, 0, ?)",
            (today, now_us),
        )
        uow.execute(
            "INSERT INTO alloc_config_revs("
            "account_id, rev, fee_ver, config_json, request_id, actor, note, created_us) "
            "VALUES('acc_stock', 1, 1, ?, 'req-cfg-s', 'test', 'init', ?)",
            (AllocConfig().to_json(), now_us),
        )
        uow.execute(
            "INSERT INTO alloc_owners("
            "account_id, owner, state, trade_suspended, cash_e4, fin_limit_e4, version, updated_us) "
            "VALUES('acc_stock', 's1', 'ACTIVE', 0, 500000000, 0, 1, ?)",
            (now_us,),
        )
        uow.execute(
            "INSERT INTO alloc_journal("
            "account_id, owner, trading_day, kind, symbol, cash_delta_e4, actor, note, ts_us) "
            "VALUES('acc_stock', 's1', ?, 'TRANSFER', NULL, 500000000, 'test', 'seed', ?)",
            (today, now_us),
        )

    app.strategy_registry.load_from_db()
    app.oms.load_from_db()
    link = _FakeLink("htsc-01", link_epoch=1)
    app.agents._links["htsc-01"] = link  # type: ignore[assignment]
    app.agents.set_account_state("acc_credit", AccountReadiness.READY, reason="test")
    app.agents.set_account_state("acc_stock", AccountReadiness.READY, reason="test")
    return app, clock


def _caller(sid: str) -> CallerContext:
    return CallerContext(
        caller_id=sid,
        caller_kind="strategy",
        allowed_accounts=frozenset({"acc_credit", "acc_stock"}),
        allowed_owners=frozenset({sid}),
        can_trade=True,
        observe_all=False,
    )


def _headers() -> dict[str, str]:
    return {
        "Authorization": f"Bearer {WEB_TOKEN}",
        "Origin": "http://test",
        "Content-Type": "application/json",
    }


# ---- 1. fin_limit transfer (S1 debt_owner, free_limit, ADMIN lock vs ORDER lock) ----


def test_c4a_fin_limit_transfer_s1_debt_owner_and_free_limit(tmp_path: Path) -> None:
    app, clock = _setup_c4a_app(
        tmp_path,
        s1_limit_e4=1_000_000_000,  # 100k yuan
        open_contract_principal_e4=600_000_000,  # 60k yuan used -> free_limit = 40k yuan
    )
    try:
        eng = app.oms.credit_ledger
        now = clock.now_us()

        # Non-debt_owner s2 cannot receive fin_limit_e4
        with pytest.raises(GatewayError) as exc:
            eng.transfer_fin_limit(
                "acc_credit",
                from_owner=UNASSIGNED_OWNER,
                to_owner="s2",
                amount_e4=100_000_000,
                request_id="lim-s2-forbid",
                actor="op",
                ts_us=now,
            )
        assert exc.value.code == E_FORBIDDEN

        # Allocate +20k to debt_owner s1 succeeds, bumps risk_rev, and replays idempotently
        res_in = eng.transfer_fin_limit(
            "acc_credit",
            from_owner=UNASSIGNED_OWNER,
            to_owner="s1",
            amount_e4=200_000_000,
            request_id="lim-s1-in-1",
            actor="op",
            ts_us=now,
            fin_quota_max_e4=2_000_000_000,
            fin_quota_available_e4=1_000_000_000,
        )
        assert res_in["fin_limit_e4"] == 1_200_000_000
        assert (
            eng.transfer_fin_limit(
                "acc_credit",
                from_owner=UNASSIGNED_OWNER,
                to_owner="s1",
                amount_e4=200_000_000,
                request_id="lim-s1-in-1",
                actor="op",
                ts_us=now,
            )
            == res_in
        )

        # Reclaiming > free_limit (now 60k free out of 120k) rejected
        with pytest.raises(GatewayError) as exc:
            eng.transfer_fin_limit(
                "acc_credit",
                from_owner="s1",
                to_owner=UNASSIGNED_OWNER,
                amount_e4=700_000_000,  # > 600M free_limit
                request_id="lim-s1-over",
                actor="op",
                ts_us=now,
            )
        assert exc.value.code == E_ALLOC_CASH

        # Reclaiming within free_limit (50k <= 60k, leaves 70k > 0) succeeds
        res_out = eng.transfer_fin_limit(
            "acc_credit",
            from_owner="s1",
            to_owner=UNASSIGNED_OWNER,
            amount_e4=500_000_000,
            request_id="lim-s1-out-1",
            actor="op",
            ts_us=now,
        )
        assert res_out["fin_limit_e4"] == 700_000_000

        rep = app.allocation.run_self_audit(enter_safe_mode_on_failure=False)
        assert rep.ok is True, rep.failures
    finally:
        app.db.close()


# ---- 2. Cash transfer out & ADJUST enforce cover_i >= 0 on shared CREDIT ----


def test_c4a_cash_transfer_out_and_adjust_enforce_cover_ge_0(tmp_path: Path) -> None:
    # s1 has 100k cash, 90k open contract (margin_bp=10000 -> need=90k, cover=10k)
    app, clock = _setup_c4a_app(
        tmp_path,
        s1_cash_e4=1_000_000_000,
        open_contract_principal_e4=900_000_000,
    )
    try:
        # Transferring 20k out breaches cover_after < 0 -> rejected E_ALLOC_CASH!
        with pytest.raises(GatewayError) as exc:
            app.allocation.transfer_cash(
                "acc_credit",
                from_owner="s1",
                to_owner="s2",
                amount_e4=200_000_000,
                request_id="xfer-cover-breach",
                actor="op",
                now_us=clock.now_us(),
            )
        assert exc.value.code == E_ALLOC_CASH

        # Transferring 5k out preserves cover_after >= 0 -> succeeds!
        res = app.allocation.transfer_cash(
            "acc_credit",
            from_owner="s1",
            to_owner="s2",
            amount_e4=50_000_000,
            request_id="xfer-cover-ok",
            actor="op",
            now_us=clock.now_us(),
        )
        assert res["amount_e4"] == 50_000_000

        # Negative cash ADJUST exceeding remaining 5k cover -> rejected E_ALLOC_CASH!
        with pytest.raises(GatewayError) as exc:
            app.allocation.adjust_ledger(
                "acc_credit",
                owner="s1",
                cash_delta_e4=-80_000_000,
                request_id="adj-cover-breach",
                actor="op",
                note="attempt drain cover",
                now_us=clock.now_us(),
            )
        assert exc.value.code == E_ALLOC_CASH
    finally:
        app.db.close()


# ---- 3. Block list, CAS unblock (incl. NO_REPAY_EXIT), and A3 no MANUAL downgrade ----


def test_c4a_credit_block_list_cas_unblock_and_no_manual_downgrade(tmp_path: Path) -> None:
    app, clock = _setup_c4a_app(tmp_path)
    try:
        now = clock.now_us()
        with UnitOfWork(app.db) as uow:
            record_credit_block_in_uow(
                uow,
                account_id="acc_credit",
                reason="NO_REPAY_EXIT",
                scope_key="*",
                severity="MANUAL",
                blocked_ops_json='["27","TRADE"]',
                evidence_key="manual-1",
                actor="admin",
                ts_us=now,
            )
            # C3 R1 A3: re-recording with TRANSIENT MUST NEVER downgrade MANUAL -> TRANSIENT!
            record_credit_block_in_uow(
                uow,
                account_id="acc_credit",
                reason="NO_REPAY_EXIT",
                scope_key="*",
                severity="TRANSIENT",
                blocked_ops_json='["27"]',
                evidence_key="auto-2",
                actor="system",
                ts_us=now + 1,
            )

        blocks = list_credit_blocks(app.db.conn, "acc_credit")
        assert len(blocks) == 1
        assert blocks[0]["reason"] == "NO_REPAY_EXIT"
        assert blocks[0]["severity"] == "MANUAL"

        cur_rev = int(
            app.db.conn.execute(
                "SELECT risk_rev FROM alloc_credit_gate WHERE account_id = 'acc_credit'"
            ).fetchone()[0]
        )
        # CAS mismatch rejected
        with pytest.raises(GatewayError) as exc:
            app.oms.credit_ledger.resolve_credit_block(
                "acc_credit",
                reason="NO_REPAY_EXIT",
                scope_key="*",
                request_id="unblk-bad-cas",
                actor="op",
                ts_us=now + 2,
                expected_risk_rev=cur_rev + 99,
            )
        assert exc.value.code == E_CONFLICT

        # Exact CAS resolves NO_REPAY_EXIT (never blocked by itself!)
        res = app.oms.credit_ledger.resolve_credit_block(
            "acc_credit",
            reason="NO_REPAY_EXIT",
            scope_key="*",
            request_id="unblk-ok",
            actor="op",
            ts_us=now + 3,
            expected_risk_rev=cur_rev,
        )
        assert res["resolved"] is True
        assert res["risk_rev"] > cur_rev
        assert list_credit_blocks(app.db.conn, "acc_credit") == []

        # Missing block returns E_NOT_FOUND
        with pytest.raises(GatewayError) as exc:
            app.oms.credit_ledger.resolve_credit_block(
                "acc_credit",
                reason="NO_REPAY_EXIT",
                scope_key="*",
                request_id="unblk-missing",
                actor="op",
                ts_us=now + 4,
            )
        assert exc.value.code == E_NOT_FOUND
    finally:
        app.db.close()


# ---- 4. Retire & debt_owner switch enforce zero contracts / zero limit / zero lock ----


def test_c4a_retire_and_switch_debt_owner_enforcement(tmp_path: Path) -> None:
    app, clock = _setup_c4a_app(
        tmp_path,
        s1_cash_e4=0,
        s1_limit_e4=100_000_000,
        open_contract_principal_e4=0,
    )
    try:
        # Cannot retire s1 while fin_limit_e4 > 0
        with pytest.raises(GatewayError) as exc:
            app.strategy_registry.retire_alloc_owner(
                "acc_credit", "s1", expected_members_version=1, request_id="ret-1", actor="op"
            )
        assert exc.value.code == E_CONFLICT

        # Cannot switch debt_owner away from s1 while fin_limit_e4 > 0
        with pytest.raises(GatewayError) as exc:
            app.oms.credit_ledger.switch_debt_owner(
                "acc_credit", new_debt_owner="s2", request_id="sw-1", actor="op", ts_us=clock.now_us()
            )
        assert exc.value.code == E_CONFLICT

        # Reclaim s1's entire limit to 0 -> still cannot retire s1 while s1 is debt_owner!
        app.oms.credit_ledger.transfer_fin_limit(
            "acc_credit",
            from_owner="s1",
            to_owner=UNASSIGNED_OWNER,
            amount_e4=100_000_000,
            request_id="lim-zero",
            actor="op",
            ts_us=clock.now_us(),
        )
        with pytest.raises(GatewayError) as exc:
            app.strategy_registry.retire_alloc_owner(
                "acc_credit", "s1", expected_members_version=1, request_id="ret-2", actor="op"
            )
        assert exc.value.code == E_CONFLICT

        # Switch debt_owner s1 -> s2 succeeds and bumps risk_rev, then retiring s1 succeeds!
        sw = app.oms.credit_ledger.switch_debt_owner(
            "acc_credit", new_debt_owner="s2", request_id="sw-2", actor="op", ts_us=clock.now_us()
        )
        assert sw["old_debt_owner"] == "s1" and sw["new_debt_owner"] == "s2"

        new_mv = app.strategy_registry.retire_alloc_owner(
            "acc_credit", "s1", expected_members_version=1, request_id="ret-3", actor="op"
        )
        assert new_mv == 2
    finally:
        app.db.close()


# ---- 5. cancel_jobs skips 31/32 & safe_to_shutdown blocks on pending credit ----


def test_c4a_cancel_jobs_skips_31_32_and_shutdown_blocks_on_credit_pending(tmp_path: Path) -> None:
    app, clock = _setup_c4a_app(tmp_path, open_contract_principal_e4=100_000_000)
    try:
        now = clock.now_us()
        today = clock.trading_day()
        # Insert open shared CREDIT orders: 33 (risk-increasing) and 32 (repayment - MUST NOT be cancelled!)
        with UnitOfWork(app.db) as uow:
            c33 = uow.execute(
                "INSERT INTO orders("
                "strategy_id, client_order_id, account_id, account_type, trading_day, "
                "exchange, symbol, biz, risk_class, side, price_type, price_e4, qty, "
                "op_type, order_type, pr_type, ref_price_e4, notional_e4, broker_tag, "
                "broker_order_id, state, state_source, req_fingerprint, agent_id, "
                "created_us, sent_us, updated_us, version, fee_ver, credit_terms_json, credit_phase) "
                "VALUES('s1', 'cj-33', 'acc_credit', 'CREDIT', ?, 'SH', '600519.SH', "
                "'COLLATERAL_BUY', 'OPEN_LONG', 'BUY', 'LIMIT', 100000, 100, 33, 1101, 11, "
                "100000, 10000000, 'QGW1_CJ33', 'SYS33', 'ACCEPTED', 'BROKER', 'fp33', 'htsc-01', "
                "?, ?, ?, 1, 1, '{\"fee_mode\":\"CASH\",\"margin_bp\":10000}', 'WAIT')",
                (today, now, now, now),
            )
            uid33 = int(c33.lastrowid or 0)
            c32 = uow.execute(
                "INSERT INTO orders("
                "strategy_id, client_order_id, account_id, account_type, trading_day, "
                "exchange, symbol, biz, risk_class, side, price_type, price_e4, qty, amount_e4, "
                "op_type, order_type, pr_type, ref_price_e4, notional_e4, broker_tag, "
                "broker_order_id, state, state_source, req_fingerprint, agent_id, "
                "created_us, sent_us, updated_us, version, fee_ver, credit_terms_json, credit_phase) "
                "VALUES('s1', 'cj-32', 'acc_credit', 'CREDIT', ?, 'NA', '', "
                "'DIRECT_REPAY', 'NON_TRADE', 'NONE', 'LIMIT', 0, 0, 50000000, 32, 1102, 11, "
                "0, 50000000, 'QGW1_CJ32', 'SYS32', 'ACCEPTED', 'BROKER', 'fp32', 'htsc-01', "
                "?, ?, ?, 1, 1, '{\"fee_mode\":\"CASH\",\"margin_bp\":10000}', 'WAIT')",
                (today, now, now, now),
            )
            uid32 = int(c32.lastrowid or 0)
            job_id = enqueue_cancel_job(
                uow, kind="STOP", scope="ACCOUNT", scope_id="acc_credit", actor="op", now_us=now
            )

        app.oms.load_from_db()
        runner = app.cancel_jobs
        job_row = next(j for j in list_live_cancel_jobs(app.db.conn) if j.job_id == job_id)
        targets = runner._matching_open_orders(job_row)
        target_uids = [o.order_uid for o in targets]
        assert uid33 in target_uids
        assert uid32 not in target_uids  # 32 NEVER targeted by cancel_jobs!

        readiness = runner.safe_to_shutdown()
        assert readiness.safe is False
        assert any(b.code == "SHUTDOWN_WITH_CREDIT_PENDING" for b in readiness.blockers)
    finally:
        app.db.close()


# ---- 6. Takeover blocked by pending credit lock/order & never clears credit blocks ----


def test_c4a_takeover_blocked_by_pending_credit_lock_and_preserves_blocks(tmp_path: Path) -> None:
    app, clock = _setup_c4a_app(tmp_path, takeover_required=True)
    try:
        now = clock.now_us()
        # Hold ADMIN lock + insert a credit block
        with UnitOfWork(app.db) as uow:
            uow.execute(
                "INSERT INTO alloc_credit_lock(account_id, kind, holder_order_uid, admin_request_id, acquired_us) "
                "VALUES('acc_credit', 'ADMIN', NULL, 'tk-lock', ?)",
                (now,),
            )
            record_credit_block_in_uow(
                uow,
                account_id="acc_credit",
                reason="NO_REPAY_EXIT",
                scope_key="*",
                severity="TRANSIENT",
                blocked_ops_json='["27"]',
                evidence_key="tk-ev",
                actor="system",
                ts_us=now,
            )

        app.takeover.on_session_active("s1", "sess-1")
        snap = app.strategy_registry.generation.strategies["s1"]
        res = app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-1",
                strategy_id="s1",
                session_id="sess-1",
                takeover_id="tk-1",
                basis={"effective_rev": snap.effective_rev},
                adopt_uids=[],
            )
        )
        assert res.accepted is False
        assert res.reason == "credit_lock_held"
        # Credit block MUST NOT be cleared!
        assert len(list_credit_blocks(app.db.conn, "acc_credit")) == 1

        # Release lock -> takeover succeeds while still preserving NO_REPAY_EXIT block!
        with UnitOfWork(app.db) as uow:
            uow.execute("DELETE FROM alloc_credit_lock WHERE account_id = 'acc_credit'")
        res2 = app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-1",
                strategy_id="s1",
                session_id="sess-1",
                takeover_id="tk-2",
                basis={"effective_rev": snap.effective_rev},
                adopt_uids=[],
            )
        )
        assert res2.accepted is True
        assert len(list_credit_blocks(app.db.conn, "acc_credit")) == 1
    finally:
        app.db.close()


# ---- 7. Restore marks RESTORE_PENDING, invalidates snapshot_key, preserves lock ----


def test_c4a_restore_marks_restore_pending_and_invalidates_credit_snapshot(tmp_path: Path) -> None:
    app, clock = _setup_c4a_app(tmp_path)
    try:
        now = clock.now_us()
        with UnitOfWork(app.db) as uow:
            uow.execute(
                "INSERT OR REPLACE INTO meta(key, value) VALUES('restore_pending', 'batch-c4a-1')"
            )
            uow.execute(
                "INSERT INTO alloc_credit_lock(account_id, kind, holder_order_uid, admin_request_id, acquired_us) "
                "VALUES('acc_credit', 'ADMIN', NULL, 'pre-restore-lk', ?)",
                (now,),
            )

        app.restore.on_gateway_startup()

        # Verify RESTORE_PENDING inserted without blocking CONFIRM_TAKEOVER, snapshot_key cleared, lock preserved!
        blocks = list_credit_blocks(app.db.conn, "acc_credit")
        rp = [b for b in blocks if b["reason"] == "RESTORE_PENDING"]
        assert len(rp) == 1
        assert rp[0]["severity"] == "MANUAL"
        assert "TRADE" in rp[0]["blocked_ops"]
        assert "CONFIRM_TAKEOVER" not in rp[0]["blocked_ops"]

        sk = app.db.conn.execute(
            "SELECT snapshot_key FROM alloc_credit_gate WHERE account_id = 'acc_credit'"
        ).fetchone()[0]
        assert sk is None

        lk = app.db.conn.execute(
            "SELECT kind, admin_request_id FROM alloc_credit_lock WHERE account_id = 'acc_credit'"
        ).fetchone()
        assert tuple(lk) == ("ADMIN", "pre-restore-lk")
    finally:
        app.db.close()


# ---- 8. Northbound get_allocation nullable credit & JS safe-int overflow guard ----


def test_c4a_northbound_get_allocation_nullable_credit_and_safe_int_guard(tmp_path: Path) -> None:
    app, _clock = _setup_c4a_app(
        tmp_path,
        s1_cash_e4=1_000_000_000,
        s1_limit_e4=1_000_000_000,
        open_contract_principal_e4=400_000_000,
    )
    try:
        svc = GatewayService(app)
        # STOCK account: credit is None and omitted from encoded JSON
        stock_dto = svc.get_allocation_view(_caller("s1"), "acc_stock")
        assert stock_dto.credit is None
        stock_wire = json.loads(msgspec.json.encode(stock_dto))
        assert "credit" not in stock_wire

        # CREDIT account: credit sub-object populated accurately
        cred_dto = svc.get_allocation_view(_caller("s1"), "acc_credit")
        assert cred_dto.credit is not None
        assert cred_dto.credit.fin_limit_e4 == 1_000_000_000
        assert cred_dto.credit.principal_debt_e4 == 400_000_000
        assert cred_dto.credit.free_limit_e4 == 600_000_000
        # 100k seed cash - 10.40 yuan CASH fee on seeded 40k MARGIN_BUY - 40k margin need = 59,989.60 yuan
        assert cred_dto.credit.cover_e4 == 599_896_000
        assert cred_dto.credit.ready is False  # live snapshot not yet populated -> ready=False, account fields null
        assert cred_dto.credit.account.fin_quota_available_e4 is None

        # Overflow > 2^53 - 1 -> affected field becomes None, ready=False, CREDIT_STALE appended!
        huge = JS_SAFE_INT_MAX + 1_000_000_000
        with UnitOfWork(app.db) as uow:
            uow.execute(
                "UPDATE alloc_owners SET cash_e4 = ? WHERE account_id = 'acc_credit' AND owner = 's1'",
                (huge,),
            )
        cred_ovf = svc.get_allocation_view(_caller("s1"), "acc_credit")
        assert cred_ovf.credit is not None
        assert cred_ovf.credit.cover_e4 is None
        assert cred_ovf.credit.ready is False
        assert "CREDIT_STALE" in cred_ovf.credit.account.blocks
    finally:
        app.db.close()


# ---- 9. Web API credit endpoints & STOCK credit=None + live snapshot fail-closed ----


@pytest.mark.asyncio
async def test_c4a_web_api_credit_endpoints_and_live_snapshot_wiring(tmp_path: Path) -> None:
    app, clock = _setup_c4a_app(
        tmp_path,
        s1_cash_e4=1_000_000_000,
        s1_limit_e4=1_000_000_000,
        open_contract_principal_e4=200_000_000,
    )
    try:
        # Live snapshot provider defaults fail-closed when credit_enabled=False
        with UnitOfWork(app.db) as uow:
            record_credit_block_in_uow(
                uow,
                account_id="acc_credit",
                reason="NO_REPAY_EXIT",
                scope_key="*",
                severity="TRANSIENT",
                blocked_ops_json='["27"]',
                evidence_key="web-ev",
                actor="system",
                ts_us=clock.now_us(),
            )
        svc = GatewayService(app)
        web_app = create_app(svc, token=WEB_TOKEN)
        transport = httpx.ASGITransport(app=web_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # STOCK account returns credit: None
            rs = await client.get("/api/v1/accounts/acc_stock/allocations", headers=_headers())
            assert rs.status_code == 200
            assert rs.json()["credit"] is None

            # CREDIT account returns rich credit summary
            rc = await client.get("/api/v1/accounts/acc_credit/allocations", headers=_headers())
            assert rc.status_code == 200
            cj = rc.json()["credit"]
            assert cj is not None
            assert cj["stage"] == "S1"
            assert cj["debt_owner"] == "s1"
            assert len(cj["contracts"]) == 1
            assert any(b["reason"] == "NO_REPAY_EXIT" for b in cj["blocks"])

            # GET contracts endpoint
            r_con = await client.get(
                "/api/v1/accounts/acc_credit/allocations/credit/contracts", headers=_headers()
            )
            assert r_con.status_code == 200
            assert len(r_con.json()["items"]) == 1

            # H2 probe: without VALID CreditSnapshot, POST fin_limit transfer with 1e15 MUST fail closed!
            r_lim_fail = await client.post(
                "/api/v1/accounts/acc_credit/allocations/credit/limit-transfer",
                headers=_headers(),
                json={
                    "confirm_account_id": "acc_credit",
                    "request_id": "web-lim-no-snap",
                    "from_owner": UNASSIGNED_OWNER,
                    "to_owner": "s1",
                    "amount_e4": 10**15,
                },
            )
            assert r_lim_fail.status_code != 200
            assert r_lim_fail.json()["error"]["code"] == E_ACCOUNT_NOT_READY

            # Seed real verified CreditSnapshot refresh + real T1/T2 digest + flow_cutoff_us -> VALID!
            acct_c = app.router.get("acc_credit")
            good_acc_payload: dict[str, Any] = {
                "account": {
                    "broker_account_id": "9990001",
                    "account_type": "CREDIT",
                    "total_asset": 200_000.0,
                    "available": 100_000.0,
                    "frozen": 0.0,
                    "total_debt": 20_000.0,
                    "fin_debt": 20_000.0,
                    "slo_debt": 0.0,
                    "maintenance_ratio": 10.0,
                    "available_margin": 100_000.0,
                    "fin_quota_max": 200_000.0,
                    "fin_quota_enable": 100_000.0,
                },
                "debts": [
                    {
                        "compact_id": "K-1",
                        "compact_type": 48,
                        "compact_status": 48,
                        "symbol": "600519.SH",
                        "business_balance": 20_000.0,
                        "repaid_balance": 0.0,
                        "real_compact_balance": 20_000.0,
                        "real_compact_interest": 0.0,
                    }
                ],
                "debts_source": "get_unclosed_compacts",
            }

            async def _verified_rpc(_acct: Any, method: str, _params: dict[str, Any]) -> dict[str, Any]:
                if method == "query_account":
                    return good_acc_payload
                return {"positions": []}

            app.cache.set_rpc_caller(_verified_rpc, link_epoch_lookup=lambda _aid: 1)
            t1_dig = compute_credit_sandwich_digest([], [])
            await app.cache.refresh(acct_c, link_epoch=1, instance_id="inst-c4a")
            t2_dig = compute_credit_sandwich_digest([], [])
            app.cache.record_credit_sandwich_evidence(
                "acc_credit",
                t1_digest=t1_dig,
                t2_digest=t2_dig,
                t2_us=clock.now_us(),
                flow_cutoff_us=clock.now_us(),
                link_epoch=1,
                instance_id="inst-c4a",
            )
            assert app._build_live_credit_snapshot("acc_credit").ready is True

            # POST fin_limit transfer endpoint now succeeds within broker quota!
            r_lim = await client.post(
                "/api/v1/accounts/acc_credit/allocations/credit/limit-transfer",
                headers=_headers(),
                json={
                    "confirm_account_id": "acc_credit",
                    "request_id": "web-lim-1",
                    "from_owner": UNASSIGNED_OWNER,
                    "to_owner": "s1",
                    "amount_e4": 100_000_000,
                },
            )
            assert r_lim.status_code == 200
            assert r_lim.json()["fin_limit_e4"] == 1_100_000_000

            # POST unblock endpoint (CAS)
            r_ub = await client.post(
                "/api/v1/accounts/acc_credit/allocations/credit/unblock",
                headers=_headers(),
                json={
                    "confirm_account_id": "acc_credit",
                    "request_id": "web-ub-1",
                    "reason": "NO_REPAY_EXIT",
                    "scope_key": "*",
                },
            )
            assert r_ub.status_code == 200
            assert r_ub.json()["resolved"] is True

        # Verify _fresh_physical_snapshot passes instance_id to cache.refresh (C1 R1 advisory)
        seen_instance_ids: list[str | None] = []
        orig_refresh = app.cache.refresh

        async def _spy_refresh(acct: Any, *, link_epoch: int | None = None, instance_id: str | None = None) -> None:
            seen_instance_ids.append(instance_id)
            _ = (acct, link_epoch, orig_refresh)

        app.cache.refresh = _spy_refresh  # type: ignore[method-assign]
        await svc._fresh_physical_snapshot("acc_credit")
        assert seen_instance_ids == ["inst-c4a"]

        # Live snapshot provider fail-closed when credit_enabled=false (SA-5c: disable account before clearing flag)
        with UnitOfWork(app.db) as uow:
            uow.execute("UPDATE alloc_accounts SET state = 'DISABLED' WHERE account_id = 'acc_credit'")
            uow.execute(
                "UPDATE alloc_credit_gate SET caps_json = ? WHERE account_id = 'acc_credit'",
                (_verified_s1_caps(clock.now_us(), credit_enabled=False).to_json(),),
            )
        snap_off = app._build_live_credit_snapshot("acc_credit")
        assert snap_off.ready is False
        assert "credit_disabled" in snap_off.reasons
    finally:
        app.db.close()


# ---- 10. H1 + H2 regression: live CreditSnapshot VALID/BLOCK/RETRY & LIMIT_IN fail-closed ----


@pytest.mark.asyncio
async def test_c4a_h1_h2_live_snapshot_sandwich_and_limit_in_fail_closed(tmp_path: Path) -> None:
    app, clock = _setup_c4a_app(
        tmp_path,
        s1_cash_e4=1_000_000_000,
        s1_limit_e4=1_000_000_000,  # 100k yuan
        open_contract_principal_e4=0,
    )
    try:
        svc = GatewayService(app)
        acct_c = app.router.get("acc_credit")
        good_acc_payload: dict[str, Any] = {
            "account": {
                "broker_account_id": "9990001",
                "account_type": "CREDIT",
                "total_asset": 200_000.0,
                "available": 100_000.0,
                "frozen": 0.0,
                "total_debt": 0.0,
                "fin_debt": 0.0,
                "slo_debt": 0.0,
                "maintenance_ratio": 99.9999,
                "available_margin": 100_000.0,
                "fin_quota_max": 150_000.0,  # U_L = 50k yuan (500M e4)
                "fin_quota_enable": 50_000.0,  # avail = 50k yuan (500M e4)
            },
            "debts": [],
            "debts_source": "get_unclosed_compacts",
        }

        async def _rpc(_acct: Any, method: str, _params: dict[str, Any]) -> dict[str, Any]:
            if method == "query_account":
                return good_acc_payload
            return {"positions": []}

        app.cache.set_rpc_caller(_rpc, link_epoch_lookup=lambda _aid: 1)

        # H2a: GatewayService rejects LIMIT_IN(1e15) loudly when snapshot is missing!
        with pytest.raises(GatewayError) as exc:
            svc.alloc_credit_limit_transfer_web(
                "acc_credit",
                payload={
                    "request_id": "h2-no-snap-1e15",
                    "from_owner": UNASSIGNED_OWNER,
                    "to_owner": "s1",
                    "amount_e4": 10**15,
                },
                actor="op",
            )
        assert exc.value.code == E_ACCOUNT_NOT_READY

        # H2b: Direct transfer_fin_limit ALSO rejects LIMIT_IN when fin_quota_* is None!
        with pytest.raises(GatewayError) as exc:
            app.oms.credit_ledger.transfer_fin_limit(
                "acc_credit",
                from_owner=UNASSIGNED_OWNER,
                to_owner="s1",
                amount_e4=10**15,
                request_id="h2-direct-none",
                actor="op",
                ts_us=clock.now_us(),
            )
        assert exc.value.code == E_ACCOUNT_NOT_READY

        # H1a: Refresh without sandwich evidence -> BLOCK (missing_sandwich_digest + FLOW_GAP)
        await app.cache.refresh(acct_c, link_epoch=1, instance_id="inst-c4a")
        res_no_dig = app._build_live_credit_snapshot("acc_credit")
        assert res_no_dig.status == "BLOCK"
        assert "missing_sandwich_digest" in res_no_dig.reasons
        assert "FLOW_GAP" in res_no_dig.reasons

        # H1b: Mismatched real T1 vs T2 digest -> RETRY
        d1 = compute_credit_sandwich_digest([{"order_sys_id": "O1", "status": 50, "traded_volume": 0}], [])
        d2 = compute_credit_sandwich_digest([{"order_sys_id": "O1", "status": 56, "traded_volume": 100}], [])
        app.cache.record_credit_sandwich_evidence(
            "acc_credit",
            t1_digest=d1,
            t2_digest=d2,
            t2_us=clock.now_us(),
            flow_cutoff_us=clock.now_us(),
            link_epoch=1,
            instance_id="inst-c4a",
        )
        res_retry = app._build_live_credit_snapshot("acc_credit")
        assert res_retry.status == "RETRY"
        assert "sandwich_t1_t2_mismatch" in res_retry.reasons

        # H1c: Matching digests WITHOUT flow_cutoff_us -> BLOCK (FLOW_GAP)
        app.cache.record_credit_sandwich_evidence(
            "acc_credit",
            t1_digest=d1,
            t2_digest=d1,
            t2_us=clock.now_us(),
            flow_cutoff_us=None,
            link_epoch=1,
            instance_id="inst-c4a",
        )
        res_gap = app._build_live_credit_snapshot("acc_credit")
        assert res_gap.status == "BLOCK"
        assert "FLOW_GAP" in res_gap.reasons

        # H1d: Matching real digests + flow_cutoff_us >= t2_us -> VALID!
        app.cache.record_credit_sandwich_evidence(
            "acc_credit",
            t1_digest=d1,
            t2_digest=d1,
            t2_us=clock.now_us(),
            flow_cutoff_us=clock.now_us(),
            link_epoch=1,
            instance_id="inst-c4a",
        )
        res_ok = app._build_live_credit_snapshot("acc_credit")
        assert res_ok.status == "VALID" and res_ok.ready is True and res_ok.snapshot is not None

        # H2c: With VALID snapshot, LIMIT_IN exceeding broker quota (60k > 50k U_L/avail) is REJECTED!
        with pytest.raises(GatewayError) as exc:
            svc.alloc_credit_limit_transfer_web(
                "acc_credit",
                payload={
                    "request_id": "h2-over-quota",
                    "from_owner": UNASSIGNED_OWNER,
                    "to_owner": "s1",
                    "amount_e4": 600_000_000,
                },
                actor="op",
            )
        assert exc.value.code == E_ALLOC_CASH

        # Within broker quota (20k <= 50k) succeeds!
        ok_lim = svc.alloc_credit_limit_transfer_web(
            "acc_credit",
            payload={
                "request_id": "h2-ok-quota",
                "from_owner": UNASSIGNED_OWNER,
                "to_owner": "s1",
                "amount_e4": 200_000_000,
            },
            actor="op",
        )
        assert ok_lim["fin_limit_e4"] == 1_200_000_000

        # H1e: A new refresh invalidates prior sandwich evidence until fresh T1/T2 is captured!
        await app.cache.refresh(acct_c, link_epoch=1, instance_id="inst-c4a")
        res_after = app._build_live_credit_snapshot("acc_credit")
        assert res_after.status == "BLOCK"
        assert "missing_sandwich_digest" in res_after.reasons
    finally:
        app.db.close()
