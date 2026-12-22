"""Batch B1 unit tests: error codes 4013-4019, schema v3 migration, recursive_triggers,
append-only triggers, 7-resource CAS [1,0], dangling-ref rejection, locked backup zero-K scan,
restore_admin offline tool, host-level YAML validation, and POSIX permissions.
"""

from __future__ import annotations

import base64
import io
import json
import os
import sqlite3
import stat
from pathlib import Path

import pytest

from qmt_agent import constants as agent_const
from qmt_gateway import constants as gw_const
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import (
    load_config_text,
    normalize_strategy_id,
)
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.backup import (
    RESTORE_CONFIRM_PHRASE,
    BackupError,
    create_locked_backup,
    inspect_restore_status,
    verify_backup,
)
from qmt_gateway.core.risk import RiskEngine
from qmt_gateway.core.strategy_registry import (
    AllocConfig,
    StrategyRegistry,
    StrategyRevConfig,
)
from qmt_gateway.errors import ConfigError, GatewayError
from qmt_gateway.protocol.nb_auth import derive_key
from qmt_gateway.storage.db import Database
from qmt_gateway.storage.fs_perms import check_dir_permissions, tighten_db_files
from qmt_gateway.storage.migrate import MIGRATIONS, SCHEMA_VERSION, migrate
from qmt_gateway.storage.repos import GatewayRepo, check_seq_guard
from qmt_gateway.web.errors import HTTP_STATUS
from tools import restore_admin

AGENT_TOKEN = "agent_token_0123456789_abcdef_0123456789"
STRAT_SECRET_1 = "Strat1-SECRET_0123456789_abcdefghijklmnopqrstuv"
STRAT_SECRET_2 = "Strat2-SECRET_9876543210_zyxwvutsrqponmlkjihgfe"


def _minimal_yaml(extra: str = "") -> str:
    return (
        'node_id: "1"\n'
        'agent_listen:\n'
        '  endpoints: ["tcp://127.0.0.1:7101"]\n'
        'agents:\n'
        f'  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}\n'
        'accounts:\n'
        '  acc_stock: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
        '  acc_credit: {agent_id: htsc-01, broker_account_id: "8880002", account_type: CREDIT}\n'
        f"{extra}"
    )


def _create_v2_db(path: Path) -> str:
    """Create a realistic legacy schema v2 database with orders, linked/unpriced/orphan trades, and risk switches."""
    # Start from a v1 fixture and apply only MIGRATIONS[2] so it is an authentic v2 database.
    from tests.component.test_account_discovery import V1_FIXTURE
    import shutil

    shutil.copy2(V1_FIXTURE, path)
    conn = sqlite3.connect(str(path), isolation_level=None)
    try:
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("BEGIN IMMEDIATE")
        for stmt in MIGRATIONS[2]:
            conn.execute(stmt)
        conn.execute("PRAGMA user_version = 2")
        conn.execute("INSERT OR REPLACE INTO meta(key, value) VALUES('schema_version', '2')")
        # Ensure agent + account exist
        now = 1_700_000_000_000_000
        conn.execute(
            "INSERT OR IGNORE INTO agents(agent_id, provider) VALUES('htsc-01', 'htsc')"
        )
        conn.execute(
            "INSERT OR IGNORE INTO accounts(account_id, provider, agent_id, broker_account_id, "
            "account_type, enabled, created_us, updated_us) "
            "VALUES('acc_stock', 'htsc', 'htsc-01', '8880099', 'STOCK', 1, ?, ?)",
            (now, now),
        )
        # Insert 1 order with:
        # - LINKED unpriced trade (qty=200, price_e4=0, amount_e4=0) -> SHOULD backfill
        # - LINKED unpriced trade (qty=100, price_e4=0, amount_e4=0) -> SHOULD backfill (total=300)
        # - LINKED priced trade   (qty=400, price_e4=100000, amount_e4=40000000) -> NOT counted
        # - ORPHAN unpriced trade (qty=500, price_e4=0, amount_e4=0) -> NOT counted (link_state != LINKED)
        cur = conn.execute(
            "INSERT INTO orders("
            "strategy_id, client_order_id, account_id, account_type, trading_day, exchange, symbol, "
            "biz, risk_class, side, price_type, price_e4, qty, op_type, order_type, pr_type, "
            "notional_e4, broker_tag, state, req_fingerprint, agent_id, created_us, updated_us"
            ") VALUES("
            "'s1', 'cid-1', 'acc_stock', 'STOCK', '20261222', 'SH', '600000.SH', "
            "'BUY', 'BUY', 'BUY', 'LIMIT', 100000, 1000, 23, 1101, 11, "
            "100000000, 'Q1000000001', 'PARTIAL', 'fp1', 'htsc-01', ?, ?)",
            (now, now),
        )
        oid = int(cur.lastrowid or 1)
        for tid, lstate, price, qty, amt in (
            ("t1", "LINKED", 0, 200, 0),
            ("t2", "LINKED", 0, 100, 0),
            ("t3", "LINKED", 100000, 400, 40000000),
            ("t4", "ORPHAN", 0, 500, 0),
        ):
            conn.execute(
                "INSERT INTO trades("
                "account_id, trading_day, exchange, broker_trade_id, broker_order_id, order_uid, "
                "link_state, symbol, price_e4, qty, amount_e4, source, recv_us"
                ") VALUES('acc_stock', '20261222', 'SH', ?, 'brk-1', ?, ?, '600000.SH', ?, ?, ?, 'CALLBACK', ?)",
                (tid, oid if lstate == "LINKED" else None, lstate, price, qty, amt, now),
            )
        conn.execute("COMMIT")
        db_uuid = str(conn.execute("SELECT value FROM meta WHERE key = 'db_uuid'").fetchone()[0])
    finally:
        conn.close()
    return db_uuid


# ---- 1. Error codes 4013-4019 parity ----


def test_b1_error_codes_4013_4019_parity_and_http_mapping() -> None:
    expected = {
        "E_ALLOC_CASH": 4013,
        "E_ALLOC_QTY": 4014,
        "E_ALLOC_FROZEN": 4015,
        "E_RISK_SELF_TRADE": 4016,
        "E_MARKET_CLOSED": 4017,
        "E_TAKEOVER_PENDING": 4018,
        "E_RISK_DAILY_ACTIONS": 4019,
    }
    for name, num in expected.items():
        assert getattr(gw_const, name) == name
        assert getattr(agent_const, name) == name
        assert gw_const.ERROR_CODE_NUMBERS[name] == num
        assert agent_const.ERROR_CODE_NUMBERS[name] == num
        assert GatewayError(name, "test").numeric_code == num

    for transient in ("E_MARKET_CLOSED", "E_TAKEOVER_PENDING", "E_RISK_DAILY_ACTIONS"):
        assert HTTP_STATUS[transient] == 409


# ---- 2. v2 -> v3 migration: backfill, prefix rollback, backup failure refusal, FK/integrity ----


def test_b1_v2_to_v3_migration_backfill_prefix_rollback_and_backup_refusal(tmp_path: Path) -> None:
    db_path = tmp_path / "legacy_v2.db"
    old_uuid = _create_v2_db(db_path)

    # 2a. Pre-migration backup failure MUST refuse migration and leave v2 untouched.
    db = Database(db_path)
    try:
        assert db.pragma_snapshot()["recursive_triggers"] == 1

        def _failing_backup(_from: int, _to: int) -> None:
            raise BackupError("disk full")

        with pytest.raises(BackupError, match="disk full"):
            migrate(db, node_id="1", pre_migrate_hook=_failing_backup)
        assert int(db.conn.execute("PRAGMA user_version").fetchone()[0]) == 2

        # 2b. Prefix rollback: fail midway through MIGRATIONS[3] -> DB stays cleanly at v2.
        def _fail_midway(_ver: int, idx: int, _sql: str) -> None:
            if idx == 12:
                raise RuntimeError("injected crash at stmt 12")

        with pytest.raises(RuntimeError, match="injected crash"):
            migrate(db, node_id="1", statement_hook=_fail_midway)
        assert int(db.conn.execute("PRAGMA user_version").fetchone()[0]) == 2
        assert (
            db.conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'alloc_accounts'").fetchone()
            is None
        )

        # 2c. Real pre-migration backup + full v2 -> v3 migration succeeds atomically.
        backup_dir = tmp_path / "backups"
        created_backups: list[Path] = []

        def _real_backup(_from: int, _to: int) -> None:
            res = create_locked_backup(db_path, backup_dir, tag="pre-migrate", now_us=1_700_000_100_000_000)
            assert res.backup_path is not None
            created_backups.append(res.backup_path)

        got_uuid = migrate(db, node_id="1", pre_migrate_hook=_real_backup)
        assert got_uuid == old_uuid
        assert int(db.conn.execute("PRAGMA user_version").fetchone()[0]) == SCHEMA_VERSION == 3
        assert len(created_backups) == 1
        assert check_seq_guard(db.conn) == []
        assert db.conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert db.conn.execute("PRAGMA foreign_key_check").fetchall() == []

        # Verify LINKED unpriced trades backfill (200 + 100 = 300; priced 400 and ORPHAN 500 excluded)
        unpriced = int(db.conn.execute("SELECT unpriced_qty FROM orders WHERE client_order_id = 'cid-1'").fetchone()[0])
        assert unpriced == 300
    finally:
        db.close()

    # 2d. Old v2 code (RiskEngine.load_switches_from_db) opening the pre-migration backup sees GLOBAL paused!
    v2_bkp = created_backups[0]
    ver = verify_backup(v2_bkp)
    assert ver.ok and ver.user_version == 2 and ver.global_locked and not ver.db_uuid_present

    bkp_db = Database(v2_bkp)
    try:
        bkp_repo = GatewayRepo(bkp_db)
        cfg = load_config_text(_minimal_yaml())
        risk = RiskEngine(cfg.risk, bkp_db, bkp_repo, cache=None, clock=FakeClock())  # type: ignore[arg-type]
        risk.load_switches_from_db()
        paused, reason = risk.is_paused("acc_stock", "s1")
        assert paused is True and "RESTORE_PENDING" in reason
    finally:
        bkp_db.close()


# ---- 3. recursive_triggers=ON + INSERT OR REPLACE rejected on all 3 append-only tables + immutable fee_ver ----


def test_b1_recursive_triggers_append_only_and_immutable_fee_ver(tmp_path: Path) -> None:
    db = Database(tmp_path / "append_only.db")
    try:
        migrate(db, node_id="1")
        assert int(db.conn.execute("PRAGMA recursive_triggers").fetchone()[0]) == 1

        cfg = load_config_text(_minimal_yaml())
        clock = FakeClock()
        reg = StrategyRegistry(db, cfg, AlertSink(clock=clock), clock=clock)
        reg.load_from_db()

        # Populate all 3 append-only tables
        fs = reg.get_or_create_fee_schedule()
        reg.create_strategy(
            "s1",
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_stock",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
                duplicate_session="reject",
            ),
            request_id="req-1",
            actor="test",
            publish=True,
        )
        reg.enable_allocation(
            "acc_stock",
            owners=["s1"],
            alloc_cfg=AllocConfig(),
            fee_ver=fs.fee_ver,
            account_day="20261222",
            request_id="req-alloc",
            actor="test",
        )

        # Table 1: alloc_fee_schedules — UPDATE, DELETE, INSERT OR REPLACE must all fail
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            db.conn.execute("UPDATE alloc_fee_schedules SET created_us = 1 WHERE fee_ver = ?", (fs.fee_ver,))
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            db.conn.execute("DELETE FROM alloc_fee_schedules WHERE fee_ver = ?", (fs.fee_ver,))
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            db.conn.execute(
                "INSERT OR REPLACE INTO alloc_fee_schedules(fee_ver, params_json, created_us) VALUES(?, '{}', 1)",
                (fs.fee_ver,),
            )

        # Table 2: alloc_config_revs — UPDATE, DELETE, INSERT OR REPLACE must all fail
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            db.conn.execute("UPDATE alloc_config_revs SET note = 'x' WHERE account_id = 'acc_stock' AND rev = 1")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            db.conn.execute("DELETE FROM alloc_config_revs WHERE account_id = 'acc_stock' AND rev = 1")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            db.conn.execute(
                "INSERT OR REPLACE INTO alloc_config_revs("
                "account_id, rev, fee_ver, config_json, request_id, actor, created_us) "
                "VALUES('acc_stock', 1, ?, '{}', 'r', 'a', 1)",
                (fs.fee_ver,),
            )

        # Table 3: strategy_config_revs — UPDATE, DELETE, INSERT OR REPLACE must all fail
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            db.conn.execute("UPDATE strategy_config_revs SET note = 'x' WHERE sid = 's1' AND rev = 1")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            db.conn.execute("DELETE FROM strategy_config_revs WHERE sid = 's1' AND rev = 1")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            db.conn.execute(
                "INSERT OR REPLACE INTO strategy_config_revs("
                "sid, rev, kind, config_json, request_id, actor, created_us) "
                "VALUES('s1', 1, 'unmanaged_sdk', '{}', 'r', 'a', 1)"
            )

        # Immutable orders.fee_ver
        now = clock.now_us()
        db.conn.execute("INSERT INTO agents(agent_id, provider) VALUES('htsc-01', 'htsc')")
        db.conn.execute(
            "INSERT INTO accounts(account_id, provider, agent_id, broker_account_id, account_type, "
            "enabled, created_us, updated_us) VALUES('acc_stock', 'htsc', 'htsc-01', '8880001', 'STOCK', 1, ?, ?)",
            (now, now),
        )
        cur = db.conn.execute(
            "INSERT INTO orders("
            "strategy_id, client_order_id, account_id, account_type, trading_day, exchange, symbol, "
            "biz, risk_class, side, price_type, price_e4, qty, op_type, order_type, pr_type, "
            "notional_e4, broker_tag, state, req_fingerprint, agent_id, created_us, updated_us, fee_ver"
            ") VALUES('s1', 'cid-fv', 'acc_stock', 'STOCK', '20261222', 'SH', '600000.SH', "
            "'BUY', 'BUY', 'BUY', 'LIMIT', 100000, 100, 23, 1101, 11, 10000000, 'Q1000000002', "
            "'NEW', 'fp2', 'htsc-01', ?, ?, ?)",
            (now, now, fs.fee_ver),
        )
        oid = int(cur.lastrowid or 1)
        fs2 = reg.get_or_create_fee_schedule(commission_ppm=300)
        with pytest.raises(sqlite3.IntegrityError, match="fee_ver is immutable"):
            db.conn.execute("UPDATE orders SET fee_ver = ? WHERE order_uid = ?", (fs2.fee_ver, oid))
    finally:
        db.close()


# ---- 4. 7-resource independent CAS [1, 0] + dangling-ref rejection ----


def test_b1_seven_resource_cas_and_dangling_ref_rejection(tmp_path: Path) -> None:
    db = Database(tmp_path / "cas.db")
    try:
        migrate(db, node_id="1")
        cfg = load_config_text(_minimal_yaml())
        clock = FakeClock()
        reg = StrategyRegistry(db, cfg, AlertSink(clock=clock), clock=clock)
        reg.load_from_db()

        fs1 = reg.get_or_create_fee_schedule(commission_ppm=250)
        fs2 = reg.get_or_create_fee_schedule(commission_ppm=300)
        rev1 = StrategyRevConfig(kind="unmanaged_sdk", allowed_accounts=("acc_stock",), can_trade=False)
        reg.create_strategy("s1", rev1, request_id="c1", actor="op", publish=True)
        reg.create_strategy("s2", rev1, request_id="c2", actor="op", publish=True)
        reg.create_strategy("s3", rev1, request_id="c3", actor="op", publish=True)
        reg.enable_allocation(
            "acc_stock",
            owners=["s1"],
            alloc_cfg=AllocConfig(),
            fee_ver=fs1.fee_ver,
            account_day="20261222",
            request_id="en1",
            actor="op",
        )

        def _cas_pair(fn_a: object, fn_b: object) -> list[int]:
            out: list[int] = []
            for fn in (fn_a, fn_b):
                try:
                    fn()  # type: ignore[operator]
                    out.append(1)
                except GatewayError as exc:
                    assert exc.code == gw_const.E_CONFLICT
                    assert isinstance(exc.data, dict) and exc.data.get("reason") == "stale_rev"
                    out.append(0)
            return out

        # 1. strategy_config (current_rev=1)
        assert _cas_pair(
            lambda: reg.save_config_revision("s1", rev1, expected_config_rev=1, request_id="r1a", actor="op"),
            lambda: reg.save_config_revision("s1", rev1, expected_config_rev=1, request_id="r1b", actor="op"),
        ) == [1, 0]

        # 2. strategy_desired (action_rev=0)
        assert _cas_pair(
            lambda: reg.update_desired_action(
                "s1", desired="running", action="apply", expected_rev=0, expected_run_id=None, target_rev=2, actor="op"
            ),
            lambda: reg.update_desired_action(
                "s1", desired="running", action="apply", expected_rev=0, expected_run_id=None, target_rev=2, actor="op"
            ),
        ) == [1, 0]

        # 3. strategy_limits (version=1)
        assert _cas_pair(
            lambda: reg.update_limits(
                "s1",
                max_daily_buy_notional_e4=10_000_000,
                max_open_orders=20,
                max_consecutive_rejects=5,
                expected_limits_version=1,
                actor="op",
            ),
            lambda: reg.update_limits(
                "s1",
                max_daily_buy_notional_e4=20_000_000,
                max_open_orders=30,
                max_consecutive_rejects=5,
                expected_limits_version=1,
                actor="op",
            ),
        ) == [1, 0]

        # 4. auto_restore (auto_restore_version=1)
        assert _cas_pair(
            lambda: reg.update_auto_restore("s1", auto_restore=True, expected_auto_restore_version=1),
            lambda: reg.update_auto_restore("s1", auto_restore=False, expected_auto_restore_version=1),
        ) == [1, 0]

        # 5. strategy_credentials (initial issue -> rotate CAS on version=1)
        _, v1 = reg.issue_credential("s1", expected_credential_version=None, actor="op", secret=STRAT_SECRET_1)
        assert v1 == 1
        assert _cas_pair(
            lambda: reg.issue_credential("s1", expected_credential_version=1, actor="op", secret=STRAT_SECRET_2),
            lambda: reg.revoke_credential("s1", expected_credential_version=1, actor="op"),
        ) == [1, 0]

        # 6. alloc_config (config_rev=1)
        assert _cas_pair(
            lambda: reg.update_alloc_config(
                "acc_stock",
                AllocConfig(self_trade="reject_crossable"),
                fee_ver=fs2.fee_ver,
                expected_alloc_config_rev=1,
                request_id="ac1",
                actor="op",
            ),
            lambda: reg.update_alloc_config(
                "acc_stock",
                AllocConfig(self_trade="reject_any"),
                fee_ver=fs1.fee_ver,
                expected_alloc_config_rev=1,
                request_id="ac2",
                actor="op",
            ),
        ) == [1, 0]

        # 7. alloc_members (members_version=1)
        assert _cas_pair(
            lambda: reg.add_alloc_owner("acc_stock", "s2", expected_members_version=1),
            lambda: reg.add_alloc_owner("acc_stock", "s3", expected_members_version=1),
        ) == [1, 0]

        # Verify independence: updating limits did not bump current_rev or auto_restore_version.
        snap = reg.generation.strategies["s1"]
        assert snap.current_rev == 2
        assert snap.limits.version == 2
        assert snap.auto_restore_version == 2
        assert snap.desired.action_rev == 1
        assert snap.credential is not None and snap.credential.version == 2

        # Dangling-reference rejections roll back cleanly without entering SAFE_MODE.
        with pytest.raises(GatewayError) as e_rev:
            reg.publish_revision("s1", target_rev=999, actor="op")
        assert e_rev.value.code == gw_const.E_NOT_FOUND
        with pytest.raises(GatewayError) as e_fv:
            reg.update_alloc_config(
                "acc_stock",
                AllocConfig(),
                fee_ver=9999,
                expected_alloc_config_rev=2,
                request_id="ac-bad",
                actor="op",
            )
        assert e_fv.value.code == gw_const.E_NOT_FOUND
        with pytest.raises(GatewayError) as e_own:
            reg.add_alloc_owner("acc_stock", "nonexistent_sid", expected_members_version=2)
        assert e_own.value.code == gw_const.E_CONFLICT
        assert not db.safe_mode
    finally:
        db.close()


# ---- 5. Published backup byte-scan contains ZERO K credentials + offline restore_admin CLI ----


def test_b1_backup_contains_zero_k_bytes_and_offline_restore_admin(tmp_path: Path) -> None:
    db_path = tmp_path / "live_v3.db"
    db = Database(db_path)
    try:
        migrate(db, node_id="1")
        cfg = load_config_text(_minimal_yaml())
        clock = FakeClock()
        reg = StrategyRegistry(db, cfg, AlertSink(clock=clock), clock=clock)
        reg.load_from_db()
        reg.create_strategy(
            "ext1",
            StrategyRevConfig(kind="unmanaged_sdk", allowed_accounts=("acc_stock",), can_trade=True),
            request_id="cr-ext1",
            actor="op",
            publish=True,
        )
        reg.issue_credential("ext1", expected_credential_version=None, actor="op", secret=STRAT_SECRET_1)
    finally:
        db.close()

    backup_dir = tmp_path / "backups"
    res = create_locked_backup(db_path, backup_dir, tag="eod", now_us=1_700_000_200_000_000)
    assert res.backup_path is not None and res.backup_path.is_file()

    # Byte-for-byte scan of the published backup: ZERO K or secret encodings allowed anywhere (even free pages)!
    raw_bytes = res.backup_path.read_bytes()
    k = derive_key(STRAT_SECRET_1)
    hx = k.hex()
    b64u = base64.urlsafe_b64encode(k).decode("ascii")
    b64 = base64.b64encode(k).decode("ascii")
    for forbidden in (
        STRAT_SECRET_1.encode("utf-8"),
        k,
        hx.encode("ascii"),
        hx.upper().encode("ascii"),
        b64u.encode("ascii"),
        b64u.rstrip("=").encode("ascii"),
        b64.encode("ascii"),
        b64.rstrip("=").encode("ascii"),
    ):
        assert forbidden not in raw_bytes, f"credential bytes leaked into backup: {forbidden[:16]!r}"

    # Verify via restore_admin CLI: verify, status, release-v2
    out, err = io.StringIO(), io.StringIO()
    assert restore_admin.run_cli(["verify", str(res.backup_path)], out=out, err=err) == 0
    assert json.loads(out.getvalue())["ok"] is True

    out, err = io.StringIO(), io.StringIO()
    assert restore_admin.run_cli(["status", str(res.backup_path)], out=out, err=err) == 0
    st_json = json.loads(out.getvalue())
    assert st_json["restore_pending"] == res.backup_id
    assert st_json["global_paused"] is True and st_json["global_reason"] == "RESTORE_PENDING"
    assert st_json["active_credentials_count"] == 0

    # Wrong confirmation phrase refused
    out, err = io.StringIO(), io.StringIO()
    assert restore_admin.run_cli(["release-v2", str(res.backup_path), "--confirm", "WRONG"], out=out, err=err) == 2

    # Valid release unlocks & restores prior GLOBAL state (not paused)
    out, err = io.StringIO(), io.StringIO()
    assert (
        restore_admin.run_cli(
            ["release-v2", str(res.backup_path), "--confirm", RESTORE_CONFIRM_PHRASE],
            out=out,
            err=err,
        )
        == 0
    )
    after = inspect_restore_status(res.backup_path)
    assert after.restore_pending is None and after.global_paused is False

    # Already-locked backup upgraded with tag='pre-migrate' preserves raw copy untouched!
    res2 = create_locked_backup(db_path, backup_dir, tag="eod", now_us=1_700_000_300_000_000)
    assert res2.backup_path is not None
    backup_dir2 = tmp_path / "backups2"
    raw_preserved = create_locked_backup(
        res2.backup_path, backup_dir2, tag="pre-migrate", now_us=1_700_000_400_000_000
    )
    assert raw_preserved.raw_copy_preserved is True
    assert raw_preserved.backup_id == res2.backup_id
    # EOD backup on a DB that already has restore_pending is skipped
    eod_skip = create_locked_backup(res2.backup_path, backup_dir2, tag="eod", now_us=1_700_000_500_000_000)
    assert eod_skip.skipped is True and eod_skip.skip_reason == "restore_pending"


# ---- 6. Host-level YAML full fixture validation + POSIX permissions ----


def test_b1_host_level_yaml_full_fixture_and_strict_checks(tmp_path: Path) -> None:
    full_yaml = _minimal_yaml(
        f"""
database:
  path: "{(tmp_path / 'gw.db').as_posix()}"
  backup_dir: "{(tmp_path / 'backups').as_posix()}"
logging:
  strategy_log_root: "{(tmp_path / 'logs').as_posix()}"
risk:
  session_guard: "enforce"
  self_trade:
    mode: "reject_any"
    control_groups: [["acc_stock", "acc_credit"]]
  accounts:
    acc_stock:
      warn_daily_actions: 15000
      max_daily_actions: 20000
      warn_cancel_ratio_pct: 40
calendar:
  order_windows: ["09:15-11:30", "13:00-15:00"]
  no_cancel_windows: ["09:20-09:25", "14:57-15:00"]
  closed_days: ["20261001"]
  open_days: ["20261009"]
strategy_runner:
  enabled: true
  state_root: "{(tmp_path / 'state').as_posix()}"
  env_allowlist: ["TICKFLOW_TOKEN"]
alerts:
  daily_selfcheck_time: "09:00"
  webhooks:
    - type: wecom
      url: "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=supersecretkey12345"
      min_level: ERROR
      timeout_s: 5
northbound:
  listeners:
    - url: "tcp://127.0.0.1:7201"
"""
    )
    cfg = load_config_text(full_yaml)
    assert cfg.strategy_runner.enabled is True
    assert cfg.risk.session_guard == "enforce"
    assert cfg.risk.self_trade.mode == "reject_any"
    assert cfg.calendar.closed_days == ["20261001"]
    assert any("supersecretkey12345" in s for s in cfg.secret_values())

    # Bare YAML `off` (parsed as False by PyYAML) MUST be rejected!
    with pytest.raises(ConfigError):
        load_config_text(_minimal_yaml("risk:\n  session_guard: off\n"))

    # Top-level `allocation:` section is forbidden (R§9.10)
    with pytest.raises(ConfigError, match="unknown field"):
        load_config_text(_minimal_yaml("allocation:\n  acc_stock: {}\n"))

    # env_allowlist rejects QGW_* prefix
    with pytest.raises(ConfigError, match="QGW_"):
        load_config_text(_minimal_yaml("strategy_runner:\n  env_allowlist: ['QGW_WEB_TOKEN']\n"))

    # Same path for strategy_log_root and state_root rejected
    same = (tmp_path / "same_dir").as_posix()
    with pytest.raises(ConfigError, match="state_root must differ"):
        load_config_text(
            _minimal_yaml(
                f'logging:\n  strategy_log_root: "{same}"\n'
                f'strategy_runner:\n  enabled: true\n  state_root: "{same}"\n'
                'northbound:\n  listeners:\n    - url: "tcp://127.0.0.1:7201"\n'
            )
        )


@pytest.mark.skipif(os.name != "posix", reason="POSIX permissions check")
def test_b1_posix_permissions_tightening_and_dir_warning(tmp_path: Path) -> None:
    wide_dir = tmp_path / "wide"
    wide_dir.mkdir(mode=0o755)
    os.chmod(wide_dir, 0o755)
    warn = check_dir_permissions(wide_dir)
    assert warn is not None and "0o700" in warn

    db_path = wide_dir / "gw.db"
    db = Database(db_path)
    try:
        migrate(db, node_id="1")
        os.chmod(db_path, 0o644)
        errs = tighten_db_files(db_path, strict=True)
        assert errs == []
        assert stat.S_IMODE(os.stat(db_path).st_mode) == 0o600
    finally:
        db.close()

    # Normalized strategy_id helper sanity
    assert normalize_strategy_id("Alpha.") == "alpha"


# ---- 7. R1 review fix regressions (B1-01, B1-02, #4, #5, #6) ----


@pytest.mark.skipif(os.name != "posix", reason="uses fcntl F_GETFL to simulate Win32 write-handle check")
def test_b1_01_backup_fsync_opens_writable_fd(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """B1-01: _fsync_file must open with O_RDWR so Windows FlushFileBuffers does not raise EBADF."""
    import errno
    import fcntl

    db_path = tmp_path / "src.db"
    db = Database(db_path)
    try:
        migrate(db, node_id="1")
    finally:
        db.close()

    real_fsync = os.fsync
    file_fsync_count = 0

    def _win32_like_fsync(fd: int) -> None:
        nonlocal file_fsync_count
        st = os.fstat(fd)
        if stat.S_ISREG(st.st_mode):
            flags = fcntl.fcntl(fd, fcntl.F_GETFL)
            if (flags & os.O_ACCMODE) == os.O_RDONLY:
                raise OSError(errno.EBADF, "Bad file descriptor")
            file_fsync_count += 1
        real_fsync(fd)

    monkeypatch.setattr(os, "fsync", _win32_like_fsync)
    res = create_locked_backup(db_path, tmp_path / "backups", tag="pre-migrate", now_us=1_700_000_600_000_000)
    assert res.backup_path is not None and res.backup_path.is_file()
    assert file_fsync_count >= 1


def test_b1_02_backup_pruning_scope_and_same_dir_rejection(tmp_path: Path) -> None:
    """B1-02: pruning only removes gateway-created backups for this DB; backup_dir == db_dir is rejected."""
    db_dir = tmp_path / "data"
    db_dir.mkdir()
    db_path = db_dir / "gateway.db"
    db = Database(db_path)
    try:
        migrate(db, node_id="1")
    finally:
        db.close()

    # Config rejects backup_dir == db_dir
    with pytest.raises(ConfigError, match="backup_dir must differ"):
        load_config_text(
            _minimal_yaml(f'database:\n  path: "{db_path.as_posix()}"\n  backup_dir: "{db_dir.as_posix()}"\n')
        )

    # Defense-in-depth: create_locked_backup also refuses backup_dir == db_dir and keeps live DB intact
    with pytest.raises(BackupError, match="backup_dir must differ"):
        create_locked_backup(db_path, db_dir, tag="eod", now_us=1_700_000_700_000_000)
    assert db_path.is_file()

    # 35 user manual-*.db files + 32 other-DB backups MUST all survive pruning!
    bdir = tmp_path / "backups"
    bdir.mkdir()
    manual_files = [bdir / f"manual-{i:02d}.db" for i in range(35)]
    for mf in manual_files:
        mf.write_bytes(b"user-copy")
    other_db_files = [
        bdir / f"qgw-backup-deadbeefcafe-eod-v3-{1_700_000_000_000_000 + i}-{i:08x}.db"
        for i in range(32)
    ]
    for of in other_db_files:
        of.write_bytes(b"other-db-backup")

    created: list[Path] = []
    for i in range(32):
        res = create_locked_backup(db_path, bdir, tag="eod", now_us=1_700_000_800_000_000 + i, retain=30)
        assert res.backup_path is not None
        created.append(res.backup_path)

    assert all(mf.is_file() for mf in manual_files)
    assert all(of.is_file() for of in other_db_files)
    surviving_ours = [p for p in created if p.is_file()]
    assert len(surviving_ours) == 30


def test_b1_r1_04_main_reports_lock_permission_error_via_startup_guard(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Finding #4: non-ConfigError during lock acquisition is sanitized via StartupGuard (exit 1, no path/traceback)."""
    import errno
    from qmt_gateway import __main__ as gw_main

    secret_dir = tmp_path / "secret_unwritable_dir_xyz"
    db_path = secret_dir / "gateway.db"
    yml = tmp_path / "gw.yaml"
    yml.write_text(_minimal_yaml(f'database:\n  path: "{db_path.as_posix()}"\n'), encoding="utf-8")

    def _deny_lock(_path: object) -> object:
        raise PermissionError(errno.EACCES, "Permission denied", str(db_path))

    monkeypatch.setattr(gw_main, "acquire_db_lifecycle_lock", _deny_lock)
    rc = gw_main.main(["-c", str(yml)])
    err = capsys.readouterr().err
    assert rc == 1
    assert err == "qmt-gateway: startup failed (PermissionError: errno EACCES)\n"
    assert "secret_unwritable_dir_xyz" not in err and "Traceback" not in err


def test_b1_r1_05_active_external_k_pinned_across_ephemeral_churn(tmp_path: Path) -> None:
    """Finding #5: active external strategy K is pinned outside the 1024 FIFO and survives 170+ ephemeral secrets."""
    from qmt_gateway.app import GatewayApp

    db_path = tmp_path / "redact_pin.db"
    cfg = load_config_text(_minimal_yaml(f'database:\n  path: "{db_path.as_posix()}"\n'))
    app = GatewayApp(cfg, clock=FakeClock())
    try:
        reg = app.strategy_registry
        reg.create_strategy(
            "ext_pinned",
            StrategyRevConfig(kind="unmanaged_sdk", allowed_accounts=("acc_stock",), can_trade=False),
            request_id="p1",
            actor="op",
            publish=True,
        )
        reg.issue_credential("ext_pinned", expected_credential_version=None, actor="op", secret=STRAT_SECRET_1)
        reg.create_strategy(
            "m_churn",
            StrategyRevConfig(
                kind="managed",
                allowed_accounts=("acc_stock",),
                can_trade=False,
                entry="strategies.sma_cross:SmaCross",
                mode="paper",
            ),
            request_id="p2",
            actor="op",
            publish=True,
        )

        # 170 * 7 = 1190 ephemeral strings (> MAX_DYNAMIC_SECRETS = 1024)
        for _ in range(170):
            reg.issue_ephemeral_secret("m_churn")

        k = derive_key(STRAT_SECRET_1)
        hx = k.hex()
        b64u = base64.urlsafe_b64encode(k).decode("ascii")
        b64 = base64.b64encode(k).decode("ascii")
        for form in (hx, hx.upper(), b64u, b64u.rstrip("="), b64, b64.rstrip("=")):
            assert app.redactor.redact_text(f"k={form}") == "k=***"
    finally:
        app.db.close()


def test_b1_r1_06_archived_start_rejected_and_enable_allocation_validates_owner(tmp_path: Path) -> None:
    """Finding #6: archived strategy rejects start; enable_allocation rejects tradable owner lacking safety flags."""
    db = Database(tmp_path / "guards.db")
    try:
        migrate(db, node_id="1")
        cfg = load_config_text(_minimal_yaml())
        clock = FakeClock()
        reg = StrategyRegistry(db, cfg, AlertSink(clock=clock), clock=clock)
        reg.load_from_db()

        fs = reg.get_or_create_fee_schedule()
        # 6a. Archived strategy cannot be started via update_desired_action
        reg.create_strategy(
            "s_arch",
            StrategyRevConfig(kind="unmanaged_sdk", allowed_accounts=("acc_stock",), can_trade=False),
            request_id="a1",
            actor="op",
            publish=True,
        )
        reg.archive_strategy("s_arch", expected_rev=0, expected_run_id=None, actor="op")
        with pytest.raises(GatewayError) as e_arch:
            reg.update_desired_action(
                "s_arch",
                desired="running",
                action="start",
                expected_rev=1,
                expected_run_id=None,
                target_rev=1,
                actor="op",
            )
        assert e_arch.value.code == gw_const.E_CONFLICT

        # 6b. enable_allocation rejects tradable owner missing cancel_on_disconnect / takeover_required / reject
        reg.create_strategy(
            "s_unsafe",
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_stock",),
                can_trade=True,
                cancel_on_disconnect=False,
                takeover_required=False,
            ),
            request_id="u1",
            actor="op",
            publish=True,
        )
        with pytest.raises(GatewayError) as e_unsafe:
            reg.enable_allocation(
                "acc_stock",
                owners=["s_unsafe"],
                alloc_cfg=AllocConfig(),
                fee_ver=fs.fee_ver,
                account_day="20261222",
                request_id="en-unsafe",
                actor="op",
            )
        assert e_unsafe.value.code == gw_const.E_INVALID_PARAM

        # Safe tradable owner passes enable_allocation
        reg.create_strategy(
            "s_safe",
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_stock",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
                duplicate_session="reject",
            ),
            request_id="sf1",
            actor="op",
            publish=True,
        )
        aa = reg.enable_allocation(
            "acc_stock",
            owners=["s_safe"],
            alloc_cfg=AllocConfig(),
            fee_ver=fs.fee_ver,
            account_day="20261222",
            request_id="en-safe",
            actor="op",
        )
        assert aa.state == "ACTIVE" and "s_safe" in reg.generation.tradable_by_account["acc_stock"]
    finally:
        db.close()
