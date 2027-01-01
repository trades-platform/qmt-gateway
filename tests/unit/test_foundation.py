"""Batch B1 unit tests: error codes 4013-4019, schema v1 baseline, recursive_triggers,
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
from typing import Any

import pytest

from qmt_agent import constants as agent_const
from qmt_gateway import constants as gw_const
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import (
    ResolvedStrategyRunner,
    load_config_text,
    normalize_strategy_id,
    resolve_strategy_runner,
)
from qmt_gateway.app import GatewayApp
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.backup import (
    BackupError,
    RESTORE_CONFIRM_PHRASE,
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
from qmt_gateway.core.worker_store import (
    WorkerProcRow,
    WorkerRow,
    WorkerRunRow,
    WorkerStore,
    WorkerTaskRow,
)
from qmt_gateway.errors import ConfigError, GatewayError
from qmt_gateway.protocol.nb_auth import derive_key
from qmt_gateway.storage.db import Database, UnitOfWork
from qmt_gateway.storage.fs_perms import check_dir_permissions, tighten_db_files
from qmt_gateway.storage.migrate import SCHEMA_VERSION, migrate, read_schema_sql, read_worker_schema_sql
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


# ---- 1. Error codes 4013-4019 parity ----


def test_error_codes_4013_4019_parity_and_http_mapping() -> None:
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


# ---- 2. Schema v1 bootstrap, version mismatch rejection, FK/integrity & locked backup GLOBAL pause ----


def test_schema_v1_bootstrap_version_mismatch_and_locked_backup_global_pause(tmp_path: Path) -> None:
    db_path = tmp_path / "gateway.db"
    db = Database(db_path)
    try:
        assert db.pragma_snapshot()["recursive_triggers"] == 1
        got_uuid = migrate(db, node_id="1")
        assert int(db.conn.execute("PRAGMA user_version").fetchone()[0]) == SCHEMA_VERSION == 1
        assert db.conn.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()[0] == "1"
        strat_cols = {str(r[1]) for r in db.conn.execute("PRAGMA table_info(strategy_configs)").fetchall()}
        assert "display_name" in strat_cols
        assert check_seq_guard(db.conn) == []
        assert db.conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert db.conn.execute("PRAGMA foreign_key_check").fetchall() == []
        # Idempotent re-run preserves db_uuid
        assert migrate(db, node_id="1") == got_uuid
    finally:
        db.close()

    # Mismatched user_version (e.g. legacy dev v2/v3) MUST be rejected loudly
    for bad_ver in (2, 3):
        bad_path = tmp_path / f"bad_v{bad_ver}.db"
        raw_conn = sqlite3.connect(str(bad_path))
        try:
            raw_conn.execute(f"PRAGMA user_version = {bad_ver}")
            raw_conn.commit()
        finally:
            raw_conn.close()
        bad_db = Database(bad_path)
        try:
            with pytest.raises(RuntimeError, match="does not match supported schema v1"):
                migrate(bad_db, node_id="1")
        finally:
            bad_db.close()

    # Locked backup verifies cleanly at user_version=1 and RiskEngine sees GLOBAL paused with RESTORE_PENDING
    backup_dir = tmp_path / "backups"
    res = create_locked_backup(db_path, backup_dir, tag="eod", now_us=1_700_000_100_000_000)
    assert res.backup_path is not None
    ver = verify_backup(res.backup_path)
    assert ver.ok and ver.user_version == 1 and ver.global_locked and not ver.db_uuid_present

    bkp_db = Database(res.backup_path)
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


def test_recursive_triggers_append_only_and_immutable_fee_ver(tmp_path: Path) -> None:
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


def test_seven_resource_cas_and_dangling_ref_rejection(tmp_path: Path) -> None:
    db = Database(tmp_path / "cas.db")
    try:
        migrate(db, node_id="1")
        cfg = load_config_text(_minimal_yaml())
        clock = FakeClock()
        reg = StrategyRegistry(db, cfg, AlertSink(clock=clock), clock=clock)
        reg.load_from_db()

        fs1 = reg.get_or_create_fee_schedule(commission_ppm=250)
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

        # 6. alloc_config (config_rev=1; fee changes now live on account_fee_revs)
        assert _cas_pair(
            lambda: reg.update_alloc_config(
                "acc_stock",
                AllocConfig(self_trade="reject_crossable"),
                expected_alloc_config_rev=1,
                request_id="ac1",
                actor="op",
            ),
            lambda: reg.update_alloc_config(
                "acc_stock",
                AllocConfig(self_trade="reject_any"),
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


def test_backup_contains_zero_k_bytes_and_offline_restore_admin(tmp_path: Path) -> None:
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


def test_backups_drop_system_secrets_but_keep_settings(tmp_path: Path) -> None:
    old_key, live_key = "tf-old-key-0123456789abcdef", "tf-live-key-0123456789abcdef"
    db_path = tmp_path / "live.db"

    def put_secret(db: Database, value: str) -> None:
        with UnitOfWork(db) as uow:
            GatewayRepo(db).set_system_secret(uow, key="k", value=value, actor="op", now_us=1)

    db = Database(db_path)
    try:
        migrate(db, node_id="1")
        with UnitOfWork(db) as uow:
            GatewayRepo(db).save_system_setting(
                uow, section="s", value_json='{"enabled":true}', expected_version=0, actor="op", now_us=1
            )
        put_secret(db, old_key)
        put_secret(db, live_key)
    finally:
        db.close()

    eod = create_locked_backup(db_path, tmp_path / "bkp", tag="eod")
    assert eod.backup_path is not None
    assert verify_backup(eod.backup_path).ok

    # A key entered while the restored database is still locked must not reach the raw pre-migrate copy either.
    restored = tmp_path / "restored.db"
    restored.write_bytes(eod.backup_path.read_bytes())
    db = Database(restored)
    try:
        put_secret(db, live_key)
    finally:
        db.close()
    assert "system_secrets still contains 1 row(s)" in verify_backup(restored).errors
    raw = create_locked_backup(restored, tmp_path / "bkp2", tag="pre-migrate")
    assert raw.backup_path is not None and raw.raw_copy_preserved

    for path in (eod.backup_path, raw.backup_path):
        blob = path.read_bytes()
        assert old_key.encode() not in blob and live_key.encode() not in blob, path.name
        conn = sqlite3.connect(path)
        try:
            assert conn.execute("SELECT value_json FROM system_settings").fetchall() == [('{"enabled":true}',)]
        finally:
            conn.close()


# ---- 6. Host-level YAML full fixture validation + POSIX permissions ----


def test_host_level_yaml_full_fixture_and_strict_checks(tmp_path: Path) -> None:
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


LOCAL_NB = 'northbound:\n  listeners:\n    - url: "tcp://127.0.0.1:7201"\n'


def test_strategy_runner_auto_true_false_resolution(tmp_path: Path) -> None:
    db = f'database:\n  path: "{(tmp_path / "gw.db").as_posix()}"\n'
    memory = 'database:\n  path: ":memory:"\n'

    def _resolve(extra: str) -> ResolvedStrategyRunner:
        return resolve_strategy_runner(load_config_text(_minimal_yaml(extra)))

    # Omitted means auto; both directories default to the database directory.
    r = _resolve(db + LOCAL_NB)
    assert (r.enabled, r.reason) == (True, None)
    assert (r.state_root, r.log_root) == (tmp_path / "strategy_state", tmp_path / "strategy_logs")

    for extra, reason in (
        (db, "no_local_northbound"),
        (memory + LOCAL_NB, "memory_db"),
        (db + LOCAL_NB + "strategy_runner: {enabled: false}\n", "disabled_by_config"),
    ):
        r = _resolve(extra)
        assert (r.enabled, r.reason) == (False, reason), extra
    # Nothing to derive directories from: never use the working directory.
    r = _resolve(memory + LOCAL_NB)
    assert r.state_root is None and r.log_root is None

    assert _resolve(db + LOCAL_NB + "strategy_runner: {enabled: true}\n").enabled is True
    for extra, match in (
        (db + "strategy_runner: {enabled: true}\n", "local northbound listener"),
        (memory + LOCAL_NB + "strategy_runner: {enabled: true}\n", "in-memory database"),
        (db + LOCAL_NB + 'strategy_runner: {enabled: "true"}\n', "enabled"),
    ):
        with pytest.raises(ConfigError, match=match):
            _resolve(extra)


@pytest.mark.skipif(os.name != "posix", reason="POSIX permissions check")
def test_posix_permissions_tightening_and_dir_warning(tmp_path: Path) -> None:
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


def test_archived_start_rejected_and_enable_allocation_validates_owner(tmp_path: Path) -> None:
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


@pytest.mark.skipif(os.name != "posix", reason="uses fcntl F_GETFL to simulate Win32 write-handle check")
def test_backup_fsync_opens_writable_fd(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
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


def test_backup_pruning_preserves_other_db_and_manual_files(tmp_path: Path) -> None:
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


def test_account_fees_preconfig_cas_append_only_and_identity_invalidation(tmp_path: Path) -> None:
    """Pre-shared account fee config, CAS conflict, append-only triggers, and YAML identity invalidation."""
    db_path = tmp_path / "acct_fees.db"
    db = Database(db_path)
    try:
        migrate(db, node_id="1")
        cfg = load_config_text(_minimal_yaml())
        clock = FakeClock()
        reg = StrategyRegistry(db, cfg, AlertSink(clock=clock), clock=clock)
        reg.load_from_db()

        tiers_v1 = {
            "stock": {
                "commission_ppm": 150,
                "min_commission_e4": 50_000,
                "stamp_duty_ppm": 500,
                "transfer_fee_ppm": 10,
            },
            "fund": {"commission_ppm": 50, "min_commission_e4": 0, "stamp_duty_ppm": 0, "transfer_fee_ppm": 0},
            "bond": {"commission_ppm": 50, "min_commission_e4": 1_000, "stamp_duty_ppm": 0, "transfer_fee_ppm": 0},
        }
        # Pre-configure on a non-shared account (no alloc_accounts row yet)
        snap1 = reg.update_account_fees(
            "acc_stock", tiers=tiers_v1, expected_rev=0, request_id="af-1", actor="op", note="initial"
        )
        assert snap1.rev == 1 and snap1.source == "OPERATOR"
        assert reg.generation.account_fees["acc_stock"] == snap1

        # Same expected_rev=1 twice -> first wins (rev=2), second fails CAS with stale_rev + current_rev=2
        snap2 = reg.update_account_fees(
            "acc_stock", tiers=tiers_v1, expected_rev=1, request_id="af-2a", actor="op"
        )
        assert snap2.rev == 2
        with pytest.raises(GatewayError) as e_cas:
            reg.update_account_fees(
                "acc_stock", tiers=tiers_v1, expected_rev=1, request_id="af-2b", actor="op"
            )
        assert e_cas.value.code == gw_const.E_CONFLICT
        assert e_cas.value.data == {"reason": "stale_rev", "resource": "account_fees", "current_rev": 2}

        # Append-only triggers block UPDATE, DELETE, and INSERT OR REPLACE
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            db.conn.execute("UPDATE account_fee_revs SET note = 'tamper' WHERE account_id = 'acc_stock' AND rev = 1")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            db.conn.execute("DELETE FROM account_fee_revs WHERE account_id = 'acc_stock' AND rev = 1")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            db.conn.execute(
                "INSERT OR REPLACE INTO account_fee_revs("
                "account_id, rev, agent_id, broker_account_id, account_type, "
                "stock_fee_ver, fund_fee_ver, bond_fee_ver, source, request_id, actor, note, created_us) "
                "VALUES('acc_stock', 1, 'htsc-01', '8880001', 'STOCK', ?, ?, ?, 'OPERATOR', 'r-rep', 'op', NULL, 1)",
                (snap1.stock_fee_ver, snap1.fund_fee_ver, snap1.bond_fee_ver),
            )

        # Changing YAML broker_account_id invalidates old effective fees; rev still advances from max (2 -> 3)
        cfg_changed = load_config_text(_minimal_yaml().replace('"8880001"', '"8889999"'))
        reg2 = StrategyRegistry(db, cfg_changed, AlertSink(clock=clock), clock=clock)
        reg2.load_from_db()
        assert "acc_stock" not in reg2.generation.account_fees
        snap3 = reg2.update_account_fees(
            "acc_stock", tiers=tiers_v1, expected_rev=2, request_id="af-3", actor="op"
        )
        assert snap3.rev == 3 and snap3.broker_account_id == "8889999"
        assert reg2.generation.account_fees["acc_stock"] == snap3
    finally:
        db.close()

    # Legacy v1 DB missing account_fee_revs is rejected loudly on migrate()
    old_db = Database(tmp_path / "old_v1_missing_fees.db")
    try:
        old_db.conn.execute("PRAGMA user_version = 1")
        with pytest.raises(RuntimeError, match="account_fee_revs, system_settings, system_secrets"):
            migrate(old_db, node_id="1")
    finally:
        old_db.close()


# ---- 8. Background worker tables ----


def _run_row(run_id: str, **over: Any) -> WorkerRunRow:
    base: dict[str, Any] = dict(
        run_id=run_id, worker_id="w1", task="t1", task_version=1, source="MANUAL", state="SUCCEEDED",
        not_before_us=1, deadline_us=2, queued_us=1, actor="op",
    )  # fmt: skip
    return WorkerRunRow(**(base | over))


def test_optional_tables_are_added_to_new_and_existing_databases(tmp_path: Path) -> None:
    fresh = Database(tmp_path / "fresh.db")
    try:
        migrate(fresh, node_id="1")
        assert WorkerStore(fresh).problem is None
    finally:
        fresh.close()

    # A v1 database from before the optional tables, holding strategies and allocations.
    db = Database(tmp_path / "old.db")
    try:
        db.conn.executescript(read_schema_sql())
        db.conn.execute("PRAGMA foreign_keys = ON")
        db.conn.execute("INSERT INTO meta(key, value) VALUES('db_uuid', 'db-old')")
        clock = FakeClock()
        reg = StrategyRegistry(db, load_config_text(_minimal_yaml()), AlertSink(clock=clock), clock=clock)
        reg.load_from_db()
        reg.create_strategy(
            "s1",
            StrategyRevConfig(kind="unmanaged_sdk", allowed_accounts=("acc_stock",), can_trade=False),
            request_id="c1",
            actor="op",
            publish=True,
        )
        fees = reg.get_or_create_fee_schedule()
        with UnitOfWork(db) as uow:  # The two tables refer to each other.
            uow.execute(
                "INSERT INTO alloc_accounts(account_id, agent_id, broker_account_id, account_type, state, "
                "config_rev, account_day, enabled_us) "
                "VALUES('acc_stock', 'htsc-01', '8880001', 'STOCK', 'ACTIVE', 1, '20261222', 1)"
            )
            uow.execute(
                "INSERT INTO alloc_config_revs(account_id, rev, fee_ver, config_json, request_id, actor, created_us) "
                "VALUES('acc_stock', 1, ?, '{}', 'r1', 'op', 1)",
                (fees.fee_ver,),
            )

        def dump() -> list[str]:
            added = ("worker", "pnl_", "instrument_names")
            return [ln for ln in db.conn.iterdump() if not any(name in ln for name in added)]

        before = dump()
        assert any("acc_stock" in ln and "alloc_accounts" in ln for ln in before)
        for _ in range(2):
            assert migrate(db, node_id="1") == "db-old"
            assert dump() == before
            assert WorkerStore(db).problem is None
            assert db.conn.execute("SELECT COUNT(*) FROM instrument_names").fetchone()[0] == 0
            assert db.conn.execute("PRAGMA user_version").fetchone()[0] == 1
            assert db.pragma_snapshot()["recursive_triggers"] == 1
    finally:
        db.close()


async def test_gateway_starts_when_worker_tables_do_not_protect_against_double_runs(tmp_path: Path) -> None:
    sql = read_worker_schema_sql()
    cases = {
        "runs_without_reason": sql.replace("  reason        TEXT,\n", ""),
        "revs_without_note": sql.replace("  note        TEXT,\n", ""),
        "request_not_unique": sql.replace("request_id    TEXT UNIQUE", "request_id    TEXT"),
    }
    # Same names, but without their protection: "IF NOT EXISTS" keeps them.
    for name in ("procs_live", "runs_slot", "runs_event", "runs_running", "runs_queued"):
        cases[f"plain_{name}"] = sql.replace(f"CREATE UNIQUE INDEX IF NOT EXISTS ux_worker_{name}",
                                             f"CREATE INDEX ux_worker_{name}")  # fmt: skip
    for name in ("no_update", "no_delete"):
        cases[f"idle_{name}"] = sql.replace(
            f"tr_worker_revs_{name} BEFORE", f"tr_worker_revs_{name} AFTER"
        )
    for name, broken in cases.items():
        assert broken != sql, name
        path = tmp_path / f"{name}.db"
        db = Database(path)
        db.conn.executescript(read_schema_sql() + broken)
        db.close()
        app = GatewayApp(load_config_text(_minimal_yaml(f'database: {{path: "{path.as_posix()}"}}\n')))
        try:
            assert not app.db.safe_mode
            store = WorkerStore(app.db)
            assert store.problem is not None, name
            for call in (store.workers, lambda: store.tx().__enter__()):
                with pytest.raises(GatewayError) as ei:
                    call()
                assert ei.value.data["reason"] == "store_unavailable"
        finally:
            await app.stop(0.2)


def test_worker_database_constraints(tmp_path: Path) -> None:
    db = Database(tmp_path / "w.db")
    try:
        migrate(db, node_id="1")
        store = WorkerStore(db)

        def rejected(*rows: Any) -> bool:
            try:
                with store.tx() as tx:
                    for row in rows:
                        tx.insert(row)
            except sqlite3.IntegrityError:
                return True
            return False

        timed: dict[str, Any] = {"source": "TIMES", "slot_us": 100}
        running: dict[str, Any] = {"state": "RUNNING", "proc_id": "p1"}
        proc = WorkerProcRow(proc_id="p1", worker_id="w1", rev=1, start_reason="user", actor="op", started_us=1)
        with store.tx() as tx:
            tx.insert(WorkerRow(worker_id="w1", worker_id_norm="w1", current_rev=1, created_us=1, updated_us=1))
            tx.insert(proc)
            tx.insert(_run_row("running", **running))
            tx.insert(_run_row("queued", state="QUEUED", request_id="req"))
            tx.insert(_run_row("slot", **timed))
            tx.insert(_run_row("event", source="EVENT", slot_us=100))
            # Allowed next to them: another task or attempt, and an event at the time of a fixed 00:00.
            tx.insert(_run_row("other-task", task="t2", **running))
            tx.insert(_run_row("retry", attempt=2, **timed))
        for what, row in (
            ("second running", _run_row("x", state="CANCELLING", proc_id="p1")),
            ("second queued", _run_row("x", state="QUEUED")),
            ("same time by another rule", _run_row("x", source="EVERY", slot_us=100)),
            ("second event of the day", _run_row("x", source="EVENT", slot_us=100)),
            ("same request", _run_row("x", request_id="req")),
            ("second live process", WorkerProcRow(
                proc_id="p2", worker_id="w1", rev=1, start_reason="boot", actor="op", started_us=2)),
            ("name differing in case", WorkerRow(
                worker_id="W1", worker_id_norm="w1", current_rev=1, created_us=1, updated_us=1)),
        ):  # fmt: skip
            assert rejected(row), what
        assert store.slot_recorded("w1", "t1", 100) and not store.slot_recorded("w1", "t2", 100)

        # Late messages do not change what is already over.
        with store.tx() as tx:
            assert tx.update_run("running", expect=("RUNNING",), state="SUCCEEDED", finished_us=5)
            assert not tx.update_run("running", expect=("RUNNING", "CANCELLING"), state="FAILED")
            assert tx.update_proc("p1", exited_us=9, exit_code=0)
            assert not tx.update_proc("p1", exit_code=1)
        ended = store.run("running")
        assert ended is not None and (ended.state, ended.finished_us) == ("SUCCEEDED", 5)
        assert [r.run_id for r in store.open_runs()] == ["queued", "other-task"] and store.open_procs() == []

        # Parameters: append-only, and the second of two editors is turned away.
        with store.tx() as tx:
            assert tx.save_rev("w1", base_rev=1, config_json='{"a":1}', actor="op", now_us=2) == 2
            tx.insert(WorkerTaskRow(worker_id="w1", task="t1", config_json="{}", actor="op", updated_us=1))
            assert tx.update_task("w1", "t1", base_version=1, enabled=True) == 2
            tx.set_cursors("w1", "t1", [5, 6])
        task = store.tasks("w1")[0]
        assert (task.version, task.enabled, task.cursors_json) == (2, True, "[5, 6]")
        for stale in (
            lambda tx: tx.save_rev("w1", base_rev=1, config_json="{}", actor="op", now_us=3),
            lambda tx: tx.update_task("w1", "t1", base_version=1, enabled=False),
        ):
            with pytest.raises(GatewayError) as ei, store.tx() as tx:
                stale(tx)
            assert ei.value.data["reason"] == "stale_rev"
        for sql in (
            "UPDATE worker_revs SET actor = 'x'",
            "DELETE FROM worker_revs",
            "INSERT OR REPLACE INTO worker_revs SELECT * FROM worker_revs",
        ):
            with pytest.raises(sqlite3.IntegrityError, match="append-only"):
                db.conn.execute(sql)
        rev = store.rev("w1", 2)
        assert rev is not None and rev.config_json == '{"a":1}'
    finally:
        db.close()


def test_failed_worker_commit_rolls_back_with_its_audit_and_leaves_trading_writes_alone(tmp_path: Path) -> None:
    db = Database(tmp_path / "w.db")
    try:
        migrate(db, node_id="1")
        store = WorkerStore(db)

        def write() -> None:
            with store.tx() as tx:
                tx.insert(WorkerRow(worker_id="w1", worker_id_norm="w1", current_rev=1, created_us=1, updated_us=1))
                tx.audit(now_us=1, actor="op", action="WORKER_CREATE", target="w1", detail={"rev": 1})

        def audits() -> int:
            return int(db.conn.execute("SELECT count(*) FROM audit_log WHERE target = 'w1'").fetchone()[0])

        store._inject_commit_error = sqlite3.OperationalError("disk I/O error")
        with pytest.raises(sqlite3.OperationalError):
            write()
        assert store.workers() == [] and audits() == 0
        assert not db.safe_mode and not db.in_tx
        with UnitOfWork(db) as uow:
            uow.execute("INSERT INTO meta(key, value) VALUES('still', 'works')")
        write()
        assert [w.worker_id for w in store.workers()] == ["w1"] and audits() == 1

        db.enter_safe_mode("test")
        with pytest.raises(GatewayError, match="SAFE_MODE"):
            write()
        assert len(store.workers()) == 1  # Reading goes on.
    finally:
        db.close()
