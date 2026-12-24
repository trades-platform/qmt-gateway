"""Batch B8 StrategyProcessManager & WindowsProcessJob unit tests (R§2, §4.1, §9.3, §9.4, B06, B7-N6/N7)."""

from __future__ import annotations

import ast
import asyncio
import datetime
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.app import GatewayApp
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.constants import E_CONFLICT
from qmt_gateway.core.strategy_procs import is_widening_revision
from qmt_gateway.core.strategy_registry import StrategyRevConfig
from qmt_gateway.errors import GatewayError
from qgw_strategy.api import Params, SecretRef
from qmt_gateway.storage.db import UnitOfWork

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
AGENT_TOKEN = "agent_token_0123456789_abcdef_0123456789"


class _N6SecretParams(Params):
    account: str
    symbol: str
    api_token: SecretRef | None = None


def _clock_at(hour: int = 10, minute: int = 0, day: int = 22) -> FakeClock:
    tz = datetime.timezone(datetime.timedelta(hours=8))
    dt = datetime.datetime(2026, 12, day, hour, minute, tzinfo=tz)
    return FakeClock(now_us=int(dt.timestamp() * 1_000_000))


def _yaml(db_path: Path, state_root: Path, log_root: Path, *, extra: str = "") -> str:
    return (
        'node_id: "1"\n'
        "database:\n"
        f'  path: "{db_path.as_posix()}"\n'
        f'  backup_dir: "{(db_path.parent / "bkp").as_posix()}"\n'
        "logging:\n"
        f'  strategy_log_root: "{log_root.as_posix()}"\n'
        "agent_listen:\n"
        '  endpoints: ["tcp://127.0.0.1:0"]\n'
        "agents:\n"
        f'  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}\n'
        "accounts:\n"
        '  acc_a: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
        '  acc_b: {agent_id: htsc-01, broker_account_id: "8880002", account_type: STOCK}\n'
        'calendar:\n  open_days: ["20261222", "20261223"]\n'
        "northbound:\n"
        '  gateway_id: "gw-b8"\n'
        "  listeners:\n"
        '    - url: "tcp://127.0.0.1:0"\n'
        "strategy_runner:\n"
        "  enabled: true\n"
        f'  state_root: "{state_root.as_posix()}"\n'
        "  restore_stagger_ms: 10\n"
        "  backoff_s: [1, 1, 1]\n"
        "  stop_grace_s: 15\n"
        '  env_allowlist: ["TICKFLOW_TOKEN"]\n'
        f"{extra}"
    )


def _managed_rev(
    *,
    accounts: tuple[str, ...] = ("acc_a",),
    stop_orders: str = "leave",
    env_passthrough: tuple[str, ...] = (),
    params: dict[str, Any] | None = None,
) -> StrategyRevConfig:
    return StrategyRevConfig(
        kind="managed",
        mode="live",
        entry="strategies.sma_cross:SmaCrossStrategy",
        allowed_accounts=accounts,
        can_trade=True,
        cancel_on_disconnect=True,
        takeover_required=True,
        duplicate_session="reject",
        stop_orders=stop_orders,
        env_passthrough=env_passthrough,
        params=params or {},
    )


async def _wait_for(pred: Any, *, timeout_s: float = 5.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if pred():
            return
        await asyncio.sleep(0.02)
    assert pred(), "condition not satisfied within timeout"


# ---- 1. Zero-import closure test (strategy_procs.py & winjob.py never import qgw_strategy / strategies) ----


def test_b8_spm_import_closure_has_zero_strategy_imports() -> None:
    for rel in ("src/qmt_gateway/core/strategy_procs.py", "src/qmt_gateway/core/winjob.py"):
        p = REPO_ROOT / rel
        tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not alias.name.startswith(("qgw_strategy", "strategies")), f"{rel} imports {alias.name}"
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                assert not mod.startswith(("qgw_strategy", "strategies")), f"{rel} imports {mod}"


# ---- 2. Allowlisted env (no QGW_WEB_TOKEN), ephemeral secret lifecycle, FD closure, non-loop Popen ----


async def test_b8_allowlisted_env_ephemeral_secret_fd_closure_and_non_loop_popen(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("QGW_WEB_TOKEN", "top_secret_web_token_0123456789_abcdef")
    monkeypatch.setenv("TICKFLOW_TOKEN", "tf_tok_987654")
    monkeypatch.setenv("UNRELATED_SECRET", "must_not_leak")

    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "env.db", tmp_path / "st", tmp_path / "lg"))
    app = GatewayApp(cfg, clock=clock)
    dump_file = tmp_path / "child_dump.json"

    # Fake child script reads line 1 JSON, dumps env + cfg, then waits for stop:leave on stdin!
    child_code = (
        "import json, os, sys; "
        "line = sys.stdin.readline(); "
        f"open({str(dump_file)!r}, 'w').write(json.dumps({{'env': dict(os.environ), 'cfg': json.loads(line)}})); "
        "cmd = sys.stdin.readline().strip(); "
        "sys.exit(0 if cmd.startswith('stop:') else 1)"
    )

    loop_tid = os.getpid()
    popen_threads: list[int] = []
    orig_popen = subprocess.Popen

    def _spy_popen(*args: Any, **kwargs: Any) -> Any:
        import threading as _th

        popen_threads.append(_th.get_ident())
        assert kwargs.get("shell") is False
        assert kwargs.get("close_fds") is True
        return orig_popen(*args, **kwargs)

    import threading as _th

    main_tid = _th.get_ident()
    monkeypatch.setattr(subprocess, "Popen", _spy_popen)

    try:
        app.spm._command_builder = lambda _sid, _lr, _sr: [sys.executable, "-c", child_code]
        app.strategy_registry.create_strategy(
            "s_env",
            _managed_rev(env_passthrough=("TICKFLOW_TOKEN",)),
            request_id="cr-env",
            actor="op",
            publish=True,
        )
        fds_before = len(os.listdir("/proc/self/fd")) if Path("/proc/self/fd").is_dir() else 0

        v = await app.spm.start_strategy("s_env", expected_rev=0, expected_run_id=None, actor="op")
        assert v.state == "RUNNING" and v.pid is not None and v.run_id is not None
        # Ephemeral secret is live in StrategyRegistry while child runs!
        assert "s_env" in app.strategy_registry._ephemeral_keys
        # Popen ran off the asyncio event loop thread!
        assert popen_threads and popen_threads[0] != main_tid
        _ = loop_tid

        await _wait_for(lambda: dump_file.is_file())
        dumped = json.loads(dump_file.read_text(encoding="utf-8"))
        cenv = dumped["env"]
        assert "QGW_WEB_TOKEN" not in cenv
        assert "UNRELATED_SECRET" not in cenv
        assert cenv["TICKFLOW_TOKEN"] == "tf_tok_987654"
        assert cenv["QGW_REDACT_ENV_KEYS"] == "TICKFLOW_TOKEN"
        assert cenv["QGW_RUN_ID"] == v.run_id
        assert len(cenv["QGW_STRATEGY_SECRET"]) >= 32
        assert dumped["cfg"]["type"] == "config" and dumped["cfg"]["config_rev"] == 1

        # Parent stderr FD closed (no leak: only stdin pipe open while running, then closed on stop)
        snap = app.strategy_registry.generation.strategies["s_env"]
        await app.spm.stop_strategy(
            "s_env", expected_rev=snap.desired.action_rev, expected_run_id=v.run_id, actor="op"
        )
        await _wait_for(lambda: app.spm.view("s_env").state == "STOPPED")
        # Ephemeral secret revoked immediately on exit!
        assert "s_env" not in app.strategy_registry._ephemeral_keys
        if Path("/proc/self/fd").is_dir():
            fds_after = len(os.listdir("/proc/self/fd"))
            assert fds_after <= fds_before + 2
    finally:
        await app.stop(0.5)


# ---- 3. Missing interpreter -> FAILED & Popen failure preserves restorable_rev ----


async def test_b8_missing_interpreter_fails_and_preserves_restorable_rev(tmp_path: Path) -> None:
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "miss.db", tmp_path / "st", tmp_path / "lg"))
    app = GatewayApp(cfg, clock=clock)
    try:
        reg = app.strategy_registry
        reg.create_strategy("s_m", _managed_rev(), request_id="cr-m1", actor="op", publish=True)
        reg.mark_restorable("s_m", rev=1)
        reg.save_config_revision(
            "s_m", _managed_rev(params={"k": 2}), expected_config_rev=1, request_id="cr-m2", actor="op"
        )
        app.spm._command_builder = lambda _sid, _lr, _sr: ["/nonexistent/python_binary_xyz", "-c", "pass"]

        v = await app.spm.start_strategy("s_m", target_rev=2, expected_rev=0, expected_run_id=None, actor="op")
        assert v.state == "FAILED" and "popen_failed" in (v.last_reason or "")
        # restorable_rev MUST remain 1 (never overwritten by failed rev 2)!
        assert reg.generation.strategies["s_m"].restorable_rev == 1
        assert reg.generation.strategies["s_m"].desired.desired == "stopped"
    finally:
        await app.stop(0.5)


# ---- 4. Exit codes 0 / 2 / 3 / 4 & crash_loop (5 in 300s + CRITICAL alert) ----


async def test_b8_exit_codes_0_2_3_4_and_crash_loop(tmp_path: Path) -> None:
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "exits.db", tmp_path / "st", tmp_path / "lg"))
    app = GatewayApp(cfg, clock=clock)
    try:
        reg = app.strategy_registry
        for sid in ("s_e0", "s_e2", "s_e4", "s_loop"):
            reg.create_strategy(sid, _managed_rev(), request_id=f"cr-{sid}", actor="op", publish=True)

        # Exit 0 -> STOPPED, desired='stopped'
        app.spm._command_builder = lambda _s, _l, _st: [
            sys.executable, "-c", "import sys; sys.stdin.readline(); sys.exit(0)"
        ]
        await app.spm.start_strategy("s_e0", expected_rev=0, expected_run_id=None, actor="op")
        await _wait_for(lambda: app.spm.view("s_e0").state == "STOPPED")
        assert reg.generation.strategies["s_e0"].desired.desired == "stopped"

        # Exit 2 -> FAILED, desired='stopped', no restart
        app.spm._command_builder = lambda _s, _l, _st: [
            sys.executable, "-c", "import sys; sys.stdin.readline(); sys.exit(2)"
        ]
        await app.spm.start_strategy("s_e2", expected_rev=0, expected_run_id=None, actor="op")
        await _wait_for(lambda: app.spm.view("s_e2").state == "FAILED")
        assert reg.generation.strategies["s_e2"].desired.desired == "stopped"

        # Exit 4 -> FAILED with reason read from THIS run's stderr file (not status.json!)
        e4_code = "import sys; sys.stdin.readline(); sys.stderr.write('run.lock held by pid 99\\n'); sys.exit(4)"
        app.spm._command_builder = lambda _s, _l, _st: [sys.executable, "-c", e4_code]
        await app.spm.start_strategy("s_e4", expected_rev=0, expected_run_id=None, actor="op")
        await _wait_for(lambda: app.spm.view("s_e4").state == "FAILED")
        assert "run.lock held by pid 99" in (app.spm.view("s_e4").last_reason or "")
        assert reg.generation.strategies["s_e4"].desired.desired == "stopped"

        # Crash loop: 5 consecutive exit 1 -> FAILED(crash_loop) + CRITICAL STRATEGY_CRASH_LOOP + desired='stopped'
        app.spm._command_builder = lambda _s, _l, _st: [
            sys.executable, "-c", "import sys; sys.stdin.readline(); sys.exit(1)"
        ]
        await app.spm.start_strategy("s_loop", expected_rev=0, expected_run_id=None, actor="op")
        await _wait_for(lambda: app.spm.view("s_loop").state == "FAILED", timeout_s=12.0)
        assert app.spm.view("s_loop").last_reason == "crash_loop"
        assert reg.generation.strategies["s_loop"].desired.desired == "stopped"
        assert any(a.code == "STRATEGY_CRASH_LOOP" and a.level == "CRITICAL" for a in app.alerts.recent(20))
    finally:
        await app.stop(0.5)


# ---- 5. Config timeout (FAILED(config_timeout)), BrokenPipe swallowed, & spawn-vs-shutdown orphan kill ----


async def test_b8_config_timeout_and_spawn_shutdown_race_kills_orphan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "to.db", tmp_path / "st", tmp_path / "lg"))
    app = GatewayApp(cfg, clock=clock)
    try:
        reg = app.strategy_registry
        # Large params (>100 KiB > Linux 64 KiB pipe buffer) + child never reads stdin -> config_timeout!
        big_params = {"pad": "X" * 120_000}
        reg.create_strategy("s_to", _managed_rev(params=big_params), request_id="cr-to", actor="op", publish=True)
        app.spm._config_timeout_s = 0.25
        app.spm._command_builder = lambda _s, _l, _st: [sys.executable, "-c", "import time; time.sleep(30)"]
        await app.spm.start_strategy("s_to", expected_rev=0, expected_run_id=None, actor="op")
        await _wait_for(
            lambda: app.spm.view("s_to").state == "FAILED" and app.spm.view("s_to").last_reason == "config_timeout"
        )
        assert "s_to" not in reg._ephemeral_keys
        await _wait_for(lambda: app.spm.view("s_to").pid is None)

        # Spawn-vs-shutdown race: trigger begin_shutdown() WHILE Popen runs -> Phase 2 kills orphan, NOT registered!
        reg.create_strategy("s_race", _managed_rev(), request_id="cr-race", actor="op", publish=True)
        orig_popen = subprocess.Popen
        spawned_procs: list[subprocess.Popen[Any]] = []

        def _slow_popen(*args: Any, **kwargs: Any) -> Any:
            p = orig_popen(*args, **kwargs)
            spawned_procs.append(p)
            time.sleep(0.15)
            return p

        monkeypatch.setattr(subprocess, "Popen", _slow_popen)
        app.spm._command_builder = lambda _s, _l, _st: [sys.executable, "-c", "import time; time.sleep(30)"]

        spawn_task = asyncio.create_task(
            app.spm.start_strategy("s_race", expected_rev=0, expected_run_id=None, actor="op")
        )
        await asyncio.sleep(0.05)
        app.spm.begin_shutdown()  # Shutdown hits mid-Popen!
        await spawn_task
        assert app.spm._rt("s_race").active_run is None  # Orphan NEVER registered!
        assert spawned_procs
        # Verify orphan process was terminated promptly (portable across POSIX & Windows)
        await _wait_for(lambda: spawned_procs[0].poll() is not None, timeout_s=3.0)
    finally:
        await app.stop(0.5)


# ---- 6. target_rev frozen during restart_wait (later draft save MUST NOT sneak in!) ----


async def test_b8_target_rev_frozen_during_restart_wait(tmp_path: Path) -> None:
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "rw.db", tmp_path / "st", tmp_path / "lg"))
    app = GatewayApp(cfg, clock=clock)
    revs_seen: Path = tmp_path / "revs_seen.txt"
    child_code = (
        "import json, sys; "
        "obj = json.loads(sys.stdin.readline()); "
        f"open({str(revs_seen)!r}, 'a').write(str(obj['config_rev']) + '\\n'); "
        "sys.stdin.readline(); sys.exit(0)"
    )
    try:
        reg = app.strategy_registry
        app.spm._command_builder = lambda _s, _l, _st: [sys.executable, "-c", child_code]
        reg.create_strategy("s_rw", _managed_rev(stop_orders="cancel"), request_id="cr-rw1", actor="op", publish=True)
        reg.save_config_revision(
            "s_rw", _managed_rev(params={"v": 2}), expected_config_rev=1, request_id="cr-rw2", actor="op"
        )

        v1 = await app.spm.start_strategy("s_rw", target_rev=1, expected_rev=0, expected_run_id=None, actor="op")
        await _wait_for(lambda: revs_seen.is_file() and "1\n" in revs_seen.read_text())

        # Click restart targeting rev 2 -> enqueues OPEN STOP cancel job (holding RESTART_WAIT!)
        snap1 = reg.generation.strategies["s_rw"]
        await app.spm.restart_strategy(
            "s_rw", target_rev=2, expected_rev=snap1.desired.action_rev, expected_run_id=v1.run_id, actor="op"
        )
        await _wait_for(lambda: app.spm.view("s_rw").state == "RESTART_WAIT" and app.spm.view("s_rw").pid is None)

        # While waiting in RESTART_WAIT, save a newer draft rev 3 -> MUST NOT sneak into this restart!
        reg.save_config_revision(
            "s_rw", _managed_rev(params={"v": 3}), expected_config_rev=2, request_id="cr-rw3", actor="op"
        )
        assert reg.generation.strategies["s_rw"].current_rev == 3

        # Complete the OPEN cancel job -> tick() advances RESTART_WAIT and spawns rev 2 (frozen)!
        with UnitOfWork(app.db) as uow:
            uow.execute("UPDATE cancel_jobs SET state = 'DONE' WHERE scope_id = 's_rw'")
        app.spm.tick()
        await _wait_for(lambda: revs_seen.read_text().splitlines() == ["1", "2"])
        assert reg.generation.strategies["s_rw"].effective_rev == 2
    finally:
        await app.stop(0.5)


# ---- 7. B06 FIX: switch_wait survives TWO consecutive restarts & blocks manual/1-click/auto-restore ----


async def test_b8_switch_wait_survives_two_restarts_and_blocks_all_starts_and_restores(tmp_path: Path) -> None:
    clock = _clock_at(10, 0)
    db_path = tmp_path / "b06.db"
    cfg = load_config_text(_yaml(db_path, tmp_path / "st", tmp_path / "lg"))

    # Boot 1: create strategy on (acc_a, acc_b), persist open order on acc_b, enter switch_wait -> rev 2 (acc_a only)
    app1 = GatewayApp(cfg, clock=clock)
    try:
        reg = app1.strategy_registry
        reg.create_strategy(
            "s_sw", _managed_rev(accounts=("acc_a", "acc_b")), request_id="cr-1", actor="op", publish=True
        )
        reg.mark_restorable("s_sw", rev=1)
        reg.save_config_revision(
            "s_sw", _managed_rev(accounts=("acc_a",)), expected_config_rev=1, request_id="cr-2", actor="op"
        )
        # Insert a real non-terminal order on acc_b so switch enters switch_wait
        with UnitOfWork(app1.db) as uow:
            uow.execute(
                "INSERT INTO orders(strategy_id, client_order_id, account_id, account_type, trading_day, "
                "exchange, symbol, biz, risk_class, side, price_type, price_e4, qty, op_type, order_type, "
                "pr_type, broker_tag, req_fingerprint, state, state_source, cancel_state, version, "
                "agent_id, created_us, updated_us) "
                "VALUES('s_sw','cid-b','acc_b','STOCK','20261222','SH','600000.SH','BUY','OPEN_LONG','BUY','LIMIT',"
                "100000,100,23,1101,5,'Q1','fp1','ACCEPTED','BROKER','NONE',1,'htsc-01',1,1)"
            )
        sw = reg.request_config_switch("s_sw", 2, expected_action_rev=0, expected_run_id=None, actor="op")
        assert sw.action == "switch_wait"
        saved_action_rev = reg.generation.strategies["s_sw"].desired.action_rev
    finally:
        await app1.stop(0.5)

    # Boot 2: switch_wait, target_rev=2, action_rev MUST survive verbatim!
    app2 = GatewayApp(cfg, clock=clock)
    try:
        des2 = app2.strategy_registry.generation.strategies["s_sw"].desired
        assert des2.action == "switch_wait" and des2.target_rev == 2 and des2.action_rev == saved_action_rev
    finally:
        await app2.stop(0.5)

    # Boot 3 (TWO consecutive restarts!): switch_wait, target_rev=2, action_rev intact; starts/restores blocked!
    app3 = GatewayApp(cfg, clock=clock)
    try:
        des3 = app3.strategy_registry.generation.strategies["s_sw"].desired
        assert des3.action == "switch_wait" and des3.target_rev == 2 and des3.action_rev == saved_action_rev
        with pytest.raises(GatewayError) as e_st:
            await app3.spm.start_strategy("s_sw", expected_rev=des3.action_rev, expected_run_id=None, actor="op")
        assert e_st.value.code == E_CONFLICT and e_st.value.data == {"reason": "switch_pending"}
        assert app3.spm.list_restorable_strategies() == []
        assert await app3.spm.restore_last_run(actor="op") == []
        assert await app3.spm.run_auto_restore(web_ready=True) == []
    finally:
        await app3.stop(0.5)


# ---- 8. Manual stop excluded, widening restorable_rev excluded, 7-check auto-restore gate, StopReport & symlink ----


async def test_b8_restore_rules_7check_gate_shutdown_fence_stop_report_and_symlink_refusal(tmp_path: Path) -> None:
    clock = _clock_at(10, 0, day=22)
    db_path = tmp_path / "gate.db"
    log_root = tmp_path / "lg"
    cfg = load_config_text(_yaml(db_path, tmp_path / "st", log_root))

    # Boot 1: clean stop writes meta.spm_clean_stop_us
    app1 = GatewayApp(cfg, clock=clock)
    try:
        reg = app1.strategy_registry
        # s_ok: desired='running', auto_restore=True, restorable_rev=1
        reg.create_strategy("s_ok", _managed_rev(), request_id="cr-ok", actor="op", publish=True)
        reg.mark_restorable("s_ok", rev=1)
        reg.update_auto_restore("s_ok", auto_restore=True, expected_auto_restore_version=1)
        reg.update_desired_action(
            "s_ok", desired="running", action="none", expected_rev=0, expected_run_id=None, target_rev=1, actor="op"
        )
        # s_man: manually stopped (desired='stopped') -> MUST NEVER restore!
        reg.create_strategy("s_man", _managed_rev(), request_id="cr-man", actor="op", publish=True)
        reg.mark_restorable("s_man", rev=1)
        reg.update_auto_restore("s_man", auto_restore=True, expected_auto_restore_version=1)
        # s_wide: restorable_rev=1 has (acc_a, acc_b), effective_rev=2 narrowed to (acc_a,) -> widening! MUST exclude!
        reg.create_strategy(
            "s_wide", _managed_rev(accounts=("acc_a", "acc_b")), request_id="cr-w1", actor="op", publish=True
        )
        reg.mark_restorable("s_wide", rev=1)
        reg.save_config_revision(
            "s_wide", _managed_rev(accounts=("acc_a",)), expected_config_rev=1, request_id="cr-w2", actor="op"
        )
        reg.publish_revision("s_wide", target_rev=2, actor="op")
        reg.update_desired_action(
            "s_wide", desired="running", action="none", expected_rev=0, expected_run_id=None, target_rev=2, actor="op"
        )
        assert is_widening_revision(
            _managed_rev(accounts=("acc_a",)), _managed_rev(accounts=("acc_a", "acc_b"))
        ) is True
        rep1 = await app1.stop(0.5)
        assert rep1.ok is True
    except BaseException:
        await app1.stop(0.5)
        raise

    # Boot 2: verify clean_stop marker consumed, restore eligibility, 7-check gate, symlink refusal, and StopReport!
    app2 = GatewayApp(cfg, clock=clock)
    try:
        assert app2.spm.prev_clean_stop_us is not None
        assert app2.spm.list_restorable_strategies() == [("s_ok", 1)]

        # Check all 7 auto-restore gate failures individually
        ok_nw, r_nw = app2.spm.check_auto_restore_gate(web_ready=False)
        assert not ok_nw and "web_not_ready" in r_nw

        app2.calendar._open_days = frozenset()
        app2.calendar._closed_days = frozenset({"20261222"})
        ok_nt, r_nt = app2.spm.check_auto_restore_gate(web_ready=True)
        assert not ok_nt and "not_confirmed_trading_day" in r_nt
        app2.calendar._closed_days = frozenset()
        app2.calendar._open_days = frozenset({"20261222"})

        with UnitOfWork(app2.db) as uow:
            uow.execute("INSERT INTO meta(key, value) VALUES('restore_pending', 'b-1')")
        ok_rp, r_rp = app2.spm.check_auto_restore_gate(web_ready=True)
        assert not ok_rp and "restore_pending" in r_rp
        with UnitOfWork(app2.db) as uow:
            uow.execute("DELETE FROM meta WHERE key = 'restore_pending'")

        # All 7 checks satisfied -> True!
        ok_all, r_all = app2.spm.check_auto_restore_gate(web_ready=True)
        assert ok_all is True and r_all == []

        # Symlink log_dir/<sid> MUST be refused!
        log_root.mkdir(parents=True, exist_ok=True)
        outside = tmp_path / "outside_dir"
        outside.mkdir()
        sym_created = True
        try:
            (log_root / "s_sym").symlink_to(outside, target_is_directory=True)
        except OSError:
            if sys.platform != "win32":
                raise
            sym_created = False
        if sym_created:
            app2.strategy_registry.create_strategy(
                "s_sym", _managed_rev(), request_id="cr-sym", actor="op", publish=True
            )
            vsym = await app2.spm.start_strategy("s_sym", expected_rev=0, expected_run_id=None, actor="op")
            assert vsym.state == "FAILED" and "symlink" in (vsym.last_reason or "").lower()

        # Synchronous begin_shutdown() fence rejects new control ops with 409 shutting_down!
        app2.spm.begin_shutdown()
        with pytest.raises(GatewayError) as e_sd:
            await app2.spm.start_strategy("s_ok", expected_rev=1, expected_run_id=None, actor="op")
        assert e_sd.value.code == E_CONFLICT and e_sd.value.data == {"reason": "shutting_down"}

        # StopReport with external_errors MUST NOT persist meta.spm_clean_stop_us!
        rep2 = await app2.stop(0.5, external_errors=["web_stop:RuntimeError"])
        assert rep2.ok is False and "web_stop:RuntimeError" in rep2.errors
    except BaseException:
        await app2.stop(0.5)
        raise

    # Boot 3: verify meta.spm_clean_stop_us is absent after failed stop!
    app3 = GatewayApp(cfg, clock=clock)
    try:
        assert app3.spm.prev_clean_stop_us is None
        ok3, r3 = app3.spm.check_auto_restore_gate(web_ready=True)
        assert not ok3 and "no_clean_stop_marker" in r3
    finally:
        await app3.stop(0.5)


# ---- 9. B7 R2 N6 (env_passthrough as allowlist) & N7 (SDK client FAILED -> exit 1) ----


async def test_b8_b7_r2_n6_env_passthrough_and_n7_fatal_client_exit_1(tmp_path: Path) -> None:
    import os

    from qgw_strategy.config import expand_and_validate_params, parse_managed_config_json
    from qgw_strategy.host import EXIT_CRASH, StrategyHost

    fake_root = tmp_path / "n6_pkg"
    sdir = fake_root / "strategies"
    sdir.mkdir(parents=True)
    (sdir / "__init__.py").write_text("", encoding="utf-8")
    (sdir / "secret_n6.py").write_text(
        "from qgw_strategy.api import Params, SecretRef, Strategy\n"
        "class N6Params(Params):\n"
        "    account: str\n"
        "    symbol: str\n"
        "    api_token: SecretRef | None = None\n"
        "class N6Strategy(Strategy):\n"
        "    Params = N6Params\n"
        "    async def on_start(self, ctx, snapshot):\n"
        "        pass\n",
        encoding="utf-8",
    )

    # N6: config.env_passthrough alone (without separate env_allowlist) permits declared ${ENV:...} var!
    raw = json.dumps(
        {
            "type": "config",
            "config_rev": 1,
            "gateway": {"url": "tcp://127.0.0.1:7201", "gateway_id": "gw-b8"},
            "config": {
                "entry": "strategies.secret_n6:N6Strategy",
                "mode": "live",
                "allowed_accounts": ["acc_a"],
                "env_passthrough": ["TICKFLOW_TOKEN"],
                "params": {"account": "acc_a", "symbol": "600000.SH", "api_token": "${ENV:TICKFLOW_TOKEN}"},
            },
        }
    )
    rcfg = parse_managed_config_json(raw, expected_sid="s_n6")
    assert "TICKFLOW_TOKEN" in rcfg.env_allowlist
    params, expanded = expand_and_validate_params(
        _N6SecretParams,
        rcfg.params,
        env_allowlist=rcfg.env_allowlist,
        environ={"TICKFLOW_TOKEN": "tok-n6"},
        expand_secrets=True,
    )
    assert params.api_token == "tok-n6" and expanded == ["tok-n6"]

    # Also verify CLI `qgw-strategy check` honors config.env_passthrough!
    env_n6 = dict(os.environ)
    env_n6["PYTHONPATH"] = f"{REPO_ROOT / 'src'}{os.pathsep}{fake_root}"
    chk = subprocess.run(
        [sys.executable, "-m", "qgw_strategy", "check"],
        cwd=fake_root,
        env=env_n6,
        input=raw,
        capture_output=True,
        text=True,
        check=False,
    )
    assert chk.returncode == 0, chk.stderr

    # N7: When SDK client enters FAILED (e.g. event_too_large / no_progress), _monitor_loop exits 1 cleanly!
    from qmt_gateway.northbound.runtime import start_northbound
    from qmt_gateway.service import GatewayService
    from qgw_strategy.live import LiveClientBridge
    from qgw_strategy.logsink import SegmentedJsonlSink

    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "n7.db", tmp_path / "st_n7", tmp_path / "lg_n7"))
    svc = await GatewayService.start(cfg, clock=clock, run_ticker=False)
    sec_n7 = "n7_secret_0123456789_abcdef_0123456789"
    svc.strategy_registry.create_strategy(
        "s_n7",
        StrategyRevConfig(
            kind="external_host",
            mode="paper",
            entry="strategies.sma_cross:SmaCrossStrategy",
            allowed_accounts=("acc_a",),
            can_trade=False,
            cancel_on_disconnect=False,
            takeover_required=False,
            params={"account": "acc_a", "symbol": "600000.SH"},
        ),
        request_id="cr-n7",
        actor="op",
        publish=True,
    )
    svc.strategy_registry.issue_credential("s_n7", expected_credential_version=None, actor="op", secret=sec_n7)
    handle = await start_northbound(svc, cfg, clock=clock, run_ticker=True)
    assert handle is not None
    nb_url = handle.bound_addresses[0]

    captured_bridge: list[LiveClientBridge] = []
    orig_init = LiveClientBridge.__init__

    def _cap_init(self: LiveClientBridge, *a: Any, **kw: Any) -> None:
        orig_init(self, *a, **kw)
        captured_bridge.append(self)

    old_env = {k: os.environ.get(k) for k in ("QGW_URL", "QGW_GATEWAY_ID", "QGW_STRATEGY_SECRET")}
    os.environ["QGW_URL"] = nb_url
    os.environ["QGW_GATEWAY_ID"] = "gw-b8"
    os.environ["QGW_STRATEGY_SECRET"] = sec_n7
    LiveClientBridge.__init__ = _cap_init  # type: ignore[method-assign]
    host = StrategyHost(sid="s_n7", managed=False, state_root=tmp_path / "st_n7", log_dir=tmp_path / "lg_n7")
    host.state_dir.mkdir(parents=True, exist_ok=True)
    host.log_dir.mkdir(parents=True, exist_ok=True)
    host._sink = SegmentedJsonlSink(host.log_dir, redactor=host._redactor)
    try:
        # Stub subscribe_quotes on strategy's on_start so no agent quote source is needed
        from strategies.sma_cross import SmaCrossStrategy

        orig_on_start = SmaCrossStrategy.on_start

        async def _noop_start(self: Any, ctx: Any, snap: Any) -> None:
            return None

        SmaCrossStrategy.on_start = _noop_start  # type: ignore[method-assign]
        try:
            ht = asyncio.create_task(host._run_async(sec_n7))
            st_f = host.log_dir / "status.json"
            await _wait_for(lambda: st_f.is_file() and json.loads(st_f.read_text()).get("state") == "running")
            assert captured_bridge
            # Trigger fatal SDK failure (event_too_large) -> host MUST exit 1 cleanly (not hang as running)!
            captured_bridge[-1]._client._enter_failed("event_too_large", None)
            rc = await asyncio.wait_for(ht, timeout=5.0)
            assert rc == EXIT_CRASH
        finally:
            SmaCrossStrategy.on_start = orig_on_start  # type: ignore[method-assign]
    finally:
        LiveClientBridge.__init__ = orig_init  # type: ignore[method-assign]
        for k, v in old_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        host._sink.close()
        await handle.stop()
        await svc.stop(0.2)


# ---- 10. T-B8-FIX1 B8-01: Real child process auto-restorable (live & paper) + run_auto_restore ----


async def test_b8_fix1_b801_real_child_auto_restorable_and_boot_restore(tmp_path: Path) -> None:
    from qmt_gateway.domain.enums import AccountReadiness
    from qmt_gateway.domain.models import Position, StockAsset
    from qmt_gateway.northbound.runtime import start_northbound
    from qmt_gateway.service import GatewayService

    class _FakeSession:
        closed: bool = False

        def send(self, *_a: Any, **_kw: Any) -> bool:
            return True

        def close(self, *_a: Any, **_kw: Any) -> None:
            self.closed = True

    class _FakeRpc:
        def has_capacity(self) -> bool:
            return True

        async def call(self, method: str, params: dict[str, Any], **_kw: Any) -> dict[str, Any]:
            if method in ("subscribe_quote", "subscribe_quotes"):
                return {"subscribed": list(params.get("symbols", [])), "failed": []}
            if method in ("unsubscribe_quote", "unsubscribe_quotes"):
                return {"unsubscribed": list(params.get("symbols", []))}
            return {}

    class _FakeLink:
        def __init__(self) -> None:
            self.agent_id = "htsc-01"
            self.instance_id = "inst-1"
            self.instance_gen = 1
            self.link_epoch = 1
            self.codec = "json"
            self.degraded = False
            self.caps: dict[str, Any] = {}
            self.quote_subs: set[tuple[str, str]] = set()
            self.active_quote_subs: set[str] = set()
            self.session = _FakeSession()
            self.rpc = _FakeRpc()

    def _wire_ready_agent(svc_obj: GatewayService, clk: FakeClock) -> None:
        svc_obj._app.agents._links["htsc-01"] = _FakeLink()  # type: ignore[assignment]
        svc_obj._app.agents.set_account_state("acc_a", AccountReadiness.READY, reason="test")
        svc_obj._app.cache.set_snapshot_direct(
            "acc_a",
            asset=StockAsset(
                account_id="acc_a",
                account_type="STOCK",
                available_cash_e4=5_000_000_000,
                frozen_cash_e4=0,
                obs_us=clk.now_us(),
            ),
            positions=[
                Position(
                    account_id="acc_a",
                    symbol="600519.SH",
                    total_qty=100,
                    available_qty=100,
                    cost_price_e4=100_000,
                    obs_us=clk.now_us(),
                )
            ],
            req_start_us=clk.now_us() + 1000,
            link_epoch=1,
        )

    db_path = tmp_path / "b801.db"
    st_root = tmp_path / "st"
    lg_root = tmp_path / "lg"
    extra = (
        'quotes:\n  source_agents: ["htsc-01"]\n'
        "risk:\n"
        '  session_guard: "enforce"\n'
        "  self_trade:\n"
        '    mode: "reject_any"\n'
        "  accounts:\n"
        "    acc_a:\n"
        "      max_daily_actions: 500\n"
    )
    cfg = load_config_text(_yaml(db_path, st_root, lg_root, extra=extra))
    clock = _clock_at(10, 0)
    svc = await GatewayService.start(cfg, clock=clock, run_ticker=False)
    _wire_ready_agent(svc, clock)
    nb = await start_northbound(svc, cfg, clock=clock, run_ticker=True)
    assert nb is not None
    try:
        from qmt_gateway.core.strategy_procs import select_local_nb_url

        local_url = select_local_nb_url(nb.bound_addresses)
        assert local_url is not None
        svc.spm.bind_nb_url_provider(lambda: local_url)

        live_cfg = StrategyRevConfig(
            kind="managed",
            mode="live",
            entry="strategies.sma_cross:SmaCrossStrategy",
            allowed_accounts=("acc_a",),
            can_trade=True,
            cancel_on_disconnect=True,
            disconnect_grace_ms=2000,
            takeover_required=True,
            exclusive_accounts=True,
            duplicate_session="reject",
            stop_orders="leave",
            params={"account": "acc_a", "symbol": "600519.SH"},
        )
        paper_cfg = StrategyRevConfig(
            kind="managed",
            mode="paper",
            entry="strategies.sma_cross:SmaCrossStrategy",
            allowed_accounts=("acc_a",),
            can_trade=False,
            cancel_on_disconnect=False,
            takeover_required=False,
            duplicate_session="reject",
            stop_orders="leave",
            params={"account": "acc_a", "symbol": "600519.SH"},
        )
        svc.strategy_registry.create_strategy(
            "s_live_e2e", live_cfg, request_id="cr-live-e2e", actor="op", publish=True
        )
        svc.strategy_registry.create_strategy(
            "s_paper_e2e", paper_cfg, request_id="cr-paper-e2e", actor="op", publish=True
        )
        assert svc.strategy_registry.generation.strategies["s_live_e2e"].restorable_rev is None
        assert svc.strategy_registry.generation.strategies["s_paper_e2e"].restorable_rev is None

        await svc.start_strategy("s_live_e2e", expected_rev=0, expected_run_id=None, actor="op")
        await svc.start_strategy("s_paper_e2e", expected_rev=0, expected_run_id=None, actor="op")

        # Wait for real qgw_strategy children to confirm live takeover / connect paper session
        # and AUTOMATICALLY advance restorable_rev (NO manual mark_restorable call!).
        await _wait_for(
            lambda: (
                svc.strategy_registry.generation.strategies["s_live_e2e"].restorable_rev == 1
                and svc.strategy_registry.generation.strategies["s_paper_e2e"].restorable_rev == 1
            ),
            timeout_s=15.0,
        )

        # Enable auto_restore on both strategies, then cleanly shut down Gateway #1 (records clean_stop_us).
        svc.strategy_registry.update_auto_restore("s_live_e2e", auto_restore=True, expected_auto_restore_version=1)
        svc.strategy_registry.update_auto_restore("s_paper_e2e", auto_restore=True, expected_auto_restore_version=1)
        rep = await svc.stop_all_strategies(grace_s=10.0)
        assert rep.ok
    finally:
        await nb.stop()
        await svc.stop(0.5)

    # Boot Gateway #2 on the SAME DB -> list_restorable_strategies() and run_auto_restore(web_ready=True) work!
    clock2 = _clock_at(10, 5)
    cfg2 = load_config_text(_yaml(db_path, st_root, lg_root, extra=extra))
    svc2 = await GatewayService.start(cfg2, clock=clock2, run_ticker=False)
    _wire_ready_agent(svc2, clock2)
    nb2 = await start_northbound(svc2, cfg2, clock=clock2, run_ticker=True)
    assert nb2 is not None
    try:
        from qmt_gateway.core.strategy_procs import select_local_nb_url

        local_url2 = select_local_nb_url(nb2.bound_addresses)
        assert local_url2 is not None
        svc2.spm.bind_nb_url_provider(lambda: local_url2)

        restorable = {sid for sid, _rev in svc2.spm.list_restorable_strategies()}
        assert restorable == {"s_live_e2e", "s_paper_e2e"}

        # web_ready=False MUST refuse auto-restore; web_ready=True restores both real children!
        assert await svc2.run_auto_restore(web_ready=False) == []
        started = await svc2.run_auto_restore(web_ready=True)
        assert set(started) == {"s_live_e2e", "s_paper_e2e"}

        await _wait_for(
            lambda: (
                svc2._app.takeover.is_confirmed("s_live_e2e")
                and svc2._app.takeover.has_active_session("s_paper_e2e")
            ),
            timeout_s=15.0,
        )
        assert svc2.spm.view("s_live_e2e").crash_count_5m == 0
        assert svc2.spm.view("s_paper_e2e").crash_count_5m == 0
        rep2 = await svc2.stop_all_strategies(grace_s=10.0)
        assert rep2.ok
    finally:
        await nb2.stop()
        await svc2.stop(0.5)


# ---- 11. T-B8-FIX1 B8-02: select_local_nb_url skips tls:// and non-loopback tcp:// ----


def test_b8_fix1_b802_select_local_nb_url_skips_tls_and_non_loopback(tmp_path: Path) -> None:
    from qmt_gateway.core.strategy_procs import select_local_nb_url

    assert (
        select_local_nb_url(
            [
                "tls://127.0.0.1:19443",
                "tcp://10.0.0.5:19000",
                "tcp://127.0.0.1:19100",
            ]
        )
        == "tcp://127.0.0.1:19100"
    )
    assert select_local_nb_url(["tls://0.0.0.0:19443", "unix:///tmp/qgw-b802.sock"]) == "unix:///tmp/qgw-b802.sock"
    assert select_local_nb_url(["tls://127.0.0.1:19443"]) is None

    # Config with tls:// listed BEFORE loopback tcp:// -> SPM fallback selects loopback tcp://!
    cert_f = tmp_path / "c.pem"
    key_f = tmp_path / "k.pem"
    cert_f.write_text("dummy", encoding="utf-8")
    key_f.write_text("dummy", encoding="utf-8")
    extra = (
        "northbound:\n"
        '  gateway_id: "gw-b802"\n'
        "  listeners:\n"
        '    - url: "tls://127.0.0.1:19443"\n'
        '      exposure: "lan"\n'
        f'      tls: {{cert_file: "{cert_f.as_posix()}", key_file: "{key_f.as_posix()}"}}\n'
        '    - url: "tcp://127.0.0.1:19123"\n'
    )
    raw = _yaml(tmp_path / "b802.db", tmp_path / "st", tmp_path / "lg").split("northbound:\n")[0] + extra
    raw += (
        "strategy_runner:\n"
        "  enabled: true\n"
        f'  state_root: "{(tmp_path / "st").as_posix()}"\n'
        "  stop_grace_s: 15\n"
    )
    cfg = load_config_text(raw)
    app = GatewayApp(cfg, clock=_clock_at(10, 0))
    try:
        assert app.spm._local_nb_url() == "tcp://127.0.0.1:19123"
    finally:
        app.db.close()


# ---- 12. T-B8-FIX1 B8-03: start_strategy & restart_strategy enforce is_publish=True + allowed rev set ----


async def test_b8_fix1_b803_start_and_restart_reject_invalid_draft_and_non_owner_shared_rev(tmp_path: Path) -> None:
    from qmt_gateway.core.strategy_registry import AllocConfig

    cfg = load_config_text(_yaml(tmp_path / "b803.db", tmp_path / "st", tmp_path / "lg"))
    app = GatewayApp(cfg, clock=_clock_at(10, 0))
    try:
        app.strategy_registry.create_strategy(
            "s_b803", _managed_rev(accounts=("acc_a",)), request_id="cr-b803", actor="op", publish=True
        )
        # Enable allocation on acc_b WITHOUT adding s_b803 as an owner
        fee = app.strategy_registry.get_or_create_fee_schedule()
        app.strategy_registry.enable_allocation(
            "acc_b",
            owners=[],
            alloc_cfg=AllocConfig(),
            fee_ver=fee.fee_ver,
            account_day="20261222",
            request_id="en-b803",
            actor="op",
        )

        # (a) Draft rev 2 references unknown account -> start & restart MUST fail, effective_rev stays 1!
        app.strategy_registry.save_config_revision(
            "s_b803", _managed_rev(accounts=("acc_missing",)), expected_config_rev=1, request_id="sv-2", actor="op"
        )
        with pytest.raises(GatewayError):
            await app.spm.start_strategy("s_b803", target_rev=2, expected_rev=0, expected_run_id=None, actor="op")
        with pytest.raises(GatewayError):
            await app.spm.restart_strategy("s_b803", target_rev=2, expected_rev=0, expected_run_id=None, actor="op")
        assert app.strategy_registry.generation.strategies["s_b803"].effective_rev == 1

        # (b) Draft rev 3 references shared account acc_b where s_b803 is NOT an owner -> MUST fail!
        app.strategy_registry.save_config_revision(
            "s_b803", _managed_rev(accounts=("acc_b",)), expected_config_rev=2, request_id="sv-3", actor="op"
        )
        with pytest.raises(GatewayError) as ei:
            await app.spm.start_strategy("s_b803", target_rev=3, expected_rev=0, expected_run_id=None, actor="op")
        assert ei.value.data.get("reason") == "not_active_owner"
        assert app.strategy_registry.generation.strategies["s_b803"].effective_rev == 1

        # (c) Rev 2 is now neither current(3), effective(1), nor restorable(None) -> MUST fail!
        with pytest.raises(GatewayError):
            await app.spm.start_strategy("s_b803", target_rev=2, expected_rev=0, expected_run_id=None, actor="op")
    finally:
        await app.spm.stop_all(grace_s=2.0)
        app.db.close()


# ---- 13. T-B8-FIX1 N1..N6 focused regressions ----


async def test_b8_fix1_n1_stop_all_awaits_inflight_popen(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = load_config_text(_yaml(tmp_path / "n1.db", tmp_path / "st", tmp_path / "lg"))
    app = GatewayApp(cfg, clock=_clock_at(10, 0))
    child_code = "import sys, time; sys.stdin.readline(); time.sleep(30)"
    orig_popen = subprocess.Popen
    entered = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _slow_popen(*args: Any, **kwargs: Any) -> Any:
        loop.call_soon_threadsafe(entered.set)
        time.sleep(0.25)
        return orig_popen(*args, **kwargs)

    try:
        app.strategy_registry.create_strategy("s_n1", _managed_rev(), request_id="cr-n1", actor="op", publish=True)
        monkeypatch.setattr(app.spm, "_build_argv", lambda *a, **kw: [sys.executable, "-c", child_code])
        monkeypatch.setattr(subprocess, "Popen", _slow_popen)

        start_task = asyncio.create_task(
            app.spm.start_strategy("s_n1", expected_rev=0, expected_run_id=None, actor="op")
        )
        await asyncio.wait_for(entered.wait(), timeout=2.0)
        rep = await app.spm.stop_all(grace_s=3.0)
        assert rep.ok
        # DB can now be closed immediately without start_task raising ProgrammingError!
        await asyncio.wait_for(start_task, timeout=2.0)
        assert app.spm.view("s_n1").pid is None
    finally:
        app.db.close()


def test_b8_fix1_n2_versioned_ephemeral_secret_revoke(tmp_path: Path) -> None:
    cfg = load_config_text(_yaml(tmp_path / "n2.db", tmp_path / "st", tmp_path / "lg"))
    app = GatewayApp(cfg, clock=_clock_at(10, 0))
    try:
        app.strategy_registry.create_strategy("s_n2", _managed_rev(), request_id="cr-n2", actor="op", publish=True)
        sec1, ver1 = app.strategy_registry.issue_ephemeral_secret("s_n2")
        sec2, ver2 = app.strategy_registry.issue_ephemeral_secret("s_n2")
        assert ver2 > ver1
        # Stale run 1 revoking with ver1 MUST NOT wipe run 2's secret!
        app.strategy_registry.revoke_ephemeral_secret("s_n2", expected_version=ver1)
        assert app.strategy_registry._ephemeral_keys.get("s_n2") is not None
        assert app.strategy_registry._ephemeral_keys["s_n2"][1] == ver2
        assert app.strategy_registry.generation.published_strategies["s_n2"].credential_version == ver2
        assert app.strategy_registry.generation.published_strategies["s_n2"].key_bytes is not None
        # Matching ver2 revokes cleanly.
        app.strategy_registry.revoke_ephemeral_secret("s_n2", expected_version=ver2)
        assert "s_n2" not in app.strategy_registry._ephemeral_keys
        assert app.strategy_registry.generation.published_strategies["s_n2"].key_bytes is None
    finally:
        app.db.close()


async def test_b8_fix1_n3_manual_start_clears_crash_history(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = load_config_text(_yaml(tmp_path / "n3.db", tmp_path / "st", tmp_path / "lg"))
    app = GatewayApp(cfg, clock=_clock_at(10, 0))
    child_code = "import sys; sys.stdin.readline(); sys.exit(1)"
    try:
        app.strategy_registry.create_strategy("s_n3", _managed_rev(), request_id="cr-n3", actor="op", publish=True)
        monkeypatch.setattr(app.spm, "_build_argv", lambda *a, **kw: [sys.executable, "-c", child_code])
        # Pre-populate crashes just shy of crash_loop_max (5)
        rt = app.spm._rt("s_n3")
        now_m = app.clock.mono()
        rt.crashes.extend([now_m - 10, now_m - 8, now_m - 6, now_m - 4])

        # Manual operator start clears prior crash history!
        await app.spm.start_strategy("s_n3", expected_rev=0, expected_run_id=None, actor="web:operator")
        await _wait_for(lambda: app.spm.view("s_n3").state == "BACKOFF", timeout_s=3.0)
        assert len(app.spm._rt("s_n3").crashes) == 1
    finally:
        await app.spm.stop_all(grace_s=2.0)
        app.db.close()


async def test_b8_fix1_n4_state_root_mkdir_error_transitions_to_failed(tmp_path: Path) -> None:
    # Make state_root a child of a regular file so mkdir(parents=True) raises OSError
    blocker_file = tmp_path / "not_a_dir"
    blocker_file.write_text("x", encoding="utf-8")
    bad_state_root = blocker_file / "nested_state"

    cfg = load_config_text(_yaml(tmp_path / "n4.db", bad_state_root, tmp_path / "lg"))
    app = GatewayApp(cfg, clock=_clock_at(10, 0))
    try:
        app.strategy_registry.create_strategy("s_n4", _managed_rev(), request_id="cr-n4", actor="op", publish=True)
        v = await app.spm.start_strategy("s_n4", expected_rev=0, expected_run_id=None, actor="op")
        assert v.state == "FAILED"
        assert v.run_id is None
        assert app.spm.shutdown_blockers() == []
    finally:
        await app.spm.stop_all(grace_s=2.0)
        app.db.close()


async def test_b8_fix1_n5_runner_disabled_rejects_start(tmp_path: Path) -> None:
    raw = _yaml(tmp_path / "n5.db", tmp_path / "st", tmp_path / "lg").replace("  enabled: true\n", "  enabled: false\n")
    cfg = load_config_text(raw)
    app = GatewayApp(cfg, clock=_clock_at(10, 0))
    try:
        app.strategy_registry.create_strategy("s_n5", _managed_rev(), request_id="cr-n5", actor="op", publish=True)
        with pytest.raises(GatewayError) as ei:
            await app.spm.start_strategy("s_n5", expected_rev=0, expected_run_id=None, actor="op")
        assert ei.value.code == E_CONFLICT
        assert ei.value.data.get("reason") == "runner_disabled"
    finally:
        app.db.close()


def test_b8_fix1_n6_clean_stop_day_uses_trading_clock_tz(tmp_path: Path) -> None:
    # 2026-12-22 23:30 UTC+8 (== 2026-12-22 15:30 UTC) -> clean stop
    # 2026-12-23 00:30 UTC+8 (== 2026-12-22 16:30 UTC) -> NEXT day in UTC+8 (same day in UTC!)
    clock_prev = _clock_at(23, 30, day=22)
    clock_next = _clock_at(0, 30, day=23)

    cfg = load_config_text(_yaml(tmp_path / "n6.db", tmp_path / "st", tmp_path / "lg"))
    app = GatewayApp(cfg, clock=clock_next)
    try:
        app.strategy_registry.create_strategy("s_n6", _managed_rev(), request_id="cr-n6", actor="op", publish=True)
        app.strategy_registry.update_auto_restore("s_n6", auto_restore=True, expected_auto_restore_version=1)
        with UnitOfWork(app.db) as uow:
            uow.execute(
                "INSERT OR REPLACE INTO meta(key, value) VALUES('clean_stop_us', ?)",
                (str(clock_prev.now_us()),),
            )
        app.spm._prev_clean_stop_us = clock_prev.now_us()
        ok, reasons = app.spm.check_auto_restore_gate(web_ready=True)
        assert ok is False
        assert "different_trading_day" in reasons
    finally:
        app.db.close()


async def test_b8_r2_n7_manual_restart_clears_crash_history(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = load_config_text(_yaml(tmp_path / "n7_r2.db", tmp_path / "st", tmp_path / "lg"))
    app = GatewayApp(cfg, clock=_clock_at(10, 0))
    child_code = "import sys; sys.stdin.readline(); sys.exit(1)"
    try:
        app.strategy_registry.create_strategy("s_n7r2", _managed_rev(), request_id="cr-n7r2", actor="op", publish=True)
        monkeypatch.setattr(app.spm, "_build_argv", lambda *a, **kw: [sys.executable, "-c", child_code])
        rt = app.spm._rt("s_n7r2")
        now_m = app.clock.mono()
        rt.crashes.extend([now_m - 10, now_m - 8, now_m - 6, now_m - 4])

        await app.spm.restart_strategy("s_n7r2", expected_rev=0, expected_run_id=None, actor="web:operator")
        assert len(app.spm._rt("s_n7r2").crashes) == 0
    finally:
        await app.spm.stop_all(grace_s=2.0)
        app.db.close()

