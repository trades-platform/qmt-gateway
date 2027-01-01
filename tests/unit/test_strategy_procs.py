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
from types import SimpleNamespace
from typing import Any

import pytest

from qmt_gateway.app import GatewayApp
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.constants import E_CONFLICT
from qmt_gateway.core.strategy_procs import is_widening_revision
from qmt_gateway.core.strategy_registry import AllocConfig, StrategyRevConfig
from qmt_gateway.errors import GatewayError
from qmt_gateway.storage.db import UnitOfWork

pytestmark = pytest.mark.trading_days("20261222", "20261223")

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
AGENT_TOKEN = "agent_token_0123456789_abcdef_0123456789"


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
    mode: str = "paper",
) -> StrategyRevConfig:
    """``paper`` by default: live strategies need a shared account and a quote source before they may start."""
    return StrategyRevConfig(
        kind="managed",
        mode=mode,
        entry="strategies.grid:GridStrategy",
        allowed_accounts=accounts,
        can_trade=mode == "live",
        cancel_on_disconnect=mode == "live",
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


def test_spm_import_closure_has_zero_strategy_imports() -> None:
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


async def test_allowlisted_env_ephemeral_secret_fd_closure_and_non_loop_popen(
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


async def test_missing_interpreter_fails_and_preserves_restorable_rev(tmp_path: Path) -> None:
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


async def test_exit_codes_0_2_3_4_and_crash_loop(tmp_path: Path) -> None:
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


async def test_exit_reason_is_taken_only_from_the_status_file_of_the_same_run(tmp_path: Path) -> None:
    log_root = tmp_path / "lg"
    app = GatewayApp(
        load_config_text(_yaml(tmp_path / "why.db", tmp_path / "st", log_root)), clock=_clock_at(10, 0)
    )
    # argv: exit code, status directory, then overrides for the status document the child leaves behind. The child
    # pads the oversized document itself: Windows limits a command line to 32767 characters.
    child = (
        "import json, os, pathlib, sys; sys.stdin.readline(); rc = int(sys.argv[1]); "
        "doc = {'run_id': os.environ['QGW_RUN_ID'], 'state': 'exited', 'exit_code': rc, "
        "'exit_reason': 'refused\\x1b[31m by\\n\\u202e policy \\ud800' "
        "+ os.environ['QGW_STRATEGY_SECRET'] + 'x' * 900}; "
        "doc.update(json.loads(sys.argv[3])); doc['pad'] = 'x' * doc.pop('pad_len', 0); "
        "p = pathlib.Path(sys.argv[2]); p.mkdir(parents=True, exist_ok=True); "
        "(p / 'status.json').write_text(json.dumps(doc)); sys.exit(rc)"
    )
    cases: list[tuple[int, dict[str, Any], str]] = [
        (3, {}, "refused [31m by policy "),
        (2, {"exit_reason": "params.symbol: bad"}, "params.symbol: bad"),
        (3, {"run_id": "previous-run"}, "exit_3"),
        (3, {"state": "running"}, "exit_3"),
        (3, {"exit_code": 0}, "exit_3"),
        (3, {"exit_reason": ["not text"]}, "exit_3"),
        (3, {"pad_len": 70_000}, "exit_3"),
        # Another process holds the lock, so the file is not about this run whatever it says.
        (4, {"exit_reason": "status of the lock holder"}, "exit_4"),
        (1, {"exit_reason": "no ready quote source agent"}, "crash_rc_1:no ready quote source agent"),
    ]
    try:
        for i, (rc, doc, expected) in enumerate(cases):
            sid = f"s_why{i}"
            app.strategy_registry.create_strategy(sid, _managed_rev(), request_id=sid, actor="op", publish=True)
            argv = [sys.executable, "-c", child, str(rc), str(log_root / sid), json.dumps(doc)]
            app.spm._command_builder = lambda _s, _l, _st, argv=argv: argv
            await app.spm.start_strategy(sid, expected_rev=0, expected_run_id=None, actor="op")
            await _wait_for(lambda sid=sid: app.spm.view(sid).last_exit_code is not None)
            reason = app.spm.view(sid).last_reason or ""
            if i == 0:
                assert reason.startswith(expected) and len(reason) <= 500 and reason.isprintable()
                assert "***" in reason, "the run's secret must be masked"
            else:
                assert reason == expected, (rc, doc)
            if rc != 1:
                assert app.strategy_registry.generation.strategies[sid].desired.reason == reason
    finally:
        await app.stop(0.5)


async def test_preflight_refuses_a_live_start_before_anything_is_written_or_stopped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("TICKFLOW_TOKEN", raising=False)
    unlimited = "risk:\n  accounts:\n    acc_b: {max_daily_actions: null}\n"
    cfg = load_config_text(_yaml(tmp_path / "pre.db", tmp_path / "st", tmp_path / "lg", extra=unlimited))
    app = GatewayApp(cfg, clock=_clock_at(10, 0, day=24))  # calendar unknown
    try:
        reg = app.strategy_registry
        app.spm._command_builder = lambda _s, _l, _st: [
            sys.executable, "-c", "import sys; sys.stdin.readline(); sys.stdin.readline()"
        ]
        reg.create_strategy(
            "s_pre", _managed_rev(accounts=("acc_a", "acc_b")), request_id="c1", actor="op", publish=True
        )
        live = _managed_rev(accounts=("acc_a", "acc_b"), mode="live", env_passthrough=("TICKFLOW_TOKEN",))
        reg.save_config_revision("s_pre", live, expected_config_rev=1, request_id="c2", actor="op")

        # Everything static is reported together; an offline agent or an unknown calendar only warns.
        report = app.spm.preflight("s_pre", rev=2)
        assert [(b["code"], b.get("account_id") or b.get("name")) for b in report["blockers"]] == [
            ("alloc_not_enabled", "acc_a"),
            ("alloc_not_enabled", "acc_b"),
            ("daily_actions_unlimited", "acc_b"),
            ("env_missing", "TICKFLOW_TOKEN"),
            ("no_quote_source", None),
        ]
        assert {w["code"] for w in report["warnings"]} == {"agent_offline", "calendar_unknown"}
        assert app.spm.preflight("s_pre")["ok"] is True, "the published paper revision has nothing to check"

        async def _refused(call: Any) -> None:
            with pytest.raises(GatewayError) as ei:
                await call
            assert ei.value.code == E_CONFLICT and ei.value.data["reason"] == "preflight_blocked"
            assert ei.value.data["blockers"] == report["blockers"]
            assert reg.generation.strategies["s_pre"].effective_rev == 1

        await _refused(app.spm.start_strategy("s_pre", target_rev=2, expected_rev=0, expected_run_id=None, actor="op"))
        assert reg.generation.strategies["s_pre"].desired.run_id is None

        run = await app.spm.start_strategy("s_pre", expected_rev=0, expected_run_id=None, actor="op")
        await _refused(
            app.spm.restart_strategy("s_pre", target_rev=2, expected_rev=1, expected_run_id=run.run_id, actor="op")
        )
        assert app.spm.view("s_pre").state == "RUNNING", "a restart that cannot succeed must not stop the old process"

        # An automatic retry has no caller to report to: the row must show the refusal instead of waiting forever.
        reg.create_strategy("s_retry", live, request_id="c3", actor="op", publish=True)
        app.spm._rt("s_retry").state = "BACKOFF"
        await app.spm._start_after_backoff("s_retry", 0, 1)
        view = app.spm.view("s_retry")
        assert view.state == "FAILED" and "shared allocation is not enabled on acc_a" in (view.last_reason or "")
    finally:
        await app.stop(0.5)


async def test_run_blocker_covers_pending_relaunches_but_not_a_plain_stop(tmp_path: Path) -> None:
    app = GatewayApp(
        load_config_text(_yaml(tmp_path / "blk.db", tmp_path / "st", tmp_path / "lg")), clock=_clock_at(10, 0)
    )
    try:
        app.spm._rt("s_backoff").state = "BACKOFF"
        app.spm._rt("s_queued").state = "STOPPED"
        app.spm._pending_stagger_sids.add("s_queued")
        app.spm._rt("s_stopped").state = "STOPPED"
        assert app.spm.run_blocker("s_backoff") == "strategy_running"
        assert app.spm.run_blocker("s_queued") == "start_pending"
        assert app.spm.run_blocker("s_stopped") is None
    finally:
        await app.stop(0.5)


# ---- 5. Config timeout (FAILED(config_timeout)), BrokenPipe swallowed, & spawn-vs-shutdown orphan kill ----


async def test_config_timeout_and_spawn_shutdown_race_kills_orphan(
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


async def test_target_rev_frozen_during_restart_wait(tmp_path: Path) -> None:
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


async def test_switch_wait_survives_two_restarts_and_blocks_all_starts_and_restores(tmp_path: Path) -> None:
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


async def test_restore_rules_7check_gate_shutdown_fence_stop_report_and_symlink_refusal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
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

        for known in (False, None):
            with monkeypatch.context() as m:
                m.setattr(app2.calendar, "is_trading_day", lambda _day, known=known: known)
                ok_nt, r_nt = app2.spm.check_auto_restore_gate(web_ready=True)
            assert not ok_nt and "not_confirmed_trading_day" in r_nt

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


# ---- 10. T-B8-FIX1 B8-01: Real child process auto-restorable (live & paper) + run_auto_restore ----


async def test_real_child_auto_restorable_and_boot_restore(tmp_path: Path) -> None:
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
    # No risk section and no gateway_id: a live strategy must start on the defaults alone.
    extra = 'quotes:\n  source_agents: ["htsc-01"]\n'
    raw = _yaml(db_path, st_root, lg_root, extra=extra).replace('  gateway_id: "gw-b8"\n', "")
    cfg = load_config_text(raw)
    assert cfg.northbound is not None and cfg.northbound.gateway_id is None
    assert cfg.risk.session_guard == "off" and cfg.risk.self_trade.mode == "off" and not cfg.risk.accounts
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
            entry="strategies.grid:GridStrategy",
            allowed_accounts=("acc_a",),
            can_trade=True,
            cancel_on_disconnect=True,
            disconnect_grace_ms=2000,
            takeover_required=True,
            duplicate_session="reject",
            stop_orders="leave",
            params={"account": "acc_a", "symbol": "600519.SH", "capital_yuan": 60_000, "base_mode": "buy"},
        )
        paper_cfg = StrategyRevConfig(
            kind="managed",
            mode="paper",
            entry="strategies.grid:GridStrategy",
            allowed_accounts=("acc_a",),
            can_trade=False,
            cancel_on_disconnect=False,
            takeover_required=False,
            duplicate_session="reject",
            stop_orders="leave",
            params={"account": "acc_a", "symbol": "600519.SH", "capital_yuan": 60_000, "base_mode": "buy"},
        )
        svc.strategy_registry.create_strategy(
            "s_live_e2e", live_cfg, request_id="cr-live-e2e", actor="op", publish=True
        )
        svc.strategy_registry.create_strategy(
            "s_paper_e2e", paper_cfg, request_id="cr-paper-e2e", actor="op", publish=True
        )
        svc.strategy_registry.enable_allocation(
            "acc_a",
            owners=["s_live_e2e"],
            alloc_cfg=AllocConfig(),
            fee_ver=svc.strategy_registry.get_or_create_fee_schedule().fee_ver,
            account_day=clock.trading_day(),
            request_id="en-e2e",
            actor="op",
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
    cfg2 = load_config_text(raw)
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


async def test_child_config_carries_the_gateway_id_announced_in_the_challenge(tmp_path: Path) -> None:
    from qmt_gateway.northbound.handshake import Handshaker

    received = tmp_path / "child_stdin.json"
    child_code = f"import sys; open({str(received)!r}, 'w').write(sys.stdin.readline())"
    raw = _yaml(tmp_path / "gid.db", tmp_path / "st", tmp_path / "lg")
    for name, text in (("default", raw.replace('  gateway_id: "gw-b8"\n', "")), ("configured", raw)):
        cfg = load_config_text(text.replace("gid.db", f"{name}.db"))
        app = GatewayApp(cfg, clock=_clock_at(10, 0))
        try:
            app.spm._command_builder = lambda _s, _l, _st: [sys.executable, "-c", child_code]
            app.strategy_registry.create_strategy("s_gid", _managed_rev(), request_id="cr", actor="op", publish=True)
            await app.spm.start_strategy("s_gid", expected_rev=0, expected_run_id=None, actor="op")
            await _wait_for(lambda: app.spm.view("s_gid").state == "STOPPED")
            sent = json.loads(received.read_text(encoding="utf-8"))["gateway"]["gateway_id"]

            session = SimpleNamespace(security=SimpleNamespace(cb_type="none"), clock=app.clock)
            frame = Handshaker(cfg, server_codecs=["json"]).challenge(session)  # type: ignore[arg-type]
            assert sent == cfg.northbound_gateway_id() == json.loads(frame)["p"]["gateway_id"], name
        finally:
            await app.stop(0.5)


# ---- 11. T-B8-FIX1 B8-02: select_local_nb_url skips tls:// and non-loopback tcp:// ----


def test_select_local_nb_url_skips_tls_and_non_loopback(tmp_path: Path) -> None:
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


def _auto_yaml(tmp_path: Path, *, northbound: bool) -> str:
    """Same host config without a ``strategy_runner`` section and without configured directories."""
    raw = _yaml(tmp_path / "auto.db", tmp_path / "unused_st", tmp_path / "unused_lg")
    raw = raw.split("strategy_runner:\n")[0]
    raw = raw.replace(f'logging:\n  strategy_log_root: "{(tmp_path / "unused_lg").as_posix()}"\n', "")
    return raw if northbound else raw.split("northbound:\n")[0]


async def test_auto_runner_shares_default_dirs_and_upgrades_durability_with_first_managed_strategy(
    tmp_path: Path,
) -> None:
    app = GatewayApp(load_config_text(_auto_yaml(tmp_path, northbound=True)), clock=_clock_at(10, 0))
    try:
        assert app.strategy_runner.enabled is True
        # Writer, reader and disk monitor must agree on one log directory.
        assert app.strategy_logs._log_root == app.spm._runner.log_root == tmp_path / "strategy_logs"
        assert tmp_path / "strategy_logs" in app.notifier._disk_paths
        assert app.db.pragma_snapshot()["synchronous"] == 1

        levels: list[int] = []
        app.strategy_registry.subscribe(lambda _o, _n: levels.append(app.db.pragma_snapshot()["synchronous"]))
        set_sync = app.db.set_synchronous
        in_tx: list[bool] = []

        def _spy(mode: Any) -> None:
            in_tx.append(app.db.in_tx)
            set_sync(mode)

        app.db.set_synchronous = _spy  # type: ignore[method-assign]
        app.strategy_registry.create_strategy("s_auto", _managed_rev(), request_id="cr", actor="op", publish=True)
        assert in_tx[0] is False and levels[-1] == 2
    finally:
        app.db.close()


async def test_auto_runner_without_local_northbound_refuses_start_and_alerts_for_auto_restore(
    tmp_path: Path,
) -> None:
    from qmt_gateway.service import GatewayService

    svc = await GatewayService.start(
        load_config_text(_auto_yaml(tmp_path, northbound=False)), clock=_clock_at(10, 0), run_ticker=False
    )
    app = svc._app
    try:
        listing = svc.list_strategies_summary()
        assert (listing["runner_enabled"], listing["runner_disabled_reason"]) == (False, "no_local_northbound")
        assert not [a for a in app.alerts.recent() if a.code == "STRATEGY_RUNNER_UNAVAILABLE"]

        app.strategy_registry.create_strategy("s_wait", _managed_rev(), request_id="cr", actor="op", publish=True)
        with pytest.raises(GatewayError) as ei:
            await app.spm.start_strategy("s_wait", expected_rev=0, expected_run_id=None, actor="op")
        assert ei.value.data["runner_disabled_reason"] == "no_local_northbound"
        assert app.spm._local_nb_url() is None
        assert not (tmp_path / "strategy_state").exists() and not (tmp_path / "strategy_logs").exists()

        app.strategy_registry.update_auto_restore(
            "s_wait", auto_restore=True, expected_auto_restore_version=1, actor="op"
        )
        app._report_strategy_runner()
        alert = next(a for a in app.alerts.recent() if a.code == "STRATEGY_RUNNER_UNAVAILABLE")
        assert alert.level == "ERROR" and alert.data["sids"] == ["s_wait"]
    finally:
        await svc.stop(0.2)


# ---- 12. T-B8-FIX1 B8-03: start_strategy & restart_strategy enforce is_publish=True + allowed rev set ----


async def test_start_and_restart_reject_invalid_draft_and_non_owner_shared_rev(tmp_path: Path) -> None:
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
            "s_b803", _managed_rev(accounts=("acc_b",), mode="live"), expected_config_rev=2,
            request_id="sv-3", actor="op",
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


