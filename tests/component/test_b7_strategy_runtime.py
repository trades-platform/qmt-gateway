"""Batch B7 component & subprocess integration tests for ``qgw_strategy`` (R§4, §6.1, §7.1, §8, §9.7):
1. AST boundary test: ONLY ``qgw_strategy.live`` imports ``qmt_gateway``.
2. Step-0 redaction (``QGW_STRATEGY_SECRET`` + 6 derived forms + ``QGW_REDACT_ENV_KEYS``, deleted from env) +
   SegmentedJsonlSink (``max_seg+1``, 16 KiB truncation, drop count + ``log_dropped``, ``status.json`` 0o640).
3. CLI ``describe`` & ``check`` (ref-only ``${ENV:...}`` Params validated without env values; plaintext rejected).
4. Subprocess exit codes: ``2`` (corrupt seq.json, import error, plaintext secret), ``3`` (bad secret fast-fail <2s,
   ``cancel_on_disconnect=false``), ``4`` (``run.lock`` busy without touching running instance's status/logs,
   ``E_DUPLICATE_SESSION``), ``5`` (external ``config_rev`` changed / revoked).
5. Managed stdin line-1 config JSON + ``stop:cancel`` / ``stop:leave`` budgeted stop <=12s + ``kill -9`` disconnect
   cancel audit + ``restored`` derivation.
6. Generation binding: signal queued under round A, executed after round B confirm -> discarded (``NotLive``).
7. ``mode: paper`` with ``can_trade: false`` completes simulated L1 fill (zero real orders in Gateway DB!).
8. ``after_uid`` pagination + multi-batch ``confirm_takeover`` + shared-account ``get_allocation`` adapter +
   B6 R2 N6 removed-account cursor pruning.
"""

from __future__ import annotations

import ast
import asyncio
import datetime
import json
import os
import signal
import stat
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.core.allocation import UNASSIGNED_OWNER
from qmt_gateway.core.strategy_registry import AllocConfig, StrategyRevConfig
from qmt_gateway.domain.enums import AccountReadiness
from qmt_gateway.domain.models import Position, StockAsset
from qmt_gateway.northbound.runtime import NorthboundHandle, start_northbound
from qmt_gateway.sdk.cursor import CursorBook
from qmt_gateway.sdk.seqstore import AccountRecord, StoreState
from qmt_gateway.service import GatewayService
from qgw_strategy.api import NotLive, Params, SecretRef
from qgw_strategy.live import IntentLog, IntentRecord, LiveClientBridge, current_generation_var
from qgw_strategy.logsink import (
    MAX_LINE_BYTES,
    SecretRedactor,
    SegmentedJsonlSink,
    derived_key_forms,
    install_step0_redaction,
    write_status_json,
)

REPO_ROOT = Path(__file__).resolve().parent.parent.parent


class _SyntheticSecretParams(Params):
    account: str
    symbol: str
    api_token: SecretRef | None = None
AGENT_TOKEN = "agent_token_0123456789_abcdef_0123456789"
SEC_LIVE = "live_secret_0123456789_abcdef_0123456789"
SEC_PAPER = "paper_secret_0123456789_abcdef_0123456789"
SEC_BAD_COD = "nocod_secret_0123456789_abcdef_0123456789"


class _FakeSession:
    closed: bool = False

    def send(self, *_a: Any, **_kw: Any) -> bool:
        return True

    def close(self, *_a: Any, **_kw: Any) -> None:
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
        fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        return rid, fut

    async def call(self, method: str, params: dict[str, Any], **_kw: Any) -> dict[str, Any]:
        self.sent.append((method, params))
        if method in ("subscribe_quote", "subscribe_quotes"):
            return {"subscribed": list(params.get("symbols", [])), "failed": []}
        if method in ("unsubscribe_quote", "unsubscribe_quotes"):
            return {"unsubscribed": list(params.get("symbols", []))}
        return {}

    def fail_all(self, *_a: Any, **_kw: Any) -> None:
        return None


class _FakeLink:
    def __init__(self, agent_id: str = "htsc-01", link_epoch: int = 1) -> None:
        self.agent_id = agent_id
        self.instance_id = "inst-1"
        self.instance_gen = 1
        self.link_epoch = link_epoch
        self.codec = "json"
        self.degraded = False
        self.caps: dict[str, Any] = {}
        self.quote_subs: set[tuple[str, str]] = set()
        self.active_quote_subs: set[str] = set()
        self.session = _FakeSession()
        self.rpc = _FakeRpc()

    def p_acc(self, acct: Any) -> dict[str, Any]:
        return {"broker_account_id": acct.broker_account_id, "account_type": acct.account_type.value}


def _clock_at(hour: int = 10, minute: int = 0) -> FakeClock:
    tz = datetime.timezone(datetime.timedelta(hours=8))
    dt = datetime.datetime(2026, 12, 22, hour, minute, tzinfo=tz)
    return FakeClock(now_us=int(dt.timestamp() * 1_000_000))


def _yaml(db_path: Path, backup_dir: Path, *, session_guard: str = "enforce") -> str:
    return (
        'node_id: "1"\n'
        "database:\n"
        f'  path: "{db_path.as_posix()}"\n'
        f'  backup_dir: "{backup_dir.as_posix()}"\n'
        "agent_listen:\n"
        '  endpoints: ["tcp://127.0.0.1:0"]\n'
        "agents:\n"
        f'  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}\n'
        "accounts:\n"
        '  acc_shared: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
        '  acc_excl:   {agent_id: htsc-01, broker_account_id: "8880002", account_type: STOCK}\n'
        'calendar:\n  open_days: ["20261222", "20261223"]\n'
        'quotes:\n  source_agents: ["htsc-01"]\n'
        "northbound:\n"
        '  gateway_id: "gw-b7"\n'
        "  listeners:\n"
        '    - url: "tcp://127.0.0.1:0"\n'
        "risk:\n"
        f'  session_guard: "{session_guard}"\n'
        "  self_trade:\n"
        '    mode: "reject_any"\n'
        "  accounts:\n"
        "    acc_shared:\n"
        "      max_daily_actions: 500\n"
        "    acc_excl:\n"
        "      max_daily_actions: 500\n"
    )


async def _start_gateway(tmp_path: Path) -> tuple[GatewayService, NorthboundHandle, str, FakeClock]:
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "b7.db", tmp_path / "bkp"))
    svc = await GatewayService.start(cfg, clock=clock, run_ticker=False)
    app = svc._app
    link = _FakeLink("htsc-01", link_epoch=1)
    app.agents._links["htsc-01"] = link  # type: ignore[assignment]
    for acc_id in ("acc_shared", "acc_excl"):
        app.agents.set_account_state(acc_id, AccountReadiness.READY, reason="test")
        app.cache.set_snapshot_direct(
            acc_id,
            asset=StockAsset(
                account_id=acc_id,
                account_type="STOCK",
                available_cash_e4=5_000_000_000,
                frozen_cash_e4=0,
                obs_us=clock.now_us(),
            ),
            positions=[
                Position(
                    account_id=acc_id,
                    symbol="600000.SH",
                    total_qty=1000,
                    available_qty=1000,
                    cost_price_e4=100_000,
                    obs_us=clock.now_us(),
                )
            ],
            req_start_us=clock.now_us() - 1000,
            link_epoch=1,
        )

    reg = svc.strategy_registry
    fs = reg.get_or_create_fee_schedule()
    reg.create_strategy(
        "s_live",
        StrategyRevConfig(
            kind="external_host",
            mode="live",
            entry="strategies.sma_cross:SmaCrossStrategy",
            allowed_accounts=("acc_shared",),
            can_trade=True,
            cancel_on_disconnect=True,
            disconnect_grace_ms=2000,
            takeover_required=True,
            duplicate_session="reject",
            params={"account": "acc_shared", "symbol": "600000.SH", "fast_window": 2, "slow_window": 4, "qty": 100},
        ),
        request_id="cr-live",
        actor="op",
        publish=True,
    )
    reg.issue_credential("s_live", expected_credential_version=None, actor="op", secret=SEC_LIVE)

    reg.create_strategy(
        "s_paper",
        StrategyRevConfig(
            kind="external_host",
            mode="paper",
            entry="strategies.sma_cross:SmaCrossStrategy",
            allowed_accounts=("acc_shared",),
            can_trade=False,
            cancel_on_disconnect=False,
            takeover_required=False,
            params={"account": "acc_shared", "symbol": "600000.SH", "fast_window": 2, "slow_window": 4, "qty": 100},
        ),
        request_id="cr-paper",
        actor="op",
        publish=True,
    )
    reg.issue_credential("s_paper", expected_credential_version=None, actor="op", secret=SEC_PAPER)

    reg.create_strategy(
        "s_nocod",
        StrategyRevConfig(
            kind="unmanaged_sdk",
            allowed_accounts=("acc_excl",),
            can_trade=True,
            cancel_on_disconnect=False,
            takeover_required=False,
            exclusive_accounts=True,
        ),
        request_id="cr-nocod",
        actor="op",
        publish=True,
    )
    reg.issue_credential("s_nocod", expected_credential_version=None, actor="op", secret=SEC_BAD_COD)

    reg.enable_allocation(
        "acc_shared",
        owners=["s_live"],
        alloc_cfg=AllocConfig(),
        fee_ver=fs.fee_ver,
        account_day=clock.trading_day(),
        request_id="en-sh",
        actor="op",
    )
    snap = app.cache.build_physical_snapshot("acc_shared")
    assert snap is not None
    app.allocation.transfer_cash(
        "acc_shared",
        from_owner=UNASSIGNED_OWNER,
        to_owner="s_live",
        amount_e4=1_000_000_000,
        request_id="fund-live",
        actor="op",
        snap=snap,
        has_orphans=False,
        has_unproven_cash=False,
    )

    handle = await start_northbound(svc, cfg, clock=clock, run_ticker=True)
    assert handle is not None
    handle.hub.fail_delay_range = (0.0, 0.0)
    return svc, handle, handle.bound_addresses[0], clock


def _sub_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env = dict(os.environ)
    env["PYTHONPATH"] = f"{REPO_ROOT / 'src'}{os.pathsep}{REPO_ROOT}"
    if extra:
        env.update(extra)
    return env


# ---- 1. AST boundary: ONLY qgw_strategy.live imports qmt_gateway ----


def test_b7_only_live_module_imports_qmt_gateway() -> None:
    pkg_dir = REPO_ROOT / "src" / "qgw_strategy"
    offenders: list[str] = []
    for py in sorted(pkg_dir.glob("*.py")):
        if py.name == "live.py":
            continue
        tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "qmt_gateway" or alias.name.startswith("qmt_gateway."):
                        offenders.append(f"{py.name}:{alias.name}")
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                if mod == "qmt_gateway" or mod.startswith("qmt_gateway."):
                    offenders.append(f"{py.name}:{mod}")
    assert offenders == []


# ---- 2. Step-0 redaction, segmented JSONL (max_seg+1, 16KiB, drops), status.json 0o640 ----


def test_b7_logsink_step0_redaction_segments_truncation_drops_and_status_perms(tmp_path: Path) -> None:
    env = {
        "QGW_STRATEGY_SECRET": SEC_LIVE,
        "QGW_REDACT_ENV_KEYS": "MY_FEED_TOKEN",
        "MY_FEED_TOKEN": "super_feed_token_9999",
    }
    red = SecretRedactor()
    captured = install_step0_redaction(env, red)
    assert captured == SEC_LIVE
    assert "QGW_STRATEGY_SECRET" not in env  # deleted immediately in Step 0!
    for form in [SEC_LIVE, *derived_key_forms(SEC_LIVE), "super_feed_token_9999"]:
        assert form not in red.redact_text(f"leaked={form}")

    ldir = tmp_path / "logs" / "s1"
    # Pre-seed segment 3 -> sink MUST start at segment 4 (max_seg + 1, never overwrite!)
    ldir.mkdir(parents=True)
    (ldir / "app-00000003.jsonl").write_text('{"ev":"old"}\n', encoding="utf-8")

    sink = SegmentedJsonlSink(ldir, redactor=red, queue_max=2, start_thread=False)
    try:
        assert sink.current_segment_number == 4
        # 16 KiB line truncation + secret redaction
        huge_msg = f"secret={SEC_LIVE} " + ("A" * 25_000)
        assert sink.emit(msg=huge_msg) is True
        assert sink.emit(msg="second") is True
        # Queue size is 2 -> 3rd emit drops & increments dropped_count!
        assert sink.emit(msg="dropped_msg") is False
        assert sink.dropped_count == 1
    finally:
        sink.close()

    seg4 = ldir / "app-00000004.jsonl"
    raw_lines = seg4.read_bytes().splitlines()
    assert len(raw_lines) >= 2
    assert len(raw_lines[0]) + 1 <= MAX_LINE_BYTES
    first_obj = json.loads(raw_lines[0].decode("utf-8"))
    assert first_obj.get("truncated") is True
    assert SEC_LIVE not in first_obj["msg"]
    assert any(json.loads(ln.decode("utf-8")).get("ev") == "log_dropped" for ln in raw_lines)
    # Segment 3 untouched!
    assert (ldir / "app-00000003.jsonl").read_text(encoding="utf-8") == '{"ev":"old"}\n'

    # status.json explicit 0o640 permissions
    st_path = ldir / "status.json"
    write_status_json(st_path, {"state": "running", "config_rev": 3, "hb_us": 123, "note": SEC_LIVE}, redactor=red)
    if os.name == "posix":
        assert stat.S_IMODE(os.stat(st_path).st_mode) == 0o640
    st_obj = json.loads(st_path.read_text(encoding="utf-8"))
    assert st_obj["config_rev"] == 3 and SEC_LIVE not in st_obj["note"]


# ---- 3. CLI describe & check (ref-only Params without needing secret values!) ----


def test_b7_cli_describe_and_check_ref_only_params(tmp_path: Path) -> None:
    p_desc = subprocess.run(
        [sys.executable, "-m", "qgw_strategy", "describe"],
        cwd=REPO_ROOT,
        env=_sub_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert p_desc.returncode == 0, p_desc.stderr
    desc = json.loads(p_desc.stdout)
    assert "strategies.sma_cross:SmaCrossStrategy" in desc["strategies"]
    sma_info = desc["strategies"]["strategies.sma_cross:SmaCrossStrategy"]
    assert sma_info["secret_ref_fields"] == []

    # Dedicated synthetic strategy verifying generic SecretRef describe & check behavior
    fake_root = tmp_path / "secret_pkg"
    sdir = fake_root / "strategies"
    sdir.mkdir(parents=True)
    (sdir / "__init__.py").write_text("", encoding="utf-8")
    (sdir / "secret_demo.py").write_text(
        "from qgw_strategy.api import Params, SecretRef, Strategy\n"
        "class SecretDemoParams(Params):\n"
        "    account: str\n"
        "    symbol: str\n"
        "    api_token: SecretRef | None = None\n"
        "class SecretDemoStrategy(Strategy):\n"
        "    Params = SecretDemoParams\n"
        "    async def on_start(self, ctx, snapshot):\n"
        "        pass\n",
        encoding="utf-8",
    )
    env_synth = _sub_env()
    env_synth["PYTHONPATH"] = f"{REPO_ROOT / 'src'}{os.pathsep}{fake_root}"
    env_synth.pop("TICKFLOW_TOKEN", None)

    p_sdesc = subprocess.run(
        [sys.executable, "-m", "qgw_strategy", "describe", "--strategies-dir", str(sdir)],
        cwd=fake_root,
        env=env_synth,
        capture_output=True,
        text=True,
        check=False,
    )
    assert p_sdesc.returncode == 0, p_sdesc.stderr
    sdesc = json.loads(p_sdesc.stdout)
    assert "api_token" in sdesc["strategies"]["strategies.secret_demo:SecretDemoStrategy"]["secret_ref_fields"]

    # check with ${ENV:TICKFLOW_TOKEN} succeeds EVEN THOUGH TICKFLOW_TOKEN is NOT set in env!
    ok_cfg = json.dumps(
        {
            "entry": "strategies.secret_demo:SecretDemoStrategy",
            "env_allowlist": ["TICKFLOW_TOKEN"],
            "params": {"account": "acc_shared", "symbol": "600000.SH", "api_token": "${ENV:TICKFLOW_TOKEN}"},
        }
    )
    p_ok = subprocess.run(
        [sys.executable, "-m", "qgw_strategy", "check"],
        cwd=fake_root,
        env=env_synth,
        input=ok_cfg,
        capture_output=True,
        text=True,
        check=False,
    )
    assert p_ok.returncode == 0, p_ok.stderr

    # Plaintext value in SecretRef field -> exit 2!
    bad_cfg = json.dumps(
        {
            "entry": "strategies.secret_demo:SecretDemoStrategy",
            "params": {"account": "acc_shared", "symbol": "600000.SH", "api_token": "raw_plaintext_tok"},
        }
    )
    p_bad = subprocess.run(
        [sys.executable, "-m", "qgw_strategy", "check"],
        cwd=fake_root,
        env=env_synth,
        input=bad_cfg,
        capture_output=True,
        text=True,
        check=False,
    )
    assert p_bad.returncode == 2
    assert "raw_plaintext_tok" not in p_bad.stderr  # never echo secret value!


# ---- 4. Subprocess exit codes 2 / 3 / 4 / 5 + run.lock non-interference ----


async def test_b7_subprocess_exit_codes_2_3_4_5_and_run_lock_isolation(tmp_path: Path) -> None:
    svc, handle, nb_url, _clock = await _start_gateway(tmp_path)
    state_root = tmp_path / "state"
    log_root = tmp_path / "logs"

    def _managed_payload(entry: str, *, extra_root: dict[str, Any] | None = None, acc: str = "acc_shared") -> str:
        obj: dict[str, Any] = {
            "type": "config",
            "config_rev": 1,
            "gateway": {"url": nb_url, "gateway_id": "gw-b7"},
            "config": {
                "entry": entry,
                "mode": "live",
                "allowed_accounts": [acc],
                "params": {"account": acc, "symbol": "600000.SH", "fast_window": 2, "slow_window": 4, "qty": 100},
            },
        }
        if extra_root:
            obj.update(extra_root)
        return json.dumps(obj) + "\n"

    try:
        # Exit 2a: plaintext secret in managed stdin config
        p2a = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "qgw_strategy", "run", "s_live", "--managed",
            "--state-root", str(state_root), "--log-dir", str(log_root),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            cwd=REPO_ROOT, env=_sub_env({"QGW_STRATEGY_SECRET": SEC_LIVE}),
        )
        p2a_in = _managed_payload("strategies.sma_cross:SmaCrossStrategy", extra_root={"secret": "bad"}).encode()
        await p2a.communicate(p2a_in)
        assert p2a.returncode == 2

        # Exit 2b: import error (non-existent strategy module)
        p2b = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "qgw_strategy", "run", "s_live", "--managed",
            "--state-root", str(state_root), "--log-dir", str(log_root),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            cwd=REPO_ROOT, env=_sub_env({"QGW_STRATEGY_SECRET": SEC_LIVE}),
        )
        await p2b.communicate(_managed_payload("strategies.does_not_exist:NoCls").encode())
        assert p2b.returncode == 2

        # Exit 2c: corrupt seq.json
        corrupt_dir = state_root / "s_corrupt"
        corrupt_dir.mkdir(parents=True)
        (corrupt_dir / "seq.json").write_text("{not-valid-json", encoding="utf-8")
        p2c = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "qgw_strategy", "run", "s_corrupt", "--managed",
            "--state-root", str(state_root), "--log-dir", str(log_root),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            cwd=REPO_ROOT, env=_sub_env({"QGW_STRATEGY_SECRET": SEC_LIVE}),
        )
        await p2c.communicate(_managed_payload("strategies.sma_cross:SmaCrossStrategy").encode())
        assert p2c.returncode == 2

        # Exit 3a: bad secret fast-fail (< 2s!) — keep stdin open as SPM does!
        t0 = time.monotonic()
        p3a = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "qgw_strategy", "run", "s_live", "--managed",
            "--state-root", str(state_root), "--log-dir", str(log_root),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            cwd=REPO_ROOT, env=_sub_env({"QGW_STRATEGY_SECRET": "wrong_secret_0123456789_abcdef_0123456789"}),
        )
        assert p3a.stdin is not None
        p3a.stdin.write(_managed_payload("strategies.sma_cross:SmaCrossStrategy").encode())
        await p3a.stdin.drain()
        await asyncio.wait_for(p3a.wait(), timeout=5.0)
        assert p3a.returncode == 3
        assert (time.monotonic() - t0) < 3.0

        # Exit 3b: cancel_on_disconnect=False fails live startup verification -> exit 3!
        p3b = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "qgw_strategy", "run", "s_nocod", "--managed",
            "--state-root", str(state_root), "--log-dir", str(log_root),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            cwd=REPO_ROOT, env=_sub_env({"QGW_STRATEGY_SECRET": SEC_BAD_COD}),
        )
        assert p3b.stdin is not None
        p3b.stdin.write(_managed_payload("strategies.sma_cross:SmaCrossStrategy", acc="acc_excl").encode())
        await p3b.stdin.drain()
        await asyncio.wait_for(p3b.wait(), timeout=5.0)
        assert p3b.returncode == 3

        # Start live managed process #1 -> running, then launch #2 hitting run.lock -> exit 4 without touching #1!
        p1 = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "qgw_strategy", "run", "s_live", "--managed",
            "--state-root", str(state_root), "--log-dir", str(log_root),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            cwd=REPO_ROOT, env=_sub_env({"QGW_STRATEGY_SECRET": SEC_LIVE, "QGW_RUN_ID": "run-lock-1"}),
        )
        assert p1.stdin is not None
        p1.stdin.write(_managed_payload("strategies.sma_cross:SmaCrossStrategy").encode())
        await p1.stdin.drain()

        st_file = log_root / "s_live" / "status.json"
        for _ in range(150):
            if st_file.is_file() and json.loads(st_file.read_text(encoding="utf-8")).get("state") == "running":
                break
            await asyncio.sleep(0.05)
        st_before = st_file.read_text(encoding="utf-8")
        assert json.loads(st_before)["state"] == "running"
        segs_before = sorted(p.name for p in (log_root / "s_live").glob("app-*.jsonl"))

        # Second instance on same state_root -> run.lock busy -> exit 4, status.json & logs untouched!
        p4_lock = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "qgw_strategy", "run", "s_live", "--managed",
            "--state-root", str(state_root), "--log-dir", str(log_root),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            cwd=REPO_ROOT, env=_sub_env({"QGW_STRATEGY_SECRET": SEC_LIVE}),
        )
        _o, err_lock = await p4_lock.communicate(_managed_payload("strategies.sma_cross:SmaCrossStrategy").encode())
        assert p4_lock.returncode == 4
        assert b"run.lock" in err_lock
        assert st_file.read_text(encoding="utf-8") == st_before
        assert sorted(p.name for p in (log_root / "s_live").glob("app-*.jsonl")) == segs_before

        # Cross-host duplicate session (different state_root) -> E_DUPLICATE_SESSION -> exit 4!
        p4_dup = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "qgw_strategy", "run", "s_live", "--managed",
            "--state-root", str(tmp_path / "state_other"), "--log-dir", str(tmp_path / "logs_other"),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            cwd=REPO_ROOT, env=_sub_env({"QGW_STRATEGY_SECRET": SEC_LIVE}),
        )
        assert p4_dup.stdin is not None
        p4_dup.stdin.write(_managed_payload("strategies.sma_cross:SmaCrossStrategy").encode())
        await p4_dup.stdin.drain()
        await asyncio.wait_for(p4_dup.wait(), timeout=5.0)
        assert p4_dup.returncode == 4

        # Clean budgeted stop via stdin stop:leave -> exit 0 in <= 12s!
        t_stop = time.monotonic()
        p1.stdin.write(b"stop:leave\n")
        await p1.stdin.drain()
        p1.stdin.close()
        await asyncio.wait_for(p1.wait(), timeout=12.0)
        assert p1.returncode == 0
        assert (time.monotonic() - t_stop) < 12.0
        st_final = json.loads(st_file.read_text(encoding="utf-8"))
        assert st_final["state"] == "exited" and st_final["exit_code"] == 0

        # Exit 5: external mode (no --managed, config via get_session_policy(with_config=True)) + publish rev 2!
        p5 = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "qgw_strategy", "run", "s_live",
            "--state-root", str(state_root), "--log-dir", str(log_root),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            cwd=REPO_ROOT,
            env=_sub_env(
                {
                    "QGW_URL": nb_url,
                    "QGW_GATEWAY_ID": "gw-b7",
                    "QGW_STRATEGY_SECRET": SEC_LIVE,
                }
            ),
        )
        for _ in range(150):
            if st_file.is_file():
                d = json.loads(st_file.read_text(encoding="utf-8"))
                if d.get("state") == "running" and d.get("pid") == p5.pid:
                    break
            await asyncio.sleep(0.05)
        # B7-02: Plain restart on the SAME seq_epoch derives restored=False!
        assert json.loads(st_file.read_text(encoding="utf-8")).get("restored") is False

        # Publish rev 2 -> hub sends bye:revoked -> external host exits 5!
        reg = svc.strategy_registry
        reg.save_config_revision(
            "s_live",
            StrategyRevConfig(
                kind="external_host",
                mode="live",
                entry="strategies.sma_cross:SmaCrossStrategy",
                allowed_accounts=("acc_shared",),
                can_trade=True,
                cancel_on_disconnect=True,
                disconnect_grace_ms=2000,
                takeover_required=True,
                duplicate_session="reject",
                params={"account": "acc_shared", "symbol": "600000.SH", "fast_window": 3, "slow_window": 6, "qty": 100},
            ),
            expected_config_rev=1,
            request_id="cr-live-r2",
            actor="op",
        )
        reg.publish_revision("s_live", target_rev=2, actor="op")
        await asyncio.wait_for(p5.wait(), timeout=10.0)
        assert p5.returncode == 5
    finally:
        await handle.stop()
        await svc.stop(0.2)


# ---- 5. mode: paper live L1 simulated fill (ZERO real orders in Gateway DB!) + kill -9 disconnect cancel ----


async def test_b7_paper_mode_live_l1_fill_and_kill9_disconnect_cancel(tmp_path: Path) -> None:
    svc, handle, nb_url, clock = await _start_gateway(tmp_path)
    state_root = tmp_path / "state_p"
    log_root = tmp_path / "logs_p"
    try:
        # 5a. Launch s_paper (can_trade=False) in external mode
        paper_kw: dict[str, Any] = {}
        if sys.platform == "win32":
            paper_kw["creationflags"] = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
        p_paper = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "qgw_strategy", "run", "s_paper",
            "--state-root", str(state_root), "--log-dir", str(log_root),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            cwd=REPO_ROOT,
            env=_sub_env({"QGW_URL": nb_url, "QGW_GATEWAY_ID": "gw-b7", "QGW_STRATEGY_SECRET": SEC_PAPER}),
            **paper_kw,
        )
        st_p = log_root / "s_paper" / "status.json"
        for _ in range(150):
            if st_p.is_file() and json.loads(st_p.read_text(encoding="utf-8")).get("state") == "running":
                break
            await asyncio.sleep(0.05)
        assert json.loads(st_p.read_text(encoding="utf-8"))["state"] == "running"

        # Feed live L1 quotes through QuoteHub triggering golden cross on SmaCrossStrategy (fast=2, slow=4)
        for idx, px_f in enumerate((12.0, 11.0, 10.0, 9.0, 13.0)):
            row = [
                "600000.SH",
                1766370000000 + idx * 1000,
                px_f,
                px_f,
                px_f,
                px_f,
                px_f,
                1000,
                px_f * 1000,
                [px_f, 0.0, 0.0, 0.0, 0.0],
                [1000, 0, 0, 0, 0],
                [px_f, 0.0, 0.0, 0.0, 0.0],
                [1000, 0, 0, 0, 0],
                0,
            ]
            svc._app.quotes.ingest_rows("htsc-01", [row], clock.now_us() + idx * 1000)
            await asyncio.sleep(0.1)

        # Verify paper strategy logged simulated order placed while Gateway DB has ZERO real orders!
        log_files = sorted((log_root / "s_paper").glob("app-*.jsonl"))
        await asyncio.sleep(0.2)
        if sys.platform == "win32":
            p_paper.send_signal(getattr(signal, "CTRL_BREAK_EVENT", signal.SIGTERM))
        else:
            p_paper.send_signal(signal.SIGTERM)
        await asyncio.wait_for(p_paper.wait(), timeout=8.0)
        assert p_paper.returncode == 0
        all_log = "".join(lf.read_text(encoding="utf-8") for lf in log_files)
        assert "order placed" in all_log
        real_orders = int(svc._app.db.conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0])
        assert real_orders == 0

        # 5b. Kill -9 on s_live -> Gateway disconnect cancel policy fires STRATEGY_DISCONNECT_CANCEL!
        p_kill = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "qgw_strategy", "run", "s_live",
            "--state-root", str(state_root), "--log-dir", str(log_root),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            cwd=REPO_ROOT,
            env=_sub_env({"QGW_URL": nb_url, "QGW_GATEWAY_ID": "gw-b7", "QGW_STRATEGY_SECRET": SEC_LIVE}),
        )
        st_l = log_root / "s_live" / "status.json"
        for _ in range(150):
            if st_l.is_file() and json.loads(st_l.read_text(encoding="utf-8")).get("state") == "running":
                break
            await asyncio.sleep(0.05)
        p_kill.kill()
        await p_kill.wait()
        # Advance clock past disconnect_grace_ms (2000ms) and tick hub policy
        await asyncio.sleep(0.1)
        clock.advance(5.0)
        handle.tick()
        assert any(a.code == "STRATEGY_DISCONNECT_CANCEL" for a in svc._app.alerts.recent(30))
    finally:
        if "p_paper" in locals() and p_paper.returncode is None:
            p_paper.kill()
            await p_paper.wait()
        if "p_kill" in locals() and p_kill.returncode is None:
            p_kill.kill()
            await p_kill.wait()
        await handle.stop()
        await svc.stop(0.2)


# ---- 6. Generation binding, after_uid pagination, multi-batch takeover, shared adapter, and N6 ----


async def test_b7_generation_binding_multibatch_pagination_shared_adapter_and_n6(tmp_path: Path) -> None:
    svc, handle, nb_url, clock = await _start_gateway(tmp_path)
    intent_log = IntentLog(tmp_path / "intents.jsonl")
    # Pre-seed 2 intents from a PRIOR seq_epoch -> reconcile_and_confirm_takeover reports them as unresolved!
    for idx in (1, 2):
        intent_log.append_sync(
            IntentRecord(
                cid=f"old-epoch-cid-{idx}",
                seq_epoch="db-00000000000000000000000000000000",
                trading_day=clock.trading_day(),
                account_id="acc_shared",
                symbol="600000.SH",
                side="BUY",
                qty=100,
                price_e4=100_000,
                ts_us=clock.now_us(),
            )
        )

    bridge = LiveClientBridge(
        url=nb_url,
        strategy_id="s_live",
        secret=SEC_LIVE,
        accounts=["acc_shared"],
        expected_gateway_id="gw-b7",
        seq_store_path=tmp_path / "seq.json",
        intent_log=intent_log,
        on_quote_cb=lambda _q: None,
        on_order_event_cb=lambda _a, _s, _o: None,
        on_resync_cb=lambda _a, _s, _r: None,
        on_account_status_cb=lambda _a, _r: None,
        on_state_cb=lambda _s, _d: None,
    )
    try:
        await bridge.start()
        await bridge.wait_ready(timeout_s=5.0)
        pol = await bridge.get_session_policy(with_config=False)

        # Round 1 reports the 2 prior-epoch intents -> unresolved_intents!
        out1 = await bridge.reconcile_and_confirm_takeover(
            policy=pol, run_id=None, on_start_orders="adopt", restored=False
        )
        assert out1.accepted is False and out1.reason == "unresolved_intents"
        assert sorted(out1.unresolved_cids) == ["old-epoch-cid-1", "old-epoch-cid-2"]

        # Resolve both in intent_checks -> Round A confirms!
        svc._app.db.conn.execute(
            "UPDATE intent_checks SET state = 'NOT_SENT', actor = 'op', resolved_us = ? WHERE strategy_id = 's_live'",
            (clock.now_us(),),
        )
        svc._app.db.conn.commit()
        out_a = await bridge.reconcile_and_confirm_takeover(
            policy=pol, run_id=None, on_start_orders="adopt", restored=False
        )
        assert out_a.accepted is True
        gen_a = bridge.broker.current_generation
        assert gen_a is not None

        # Shared account adapter reads get_allocation transparently!
        av = await bridge.broker.asset("acc_shared")
        assert av.cash_e4 == 1_000_000_000 and av.ready is True

        # Place 3 orders under Round A, then verify paginated after_uid with page_size=2 returns all 3 ascending!
        tok_a = current_generation_var.set(gen_a)
        try:
            r1 = await bridge.broker.place("acc_shared", "600000.SH", "BUY", 100, 100_000)
            r2 = await bridge.broker.place("acc_shared", "600000.SH", "BUY", 100, 100_000)
            r3 = await bridge.broker.place("acc_shared", "600000.SH", "BUY", 100, 100_000)
        finally:
            current_generation_var.reset(tok_a)

        paged, _as_of = await bridge.broker.query_open_orders_paginated(page_size=2)
        assert [o.order_uid for o in paged] == [r1.order_uid, r2.order_uid, r3.order_uid]

        # Confirm Round B -> signal captured under Round A MUST be discarded (raises NotLive, zero stale order)!
        out_b = await bridge.reconcile_and_confirm_takeover(
            policy=pol, run_id=None, on_start_orders="adopt", restored=True
        )
        assert out_b.accepted is True and bridge.broker.current_generation != gen_a

        tok_stale = current_generation_var.set(gen_a)
        try:
            with pytest.raises(NotLive, match="stale generation"):
                await bridge.broker.place("acc_shared", "600000.SH", "BUY", 100, 100_000)
        finally:
            current_generation_var.reset(tok_stale)
    finally:
        await bridge.close()
        await handle.stop()
        await svc.stop(0.2)

    # B6 R2 N6 + B7 N1 regression: CursorBook keeps removed accounts locally marked active=False
    # so next restart skips sending them in last_seq_map, AND re-adding them later fires on_resync!
    stored = StoreState(
        strategy_id="s_live",
        gateway_id="gw-b7",
        latest_epoch="db-11111111111111111111111111111111",
        observe_all=False,
        accounts={
            "acc_shared": AccountRecord(epoch="db-11111111111111111111111111111111", seq=5),
            "acc_removed": AccountRecord(epoch="db-11111111111111111111111111111111", seq=9),
        },
    )
    book = CursorBook("s_live", (), stored=stored)
    book.begin_session(omit_cursors=True)
    book.adopt_negotiated_accounts(["acc_shared"], omitted_cursors=True)
    assert "acc_removed" in book.records and book.records["acc_removed"].active is False
    assert book.dirty is True

    # Next restart: begin_session omits inactive acc_removed from last_seq_map (preserving N6)!
    from qmt_gateway.sdk.seqstore import decode_state, encode_state

    snap_state = StoreState(
        strategy_id="s_live",
        gateway_id="gw-b7",
        observe_all=False,
        latest_epoch=book.latest_epoch,
        accounts=book.records,
    )
    reloaded = decode_state(encode_state(snap_state), strategy_id="s_live")
    book2 = CursorBook("s_live", (), stored=reloaded)
    lsm2, _ep = book2.begin_session()
    assert "acc_removed" not in lsm2 and lsm2 == {"acc_shared": 5}
    # If acc_removed is later re-added while down -> adopt_negotiated_accounts fires on_resync(acc_removed, 10)!
    resync2 = book2.adopt_negotiated_accounts(["acc_shared", "acc_removed"])
    assert ("acc_removed", 10) in resync2
    assert book2.records["acc_removed"].active is True


# ---- B7 R1 fix regression tests (B7-01, B7-02, B7-03, B7-05, B7-06, N2, N3) ----


async def test_b7_r1_01_monitor_retries_transient_reconnect_errors_and_recovers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B7-01: Transient errors in get_session_policy / reconcile after reconnect are retried until accepted."""
    from qgw_strategy.host import StrategyHost

    svc, handle, nb_url, _clock = await _start_gateway(tmp_path)
    state_root = tmp_path / "st_01"
    log_root = tmp_path / "lg_01"
    monkeypatch.setenv("QGW_URL", nb_url)
    monkeypatch.setenv("QGW_GATEWAY_ID", "gw-b7")
    monkeypatch.setenv("QGW_STRATEGY_SECRET", SEC_LIVE)

    # Inject 1 failure in get_session_policy and 1 failure in reconcile_and_confirm_takeover AFTER initial startup
    orig_pol = LiveClientBridge.get_session_policy
    orig_rec = LiveClientBridge.reconcile_and_confirm_takeover
    pol_calls = 0
    rec_calls = 0
    reconnected_ok = asyncio.Event()

    async def _flaky_pol(self: LiveClientBridge, *, with_config: bool = False) -> Any:
        nonlocal pol_calls
        pol_calls += 1
        if pol_calls == 2:
            raise RuntimeError("transient_policy_glitch")
        return await orig_pol(self, with_config=with_config)

    async def _flaky_rec(self: LiveClientBridge, **kw: Any) -> Any:
        nonlocal rec_calls
        rec_calls += 1
        if rec_calls == 2:
            raise RuntimeError("transient_agent_offline")
        res = await orig_rec(self, **kw)
        if rec_calls >= 3 and res.accepted:
            reconnected_ok.set()
        return res

    monkeypatch.setattr(LiveClientBridge, "get_session_policy", _flaky_pol)
    monkeypatch.setattr(LiveClientBridge, "reconcile_and_confirm_takeover", _flaky_rec)

    host = StrategyHost(
        sid="s_live",
        managed=False,
        state_root=state_root,
        log_dir=log_root,
        policy_refresh_interval_s=60.0,
    )
    host.state_dir.mkdir(parents=True, exist_ok=True)
    host.log_dir.mkdir(parents=True, exist_ok=True)
    host._sink = SegmentedJsonlSink(log_root / "s_live", redactor=host._redactor)
    try:
        host_task = asyncio.create_task(host._run_async(SEC_LIVE))
        st_file = log_root / "s_live" / "status.json"
        for _ in range(150):
            if host_task.done():
                break
            if st_file.is_file() and json.loads(st_file.read_text(encoding="utf-8")).get("state") == "running":
                break
            await asyncio.sleep(0.05)
        assert not host_task.done(), st_file.read_text(encoding="utf-8") if st_file.is_file() else "exited early"
        assert rec_calls == 1

        # Trigger transport disconnect on server side (normal close, not revoked) -> client reconnects!
        sess = handle.hub.active.get("s_live")
        assert sess is not None
        handle.hub._close_active(sess, "test_drop")

        # Monitor hits transient policy error + transient reconcile error, retries, and recovers to accepted!
        await asyncio.wait_for(reconnected_ok.wait(), timeout=10.0)
        assert pol_calls >= 3 and rec_calls >= 3

        host._request_stop(0, "test_done", "leave")
        code = await asyncio.wait_for(host_task, timeout=8.0)
        assert code == 0
    finally:
        host._sink.close()
        await handle.stop()
        await svc.stop(0.2)


def test_b7_r1_02_restored_flag_plain_restart_vs_rotated_epoch(tmp_path: Path) -> None:
    """B7-02: _derive_restored is False on first start & plain restart, True ONLY when host.json epoch differs."""
    from qgw_strategy.host import _derive_restored, _write_host_json

    hpath = tmp_path / "host.json"
    ep1 = "db-11111111111111111111111111111111"
    ep2 = "db-22222222222222222222222222222222"
    assert _derive_restored(hpath, ep1) is False  # fresh start
    _write_host_json(hpath, seq_epoch=ep1, config_rev=1, run_id="r1")
    assert _derive_restored(hpath, ep1) is False  # plain restart on same epoch
    assert _derive_restored(hpath, ep2) is True  # restored DB with rotated seq_epoch!


async def test_b7_r1_03_periodic_policy_refresh_updates_calendar_from_holiday_to_trading(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B7-03: Strategy started on closed day wakes up after periodic policy refresh when day becomes trading."""
    from qgw_strategy.host import StrategyHost

    svc, handle, nb_url, _clock = await _start_gateway(tmp_path)
    # Mark today as CLOSED initially in Gateway TradingCalendar
    svc._app.calendar._confirmed_trading_days.discard("20261222")
    svc._app.calendar._open_days = frozenset()
    svc._app.calendar._closed_days = frozenset({"20261222"})

    state_root = tmp_path / "st_03"
    log_root = tmp_path / "lg_03"
    monkeypatch.setenv("QGW_URL", nb_url)
    monkeypatch.setenv("QGW_GATEWAY_ID", "gw-b7")
    monkeypatch.setenv("QGW_STRATEGY_SECRET", SEC_PAPER)

    observed_trading: list[bool | None] = []
    orig_pol = LiveClientBridge.get_session_policy

    async def _spy_pol(self: LiveClientBridge, *, with_config: bool = False) -> Any:
        p = await orig_pol(self, with_config=with_config)
        observed_trading.append(p.is_trading_day)
        return p

    monkeypatch.setattr(LiveClientBridge, "get_session_policy", _spy_pol)

    host = StrategyHost(
        sid="s_paper",
        managed=False,
        state_root=state_root,
        log_dir=log_root,
        policy_refresh_interval_s=0.15,
    )
    host.state_dir.mkdir(parents=True, exist_ok=True)
    host.log_dir.mkdir(parents=True, exist_ok=True)
    host._sink = SegmentedJsonlSink(log_root / "s_paper", redactor=host._redactor)
    try:
        host_task = asyncio.create_task(host._run_async(SEC_PAPER))
        for _ in range(100):
            if observed_trading and observed_trading[-1] is False:
                break
            await asyncio.sleep(0.05)
        assert observed_trading and observed_trading[0] is False

        # Now flip Gateway calendar to trading day -> periodic refresh MUST observe True!
        svc._app.calendar._closed_days = frozenset()
        svc._app.calendar._open_days = frozenset({"20261222"})
        for _ in range(100):
            if True in observed_trading:
                break
            await asyncio.sleep(0.05)
        assert True in observed_trading

        host._request_stop(0, "test_done", "leave")
        code = await asyncio.wait_for(host_task, timeout=8.0)
        assert code == 0
    finally:
        host._sink.close()
        await handle.stop()
        await svc.stop(0.2)


def test_b7_r1_05_console_script_qgw_strategy_imports_strategies() -> None:
    """B7-05: Installed console script ``qgw-strategy`` imports ``strategies.*`` without PYTHONPATH."""
    script_path = Path(sys.executable).parent / ("qgw-strategy.exe" if sys.platform == "win32" else "qgw-strategy")
    assert script_path.is_file(), f"console script missing: {script_path}"
    clean_env = dict(os.environ)
    clean_env.pop("PYTHONPATH", None)

    p_desc = subprocess.run(
        [str(script_path), "describe"],
        cwd=REPO_ROOT,
        env=clean_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert p_desc.returncode == 0, p_desc.stderr
    assert "strategies.sma_cross:SmaCrossStrategy" in json.loads(p_desc.stdout)["strategies"]

    ok_cfg = json.dumps(
        {
            "entry": "strategies.sma_cross:SmaCrossStrategy",
            "params": {"account": "acc_shared", "symbol": "600000.SH"},
        }
    )
    p_chk = subprocess.run(
        [str(script_path), "check"],
        cwd=REPO_ROOT,
        env=clean_env,
        input=ok_cfg,
        capture_output=True,
        text=True,
        check=False,
    )
    assert p_chk.returncode == 0, p_chk.stderr


async def test_b7_r1_06_import_exception_redacts_env_ref_and_n2_n3(tmp_path: Path) -> None:
    """B7-06 + N2 + N3: Pre-import ${ENV:...} redaction; empty allowlist denies; E_TIMEOUT -> OrderOutcomeUnknown."""
    from qmt_gateway.errors import GatewayError
    from qgw_strategy.api import OrderOutcomeUnknown
    from qgw_strategy.config import EnvRefError, expand_and_validate_params
    from qgw_strategy.live import GatewayBroker

    # B7-06: Create a temporary strategies package whose module raises with its token at import time!
    fake_root = tmp_path / "custom_repo"
    sdir = fake_root / "strategies"
    sdir.mkdir(parents=True)
    (sdir / "__init__.py").write_text("", encoding="utf-8")
    (sdir / "boom_import.py").write_text(
        'import os\nraise RuntimeError("import leaked: " + os.environ.get("MY_IMPORT_TOK", ""))\n',
        encoding="utf-8",
    )
    secret_tok = "ultra_secret_import_token_778899"
    state_root = tmp_path / "st_06"
    log_root = tmp_path / "lg_06"
    cfg_line = (
        json.dumps(
            {
                "type": "config",
                "config_rev": 1,
                "env_allowlist": ["MY_IMPORT_TOK"],
                "gateway": {"url": "tcp://127.0.0.1:1", "gateway_id": "gw-b7"},
                "config": {
                    "entry": "strategies.boom_import:Boom",
                    "mode": "live",
                    "allowed_accounts": ["acc_shared"],
                    "params": {"api_token": "${ENV:MY_IMPORT_TOK}"},
                },
            }
        )
        + "\n"
    )
    env06 = dict(os.environ)
    env06["PYTHONPATH"] = f"{REPO_ROOT / 'src'}{os.pathsep}{fake_root}"
    env06["QGW_STRATEGY_SECRET"] = SEC_LIVE
    env06["MY_IMPORT_TOK"] = secret_tok
    env06.pop("QGW_REDACT_ENV_KEYS", None)  # deliberately NOT in QGW_REDACT_ENV_KEYS!

    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "qgw_strategy", "run", "s_boom", "--managed",
        "--state-root", str(state_root), "--log-dir", str(log_root),
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        cwd=fake_root, env=env06,
    )
    await proc.communicate(cfg_line.encode())
    assert proc.returncode == 2
    st_text = (log_root / "s_boom" / "status.json").read_text(encoding="utf-8")
    jl_text = "".join(p.read_text(encoding="utf-8") for p in (log_root / "s_boom").glob("app-*.jsonl"))
    assert secret_tok not in st_text
    assert secret_tok not in jl_text
    assert "***" in jl_text

    # N3: Empty env_allowlist MUST DENY any ${ENV:...} reference!
    with pytest.raises(EnvRefError, match="disallowed"):
        expand_and_validate_params(
            _SyntheticSecretParams,
            {"account": "acc_shared", "symbol": "600000.SH", "api_token": "${ENV:MY_IMPORT_TOK}"},
            env_allowlist=(),
            environ={"MY_IMPORT_TOK": secret_tok},
            expand_secrets=True,
        )

    # N2: E_TIMEOUT / outcome=='unknown' MUST raise OrderOutcomeUnknown (NOT OrderRejected)!
    class _TimeoutClient:
        session_info = None

        async def place_order(self, **_kw: Any) -> Any:
            raise GatewayError("E_TIMEOUT", "rpc timed out", data={"outcome": "unknown"})

    gb = GatewayBroker(
        client=_TimeoutClient(),  # type: ignore[arg-type]
        strategy_id="s_t",
        intent_log=IntentLog(tmp_path / "n2_intents.jsonl"),
    )
    gb.set_confirmed("tk-n2", 1)
    with pytest.raises(OrderOutcomeUnknown) as e_unk:
        await gb.place("acc_shared", "600000.SH", "BUY", 100, 100_000, cid="cid-n2")
    assert e_unk.value.code == "E_TIMEOUT" and e_unk.value.cid == "cid-n2"

