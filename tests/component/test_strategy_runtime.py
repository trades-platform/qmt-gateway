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
import dataclasses
import datetime
import decimal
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
from qgw_strategy.api import NotLive, OrderRejected
from qgw_strategy.config import RuntimeConfig
from qgw_strategy.host import _verify_startup_policy
from qgw_strategy.live import (
    IntentLog,
    IntentRecord,
    LiveClientBridge,
    SessionPolicyView,
    current_generation_var,
)
from qgw_strategy.logsink import (
    MAX_LINE_BYTES,
    SecretRedactor,
    SegmentedJsonlSink,
    derived_key_forms,
    install_step0_redaction,
    write_status_json,
)

REPO_ROOT = Path(__file__).resolve().parent.parent.parent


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
        if method == "get_instrument_detail":
            sym = params.get("symbol", "")
            tick = 0.0001 if sym == "510301.SH" else 0
            return {"detail": {"symbol": sym, "PriceTick": tick}}
        if method == "get_market_data":
            return {
                "data": {
                    sym: {
                        "columns": ["open", "high", "low", "close", "volume", "amount"],
                        "index": [1766370000000000, 1766370060000000],
                        "rows": [
                            [1.2999999523, 1.31, 1.29, 1.2999999523, 100, 129.99995],
                            [None, None, None, None, 0, None],
                        ],
                    }
                    for sym in params.get("symbols", [])
                }
            }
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


def test_only_live_module_imports_qmt_gateway() -> None:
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


def test_logsink_step0_redaction_segments_truncation_drops_and_status_perms(tmp_path: Path) -> None:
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


def test_live_mode_only_starts_on_shared_accounts() -> None:
    cfg = RuntimeConfig(
        sid="s1",
        gateway_url="tcp://127.0.0.1:7201",
        gateway_id="g",
        managed=True,
        config_rev=1,
        entry="strategies.sma_cross:SmaCrossStrategy",
        mode="live",
        accounts=("acc_a",),
    )

    def _verify(mode: Any, account_mode: str, **changes: Any) -> str | None:
        policy = SessionPolicyView(
            cancel_on_disconnect=True,
            disconnect_grace_ms=3000,
            duplicate_session="reject",
            takeover_required=True,
            managed=True,
            session_guard="enforce",
            account_modes={"acc_a": account_mode},
            account_self_trade={"acc_a": True},
            daily_actions_limited={"acc_a": True},
            trading_day="20261222",
            is_trading_day=True,
            order_windows=(),
            no_cancel_windows=(),
            calendar_ts_us=0,
            config_rev=1,
            config=None,
        )
        policy = dataclasses.replace(policy, **changes)
        return _verify_startup_policy(
            mode=mode, cfg=cfg, can_trade=mode == "live", accounts=("acc_a",), policy=policy
        )

    assert _verify("live", "shared") is None
    # "exclusive" can still arrive from a gateway that predates its removal.
    for account_mode in ("none", "exclusive"):
        reason = _verify("live", account_mode)
        assert reason is not None and "shared allocation on account acc_a" in reason
        assert _verify("paper", account_mode) is None

    # Orders are refused while allocation is changing, even if every other guard already reports as active.
    for state, code in (("ENABLING", "alloc_enable_pending"), ("DISABLING", "alloc_disable_pending")):
        assert (_verify("live", "shared", account_alloc_states={"acc_a": state}) or "").startswith(code)
        reason = _verify(
            "live", "shared", account_alloc_states={"acc_a": state}, account_self_trade={"acc_a": False},
            session_guard="off",
        )
        assert reason is not None and "self_trade" not in reason and "session_guard" not in reason

    reason = _verify(
        "live", "shared", session_guard="off", takeover_required=False, disconnect_grace_ms=60_000,
        daily_actions_limited={},
    )
    for part in ("session_guard=enforce", "takeover_required", "disconnect_grace_ms 60000", "daily_actions_limited"):
        assert part in (reason or ""), "all unmet requirements are reported at once"


# ---- 3. CLI describe & check (ref-only Params without needing secret values!) ----


def test_cli_describe_and_check_ref_only_params(tmp_path: Path) -> None:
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
    # The form lists fields in this order, so it must follow the declaration, not the alphabet.
    sma_fields = list(sma_info["params_schema"]["$defs"]["SmaCrossParams"]["properties"])
    assert sma_fields[:4] == ["account", "symbol", "fast_window", "slow_window"]

    # Dedicated synthetic strategy verifying generic SecretRef describe & check behavior
    fake_root = tmp_path / "secret_pkg"
    sdir = fake_root / "strategies"
    sdir.mkdir(parents=True)
    (sdir / "__init__.py").write_text("", encoding="utf-8")
    (sdir / "secret_demo.py").write_text(
        "from qgw_strategy.api import Params, SecretRef, Strategy, Symbol\n"
        "print('noise on import')\n"
        "class SecretDemoParams(Params):\n"
        "    account: str\n"
        "    symbol: Symbol\n"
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
            "previous_params": {"symbol": "600519.sh", "dropped_field": 1},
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
    ok_out = json.loads(p_ok.stdout)
    assert ok_out["symbols"] == [{"path": "symbol", "kind": "single", "values": ["600000.SH"]}]
    # The replaced params are read as they are, even if they would no longer validate.
    assert ok_out["previous_symbols"] == [{"path": "symbol", "kind": "single", "values": ["600519.sh"]}]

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
    assert json.loads(p_bad.stderr.splitlines()[-1])["field"] == "params.api_token"


# ---- 4. Subprocess exit codes 2 / 3 / 4 / 5 + run.lock non-interference ----


async def test_subprocess_exit_codes_2_3_4_5_and_run_lock_isolation(tmp_path: Path) -> None:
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


async def test_paper_mode_live_l1_fill_and_kill9_disconnect_cancel(tmp_path: Path) -> None:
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


async def test_generation_binding_multibatch_pagination_shared_adapter_and_n6(tmp_path: Path) -> None:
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
        assert bridge.session_info is not None

        # Also seed a same-epoch absent intent -> must be marked ABANDONED (not unresolved) on confirm!
        intent_log.append_sync(
            IntentRecord(
                cid="same-epoch-absent-cid",
                seq_epoch=bridge.session_info.seq_epoch,
                trading_day=clock.trading_day(),
                account_id="acc_shared",
                symbol="600000.SH",
                side="BUY",
                qty=100,
                price_e4=100_000,
                ts_us=clock.now_us(),
            )
        )

        # Round 1 reports the 2 prior-epoch intents -> unresolved_intents with original integer price_e4!
        out1 = await bridge.reconcile_and_confirm_takeover(
            policy=pol, run_id=None, on_start_orders="adopt", restored=False
        )
        assert out1.accepted is False and out1.reason == "unresolved_intents"
        assert sorted(out1.unresolved_cids) == ["old-epoch-cid-1", "old-epoch-cid-2"]
        unres_prices = [
            int(r[0])
            for r in svc._app.db.conn.execute(
                "SELECT price_e4 FROM intent_checks WHERE strategy_id = 's_live' ORDER BY client_order_id"
            ).fetchall()
        ]
        assert unres_prices == [100_000, 100_000]

        # Resolve both in intent_checks -> Round A confirms and compacts same-epoch absent intent to ABANDONED!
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
        compacted = {r.cid: r for r in intent_log.load_all()}
        assert compacted["same-epoch-absent-cid"].state == "ABANDONED"

        # Shared account adapter reads get_allocation transparently in yuan!
        av = await bridge.broker.asset("acc_shared")
        assert av.cash == 100_000.0 and av.ready is True

        # Missing/non-positive price_tick from gateway maps to None (never guessed as 0.01); bars normalize noise/None.
        inst_view = await bridge.broker.instrument("510300.SH")
        assert inst_view.price_tick is None
        inst_fine = await bridge.broker.instrument("510301.SH")
        assert inst_fine.price_tick == 0.0001
        bars_map = await bridge.broker.bars_batch(["510300.SH"], "1m", 2)
        assert [(b.open, b.close, b.amount) for b in bars_map["510300.SH"]] == [
            (1.3, 1.3, 130.0),
            (0.0, 0.0, 0.0),
        ]

        # Place 3 orders under Round A (including prec=4 decimal context check + wire integer price check).
        tok_a = current_generation_var.set(gen_a)
        try:
            r1 = await bridge.broker.place("acc_shared", "600000.SH", "BUY", 100, price=10.0)
            r2 = await bridge.broker.place("acc_shared", "600000.SH", "BUY", 100, price=10.0)
            with decimal.localcontext() as dctx:
                dctx.prec = 4
                r3 = await bridge.broker.place("acc_shared", "510301.SH", "BUY", 100, price=12.3456)

            # Invalid price: rejected before writing intents.jsonl or hitting Gateway!
            intents_before = len(intent_log.load_all())
            orders_before = int(svc._app.db.conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0])
            for bad_px in (1.23456, 1e-8):
                with pytest.raises(OrderRejected) as rej_bad:
                    await bridge.broker.place("acc_shared", "600000.SH", "BUY", 100, price=bad_px)
                assert rej_bad.value.code == "E_INVALID_PARAM"
                assert "e4" not in rej_bad.value.msg.lower()
            assert len(intent_log.load_all()) == intents_before
            assert int(svc._app.db.conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0]) == orders_before

            # Gateway rejection passes through code & raw reject_msg untouched (D8).
            with pytest.raises(OrderRejected) as rej_gw:
                await bridge.broker.place("acc_shared", "600000.SH", "BUY", 100_000, price=10.0)
            assert rej_gw.value.code == "E_ALLOC_CASH"
            assert "insufficient alloc cash" in rej_gw.value.msg
        finally:
            current_generation_var.reset(tok_a)

        db_prices = {
            int(uid): int(px)
            for uid, px in svc._app.db.conn.execute("SELECT order_uid, price_e4 FROM orders").fetchall()
        }
        assert db_prices[r1.order_uid] == 100_000 and db_prices[r3.order_uid] == 123_456

        paged, _as_of = await bridge.broker.query_open_orders_paginated(page_size=2)
        assert [o.order_uid for o in paged] == [r1.order_uid, r2.order_uid, r3.order_uid]
        assert paged[2].price == 12.3456

        # Confirm Round B -> signal captured under Round A MUST be discarded (raises NotLive, zero stale order)!
        out_b = await bridge.reconcile_and_confirm_takeover(
            policy=pol, run_id=None, on_start_orders="adopt", restored=True
        )
        assert out_b.accepted is True and bridge.broker.current_generation != gen_a

        tok_stale = current_generation_var.set(gen_a)
        try:
            with pytest.raises(NotLive, match="stale generation"):
                await bridge.broker.place("acc_shared", "600000.SH", "BUY", 100, price=10.0)
        finally:
            current_generation_var.reset(tok_stale)

        # Unshared account asset()/positions() matches reconcile_and_confirm_takeover unshared snapshot.
        clock.advance(1.0)
        svc._app.cache.set_snapshot_direct(
            "acc_shared",
            asset=StockAsset(
                account_id="acc_shared",
                account_type="STOCK",
                available_cash_e4=5_000_000_000,
                frozen_cash_e4=0,
                obs_us=clock.now_us(),
            ),
            positions=[
                Position(
                    account_id="acc_shared",
                    symbol="600000.SH",
                    total_qty=1000,
                    available_qty=1000,
                    cost_price_e4=100_000,
                    obs_us=clock.now_us(),
                )
            ],
            req_start_us=clock.now_us() + 1000,
            link_epoch=1,
        )
        excl_pol = dataclasses.replace(pol, account_modes={"acc_shared": "none"})
        av_unshared = await bridge.broker.asset("acc_shared")
        bridge.broker.set_policy(excl_pol)
        av_direct = await bridge.broker.asset("acc_shared")
        pos_direct = await bridge.broker.positions("acc_shared")
        out_unshared = await bridge.reconcile_and_confirm_takeover(
            policy=excl_pol, run_id=None, on_start_orders="adopt", restored=False
        )
        assert out_unshared.accepted is True and out_unshared.snapshot is not None
        assert av_direct.cash == 500_000.0 and av_unshared.cash == 100_000.0
        assert out_unshared.snapshot.assets["acc_shared"] == av_direct
        assert list(out_unshared.snapshot.positions["acc_shared"]) == pos_direct
        assert pos_direct[0].cost_price == 10.0 and pos_direct[0].cost == 10_000.0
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


