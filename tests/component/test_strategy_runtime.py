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
import shutil
import signal
import sqlite3
import stat
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.constants import STATUS_CANCELED, STATUS_PART_SUCC, STATUS_REPORTED
from qmt_gateway.core.allocation import UNASSIGNED_OWNER
from qmt_gateway.core.strategy_registry import AllocConfig, StrategyRevConfig
from qmt_gateway.domain.enums import AccountReadiness
from qmt_gateway.domain.models import ObsKey, Position, StockAsset
from qmt_gateway.errors import GatewayError
from qmt_gateway.protocol.dto import BrokerOrderDTO
from qmt_gateway.storage.db import UnitOfWork
from qmt_gateway.northbound.runtime import NorthboundHandle, start_northbound
from qmt_gateway.sdk.cursor import CursorBook
from qmt_gateway.sdk.seqstore import AccountRecord, StoreState
from qmt_gateway.service import GatewayService
from qgw_strategy.api import NotLive, OrderNotSent, OrderRejected, SessionGeneration
from qgw_strategy.config import RuntimeConfig
from qgw_strategy.host import _verify_startup_policy
from qgw_strategy.live import (
    IntentRecord,
    LiveClientBridge,
    SessionPolicyView,
    current_generation_var,
)
from qgw_strategy.statedb import (
    STATE_DB_APPLICATION_ID,
    STATE_DB_FILENAME,
    StateDb,
    StateDbError,
)
from qgw_strategy.logsink import (
    MAX_LINE_BYTES,
    SecretRedactor,
    SegmentedJsonlSink,
    derived_key_forms,
    install_step0_redaction,
    write_status_json,
)

pytestmark = pytest.mark.trading_days("20261222", "20261223")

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
        origin: str | None = None,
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


def _yaml(
    db_path: Path, backup_dir: Path, *, session_guard: str = "enforce", self_trade: str = "reject_any"
) -> str:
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
        'quotes:\n  source_agents: ["htsc-01"]\n'
        "northbound:\n"
        '  gateway_id: "gw-b7"\n'
        "  listeners:\n"
        '    - url: "tcp://127.0.0.1:0"\n'
        "risk:\n"
        f'  session_guard: "{session_guard}"\n'
        "  self_trade:\n"
        f'    mode: "{self_trade}"\n'
        "  accounts:\n"
        "    acc_shared:\n"
        "      max_daily_actions: 500\n"
        "    acc_excl:\n"
        "      max_daily_actions: 500\n"
    )


_DEMO_ENTRY = "strategies.demo:DemoStrategy"
_DEMO_LIVE: dict[str, Any] = {
    "entry": _DEMO_ENTRY,
    "params": {"account": "acc_shared", "symbol": "600000.SH"},
}


def _write_demo_strategy_pkg(root: Path) -> Path:
    """The smallest strategy a host can run: buys once, on the first quote. Use the returned path as ``cwd``."""
    sdir = root / "strategies"
    sdir.mkdir(parents=True)
    (sdir / "__init__.py").write_text("", encoding="utf-8")
    (sdir / "demo.py").write_text(
        "from qgw_strategy.api import Params, Strategy, Symbol\n"
        "class DemoParams(Params, frozen=True):\n"
        "    account: str\n"
        "    symbol: Symbol\n"
        "    qty: int = 100\n"
        "class DemoStrategy(Strategy):\n"
        "    Params = DemoParams\n"
        "    placed = False\n"
        "    async def on_start(self, ctx, snapshot):\n"
        "        await ctx.broker.subscribe([ctx.params.symbol])\n"
        "    async def on_quote(self, ctx, quote):\n"
        "        if self.placed:\n"
        "            return\n"
        "        self.placed = True\n"
        "        p = ctx.params\n"
        "        ref = await ctx.broker.place(p.account, p.symbol, 'BUY', p.qty, price=quote.last_price)\n"
        "        ctx.log.info('order placed', cid=ref.cid)\n",
        encoding="utf-8",
    )
    return root


def _seed_strategies(svc: GatewayService, clock: FakeClock, live: dict[str, Any] = _DEMO_LIVE) -> None:
    app = svc._app
    reg = svc.strategy_registry
    fs = reg.get_or_create_fee_schedule()
    reg.create_strategy(
        "s_live",
        StrategyRevConfig(
            kind="external_host",
            mode="live",
            entry=live["entry"],
            allowed_accounts=("acc_shared",),
            can_trade=True,
            cancel_on_disconnect=True,
            disconnect_grace_ms=2000,
            takeover_required=True,
            duplicate_session="reject",
            params=live["params"],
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
            entry=_DEMO_ENTRY,
            allowed_accounts=("acc_shared",),
            can_trade=False,
            cancel_on_disconnect=False,
            takeover_required=False,
            params=_DEMO_LIVE["params"],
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


async def _start_gateway(
    tmp_path: Path, *, seed: bool = True, live: dict[str, Any] = _DEMO_LIVE, self_trade: str = "reject_any"
) -> tuple[GatewayService, NorthboundHandle, str, FakeClock]:
    """``seed=False`` restarts on the database an earlier call left in ``tmp_path``."""
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "b7.db", tmp_path / "bkp", self_trade=self_trade))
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

    if seed:
        _seed_strategies(svc, clock, live)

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
        entry=_DEMO_ENTRY,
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
    grid_info = desc["strategies"]["strategies.grid:GridStrategy"]
    assert grid_info["secret_ref_fields"] == []
    # The form lists fields in this order, so it must follow the declaration, not the alphabet.
    grid_fields = list(grid_info["params_schema"]["$defs"]["GridParams"]["properties"])
    assert grid_fields[:4] == ["account", "symbol", "capital_yuan", "base_mode"]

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
    demo_root = _write_demo_strategy_pkg(tmp_path / "demo_pkg")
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
                "params": {"account": acc, "symbol": "600000.SH"},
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
            cwd=demo_root, env=_sub_env({"QGW_STRATEGY_SECRET": SEC_LIVE}),
        )
        p2a_in = _managed_payload(_DEMO_ENTRY, extra_root={"secret": "bad"}).encode()
        await p2a.communicate(p2a_in)
        assert p2a.returncode == 2

        # Exit 2b: import error (non-existent strategy module)
        p2b = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "qgw_strategy", "run", "s_live", "--managed",
            "--state-root", str(state_root), "--log-dir", str(log_root),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            cwd=demo_root, env=_sub_env({"QGW_STRATEGY_SECRET": SEC_LIVE}),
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
            cwd=demo_root, env=_sub_env({"QGW_STRATEGY_SECRET": SEC_LIVE}),
        )
        await p2c.communicate(_managed_payload(_DEMO_ENTRY).encode())
        assert p2c.returncode == 2

        # Exit 3a: bad secret fast-fail (< 2s!) — keep stdin open as SPM does!
        t0 = time.monotonic()
        p3a = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "qgw_strategy", "run", "s_live", "--managed",
            "--state-root", str(state_root), "--log-dir", str(log_root),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            cwd=demo_root, env=_sub_env({"QGW_STRATEGY_SECRET": "wrong_secret_0123456789_abcdef_0123456789"}),
        )
        assert p3a.stdin is not None
        p3a.stdin.write(_managed_payload(_DEMO_ENTRY).encode())
        await p3a.stdin.drain()
        await asyncio.wait_for(p3a.wait(), timeout=5.0)
        assert p3a.returncode == 3
        assert (time.monotonic() - t0) < 3.0

        # Exit 3b: cancel_on_disconnect=False fails live startup verification -> exit 3!
        p3b = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "qgw_strategy", "run", "s_nocod", "--managed",
            "--state-root", str(state_root), "--log-dir", str(log_root),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            cwd=demo_root, env=_sub_env({"QGW_STRATEGY_SECRET": SEC_BAD_COD}),
        )
        assert p3b.stdin is not None
        p3b.stdin.write(_managed_payload(_DEMO_ENTRY, acc="acc_excl").encode())
        await p3b.stdin.drain()
        await asyncio.wait_for(p3b.wait(), timeout=5.0)
        assert p3b.returncode == 3

        # Start live managed process #1 -> running, then launch #2 hitting run.lock -> exit 4 without touching #1!
        p1 = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "qgw_strategy", "run", "s_live", "--managed",
            "--state-root", str(state_root), "--log-dir", str(log_root),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            cwd=demo_root, env=_sub_env({"QGW_STRATEGY_SECRET": SEC_LIVE, "QGW_RUN_ID": "run-lock-1"}),
        )
        assert p1.stdin is not None
        p1.stdin.write(_managed_payload(_DEMO_ENTRY).encode())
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
            cwd=demo_root, env=_sub_env({"QGW_STRATEGY_SECRET": SEC_LIVE}),
        )
        _o, err_lock = await p4_lock.communicate(_managed_payload(_DEMO_ENTRY).encode())
        assert p4_lock.returncode == 4
        assert b"run.lock" in err_lock
        assert st_file.read_text(encoding="utf-8") == st_before
        assert sorted(p.name for p in (log_root / "s_live").glob("app-*.jsonl")) == segs_before

        # Cross-host duplicate session (different state_root) -> E_DUPLICATE_SESSION -> exit 4!
        p4_dup = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "qgw_strategy", "run", "s_live", "--managed",
            "--state-root", str(tmp_path / "state_other"), "--log-dir", str(tmp_path / "logs_other"),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            cwd=demo_root, env=_sub_env({"QGW_STRATEGY_SECRET": SEC_LIVE}),
        )
        assert p4_dup.stdin is not None
        p4_dup.stdin.write(_managed_payload(_DEMO_ENTRY).encode())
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
            cwd=demo_root,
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
                entry=_DEMO_ENTRY,
                allowed_accounts=("acc_shared",),
                can_trade=True,
                cancel_on_disconnect=True,
                disconnect_grace_ms=2000,
                takeover_required=True,
                duplicate_session="reject",
                params={**_DEMO_LIVE["params"], "qty": 200},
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
    demo_root = _write_demo_strategy_pkg(tmp_path / "demo_pkg")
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
            cwd=demo_root,
            env=_sub_env({"QGW_URL": nb_url, "QGW_GATEWAY_ID": "gw-b7", "QGW_STRATEGY_SECRET": SEC_PAPER}),
            **paper_kw,
        )
        st_p = log_root / "s_paper" / "status.json"
        for _ in range(150):
            if st_p.is_file() and json.loads(st_p.read_text(encoding="utf-8")).get("state") == "running":
                break
            await asyncio.sleep(0.05)
        assert json.loads(st_p.read_text(encoding="utf-8"))["state"] == "running"

        # Feed live L1 quotes through QuoteHub: the demo strategy buys on the first one
        for idx, px_f in enumerate((12.0, 11.0, 10.0)):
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
            cwd=demo_root,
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
    state_db = StateDb.open(tmp_path / "s_live_state", "s_live")
    intent_log = state_db.intents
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
                ts_us=int(time.time() * 1_000_000),  # retention is measured on the wall clock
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

            # Invalid price: rejected before writing state.db intents or hitting Gateway!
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

            # Intent write failure -> zero wire request & raises OrderNotSent.
            orders_before_err = int(svc._app.db.conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0])
            orig_append = intent_log.append_sync
            intent_log.append_sync = lambda _rec: (_ for _ in ()).throw(StateDbError("disk full"))  # type: ignore[method-assign]
            try:
                with pytest.raises(OrderNotSent) as exc_io:
                    await bridge.broker.place("acc_shared", "600000.SH", "BUY", 100, price=10.0)
                assert isinstance(exc_io.value.__cause__, StateDbError)
            finally:
                intent_log.append_sync = orig_append  # type: ignore[method-assign]
            assert int(svc._app.db.conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0]) == orders_before_err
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

        # compact_atomic failure on accepted takeover leaves broker NOT live and DB intents intact (D6).
        bridge.broker.set_policy(pol)
        bridge.broker.mark_resync_required()
        intents_before_c = intent_log.load_all()
        orig_compact = intent_log.compact_atomic
        intent_log.compact_atomic = lambda _keep: (_ for _ in ()).throw(StateDbError("compact io fail"))  # type: ignore[method-assign]
        try:
            with pytest.raises(StateDbError, match="compact io fail"):
                await bridge.reconcile_and_confirm_takeover(
                    policy=pol, run_id=None, on_start_orders="adopt", restored=False
                )
            assert bridge.broker.live is False
            assert intent_log.load_all() == intents_before_c
        finally:
            intent_log.compact_atomic = orig_compact  # type: ignore[method-assign]
    finally:
        await bridge.close()
        state_db.close()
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


# ---- Session generation, watermarks and strategy-requested resync ----


async def test_resync_changes_takeover_and_gateway_rejects_old_generation(tmp_path: Path) -> None:
    async def _bridge(nb_url: str) -> LiveClientBridge:
        b = LiveClientBridge(
            url=nb_url,
            strategy_id="s_live",
            secret=SEC_LIVE,
            accounts=["acc_shared"],
            expected_gateway_id="gw-b7",
            seq_store_path=tmp_path / "seq.json",
            intent_log=state_db.intents,
            on_quote_cb=lambda _q: None,
            on_order_event_cb=lambda _a, _s, _o: None,
            on_resync_cb=lambda _a, _s, _r: None,
            on_account_status_cb=lambda _a, _r: None,
            on_state_cb=lambda _s, _d: None,
        )
        await b.start()
        await b.wait_ready(timeout_s=5.0)
        await _confirm(b)
        return b

    async def _confirm(b: LiveClientBridge) -> None:
        pol = await b.get_session_policy()
        out = await b.reconcile_and_confirm_takeover(
            policy=pol, run_id=None, on_start_orders="adopt", restored=False
        )
        assert out.accepted is True

    async def _place_with(b: LiveClientBridge, gen: SessionGeneration, cid: str) -> None:
        await b._client.place_order(
            account_id="acc_shared",
            client_order_id=cid,
            biz="BUY",
            symbol="600000.SH",
            qty=100,
            price_e4=100_000,
            takeover_id=gen.takeover_id,
            round=gen.round,
        )

    state_db = StateDb.open(tmp_path / "s_live_state", "s_live")
    svc, handle, nb_url, _clock = await _start_gateway(tmp_path)
    bridge = await _bridge(nb_url)
    try:
        broker = bridge.broker
        gen_a = broker.session_generation()
        assert await broker.has_order_history("acc_shared") is False
        before = await broker.query_open_orders("acc_shared")
        ref = await broker.place("acc_shared", "600000.SH", "BUY", 100, price=10.0)
        after = await broker.query_open_orders("acc_shared")
        assert before.orders == () and [o.cid for o in after.orders] == [ref.cid]
        assert before.watermark is not None and after.watermark is not None and after.watermark > before.watermark
        by_cid = await broker.query_orders_by_cids("acc_shared", [ref.cid, "never-sent"])
        snap = await broker.account_snapshot("acc_shared")
        assert [o.cid for o in by_cid.orders] == [ref.cid]
        assert by_cid.watermark == after.watermark == snap.watermark
        assert snap.asset.reserved_cash > 0 and await broker.has_order_history("acc_shared") is True

        await _confirm(bridge)
        gen_b = broker.session_generation()
        assert gen_b.seq_epoch == gen_a.seq_epoch
        assert (gen_b.takeover_id, gen_b.round) != (gen_a.takeover_id, gen_a.round)
        with pytest.raises(GatewayError) as stale:
            await _place_with(bridge, gen_a, "stale-gen")
        assert stale.value.code == "E_TAKEOVER_PENDING"
        assert (await broker.query_orders_by_cids("acc_shared", ["stale-gen"])).orders == ()
    finally:
        await bridge.close()
        await handle.stop()
        await svc.stop(0.2)

    # A gateway restart keeps the data epoch and counts rounds from 1 again, yet the generation still differs.
    svc, handle, nb_url, _clock = await _start_gateway(tmp_path, seed=False)
    try:
        bridge = await _bridge(nb_url)
        try:
            gen_c = bridge.broker.session_generation()
            assert gen_c.seq_epoch == gen_a.seq_epoch and gen_c.round == gen_a.round
            assert gen_c not in (gen_a, gen_b)
        finally:
            await bridge.close()
    finally:
        await handle.stop()
        await svc.stop(0.2)
        state_db.close()


async def test_host_runs_takeover_again_when_strategy_requests_resync(tmp_path: Path) -> None:
    svc, handle, nb_url, _clock = await _start_gateway(tmp_path)
    demo_root = _write_demo_strategy_pkg(tmp_path / "demo_pkg")
    out_file = tmp_path / "resync.json"
    code = (
        "import json, sys\n"
        "from pathlib import Path\n"
        "from qgw_strategy.api import NotLive\n"
        "from qgw_strategy.host import run_host\n"
        "from strategies.demo import DemoStrategy as S\n"
        "rec = {}\n"
        "def gen(ctx):\n"
        "    g = ctx.broker.session_generation()\n"
        "    return [g.seq_epoch, g.takeover_id, g.round]\n"
        "async def on_start(self, ctx, snapshot):\n"
        "    ctx.call_every(0.05, 'ask', non_trading_day=True)\n"
        "async def on_timer(self, ctx, name):\n"
        "    if rec:\n"
        "        return\n"
        "    rec['before'] = gen(ctx)\n"
        "    ctx.broker.request_resync()\n"
        "    try:\n"
        "        await ctx.broker.place('acc_shared', '600000.SH', 'BUY', 100, price=10.0, cid='too-early')\n"
        "    except NotLive:\n"
        "        rec['blocked'] = True\n"
        "async def on_resync(self, ctx, account, next_seq, reason):\n"
        "    rec.update(after=gen(ctx), account=account, reason=reason)\n"
        "    await ctx.broker.place(account, '600000.SH', 'BUY', 100, price=10.0, cid='after-resync')\n"
        "    Path(sys.argv[3]).write_text(json.dumps(rec), encoding='utf-8')\n"
        "S.on_start, S.on_timer, S.on_resync = on_start, on_timer, on_resync\n"
        "raise SystemExit(run_host(sid='s_live', managed=False, "
        "state_root=Path(sys.argv[1]), log_dir=Path(sys.argv[2])))\n"
    )
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-c", code, str(tmp_path / "st"), str(tmp_path / "lg"), str(out_file),
        stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
        cwd=demo_root, env=_sub_env({"QGW_URL": nb_url, "QGW_GATEWAY_ID": "gw-b7", "QGW_STRATEGY_SECRET": SEC_LIVE}),
    )
    try:
        for _ in range(200):
            if (out_file.is_file() and out_file.stat().st_size) or proc.returncode is not None:
                break
            await asyncio.sleep(0.05)
        rec = json.loads(out_file.read_text(encoding="utf-8"))
        assert rec["blocked"] is True and (rec["account"], rec["reason"]) == ("acc_shared", "requested")
        assert rec["after"][0] == rec["before"][0] and rec["after"][1:] != rec["before"][1:]
        cids = [r[0] for r in svc._app.db.conn.execute("SELECT client_order_id FROM orders").fetchall()]
        assert cids == ["after-resync"]
    finally:
        if proc.returncode is None:
            proc.kill()
        await proc.wait()
        await handle.stop()
        await svc.stop(0.2)


async def test_paper_day_change_reports_expiry_after_the_running_callback(tmp_path: Path) -> None:
    svc, handle, nb_url, clock = await _start_gateway(tmp_path)
    demo_root = _write_demo_strategy_pkg(tmp_path / "demo_pkg")
    in_quote, out_file = tmp_path / "in_quote", tmp_path / "events.json"
    code = (
        "import asyncio, json, sys\n"
        "from pathlib import Path\n"
        "from qgw_strategy.host import StrategyHost\n"
        "from strategies.demo import DemoStrategy as S\n"
        "events = []\n"
        "async def on_start(self, ctx, snapshot):\n"
        "    self.ref = await ctx.broker.place('acc_shared', '600000.SH', 'BUY', 100, price=1.0)\n"
        "    self.gen = ctx.broker.session_generation()\n"
        "    await ctx.broker.subscribe(['600000.SH'])\n"
        "async def on_quote(self, ctx, quote):\n"
        "    if events:\n"
        "        return\n"
        "    events.append('quote_begin')\n"
        "    Path(sys.argv[3]).touch()\n"
        "    while not ctx.broker._orders[self.ref.order_uid].is_terminal:\n"  # peek: a query would roll the day itself
        "        await asyncio.sleep(0.02)\n"
        "    await asyncio.sleep(0.2)\n"
        "    events.append('quote_end')\n"
        "async def on_order(self, ctx, order):\n"
        "    events.append(order.state)\n"
        "    ctx.broker.request_resync()\n"
        "async def on_resync(self, ctx, account, next_seq, reason):\n"
        "    gen = ctx.broker.session_generation()\n"
        "    events.append([account, reason, gen.seq_epoch == self.gen.seq_epoch, gen != self.gen])\n"
        "    Path(sys.argv[4]).write_text(json.dumps(events), encoding='utf-8')\n"
        "S.on_start, S.on_quote, S.on_order, S.on_resync = on_start, on_quote, on_order, on_resync\n"
        "raise SystemExit(StrategyHost(sid='s_paper', managed=False, state_root=Path(sys.argv[1]), "
        "log_dir=Path(sys.argv[2]), policy_refresh_interval_s=0.05).run_sync())\n"
    )
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-c", code, str(tmp_path / "st"), str(tmp_path / "lg"), str(in_quote), str(out_file),
        stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
        cwd=demo_root, env=_sub_env({"QGW_URL": nb_url, "QGW_GATEWAY_ID": "gw-b7", "QGW_STRATEGY_SECRET": SEC_PAPER}),
    )
    try:
        px = 13.0
        for i in range(200):
            if in_quote.exists() or proc.returncode is not None:
                break
            row = ["600000.SH", clock.now_us() // 1000 + i, px, px, px, px, px, 1000, 1.0, [px], [9], [px], [9], 0]
            svc._app.quotes.ingest_rows("htsc-01", [row], clock.now_us() + i)
            await asyncio.sleep(0.05)
        assert in_quote.exists()
        clock.set_now_us(clock.now_us() + 86_400_000_000)
        for _ in range(200):
            if (out_file.is_file() and out_file.stat().st_size) or proc.returncode is not None:
                break
            await asyncio.sleep(0.05)
        assert json.loads(out_file.read_text(encoding="utf-8")) == [
            "quote_begin", "quote_end", "EXPIRED", ["acc_shared", "requested", True, True],
        ]
    finally:
        if proc.returncode is None:
            proc.kill()
        await proc.wait()
        await handle.stop()
        await svc.stop(0.2)


# ---- 7. Local state.db host integration (exit 2, restored, start/stop save, reconnect) ----


class _Exchange:
    """Answers what the gateway sends to the agent: accepts orders, confirms cancels, fills on request."""

    def __init__(self, svc: GatewayService) -> None:
        self.app = svc._app
        self.rpc = self.app.agents._links["htsc-01"].rpc  # type: ignore[attr-defined]
        self.done = 0
        self.seq = 10

    def report(self, uid: int, status: int, filled: int) -> None:
        order = self.app.oms.get_or_load(uid)
        assert order is not None
        self.seq += 1
        dto = BrokerOrderDTO(
            broker_account_id="8880001",
            order_sys_id=f"SYS-{uid}",
            exchange="SH",
            symbol=order.symbol,
            status=status,
            traded_volume=filled,
            traded_amount=filled * order.price_e4 / 10_000,
            broker_op_type=23 if order.side.value == "BUY" else 24,
            remark=order.broker_tag,
        )
        with UnitOfWork(self.app.db) as uow:
            ref = self.app.router.get("acc_shared")
            self.app.oms.ingest_order(uow, ref, dto, ObsKey(1, self.seq, 0), source="CALLBACK")

    def step(self) -> None:
        sent, self.done = self.rpc.sent[self.done :], len(self.rpc.sent)
        for method, params in sent:
            if method == "place_order":
                order = next(o for o in self.app.oms.orders.values() if o.broker_tag == params["broker_tag"])
                self.report(order.order_uid, STATUS_REPORTED, 0)
            elif method == "cancel_order":
                uid = int(params["broker_order_id"].removeprefix("SYS-"))
                self.report(uid, STATUS_CANCELED, self.app.oms.orders[uid].filled_qty)

    def orders(self) -> list[Any]:
        return sorted((o for o in self.app.oms.orders.values() if o.strategy_id == "s_live"), key=lambda o: o.order_uid)

    def open(self) -> dict[str, Any]:
        return {o.side.value: o for o in self.orders() if not o.is_terminal and o.broker_order_id}


_GRID_LIVE: dict[str, Any] = {
    "entry": "strategies.grid:GridStrategy",
    "params": {
        "account": "acc_shared",
        "symbol": "600000.SH",
        "capital_yuan": 60_000.0,
        "base_mode": "adopt",
        "keep_pct": 0,
        "anchor_price": 10.0,
        "cooldown_s": 0,
        "reconcile_s": 1,
    },
}

# Real host, session, takeover and ledger; only the wall clock's market phase and the reference data are made up.
_GRID_HOST = """
import sys
from pathlib import Path
from qgw_strategy.api import Bar, InstrumentView
from qgw_strategy.host import run_host
from qgw_strategy.live import GatewayBroker as B

async def instrument(self, symbol, *, fresh=False):
    return InstrumentView(symbol=symbol, exchange="SH", price_tick=0.01, pre_close=10.0, up_limit=11.0, down_limit=9.0)

async def bars(self, symbol, period, count, *, dividend_type="none"):
    close = int(sys.argv[3])
    return [Bar(symbol=symbol, period=period, ts_us=close, open=10.0, high=10.0, low=10.0, close=10.0)]

async def trading_dates(self, start_day, end_day):
    return ["20261221", "20261222", "20261223"]

async def corporate_actions(self, symbol, *, start_day, end_day):
    return []

B.instrument, B.bars, B.trading_dates, B.corporate_actions = instrument, bars, trading_dates, corporate_actions
B.market_phase = lambda self, now_dt=None: "CONTINUOUS"
raise SystemExit(run_host(sid="s_live", managed=False, state_root=Path(sys.argv[1]), log_dir=Path(sys.argv[2])))
"""


async def test_grid_recovers_from_kill_and_reconnect_and_halts_when_records_are_gone(tmp_path: Path) -> None:
    state_root, log_root = tmp_path / "st", tmp_path / "lg"
    ms = _clock_at(10, 0).now_us() // 1000
    prev_close_us = (ms - 19 * 3600 * 1000) * 1000

    async def gateway(root: Path, *, seed: bool = True) -> tuple[GatewayService, NorthboundHandle, str, _Exchange]:
        root.mkdir(exist_ok=True)
        svc, handle, nb_url, _clock = await _start_gateway(
            root, seed=seed, live=_GRID_LIVE, self_trade="reject_crossable"
        )
        snap = svc._app.cache.build_physical_snapshot("acc_shared")
        svc._app.allocation.transfer_position(
            "acc_shared", symbol="600000.SH", from_owner=UNASSIGNED_OWNER, to_owner="s_live", sellable_qty=1000,
            request_id="hand-over", actor="op", snap=snap, has_open_orders=False,
        )  # fmt: skip
        return svc, handle, nb_url, _Exchange(svc)

    async def launch(nb_url: str) -> asyncio.subprocess.Process:
        return await asyncio.create_subprocess_exec(
            sys.executable, "-c", _GRID_HOST, str(state_root), str(log_root), str(prev_close_us),
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL, cwd=REPO_ROOT,
            env=_sub_env({"QGW_URL": nb_url, "QGW_GATEWAY_ID": "gw-b7", "QGW_STRATEGY_SECRET": SEC_LIVE}),
        )  # fmt: skip

    def saved() -> dict[str, Any]:
        db = state_root / "s_live" / STATE_DB_FILENAME
        if not db.is_file():
            return {}
        conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        try:
            row = conn.execute("SELECT value FROM state_kv WHERE key = 'grid'").fetchone()
        finally:
            conn.close()
        return dict(json.loads(row[0])) if row is not None else {}

    async def until(what: str, done: Callable[[], bool]) -> None:
        nonlocal ms
        for _ in range(300):
            ms += 1
            book = [[9.79] * 5, [1000] * 5, [9.81] * 5, [1000] * 5]
            row = ["600000.SH", ms, 9.8, 9.8, 9.8, 9.8, 10.0, 1000, 9800.0, *book, 0]
            svc._app.quotes.ingest_rows("htsc-01", [row], svc._app.clock.now_us())
            exchange.step()
            if done():
                return
            assert proc.returncode is None, f"host exited while waiting for: {what}"
            await asyncio.sleep(0.05)
        raise AssertionError(f"timed out waiting for: {what}; saved={saved()}")

    async def kill() -> None:
        proc.kill()
        await proc.wait()

    async def once_released(op: Callable[[], object]) -> None:
        # Windows may still hold a killed process's files for a moment after it has exited.
        deadline = time.monotonic() + 10.0
        while True:
            try:
                op()
                return
            except PermissionError:
                if time.monotonic() >= deadline:
                    raise
            await asyncio.sleep(0.05)

    svc, handle, nb_url, exchange = await gateway(tmp_path / "gw")
    proc = await launch(nb_url)
    try:
        await until("the first buy", lambda: "BUY" in exchange.open())
        first = exchange.open()["BUY"]
        assert (first.qty, first.price_e4, saved()["phase"], saved()["start_qty"]) == (300, 97_000, "running", 1000)

        # Killed with an order out, which fills in part before anyone is back.
        await kill()
        exchange.report(first.order_uid, STATUS_PART_SUCC, 100)
        proc = await launch(nb_url)
        await until("settling after the kill", lambda: saved()["x"] == -333_333 and "BUY" in exchange.open())
        second = exchange.open()["BUY"]
        assert (second.qty, second.price_e4) == (200, 97_000) and second.client_order_id != first.client_order_id

        # The connection drops within the grace period: the same process clears its order and quotes again.
        for session in handle.hub.sessions():
            if session.strategy_id == "s_live":
                handle.hub.close_internal(session)
        await until(
            "quoting after the reconnect",
            lambda: exchange.open().get("BUY", second).client_order_id != second.client_order_id,
        )
        cids = [o.client_order_id for o in exchange.orders()]
        assert len(set(cids)) == len(cids) == 3 and [o.filled_qty for o in exchange.orders()] == [100, 0, 0]
        assert saved()["x"] == -333_333 and saved()["phase"] == "running"
        await kill()

        # The state directory is gone, the orders are not.
        kept = tmp_path / "kept"
        await once_released(lambda: state_root.rename(kept))
        proc = await launch(nb_url)
        await until("halting without state", lambda: saved().get("phase") == "halted" and not exchange.open())
        assert saved()["anchor"] is None
        assert len(exchange.orders()) == 3
        await kill()
        await handle.stop()
        await svc.stop(0.2)

        # The state is back, but the gateway's data is a different one that never saw the open order.
        await once_released(lambda: shutil.rmtree(state_root))
        await once_released(lambda: kept.rename(state_root))
        svc, handle, nb_url, exchange = await gateway(tmp_path / "other-gw")
        proc = await launch(nb_url)
        # The takeover itself asks an operator about the orders it cannot find. Even if they are declared unsent, the
        # strategy has seen them accepted and must not go on.
        db = svc._app.db.conn
        await until("the takeover's question", lambda: db.execute("SELECT 1 FROM intent_checks").fetchone() is not None)
        for (cid,) in db.execute("SELECT client_order_id FROM intent_checks").fetchall():
            svc._app.restore.resolve_intent("s_live", cid, state="NOT_SENT", actor="op")
        await until("halting on other data", lambda: saved()["phase"] == "halted")
        assert cids[-1] in saved()["waiting"] and exchange.orders() == []
    finally:
        if proc.returncode is None:
            await kill()
        await handle.stop()
        await svc.stop(0.2)


def _write_probe_strategy_pkg(root: Path) -> Path:
    sdir = root / "strategies"
    sdir.mkdir(parents=True, exist_ok=True)
    (sdir / "__init__.py").write_text("", encoding="utf-8")
    (sdir / "state_probe.py").write_text(
        "import os\n"
        "from qgw_strategy.api import Params, Strategy, StartSnapshot, Context\n"
        "class ProbeParams(Params, frozen=True):\n"
        "    account: str\n"
        "    behavior: str = 'ok'\n"
        "class StateProbeStrategy(Strategy):\n"
        "    Params = ProbeParams\n"
        "    async def on_start(self, ctx: Context, snapshot: StartSnapshot) -> None:\n"
        "        marker = os.environ.get('PROBE_START_MARKER')\n"
        "        if marker:\n"
        "            with open(marker, 'a', encoding='utf-8') as f:\n"
        "                f.write(f'restored={snapshot.restored} seen={ctx.state.get(\"k\")}\\n')\n"
        "        b = ctx.params.behavior\n"
        "        if b == 'crash_after_mutate':\n"
        "            ctx.state.set('k', 'half_baked')\n"
        "            raise RuntimeError('on_start boom')\n"
        "        if b == 'bad_serialize':\n"
        "            ctx.state.set('bad_key', object())\n"
        "            return\n"
        "        if b == 'mutate_no_save':\n"
        "            ctx.state.set('k', 'from_on_start')\n"
        "            return\n"
        "        if b == 'bad_stop_save':\n"
        "            ctx.state.set('k', 'good_start')\n"
        "            return\n"
        "        if b == 'crash_worker_bad_stop':\n"
        "            ctx.state.set('k', 'good_start')\n"
        "            ctx.call_every(0.05, 'boom', non_trading_day=True)\n"
        "            return\n"
        "    async def on_timer(self, ctx: Context, name: str) -> None:\n"
        "        if ctx.params.behavior == 'crash_worker_bad_stop':\n"
        "            ctx.state.set('stop_bad', object())\n"
        "            raise RuntimeError('worker boom')\n"
        "    async def on_stop(self, ctx: Context) -> None:\n"
        "        if ctx.params.behavior == 'bad_stop_save':\n"
        "            ctx.state.set('stop_bad', object())\n",
        encoding="utf-8",
    )
    return root


async def test_statedb_host_exit2_and_clean_state_dir(tmp_path: Path) -> None:
    svc, handle, nb_url, _clock = await _start_gateway(tmp_path)
    pkg_root = _write_probe_strategy_pkg(tmp_path / "probe_pkg")
    marker = tmp_path / "on_start_marker.txt"

    def _payload(behavior: str = "ok") -> bytes:
        return (
            json.dumps(
                {
                    "type": "config",
                    "config_rev": 1,
                    "gateway": {"url": nb_url, "gateway_id": "gw-b7"},
                    "config": {
                        "entry": "strategies.state_probe:StateProbeStrategy",
                        "mode": "paper",
                        "allowed_accounts": ["acc_shared"],
                        "params": {"account": "acc_shared", "behavior": behavior},
                    },
                }
            )
            + "\n"
        ).encode("utf-8")

    env = _sub_env({"QGW_STRATEGY_SECRET": SEC_PAPER, "PROBE_START_MARKER": str(marker)})
    env["PYTHONPATH"] = f"{REPO_ROOT / 'src'}{os.pathsep}{pkg_root}"

    try:
        # 1. Unusable state.db variants (corrupt, zero-byte, v99, foreign sid, readonly) -> exit 2 before connecting!
        bad_variants = ["corrupt", "zero", "v99", "wrong_sid"]
        if os.name == "posix" and getattr(os, "geteuid", lambda: 1)() != 0:
            bad_variants.append("readonly")

        for variant in bad_variants:
            sr = tmp_path / f"st_{variant}"
            lr = tmp_path / f"lg_{variant}"
            sdir = sr / "s_paper"
            sdir.mkdir(parents=True)
            db_p = sdir / STATE_DB_FILENAME
            if variant == "corrupt":
                db_p.write_bytes(b"corrupt_db_payload" * 10)
            elif variant == "zero":
                db_p.write_bytes(b"")
            elif variant == "v99":
                c = sqlite3.connect(db_p, isolation_level=None)
                c.execute(f"PRAGMA application_id = {STATE_DB_APPLICATION_ID}")
                c.execute("PRAGMA user_version = 99")
                c.execute("CREATE TABLE t(x INT)")
                c.close()
            elif variant == "wrong_sid":
                with StateDb.open(sdir, "other_sid"):
                    pass
            elif variant == "readonly":
                with StateDb.open(sdir, "s_paper"):
                    pass
                os.chmod(db_p, 0o400)
            before_bytes = db_p.read_bytes()
            try:
                p = await asyncio.create_subprocess_exec(
                    sys.executable, "-m", "qgw_strategy", "run", "s_paper", "--managed",
                    "--strategies-dir", str(pkg_root / "strategies"),
                    "--state-root", str(sr), "--log-dir", str(lr),
                    stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                    cwd=pkg_root, env=env,
                )
                await asyncio.wait_for(p.communicate(_payload()), timeout=8.0)
                assert p.returncode == 2, f"{variant} returned {p.returncode}"
                st_j = json.loads((lr / "s_paper" / "status.json").read_text(encoding="utf-8"))
                assert st_j["exit_code"] == 2 and "state.db" in st_j["exit_reason"]
                assert db_p.read_bytes() == before_bytes, f"{variant} modified bytes"
            finally:
                if variant == "readonly":
                    os.chmod(db_p, 0o600)
        assert not marker.exists(), "on_start must never be called when state.db is unusable"

        # 2. Fresh strategy clean start & stop -> state dir has ONLY run.lock, seq.json, seq.json.lock, state.db.
        sr_fresh = tmp_path / "st_fresh"
        lr_fresh = tmp_path / "lg_fresh"
        p_fr = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "qgw_strategy", "run", "s_paper", "--managed",
            "--strategies-dir", str(pkg_root / "strategies"),
            "--state-root", str(sr_fresh), "--log-dir", str(lr_fresh),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            cwd=pkg_root, env=env,
        )
        assert p_fr.stdin is not None
        p_fr.stdin.write(_payload("ok"))
        await p_fr.stdin.drain()
        st_fr = lr_fresh / "s_paper" / "status.json"
        for _ in range(150):
            if st_fr.is_file() and json.loads(st_fr.read_text(encoding="utf-8")).get("state") == "running":
                break
            await asyncio.sleep(0.05)
        p_fr.stdin.write(b"stop:leave\n")
        await p_fr.stdin.drain()
        p_fr.stdin.close()
        await asyncio.wait_for(p_fr.wait(), timeout=10.0)
        assert p_fr.returncode == 0
        assert sorted(p.name for p in (sr_fresh / "s_paper").iterdir()) == [
            "run.lock",
            "seq.json",
            "seq.json.lock",
            "state.db",
        ]
    finally:
        await handle.stop()
        await svc.stop(0.2)


async def test_statedb_restored_start_stop_failures_and_reconnect_fail(tmp_path: Path) -> None:
    svc, handle, nb_url, _clock = await _start_gateway(tmp_path)
    pkg_root = _write_probe_strategy_pkg(tmp_path / "probe_pkg2")
    marker = tmp_path / "marker2.txt"
    sr = tmp_path / "st_r"
    lr = tmp_path / "lg_r"

    def _payload(behavior: str) -> bytes:
        return (
            json.dumps(
                {
                    "type": "config",
                    "config_rev": 1,
                    "gateway": {"url": nb_url, "gateway_id": "gw-b7"},
                    "config": {
                        "entry": "strategies.state_probe:StateProbeStrategy",
                        "mode": "paper",
                        "allowed_accounts": ["acc_shared"],
                        "params": {"account": "acc_shared", "behavior": behavior},
                    },
                }
            )
            + "\n"
        ).encode("utf-8")

    env = _sub_env({"QGW_STRATEGY_SECRET": SEC_PAPER, "PROBE_START_MARKER": str(marker)})
    env["PYTHONPATH"] = f"{REPO_ROOT / 'src'}{os.pathsep}{pkg_root}"

    # Pre-seed prior seq_epoch + state "before" -> restored must be True until on_start + commit_start succeed!
    with StateDb.open(sr / "s_paper", "s_paper") as db:
        db.state.set("k", "before")
        db.commit_start(seq_epoch="db-00000000000000000000000000000000", config_rev=1, run_id="prev", ts_us=1)

    try:
        async def _run_until_exit(cmd: list[str], behavior: str) -> int:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                cwd=pkg_root, env=env,
            )
            assert proc.stdin is not None
            try:
                proc.stdin.write(_payload(behavior))
                await proc.stdin.drain()
                return await asyncio.wait_for(proc.wait(), timeout=10.0)
            finally:
                if proc.returncode is None:
                    proc.kill()
                    await proc.wait()
                try:
                    proc.stdin.close()
                except Exception:
                    pass

        # 1. on_start mutates state then crashes -> exit 1, state NOT saved, host_meta unchanged (restored stays True).
        sdir_arg = ["--strategies-dir", str(pkg_root / "strategies")]
        base_cmd = [
            sys.executable, "-m", "qgw_strategy", "run", "s_paper", "--managed", *sdir_arg,
            "--state-root", str(sr), "--log-dir", str(lr),
        ]
        rc1 = await _run_until_exit(base_cmd, "crash_after_mutate")
        assert rc1 == 1
        with StateDb.open(sr / "s_paper", "s_paper") as db:
            assert db.state.get("k") == "before"
            hm = db.load_host_meta()
            assert hm is not None and hm.seq_epoch == "db-00000000000000000000000000000000"

        # 2. on_start returns with unserializable state -> exit 2 naming 'bad_key', restored still True!
        rc2 = await _run_until_exit(base_cmd, "bad_serialize")
        assert rc2 == 2
        st2 = json.loads((lr / "s_paper" / "status.json").read_text(encoding="utf-8"))
        assert st2["exit_code"] == 2 and "bad_key" in st2["exit_reason"]
        with StateDb.open(sr / "s_paper", "s_paper") as db:
            assert db.state.get("k") == "before"
            hm2 = db.load_host_meta()
            assert hm2 is not None and hm2.seq_epoch == "db-00000000000000000000000000000000"

        # 3. on_start mutates state without save() -> running -> kill -9 -> persisted & next restart restored=False!
        p3 = await asyncio.create_subprocess_exec(
            *base_cmd,
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            cwd=pkg_root, env=env,
        )
        assert p3.stdin is not None
        p3.stdin.write(_payload("mutate_no_save"))
        await p3.stdin.drain()
        st_f = lr / "s_paper" / "status.json"
        for _ in range(150):
            if st_f.is_file():
                d = json.loads(st_f.read_text(encoding="utf-8"))
                if d.get("state") == "running" and d.get("pid") == p3.pid:
                    break
            await asyncio.sleep(0.05)
        p3.kill()
        await p3.wait()

        # 4. Restart on same epoch -> restored=False, sees 'from_on_start'; clean stop with bad_stop_save -> exit 2!
        p4 = await asyncio.create_subprocess_exec(
            *base_cmd,
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            cwd=pkg_root, env=env,
        )
        assert p4.stdin is not None
        p4.stdin.write(_payload("bad_stop_save"))
        await p4.stdin.drain()
        for _ in range(150):
            if st_f.is_file():
                d = json.loads(st_f.read_text(encoding="utf-8"))
                if d.get("state") == "running" and d.get("pid") == p4.pid:
                    break
            await asyncio.sleep(0.05)
        p4.stdin.write(b"stop:leave\n")
        await p4.stdin.drain()
        p4.stdin.close()
        await asyncio.wait_for(p4.wait(), timeout=10.0)
        assert p4.returncode == 2
        st4 = json.loads(st_f.read_text(encoding="utf-8"))
        assert st4["exit_code"] == 2 and st4["exit_reason"] == "state_save_failed"
        lines = marker.read_text(encoding="utf-8").splitlines()
        assert lines == [
            "restored=True seen=before",
            "restored=True seen=before",
            "restored=True seen=before",
            "restored=False seen=from_on_start",
        ]

        # 5. Strategy exception + failing shutdown save -> exit 1 & original reason kept, state_save_error logged.
        rc5 = await _run_until_exit(base_cmd, "crash_worker_bad_stop")
        assert rc5 == 1
        st5 = json.loads(st_f.read_text(encoding="utf-8"))
        assert st5["exit_code"] == 1 and "strategy_exception:RuntimeError" in st5["exit_reason"]
        latest_log = sorted((lr / "s_paper").glob("app-*.jsonl"))[-1].read_text(encoding="utf-8")
        assert '"ev":"state_save_error"' in latest_log

        # 6. commit_start write failure (StateDbError) -> exit 1 & only 1 state_save_error (no duplicate in stop).
        sr_wf = tmp_path / "st_wf"
        lr_wf = tmp_path / "lg_wf"
        wf_code = (
            "import sys\n"
            "from pathlib import Path\n"
            "sys.path.insert(0, sys.argv[3])\n"
            "from qgw_strategy.host import run_host\n"
            "from qgw_strategy.statedb import StateDb, StateDbError\n"
            "def _fail_commit(self, **kw):\n"
            "    raise StateDbError('disk write fail')\n"
            "StateDb.commit_start = _fail_commit\n"
            "raise SystemExit(run_host(sid='s_paper', managed=True, "
            "state_root=Path(sys.argv[1]), log_dir=Path(sys.argv[2])))\n"
        )
        rc_wf = await _run_until_exit(
            [sys.executable, "-c", wf_code, str(sr_wf), str(lr_wf), str(pkg_root)],
            "ok",
        )
        assert rc_wf == 1
        wf_log = "".join(lf.read_text(encoding="utf-8") for lf in (lr_wf / "s_paper").glob("app-*.jsonl"))
        assert wf_log.count('"ev":"state_save_error"') == 1

        # 7. Reconnect takeover StateDbError (compact_atomic and load_all) -> exit 1, zero reconnect_retry!
        demo_root = _write_demo_strategy_pkg(tmp_path / "demo_pkg")
        for fail_method in ("compact_atomic", "load_all"):
            sr_rc = tmp_path / f"st_rc_{fail_method}"
            lr_rc = tmp_path / f"lg_rc_{fail_method}"
            rc_code = (
                "import sys\n"
                "from pathlib import Path\n"
                "from qgw_strategy.host import run_host\n"
                "from qgw_strategy.statedb import StateDb, StateDbError\n"
                "fm = sys.argv[3]\n"
                "orig_open = StateDb.open\n"
                "calls = [0]\n"
                "def _wrapped_open(cls, sdir, sid, **kw):\n"
                "    db = orig_open(sdir, sid, **kw)\n"
                "    orig_fn = getattr(db.intents, fm)\n"
                "    def _boom(*a, **k):\n"
                "        calls[0] += 1\n"
                "        if calls[0] >= 2:\n"
                "            raise StateDbError(f'injected {fm} fail on reconnect')\n"
                "        return orig_fn(*a, **k)\n"
                "    setattr(db.intents, fm, _boom)\n"
                "    return db\n"
                "StateDb.open = classmethod(_wrapped_open)\n"
                "raise SystemExit(run_host(sid='s_live', managed=False, "
                "state_root=Path(sys.argv[1]), log_dir=Path(sys.argv[2])))\n"
            )
            env_rc = _sub_env({"QGW_URL": nb_url, "QGW_GATEWAY_ID": "gw-b7", "QGW_STRATEGY_SECRET": SEC_LIVE})
            p_rc = await asyncio.create_subprocess_exec(
                sys.executable, "-c", rc_code, str(sr_rc), str(lr_rc), fail_method,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                cwd=demo_root, env=env_rc,
            )
            try:
                st_rc = lr_rc / "s_live" / "status.json"
                for _ in range(150):
                    if st_rc.is_file() and json.loads(st_rc.read_text(encoding="utf-8")).get("state") == "running":
                        break
                    await asyncio.sleep(0.05)
                assert json.loads(st_rc.read_text(encoding="utf-8")).get("state") == "running"
                for sess in handle.hub.sessions():
                    if sess.strategy_id == "s_live":
                        handle.hub.close_internal(sess)
                await asyncio.wait_for(p_rc.wait(), timeout=12.0)
            finally:
                if p_rc.returncode is None:
                    p_rc.kill()
                    await p_rc.wait()
            assert p_rc.returncode == 1
            rc_logs = "".join(lf.read_text(encoding="utf-8") for lf in (lr_rc / "s_live").glob("app-*.jsonl"))
            assert '"ev":"state_db_error"' in rc_logs
            assert '"ev":"reconnect_retry"' not in rc_logs
    finally:
        await handle.stop()
        await svc.stop(0.2)


# ---- B7 R1 fix regression tests (B7-01, B7-02, B7-03, B7-05, B7-06, N2, N3) ----


