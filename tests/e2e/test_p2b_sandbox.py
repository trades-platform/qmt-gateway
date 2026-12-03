"""E2E zero-file-I/O sandbox tests (T-P2B-15: S1 restricted builtins & S2 patched file I/O)."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
import subprocess
import sys
import time
from typing import Any

import pytest

from qmt_gateway.config import load_config_text
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.domain.enums import AccountReadiness, OrderBiz, OrderState, PriceType
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.service import GatewayService
from tools.package_agent import build_singlefile

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
TOK = "p2b15_sandbox_secret_token_must_be_at_least_32_chars"


async def _wait_until(pred: Any, timeout: float = 10.0, interval: float = 0.05) -> None:
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        if pred():
            return
        await asyncio.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s")


@pytest.mark.e2e
@pytest.mark.parametrize("dispatch_mode", ["direct", "resident"])
@pytest.mark.parametrize("sandbox_mode", ["S1", "S2"])
async def test_p2b_15_singlefile_sandbox_e2e(tmp_path: Path, sandbox_mode: str, dispatch_mode: str) -> None:
    gw_cfg = load_config_text(
        f"""
node_id: "1"
database:
  path: "{(tmp_path / f'gw_{sandbox_mode}_{dispatch_mode}.db').as_posix()}"
agent_listen:
  endpoints: ["tcp://127.0.0.1:0"]
  codec_preference: [json]
agents:
  htsc-01: {{provider: htsc, auth_token: "{TOK}"}}
accounts:
  htsc_stock_01: {{agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}}
quotes:
  source_agents: [htsc-01]
"""
    )
    svc = await GatewayService.start(gw_cfg, auth_fail_delay_range=(0.0, 0.01))
    addr = svc.bound_addresses[0]

    # Configure log_dir pointing to a directory so attempting file logging hits the sandbox block
    log_dir = tmp_path / f"blocked_logs_{sandbox_mode}"
    agent_cfg = {
        "agent_id": "htsc-01",
        "provider": "htsc",
        "gateway_url": addr,
        "auth_token": TOK,
        "accounts": [{"broker_account_id": "8880001", "account_type": "STOCK"}],
        "codecs": ["json"],
        "dispatch_mode": dispatch_mode,
        "subscribe_thread": "any",
        "log_dir": str(log_dir),
        "log_level": "INFO",
        "log_console_level": "OFF",
        "gil_switch_interval_s": None,
    }
    if dispatch_mode == "resident":
        # Production shape: pasted bundle blocks inside init() (resident_blocking defaults to True) and the
        # mock engine delivers trade events only via get_*_callback_cache while init() blocks.
        agent_cfg["trade_callback_mode"] = "hybrid"
    bundle_path = tmp_path / f"singlefile_{sandbox_mode}_{dispatch_mode}.py"
    build_singlefile(REPO_ROOT, bundle_path, inline_config=agent_cfg)

    proc = subprocess.Popen(
        [
            sys.executable,
            str(REPO_ROOT / "tools" / "run_sandbox_agent.py"),
            "--bundle",
            str(bundle_path),
            "--mode",
            sandbox_mode,
            "--price",
            "600000.SH=10.0",
        ],
        cwd=str(tmp_path),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    admin = CallerContext.internal("sandbox-test")
    try:
        await _wait_until(
            lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY,
            timeout=10.0,
        )

        # 1) Place order -> filled closed loop via MockQmtHost + RealQmtBackend inside singlefile bundle
        res = await svc.place_order(
            admin,
            PlaceOrderCmd(
                strategy_id="sbx",
                client_order_id=f"cid-sbx-{sandbox_mode}",
                account_id="htsc_stock_01",
                symbol="600000.SH",
                biz=OrderBiz.BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
            ),
        )
        uid = res.order.order_uid
        await _wait_until(
            lambda: (o := svc._app.oms.get_or_load(uid)) is not None and o.state is OrderState.FILLED,
            timeout=8.0,
        )

        # 2) sys.info reports log_mode == "memory"
        info_res = await svc.diag_rpc(admin, "sys.info", agent_id="htsc-01", params={})
        assert info_res.payload["log_mode"] == "memory"
        assert info_res.payload["dispatch_mode"] == dispatch_mode
        if dispatch_mode == "resident":
            assert info_res.payload["pump"]["running"] is True
            assert info_res.payload["lease_gen"] >= 1

        # 3) Gateway received SANDBOX_FILEIO_DISABLED alert
        await _wait_until(
            lambda: any(a.code == "SANDBOX_FILEIO_DISABLED" for a in svc.health().recent_alerts),
            timeout=5.0,
        )

        # 4) sys.logs returns records containing zero token leaks
        link = svc._app.agents.current_link("htsc-01")
        assert link is not None
        logs_resp = await link.rpc.call("sys.logs", {"limit": 100, "min_level": "DEBUG", "since_seq": 0}, timeout_s=3.0)
        assert logs_resp["log_mode"] == "memory"
        serialized = json.dumps(logs_resp, ensure_ascii=False)
        assert TOK not in serialized
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=3)
        await svc.stop()
