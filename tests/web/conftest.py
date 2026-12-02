"""Pytest fixtures for Phase 2A Web Workbench ASGI tests (§9)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
import time
from typing import Any

import pytest

pytest.importorskip("fastapi")
import httpx  # noqa: E402

from qmt_agent import AgentRuntime  # noqa: E402
from qmt_agent.config import AgentConfig  # noqa: E402
from qmt_gateway.config import load_config_text  # noqa: E402
from qmt_gateway.domain.enums import AccountReadiness  # noqa: E402
from qmt_gateway.service import GatewayService  # noqa: E402
from qmt_gateway.web.app import create_app  # noqa: E402
from qmt_gateway.web.views import WORKBENCH_CALLER  # noqa: E402
from tools.workbench_demo_backend import DemoQmtBackend  # noqa: E402

WEB_TOKEN = "workbench_test_bearer_token_at_least_32_chars_long"
AGENT_TOKEN = "workbench_agent_htsc01_token_at_least_32_characters"


def make_web_gw_cfg(db_path: Path, *, max_price_deviation_bp: int | None = None) -> Any:
    dev_line = (
        f"\n      max_price_deviation_bp: {max_price_deviation_bp}"
        if max_price_deviation_bp is not None
        else ""
    )
    return load_config_text(
        f"""
node_id: "1"
timezone: Asia/Shanghai
database:
  path: "{db_path.as_posix()}"
agent_listen:
  endpoints: ["tcp://127.0.0.1:0"]
  codec_preference: [json, msgpack]
  hb_interval_ms: 250
  hb_timeout_ms: 15000
  duplicate_probe_timeout_ms: 3000
agents:
  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}
accounts:
  htsc_stock_01:  {{agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}}
  htsc_credit_01: {{agent_id: htsc-01, broker_account_id: "8880002", account_type: CREDIT}}
orders:
  qmt_strategy_name: QGW
  broker_tag_prefix: Q
  remark_max_len: 24
  agent_place_ttl_ms: 5000
  direct_repay_encoding: amount_float_1102
risk:
  global: {{orders_per_sec: 500, burst: 500, blacklist: []}}
  accounts:
    htsc_stock_01:
      orders_per_sec: 200
      burst: 200
      cancels_per_sec: 200
      require_position_snapshot: false{dev_line}
    htsc_credit_01:
      orders_per_sec: 200
      burst: 200
      cancels_per_sec: 200
      require_position_snapshot: false{dev_line}
quotes:
  source_agents: [htsc-01]
  sub_mode: per_symbol
  unsubscribe_linger_s: 1
"""
    )


def start_demo_agent(gw_url: str, *, tick_ms: int = 80) -> tuple[AgentRuntime, DemoQmtBackend]:
    accts = [
        {"broker_account_id": "8880001", "account_type": "STOCK"},
        {"broker_account_id": "8880002", "account_type": "CREDIT"},
    ]
    cfg = AgentConfig(
        {
            "agent_id": "htsc-01",
            "provider": "htsc",
            "gateway_url": gw_url,
            "auth_token": AGENT_TOKEN,
            "accounts": accts,
            "codecs": ["json", "msgpack"],
            "dispatch_mode": "direct",
            "subscribe_thread": "any",
            "gil_switch_interval_s": None,
            "io_timeout_s": 0.5,
            "reconnect": {"base_s": 0.05, "cap_s": 0.3, "stable_reset_s": 2.0},
        }
    )
    be = DemoQmtBackend(accounts=accts, bridge_tick_interval_s=0.05, seed=20261202, tick_ms=tick_ms)
    rt = AgentRuntime(cfg, be)
    be.attach_runtime(rt)
    be.start_quote_feeder()
    rt.start()
    return rt, be


def stop_demo_agent(rt: AgentRuntime, be: DemoQmtBackend) -> None:
    rt.stop_sync("test_done", timeout_s=3.0)
    be.stop()


async def wait_until(pred: Any, timeout: float = 10.0, interval: float = 0.02) -> None:
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        if pred():
            return
        await asyncio.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s")


@dataclass
class WorkbenchEnv:
    app: Any
    client: httpx.AsyncClient
    svc: GatewayService
    rt: AgentRuntime
    be: DemoQmtBackend
    token: str
    static_dir: Path

    @property
    def auth_headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.token}"}


@pytest.fixture
async def wb_env(tmp_path: Path) -> AsyncIterator[WorkbenchEnv]:
    dist_dir = tmp_path / "dist"
    assets_dir = dist_dir / "assets"
    assets_dir.mkdir(parents=True)
    (dist_dir / "index.html").write_text("<!doctype html><html><body>WORKBENCH_SPA</body></html>", encoding="utf-8")
    (assets_dir / "app.js").write_text("console.log('wb');", encoding="utf-8")

    svc = await GatewayService.start(make_web_gw_cfg(tmp_path / "wb.db"), auth_fail_delay_range=(0.0, 0.01))
    rt, be = start_demo_agent(svc.bound_addresses[0])
    try:
        await wait_until(
            lambda: all(
                a.readiness is AccountReadiness.READY for a in svc.accounts_overview(WORKBENCH_CALLER)
            ),
            timeout=10.0,
        )
        app = create_app(svc, token=WEB_TOKEN, static_dir=dist_dir)
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                yield WorkbenchEnv(
                    app=app,
                    client=client,
                    svc=svc,
                    rt=rt,
                    be=be,
                    token=WEB_TOKEN,
                    static_dir=dist_dir,
                )
    finally:
        await asyncio.to_thread(stop_demo_agent, rt, be)
        await svc.stop()
