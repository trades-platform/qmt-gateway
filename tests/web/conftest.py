"""Pytest fixtures for Phase 2A Web Workbench ASGI tests (§9).

No Agent / QMT backend is attached: only Agent-independent web behaviour is tested here.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
import datetime
from pathlib import Path
import time
from typing import Any

import pytest

pytest.importorskip("fastapi")
import httpx  # noqa: E402

from qmt_gateway.clock import FakeClock  # noqa: E402
from qmt_gateway.config import load_config_text  # noqa: E402
from qmt_gateway.service import GatewayService  # noqa: E402
from qmt_gateway.web.app import create_app  # noqa: E402

WEB_TOKEN = "workbench_test_bearer_token_at_least_32_chars_long"
AGENT_TOKEN = "workbench_agent_htsc01_token_at_least_32_characters"


def web_clock_at(hour: int = 10, minute: int = 0, day: int = 22) -> FakeClock:
    tz = datetime.timezone(datetime.timedelta(hours=8))
    dt = datetime.datetime(2026, 12, day, hour, minute, tzinfo=tz)
    return FakeClock(now_us=int(dt.timestamp() * 1_000_000))


def web_headers(token: str = WEB_TOKEN, extra: dict[str, str] | None = None) -> dict[str, str]:
    base = {
        "Authorization": f"Bearer {token}",
        "Origin": "http://test",
        "Content-Type": "application/json",
    }
    if extra:
        base.update(extra)
    return base


def make_web_gw_cfg(db_path: Path) -> Any:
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
      require_position_snapshot: false
    htsc_credit_01:
      orders_per_sec: 200
      burst: 200
      cancels_per_sec: 200
      require_position_snapshot: false
quotes:
  source_agents: [htsc-01]
  sub_mode: per_symbol
  unsubscribe_linger_s: 1
"""
    )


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
    try:
        app = create_app(svc, token=WEB_TOKEN, static_dir=dist_dir)
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                yield WorkbenchEnv(
                    app=app,
                    client=client,
                    svc=svc,
                    token=WEB_TOKEN,
                    static_dir=dist_dir,
                )
    finally:
        await svc.stop()
