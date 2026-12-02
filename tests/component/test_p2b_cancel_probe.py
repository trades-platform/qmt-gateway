"""Component tests for P0-1 uncancellable order probe & HTTP error status mapping (T-P2B-13)."""

from __future__ import annotations

import asyncio
from pathlib import Path
import time
from typing import Any

import pytest

from qmt_agent import AgentRuntime
from qmt_agent.config import AgentConfig
from qmt_agent.mock_backend import MockQmtBackend
from qmt_gateway.config import load_config_text
from qmt_gateway.constants import (
    E_QMT_API_UNAVAILABLE,
    E_QMT_DATA_NOT_READY,
    E_QMT_PERMISSION,
)
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.domain.enums import AccountReadiness, OrderBiz, OrderState, PriceType
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.service import GatewayService

TOK = "p2b13_agent_secret_token_at_least_32_characters_01"


async def _wait_until(pred: Any, timeout: float = 5.0, interval: float = 0.02) -> None:
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        if pred():
            return
        await asyncio.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s")


def _make_gw_cfg(tmp_path: Path) -> Any:
    return load_config_text(
        f"""
node_id: "1"
database:
  path: "{(tmp_path / 'gw.db').as_posix()}"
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


async def test_p2b_13_uncancellable_triggers_broker_order_probe_and_converges(tmp_path: Path) -> None:
    svc = await GatewayService.start(_make_gw_cfg(tmp_path), auth_fail_delay_range=(0.0, 0.01))
    addr = svc.bound_addresses[0]
    cfg = AgentConfig(
        {
            "agent_id": "htsc-01",
            "provider": "htsc",
            "gateway_url": addr,
            "auth_token": TOK,
            "accounts": [{"broker_account_id": "8880001", "account_type": "STOCK"}],
            "dispatch_mode": "direct",
            "subscribe_thread": "any",
            "cancel_precheck": "on_fail",
            "gil_switch_interval_s": None,
            "log_console_level": "OFF",
        }
    )
    be = MockQmtBackend(accounts=cfg.accounts)
    be.set_auto_match(False)
    be.set_price("600000.SH", 10.0)
    rt = AgentRuntime(cfg, be)
    be.attach_runtime(rt)
    rt.start()

    admin = CallerContext.internal("test")
    try:
        await _wait_until(lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY)

        # Place resting limit order and wait for broker_order_id
        res = await svc.place_order(
            admin,
            PlaceOrderCmd(
                strategy_id="strat1",
                client_order_id="cid-p2b13-1",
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
            lambda: (o := svc._app.oms.get_or_load(uid)) is not None and o.broker_order_id is not None
        )
        o_live = await svc.get_order(admin, uid)
        sysid = o_live.broker_order_id
        assert sysid is not None

        # Track sys.dispatch_status calls — P0-1 probe must NOT call sys.dispatch_status!
        dispatch_status_calls = 0
        link = svc._app.agents.current_link("htsc-01")
        assert link is not None
        orig_call = link.rpc.call

        async def _spy_call(method: str, params: dict[str, Any], *a: Any, **kw: Any) -> dict[str, Any]:
            nonlocal dispatch_status_calls
            if method == "sys.dispatch_status":
                dispatch_status_calls += 1
            return await orig_call(method, params, *a, **kw)

        link.rpc.call = _spy_call  # type: ignore[method-assign]

        # Drop order & deal callbacks, force fill at broker, make cancel return False
        be.drop_next("order", 10)
        be.drop_next("deal", 10)
        assert be.force_fill("8880001", "STOCK", sysid, fill_px=10.0)
        be.cancel_returns(False)

        # Cancel -> agent sees accepted=False, can_cancel_order=False -> OMS triggers _probe_order_at_broker
        cres = await svc.cancel_order(admin, "htsc_stock_01", order_uid=uid)
        await _wait_until(
            lambda: (o := svc._app.oms.get_or_load(uid)) is not None and o.state is OrderState.FILLED,
            timeout=2.0,
        )

        # Verify cancel_probe query params and zero sys.dispatch_status calls
        probes = [q for q in svc._app.reconciler.last_query_params if q.get("trigger") == "cancel_probe"]
        assert len(probes) >= 1
        assert probes[-1]["params"]["only_sysids"] == [sysid]
        assert dispatch_status_calls == 0

        # Verify cancel_request is FAILED with err_msg containing "not cancellable"
        row = svc._app.db.conn.execute(
            "SELECT state, err_msg FROM cancel_requests WHERE cancel_uid = ?",
            (cres.cancel_uid,),
        ).fetchone()
        assert row is not None
        assert row["state"] == "FAILED"
        assert "not cancellable" in (row["err_msg"] or "")
    finally:
        rt.stop_sync("done", timeout_s=2.0)
        be.stop()
        await svc.stop()


async def test_p2b_13_cancel_precheck_off_does_not_probe(tmp_path: Path) -> None:
    svc = await GatewayService.start(_make_gw_cfg(tmp_path), auth_fail_delay_range=(0.0, 0.01))
    addr = svc.bound_addresses[0]
    cfg = AgentConfig(
        {
            "agent_id": "htsc-01",
            "provider": "htsc",
            "gateway_url": addr,
            "auth_token": TOK,
            "accounts": [{"broker_account_id": "8880001", "account_type": "STOCK"}],
            "dispatch_mode": "direct",
            "subscribe_thread": "any",
            "cancel_precheck": "off",
            "gil_switch_interval_s": None,
            "log_console_level": "OFF",
        }
    )
    be = MockQmtBackend(accounts=cfg.accounts)
    be.set_auto_match(False)
    be.set_price("600000.SH", 10.0)
    rt = AgentRuntime(cfg, be)
    be.attach_runtime(rt)
    rt.start()

    admin = CallerContext.internal("test")
    try:
        await _wait_until(lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY)
        res = await svc.place_order(
            admin,
            PlaceOrderCmd(
                strategy_id="strat1",
                client_order_id="cid-p2b13-off",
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
            lambda: (o := svc._app.oms.get_or_load(uid)) is not None and o.broker_order_id is not None
        )
        o_live = await svc.get_order(admin, uid)
        sysid = o_live.broker_order_id
        assert sysid is not None

        be.drop_next("order", 10)
        be.drop_next("deal", 10)
        be.force_fill("8880001", "STOCK", sysid, fill_px=10.0)
        be.cancel_returns(False)

        cres = await svc.cancel_order(admin, "htsc_stock_01", order_uid=uid)
        await _wait_until(
            lambda: svc._app.db.conn.execute(
                "SELECT state FROM cancel_requests WHERE cancel_uid = ?", (cres.cancel_uid,)
            ).fetchone()["state"]
            == "FAILED",
            timeout=2.0,
        )
        await asyncio.sleep(0.15)
        probes = [q for q in svc._app.reconciler.last_query_params if q.get("trigger") == "cancel_probe"]
        assert probes == []
        o_end = await svc.get_order(admin, uid)
        assert o_end.state is not OrderState.FILLED
    finally:
        rt.stop_sync("done", timeout_s=2.0)
        be.stop()
        await svc.stop()


def test_p2b_13_http_error_status_mapping() -> None:
    pytest.importorskip("fastapi")
    from qmt_gateway.web.errors import HTTP_STATUS

    assert HTTP_STATUS[E_QMT_PERMISSION] == 403
    assert HTTP_STATUS[E_QMT_DATA_NOT_READY] == 503
    assert HTTP_STATUS[E_QMT_API_UNAVAILABLE] == 501


async def test_p2b_review_probe_attempts_survives_first_attempt_exception(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Opus P2-6: _probe_order_at_broker_attempts catches attempt-1 exception and executes attempt-2."""
    import qmt_gateway.core.reconciler as recon_mod

    monkeypatch.setattr(recon_mod, "UNCANCELLABLE_PROBE_RETRY_S", 0.01)
    svc = await GatewayService.start(_make_gw_cfg(tmp_path), auth_fail_delay_range=(0.0, 0.01))
    try:
        attempts: list[int] = []

        async def _flaky_probe(uid: int) -> bool:
            attempts.append(uid)
            if len(attempts) == 1:
                raise RuntimeError("transient sqlite lock")
            return True

        monkeypatch.setattr(svc._app.reconciler, "_probe_order_at_broker", _flaky_probe)
        await svc._app.reconciler._probe_order_at_broker_attempts(42)
        assert attempts == [42, 42]
    finally:
        await svc.stop()
