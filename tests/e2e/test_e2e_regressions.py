"""E2E regression tests covering Stage 3A Opus & Carbon review blind spots (Opus P1-3/P1-5/P1-7, Carbon P1-5)."""

from __future__ import annotations

import asyncio
from datetime import datetime
from pathlib import Path

import pytest

from qmt_agent import AgentRuntime
from qmt_agent.config import AgentConfig
from qmt_agent.mock_backend import MockQmtBackend
from qmt_gateway.clock import FakeClock
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.domain.enums import AccountReadiness, OrderBiz, OrderState, StateSource
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.service import GatewayService
from tests.e2e.test_e2e_full import (
    TOK1,
    _assert_risk_zero_drift,
    _gw_cfg,
    _start_agent,
    _stop_agent_async,
    _wait_until,
)


@pytest.mark.e2e
async def test_e2e_opus_p1_3_eod_expired_restart_no_resurrect_then_terminal_resurrect(tmp_path: Path) -> None:
    """PM ruling (Opus P1-3): EOD EXPIRED/GATEWAY order must NOT resurrect after Gateway restart
    when broker still returns the same non-terminal snapshot (50); MUST update when broker reports terminal (54)."""
    clock = FakeClock()
    clock.set_dt(datetime(2026, 12, 2, 15, 0, 0))
    db_path = tmp_path / "eod_p13.db"
    svc = await GatewayService.start(
        _gw_cfg(db_path, hb_timeout_ms=600000),
        clock=clock,
        auth_fail_delay_range=(0.0, 0.01),
    )
    ctx = CallerContext.internal("eod-p13")
    rt, be = _start_agent(svc.bound_addresses[0], dispatch_mode="direct")
    be.set_auto_match(False)
    try:
        await _wait_until(lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY)
        r = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-eod-nr", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=200, price_e4=100_000),
        )
        uid = r.order.order_uid
        await _wait_until(lambda: svc._app.oms.get_or_load(uid).state is OrderState.ACCEPTED)  # type: ignore[union-attr]

        # Run EOD -> EXPIRED/GATEWAY(E_EOD_EXPIRED), open risk == 0
        await svc._app.reconciler.run_eod()
        o_eod = await svc.get_order(ctx, uid)
        assert o_eod.state is OrderState.EXPIRED and o_eod.state_source is StateSource.GATEWAY
        assert svc._app.risk.get_contrib("htsc_stock_01").open_orders == 0
        _assert_risk_zero_drift(svc)

        # Restart Gateway (order_digests cleared!) on SAME trading day -> T1 recon sees same status=50 order at broker
        await _stop_agent_async(rt, be)
        await svc.stop()

        svc2 = await GatewayService.start(
            _gw_cfg(db_path, hb_timeout_ms=600000),
            clock=clock,
            auth_fail_delay_range=(0.0, 0.01),
        )
        # Recreate agent pointing at SAME broker order state (status=50, traded_volume=0)
        rt2, be2 = _start_agent(svc2.bound_addresses[0], dispatch_mode="direct")
        be2.set_auto_match(False)
        # Re-inject the exact same non-terminal broker order (status=50, sysid, remark)
        be2.inject_external_order(
            "8880001",
            "STOCK",
            "600000.SH",
            200,
            10.0,
            remark=o_eod.broker_tag,
            order_sys_id=o_eod.broker_order_id or "S_EOD",
        )
        try:
            await _wait_until(lambda: svc2._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY)
            # Trigger an explicit full recon to be 100% sure broker snapshot (status=50) was processed
            await svc2.reconcile(ctx, "htsc_stock_01")
            o_after = await svc2.get_order(ctx, uid)
            assert o_after.state is OrderState.EXPIRED
            assert o_after.state_source is StateSource.GATEWAY
            assert not any(a.code == "ORDER_RESURRECTED" for a in svc2.health().recent_alerts)
            assert svc2._app.risk.get_contrib("htsc_stock_01").open_orders == 0
            _assert_risk_zero_drift(svc2)

            # Now broker cancels it (true terminal status 54) -> MUST update/resurrect to CANCELLED/BROKER!
            assert be2.cancel(o_eod.broker_order_id or "S_EOD", "8880001", "STOCK") is True
            await _wait_until(
                lambda: svc2._app.oms.get_or_load(uid).state is OrderState.CANCELLED  # type: ignore[union-attr]
            )
            o_term = await svc2.get_order(ctx, uid)
            assert o_term.state is OrderState.CANCELLED and o_term.state_source is StateSource.BROKER
            _assert_risk_zero_drift(svc2)
        finally:
            await _stop_agent_async(rt2, be2)
            await svc2.stop()
    finally:
        await _stop_agent_async(rt, be)
        if svc._app._running:
            await svc.stop()


@pytest.mark.e2e
async def test_e2e_opus_p1_5_bridge_pump_symbols_preserved_across_ready_sync(tmp_path: Path) -> None:
    """Opus P1-5 / Carbon P1-3: Gateway sync_after_ready MUST NOT unsubscribe Agent's bridge_pump_symbols."""
    svc = await GatewayService.start(_gw_cfg(tmp_path / "pump.db"), auth_fail_delay_range=(0.0, 0.01))
    cfg = AgentConfig(
        {
            "agent_id": "htsc-01",
            "provider": "htsc",
            "gateway_url": svc.bound_addresses[0],
            "auth_token": TOK1,
            "accounts": [
                {"broker_account_id": "8880001", "account_type": "STOCK"},
                {"broker_account_id": "8880002", "account_type": "CREDIT"},
            ],
            "dispatch_mode": "bridge",
            "subscribe_thread": "main",
            "gil_switch_interval_s": None,
            "io_timeout_s": 0.5,
            "bridge_pump_symbols": ["600000.SH"],
            "reconnect": {"base_s": 0.05, "cap_s": 0.2, "stable_reset_s": 1.0},
        }
    )
    be = MockQmtBackend(accounts=cfg.accounts, bridge_tick_interval_s=0.05)
    rt = AgentRuntime(cfg, be)
    be.attach_runtime(rt)
    rt.start()
    try:
        await _wait_until(lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY)
        await asyncio.sleep(0.15)
        # Pump symbol MUST still be active in backend _quote_subs AND _pump_subs, NOT leaked into quote_subs!
        assert "600000.SH" in rt._pump_subs
        assert rt.snapshot_quote_subs() == []
        assert rt._pump_subs["600000.SH"] in be._quote_subs
        _assert_risk_zero_drift(svc)
    finally:
        await _stop_agent_async(rt, be)
        await svc.stop()


@pytest.mark.e2e
async def test_e2e_opus_p1_7_split_fills_reorder_zero_amt_cross_exch_and_d7_crash(tmp_path: Path) -> None:
    """Opus P1-7: E2E coverage for split fills (fill_slices=3), reorder_deal_before_order,
    trade_amount_zero fallback, same_sysid_cross_exchange, T6 aseq_gap, and D7 crash_agent."""
    clock = FakeClock()
    svc = await GatewayService.start(
        _gw_cfg(tmp_path / "edges_p17.db", grace_ms=1000, requery_ms=200, confirm_queries=2, hb_timeout_ms=600000),
        clock=clock,
        auth_fail_delay_range=(0.0, 0.01),
    )
    ctx = CallerContext.internal("p17")
    rt, be = _start_agent(svc.bound_addresses[0], dispatch_mode="direct")
    be.set_price("600000.SH", 10.0, bid=10.0, ask=10.0)
    be.set_price("000001.SZ", 12.0, bid=12.0, ask=12.0)
    be.set_fill_slices(3)
    be.reorder_deal_before_order(True)
    be.trade_amount_zero(True)
    be.same_sysid_cross_exchange(True)
    try:
        await _wait_until(lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY)

        # Place one SH and one SZ order -> SAME broker_order_id across exchanges, 3 split fills each,
        # deal callbacks arrive BEFORE order callbacks, traded_amount=0 (price*vol fallback)!
        r_sh = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-sh", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=300, price_e4=100_000),
        )
        r_sz = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-sz", "htsc_stock_01", OrderBiz.BUY, "000001.SZ", qty=300, price_e4=120_000),
        )
        await _wait_until(
            lambda: (
                svc._app.oms.get_or_load(r_sh.order.order_uid).state is OrderState.FILLED  # type: ignore[union-attr]
                and svc._app.oms.get_or_load(r_sz.order.order_uid).state is OrderState.FILLED  # type: ignore[union-attr]
            ),
        )
        o_sh = await svc.get_order(ctx, r_sh.order.order_uid)
        o_sz = await svc.get_order(ctx, r_sz.order.order_uid)
        assert o_sh.broker_order_id == o_sz.broker_order_id  # Same sysid across SH & SZ isolated!
        assert o_sh.filled_qty == 300 and o_sh.filled_amount_e4 == 30_000_000
        assert o_sz.filled_qty == 300 and o_sz.filled_amount_e4 == 36_000_000
        _assert_risk_zero_drift(svc)

        # Turn off shared cross-exchange sysid before next SH order
        be.same_sysid_cross_exchange(False)

        # T6 aseq_gap: advance Agent aseq by +3 without emitting -> next callback triggers ASEQ_GAP + recon
        with rt.link.emit_lock:
            rt.link.aseq += 3
        r_gap = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-gap", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=300, price_e4=100_000),
        )
        await _wait_until(lambda: any(a.code == "ASEQ_GAP" for a in svc.health().recent_alerts))
        await _wait_until(lambda: svc._app.oms.get_or_load(r_gap.order.order_uid).state is OrderState.FILLED)  # type: ignore[union-attr]
        _assert_risk_zero_drift(svc)

        # D7: crash_agent (new instance_id) while a dangling order exists -> enters GRACE (not rejected by D1!)
        be.set_auto_match(False)
        from qmt_gateway.domain.broker_tag import make_tag

        next_tag = make_tag("Q", "1", clock.trading_date(), 4)
        be.lose_after_passorder(next_tag)
        r_d7 = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-d7", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
        )
        await _wait_until(
            lambda: svc._app.oms.get_or_load(r_d7.order.order_uid).state is OrderState.SUBMITTED  # type: ignore[union-attr]
        )
        # Crash & start fresh Agent instance (different instance_id -> D7!)
        await _stop_agent_async(rt, be)
        await _wait_until(lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.OFFLINE)
        rt, be = _start_agent(svc.bound_addresses[0], dispatch_mode="direct")
        await _wait_until(lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY)
        o_d7 = svc._app.oms.get_or_load(r_d7.order.order_uid)
        assert o_d7 is not None and o_d7.recon_flag == "GRACE" and o_d7.state is OrderState.SUBMITTED
        _assert_risk_zero_drift(svc)
    finally:
        await _stop_agent_async(rt, be)
        await svc.stop()


@pytest.mark.e2e
@pytest.mark.zmq
async def test_e2e_carbon_p1_5_zmq_post_auth_large_frame_no_preauth_race(tmp_path: Path) -> None:
    """Carbon P1-5: SyncZmqDealerTransport checks max_frame_bytes at recv_frame() dequeue,
    so a >64KiB post-auth RPC frame arriving right after register_ack is accepted cleanly."""
    svc = await GatewayService.start(
        _gw_cfg(tmp_path / "zmq_big.db", scheme="zmq+tcp"),
        auth_fail_delay_range=(0.0, 0.01),
    )
    rt, be = _start_agent(svc.bound_addresses[0], dispatch_mode="direct")
    try:
        await _wait_until(lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY)
        # Send a >80KiB sys.dispatch_status request over ZMQ (> PREAUTH_MAX_FRAME_BYTES=64KiB)
        big_keys = [f"Q11Y7{i:05d}X" for i in range(1900)]  # ~28KB? Make ~100KB with 1900 50-char keys
        big_keys = [f"KEY_{i:05d}_" + ("X" * 40) for i in range(1800)]  # ~95 KiB JSON payload!
        res = await svc._app.agents.call_agent("htsc-01", "sys.dispatch_status", {"keys": big_keys}, timeout_s=5.0)
        assert res["instance_id"] == rt.instance_id
        _assert_risk_zero_drift(svc)
    finally:
        await _stop_agent_async(rt, be)
        await svc.stop()
