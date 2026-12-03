"""End-to-end closed-loop tests: GatewayService <-> TCP/ZMQ <-> qmt_agent <-> MockQmtBackend."""

from __future__ import annotations

import asyncio
from datetime import datetime
from pathlib import Path
import sys
import time
import threading
from typing import Any

import pytest

import qmt_agent
from qmt_agent import AgentRuntime
from qmt_agent.config import AgentConfig
from qmt_agent.constants import (
    OP_BUY_TO_RETURN,
    OP_COLLATERAL_BUY,
    OP_COLLATERAL_SELL,
    OP_DIRECT_REPAY,
    OP_MARGIN_BUY,
    OP_RETURN_STOCK,
    OP_SELL_TO_REPAY,
    OP_SHORT_SELL,
    ORDER_TYPE_AMOUNT,
)
from qmt_agent.mock_backend import MockQmtBackend
from qmt_agent.mock_host import MockQmtHost
from tests.agent.host_harness import load_entry_strategy
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.constants import (
    E_AGENT_DEGRADED,
    E_EOD_EXPIRED,
    E_NOT_DELIVERED,
    E_PAYLOAD_TOO_LARGE,
    E_QMT_EXCEPTION,
    E_RECON_NOT_FOUND_EOD,
)
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.risk import ZERO_CONTRIB, RiskContrib, order_risk_contrib
from qmt_gateway.domain.enums import (
    AccountReadiness,
    CancelState,
    OrderBiz,
    OrderState,
    PriceType,
)
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.domain.models import CreditAsset
from qmt_gateway.errors import GatewayError
from qmt_gateway.service import GatewayService

TOK1 = "e2e_agent_htsc01_token_at_least_32_characters_01"
TOK2 = "e2e_agent_gj01_token_at_least_32_characters_0002"


async def _wait_until(pred: Any, timeout: float = 15.0, interval: float = 0.02) -> None:
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        if pred():
            return
        await asyncio.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s")


def _gw_cfg(
    db_path: Path,
    *,
    scheme: str = "tcp",
    two_agents: bool = False,
    sub_mode: str = "per_symbol",
    linger_s: float = 0.05,
    grace_ms: int = 30000,
    requery_ms: int = 5000,
    confirm_queries: int = 3,
    max_frame_bytes: int = 33554432,
    hb_interval_ms: int = 500,
    hb_timeout_ms: int = 15000,
    duplicate_probe_timeout_ms: int = 3000,
) -> Any:
    ep = f"{scheme}://127.0.0.1:0"
    allow = '["127.0.0.1"]' if scheme.startswith("zmq") else "[]"
    ag2 = f'\n  gj-01:   {{provider: gjzq, auth_token: "{TOK2}"}}' if two_agents else ""
    acc2 = (
        '\n  gj_stock_01:    {agent_id: gj-01,   broker_account_id: "8880001", account_type: STOCK}'
        if two_agents
        else ""
    )
    sources = "[htsc-01, gj-01]" if two_agents else "[htsc-01]"
    return load_config_text(
        f"""
node_id: "1"
database:
  path: "{db_path.as_posix()}"
agent_listen:
  endpoints: ["{ep}"]
  zmq_allow_ips: {allow}
  codec_preference: [json, msgpack]
  max_frame_bytes: {max_frame_bytes}
  hb_interval_ms: {hb_interval_ms}
  hb_timeout_ms: {hb_timeout_ms}
  duplicate_probe_timeout_ms: {duplicate_probe_timeout_ms}
agents:
  htsc-01: {{provider: htsc, auth_token: "{TOK1}"}}{ag2}
accounts:
  htsc_stock_01:  {{agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}}
  htsc_credit_01:
    agent_id: htsc-01
    broker_account_id: "8880002"
    account_type: CREDIT
    direct_repay_symbol: ""{acc2}
orders:
  qmt_strategy_name: QGW
  broker_tag_prefix: Q
  remark_max_len: 24
  agent_place_ttl_ms: 5000
  direct_repay_encoding: amount_float_1102
recon:
  grace_ms: {grace_ms}
  requery_ms: {requery_ms}
  confirm_queries: {confirm_queries}
risk:
  global: {{orders_per_sec: 500, burst: 500, blacklist: []}}
  accounts:
    htsc_stock_01: {{orders_per_sec: 200, burst: 200, cancels_per_sec: 200, require_position_snapshot: false}}
    htsc_credit_01: {{orders_per_sec: 200, burst: 200, cancels_per_sec: 200, require_position_snapshot: false}}
quotes:
  source_agents: {sources}
  sub_mode: {sub_mode}
  unsubscribe_linger_s: {linger_s}
"""
    )


def _start_agent(
    gw_url: str,
    *,
    agent_id: str = "htsc-01",
    provider: str = "htsc",
    token: str = TOK1,
    accounts: list[dict[str, str]] | None = None,
    dispatch_mode: str = "direct",
    subscribe_thread: str = "any",
    backend: MockQmtBackend | None = None,
    dispatch_hang_ms: int = 10000,
    max_frame_bytes: int = 33554432,
    hi_max_bytes: int = 33554432,
    backend_mode: str = "mock_backend",
) -> tuple[AgentRuntime, MockQmtBackend]:
    accts = accounts or [
        {"broker_account_id": "8880001", "account_type": "STOCK"},
        {"broker_account_id": "8880002", "account_type": "CREDIT"},
    ]
    cfg_dict: dict[str, Any] = {
        "agent_id": agent_id,
        "provider": provider,
        "gateway_url": gw_url,
        "auth_token": token,
        "accounts": accts,
        "codecs": ["json", "msgpack"],
        "dispatch_mode": dispatch_mode,
        "subscribe_thread": subscribe_thread,
        "gil_switch_interval_s": None,
        "dispatch_hang_ms": dispatch_hang_ms,
        "max_frame_bytes": max_frame_bytes,
        "hi_max_bytes": hi_max_bytes,
        "io_timeout_s": 0.5,
        "log_console_level": "OFF",
        "reconnect": {"base_s": 0.05, "cap_s": 0.3, "stable_reset_s": 2.0},
    }
    if backend_mode == "resident_on_mock_host":
        # Production shape (Issue #4): init() blocks on mock-main in the resident pump, the engine keeps matching
        # on mock-broker and trade events arrive ONLY through get_*_callback_cache (hooks never fire).
        backend_mode = "real_on_mock_host"
        cfg_dict["dispatch_mode"] = "resident"
    tick_iv = 0.01 if (dispatch_mode == "bridge" or subscribe_thread == "main") else 0.05
    if backend_mode == "real_on_mock_host":
        be = backend or MockQmtBackend(accounts=accts, bridge_tick_interval_s=tick_iv, pybind_objects=True)
        host = MockQmtHost(be)
        load_entry_strategy(host, cfg_dict)
        host.run_init(timeout_s=5.0)
        rt = getattr(sys, "_qgw_agents")[agent_id]
        rt._test_host = host
        return rt, be

    if dispatch_mode == "resident":
        # Resident runtime pumped by a test driver thread standing in for the big-QMT init() thread.
        cfg_dict["resident_blocking"] = False
        be = backend or MockQmtBackend(accounts=accts, bridge_tick_interval_s=tick_iv)
        rt = qmt_agent.boot(None, AgentConfig(cfg_dict), backend=be)
        be.attach_runtime(rt)
        driver = threading.Thread(target=rt.run_forever, name="mock-init-%s" % agent_id, daemon=True)
        driver.start()
        rt._test_driver = driver
        return rt, be

    cfg = AgentConfig(cfg_dict)
    be = backend or MockQmtBackend(accounts=accts, bridge_tick_interval_s=tick_iv)
    rt = AgentRuntime(cfg, be)
    be.attach_runtime(rt)
    rt.start()
    return rt, be


def _stop_agent(rt: AgentRuntime, be: MockQmtBackend) -> None:
    host = getattr(rt, "_test_host", None)
    if host is not None:
        try:
            host.run_stop(timeout_s=3.0)
        except Exception:
            pass
    rt.stop_sync("test_done", timeout_s=3.0)
    driver = getattr(rt, "_test_driver", None)
    if driver is not None:
        driver.join(3.0)
    reg = getattr(sys, "_qgw_agents", None)
    if isinstance(reg, dict) and reg.get(rt.config.agent_id) is rt:
        reg.pop(rt.config.agent_id, None)
    ledger = getattr(sys, "_qgw_orphan_subs", None)
    if isinstance(ledger, dict):
        ledger.pop(rt.config.agent_id, None)
    be.stop()


async def _stop_agent_async(rt: AgentRuntime, be: MockQmtBackend) -> None:
    await asyncio.to_thread(_stop_agent, rt, be)


def _assert_risk_zero_drift(svc: GatewayService) -> None:
    """Assert RiskEngine incremental accumulators equal rebuild_from_orders for every account (Opus P1-7)."""
    app = svc._app
    today = app.risk.today
    expected: dict[str, RiskContrib] = {}
    for o in app.oms.orders.values():
        cur = expected.get(o.account_id, ZERO_CONTRIB)
        expected[o.account_id] = cur + order_risk_contrib(
            o, today, count_buy_to_return_in_daily_buy=app.risk.count_buy_to_return_in_daily_buy
        )
    for acc in set(expected.keys()) | set(app.risk.state.keys()):
        assert app.risk.state.get(acc, ZERO_CONTRIB) == expected.get(acc, ZERO_CONTRIB), (
            f"risk drift on {acc}: actual={app.risk.state.get(acc)} vs rebuilt={expected.get(acc)}"
        )


@pytest.mark.e2e
@pytest.mark.parametrize("backend_mode", ["mock_backend", "real_on_mock_host", "resident_on_mock_host"])
async def test_e2e_01_stock_full_lifecycle(tmp_path: Path, backend_mode: str) -> None:
    svc = await GatewayService.start(_gw_cfg(tmp_path / f"e2e1_{backend_mode}.db"), auth_fail_delay_range=(0.0, 0.01))
    ctx = CallerContext.internal("e2e1")
    rt, be = _start_agent(svc.bound_addresses[0], dispatch_mode="direct", backend_mode=backend_mode)
    be.set_price("600000.SH", 10.20, bid=10.19, ask=10.20)
    be.set_fill_slices(2)
    try:
        await _wait_until(lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY)

        res = await svc.place_order(
            ctx,
            PlaceOrderCmd("alpha1", "cid-s1", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=1000, price_e4=102_300),
        )
        assert res.duplicate is False and res.ack_seq == 1
        uid = res.order.order_uid

        await _wait_until(lambda: svc._app.oms.get_or_load(uid).state is OrderState.FILLED)  # type: ignore[union-attr]
        final = await svc.get_order(ctx, uid)
        assert final.filled_qty == 1000
        assert final.broker_order_id is not None

        trades = await svc.query_trades(
            ctx,
            type(
                "Q",
                (),
                {
                    "account_id": "htsc_stock_01",
                    "order_uid": uid,
                    "strategy_id": None,
                    "symbol": None,
                    "trading_day": None,
                    "limit": 50,
                    "offset": 0,
                },
            )(),
        )
        assert len(trades) == 2
        assert sum(t.qty for t in trades) == 1000

        # Refresh positions from Mock -> 1000 shares of 600000.SH
        positions = await svc.get_positions(ctx, "htsc_stock_01", max_age_ms=0)
        assert any(p.symbol == "600000.SH" and p.total_qty == 1000 for p in positions)

        # Event stream strictly sequential
        events = await svc.read_events(ctx, "htsc_stock_01", after_seq=0, limit=100)
        assert [e.seq for e in events] == list(range(1, len(events) + 1))
        assert events[0].type == "ack"
        _assert_risk_zero_drift(svc)
    finally:
        await _stop_agent_async(rt, be)
        await svc.stop()


@pytest.mark.e2e
@pytest.mark.parametrize("backend_mode", ["mock_backend", "real_on_mock_host", "resident_on_mock_host"])
async def test_e2e_02_credit_all_8_businesses_and_debts(tmp_path: Path, backend_mode: str) -> None:
    svc = await GatewayService.start(_gw_cfg(tmp_path / f"e2e2_{backend_mode}.db"), auth_fail_delay_range=(0.0, 0.01))
    ctx = CallerContext.internal("e2e2")
    rt, be = _start_agent(svc.bound_addresses[0], dispatch_mode="direct", backend_mode=backend_mode)
    be.set_price("600000.SH", 10.00, bid=10.00, ask=10.00)
    be.set_position("8880002", "CREDIT", "600000.SH", 2000, 2000, 10.0)
    try:
        await _wait_until(lambda: svc._app.agents.account_state("htsc_credit_01") is AccountReadiness.READY)

        cmds = [
            PlaceOrderCmd(
                "c1", "o1", "htsc_credit_01", OrderBiz.COLLATERAL_BUY, "600000.SH", qty=200, price_e4=100_000
            ),
            PlaceOrderCmd(
                "c1", "o2", "htsc_credit_01", OrderBiz.COLLATERAL_SELL, "600000.SH", qty=100, price_e4=100_000
            ),
            PlaceOrderCmd("c1", "o3", "htsc_credit_01", OrderBiz.MARGIN_BUY, "600000.SH", qty=300, price_e4=100_000),
            PlaceOrderCmd("c1", "o4", "htsc_credit_01", OrderBiz.SHORT_SELL, "600000.SH", qty=200, price_e4=100_000),
            PlaceOrderCmd("c1", "o5", "htsc_credit_01", OrderBiz.BUY_TO_RETURN, "600000.SH", qty=100, price_e4=100_000),
            PlaceOrderCmd("c1", "o6", "htsc_credit_01", OrderBiz.RETURN_STOCK, "600000.SH", qty=100, price_e4=0),
            PlaceOrderCmd("c1", "o7", "htsc_credit_01", OrderBiz.SELL_TO_REPAY, "600000.SH", qty=100, price_e4=100_000),
            PlaceOrderCmd(
                "c1", "o8", "htsc_credit_01", OrderBiz.DIRECT_REPAY, symbol="", amount_e4=12_345_600
            ),  # 1234.56 yuan
        ]
        uids: list[int] = []
        for cmd in cmds:
            r = await svc.place_order(ctx, cmd)
            uids.append(r.order.order_uid)

        await _wait_until(
            lambda: all(svc._app.oms.get_or_load(u).state is OrderState.FILLED for u in uids),  # type: ignore[union-attr]
        )

        # Verify exact passorder opTypes & DIRECT_REPAY cent-precision float + orderType 1102
        ops = [c["op_type"] for c in be.passorder_calls]
        assert ops == [
            OP_COLLATERAL_BUY,
            OP_COLLATERAL_SELL,
            OP_MARGIN_BUY,
            OP_SHORT_SELL,
            OP_BUY_TO_RETURN,
            OP_RETURN_STOCK,
            OP_SELL_TO_REPAY,
            OP_DIRECT_REPAY,
        ]
        repay_call = be.passorder_calls[-1]
        assert repay_call["order_type"] == ORDER_TYPE_AMOUNT
        assert repay_call["price"] == 0.0
        assert repay_call["volume"] == pytest.approx(1234.56)

        # Verify credit asset & debts reflect changes
        asset = await svc.get_asset(ctx, "htsc_credit_01", max_age_ms=0)
        assert isinstance(asset, CreditAsset)
        debts = await svc.get_debts(ctx, "htsc_credit_01", max_age_ms=0)
        assert any(d.kind == "FIN" for d in debts) and any(d.kind == "SLO" for d in debts)
        # Initial FIN debt 150000 + 3000 (margin buy) - 1000 (sell to repay) - 1234.56 (direct repay) = 150765.44
        assert asset.fin_debt_e4 == 1_507_654_400
        _assert_risk_zero_drift(svc)
    finally:
        await _stop_agent_async(rt, be)
        await svc.stop()


@pytest.mark.e2e
@pytest.mark.zmq
@pytest.mark.parametrize(
    ("scheme", "mode"),
    [
        ("tcp", "direct"),
        ("tcp", "bridge"),
        ("tcp", "resident"),  # resident is TCP-only: the ZMQ transport needs a background I/O thread
        ("zmq+tcp", "direct"),
        ("zmq+tcp", "bridge"),
    ],
)
async def test_e2e_03_transport_x_dispatch_matrix(tmp_path: Path, scheme: str, mode: str) -> None:
    svc = await GatewayService.start(
        _gw_cfg(tmp_path / f"mat_{scheme.replace('+', '_')}_{mode}.db", scheme=scheme),
        auth_fail_delay_range=(0.0, 0.01),
    )
    ctx = CallerContext.internal("matrix")
    rt, be = _start_agent(svc.bound_addresses[0], dispatch_mode=mode, subscribe_thread="main")
    be.set_price("600000.SH", 10.00, bid=10.00, ask=10.00)
    try:
        await _wait_until(lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY)
        r = await svc.place_order(
            ctx,
            PlaceOrderCmd("m1", "cid-m", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
        )
        await _wait_until(lambda: svc._app.oms.get_or_load(r.order.order_uid).state is OrderState.FILLED)  # type: ignore[union-attr]
        if mode == "bridge":
            assert be.passorder_calls[0]["thread_id"] == be.main_thread_id
        if mode == "resident":
            # Zero self-created agent threads; host calls run in place on the init (driver) thread
            assert not [t.name for t in threading.enumerate() if t.name.startswith("qgw-")]
            assert be.passorder_calls[0]["thread_id"] == rt.main_thread_ident
            # Pump jitter is reported through the unchanged HbAgentDTO.gil_lag_p99_ms field
            link = svc._app.agents.current_link("htsc-01")
            assert link is not None
            await _wait_until(lambda: link.latest_hb is not None, timeout=5.0)
            assert link.latest_hb is not None and link.latest_hb.mode == "resident"
            assert isinstance(link.latest_hb.gil_lag_p99_ms, float)
            # Order RPC round trip: frame arrival wakes recv() immediately -> well below one 200ms idle tick
            rtts: list[float] = []
            for i in range(5):
                t0 = time.perf_counter()
                await link.rpc.call(
                    "place_order",
                    {
                        "broker_account_id": "8880001",
                        "account_type": "STOCK",
                        "op_type": 23,
                        "order_type": 1101,
                        "symbol": "600000.SH",
                        "pr_type": 11,
                        "price": 9.0,
                        "volume": 100,
                        "strategy_name": "QGW",
                        "broker_tag": "QLATENCY%03d" % i,
                        "quick_trade": 2,
                        "ttl_ms": 5000,
                    },
                    timeout_s=3.0,
                )
                rtts.append((time.perf_counter() - t0) * 1000.0)
            assert sorted(rtts)[len(rtts) // 2] < 20.0, f"resident order RPC RTT too high: {rtts}"
        _assert_risk_zero_drift(svc)
    finally:
        await _stop_agent_async(rt, be)
        await svc.stop()


@pytest.mark.e2e
async def test_e2e_04_05_08_multi_broker_isolation_market_orders_and_duplicate_agent(tmp_path: Path) -> None:
    svc = await GatewayService.start(
        _gw_cfg(tmp_path / "multi.db", two_agents=True),
        auth_fail_delay_range=(0.0, 0.01),
    )
    ctx = CallerContext.internal("multi")
    rt1, be1 = _start_agent(svc.bound_addresses[0], agent_id="htsc-01", provider="htsc", token=TOK1)
    rt2, be2 = _start_agent(
        svc.bound_addresses[0],
        agent_id="gj-01",
        provider="gjzq",
        token=TOK2,
        accounts=[{"broker_account_id": "8880001", "account_type": "STOCK"}],
    )
    be1.set_price("600000.SH", 10.0, bid=10.0, ask=10.0)
    be1.set_price("688001.SH", 50.0, bid=50.0, ask=50.0)
    be2.set_price("000001.SZ", 12.0, bid=12.0, ask=12.0)

    rt_dup = None
    be_dup = None
    try:
        await _wait_until(
            lambda: (
                svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY
                and svc._app.agents.account_state("gj_stock_01") is AccountReadiness.READY
            )
        )

        # T-E2E-04 & T-ACC-01 & T-ACC-05: Two brokers sharing broker_account_id "8880001" isolated completely
        r1 = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "iso-1", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
        )
        r2 = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "iso-2", "gj_stock_01", OrderBiz.BUY, "000001.SZ", qty=100, price_e4=120_000),
        )
        await _wait_until(
            lambda: (
                svc._app.oms.get_or_load(r1.order.order_uid).state is OrderState.FILLED  # type: ignore[union-attr]
                and svc._app.oms.get_or_load(r2.order.order_uid).state is OrderState.FILLED
            )  # type: ignore[union-attr]
        )
        assert be1.passorder_calls[0]["broker_account_id"] == "8880001"
        assert be2.passorder_calls[0]["broker_account_id"] == "8880001"
        assert len(be1.passorder_calls) == 1 and len(be2.passorder_calls) == 1

        # T-E2E-05: Market order prType mapping per exchange (STAR with protect price + SZ_FOK)
        r_star = await svc.place_order(
            ctx,
            PlaceOrderCmd(
                "s1",
                "mkt-sh",
                "htsc_stock_01",
                OrderBiz.BUY,
                "688001.SH",
                qty=200,
                price_type=PriceType.SH_BEST5_IOC,
                protect_price_e4=510_000,
            ),
        )
        # Feed quote into LVC for SZ_FOK reference price on whichever source agent was elected
        await svc.subscribe_quotes(ctx, ["000001.SZ"])
        tick_sz = {
            "time": 1,
            "lastPrice": 12.0,
            "askPrice": [12.0],
            "askVol": [100],
            "bidPrice": [11.9],
            "bidVol": [100],
        }
        be1.push_tick("000001.SZ", tick_sz)
        be2.push_tick("000001.SZ", tick_sz)
        await _wait_until(lambda: svc._app.quotes.get_cached_quote("000001.SZ") is not None)
        r_sz = await svc.place_order(
            ctx,
            PlaceOrderCmd(
                "s1", "mkt-sz", "gj_stock_01", OrderBiz.BUY, "000001.SZ", qty=100, price_type=PriceType.SZ_FOK
            ),
        )
        await _wait_until(
            lambda: (
                svc._app.oms.get_or_load(r_star.order.order_uid).state is OrderState.FILLED  # type: ignore[union-attr]
                and svc._app.oms.get_or_load(r_sz.order.order_uid).state is OrderState.FILLED
            )  # type: ignore[union-attr]
        )
        assert be1.passorder_calls[-1]["pr_type"] == 42 and be1.passorder_calls[-1]["price"] == 51.0
        assert be2.passorder_calls[-1]["pr_type"] == 48

        # T-E2E-08: Second live agent with identical htsc-01 config rejected stably; original untouched
        runs_before = svc._app.reconciler.runs_total.get(("register", "OK"), 0)
        orig_link = svc._app.agents.current_link("htsc-01")
        assert orig_link is not None
        rt_dup, be_dup = _start_agent(svc.bound_addresses[0], agent_id="htsc-01", provider="htsc", token=TOK1)
        await _wait_until(lambda: any(a.code == "AGENT_DUPLICATE" for a in svc.health().recent_alerts))
        await asyncio.sleep(0.2)
        assert svc._app.agents.current_link("htsc-01") is orig_link
        assert svc._app.reconciler.runs_total.get(("register", "OK"), 0) == runs_before
        _assert_risk_zero_drift(svc)
    finally:
        if rt_dup is not None and be_dup is not None:
            await _stop_agent_async(rt_dup, be_dup)
        await _stop_agent_async(rt1, be1)
        await _stop_agent_async(rt2, be2)
        await svc.stop()


@pytest.mark.e2e
@pytest.mark.parametrize("backend_mode", ["mock_backend", "real_on_mock_host"])
async def test_rec_grace_unknown_eod_deferred_cancel_and_tag_floor(tmp_path: Path, backend_mode: str) -> None:
    clock = FakeClock()
    db_path = tmp_path / f"rec_{backend_mode}.db"
    svc = await GatewayService.start(
        _gw_cfg(db_path, grace_ms=1000, requery_ms=200, confirm_queries=3, hb_timeout_ms=600000),
        clock=clock,
        auth_fail_delay_range=(0.0, 0.01),
        run_ticker=False,
    )
    ctx = CallerContext.internal("rec")
    rt, be = _start_agent(svc.bound_addresses[0], dispatch_mode="direct", backend_mode=backend_mode)
    be.set_auto_match(False)
    try:
        await _wait_until(lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY)

        # 1) T-REC-12: DEFERRED cancel before broker_order_id claimed -> auto-sent upon claim -> CANCELLED!
        be.delay("order", 120)
        r_can = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-def-can", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
        )
        c_res = await svc.cancel_order(ctx, "htsc_stock_01", order_uid=r_can.order.order_uid)
        assert c_res.cancel_state is CancelState.DEFERRED
        await _wait_until(
            lambda: svc._app.oms.get_or_load(r_can.order.order_uid).state is OrderState.CANCELLED,  # type: ignore[union-attr]
        )
        be.delay("order", 0)

        # 2) T-REC-08 & T-REC-20: lose_after_passorder -> GRACE -> <30s or <3 misses stays GRACE -> UNKNOWN -> EOD
        from qmt_gateway.domain.broker_tag import make_tag

        pred_tag = make_tag("Q", "1", clock.trading_date(), 2)
        be.lose_after_passorder(pred_tag)
        r_lost = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-lost", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
        )
        assert r_lost.order.broker_tag == pred_tag
        await _wait_until(
            lambda: svc._app.oms.get_or_load(r_lost.order.order_uid).state is OrderState.SUBMITTED  # type: ignore[union-attr]
        )
        # First manual recon -> D6 enters GRACE (grace_misses=0)
        await svc.reconcile(ctx, "htsc_stock_01")
        o_g = svc._app.oms.get_or_load(r_lost.order.order_uid)
        assert o_g is not None and o_g.recon_flag == "GRACE" and o_g.state is OrderState.SUBMITTED

        # 2 follow-up grace queries (even past deadline) -> STILL GRACE (<3 misses!)
        clock.advance(2.0)
        acct = svc._app.router.get("htsc_stock_01")
        await svc._app.reconciler.reconcile(acct, "grace")
        # T-REC-20: verify only_tags was used in T3 grace query
        assert "only_tags" in svc._app.reconciler.last_query_params[-1]["params"]
        await svc._app.reconciler.reconcile(acct, "grace")
        assert svc._app.oms.get_or_load(r_lost.order.order_uid).state is OrderState.SUBMITTED  # type: ignore[union-attr]

        # 3rd miss past deadline -> UNKNOWN!
        await svc._app.reconciler.reconcile(acct, "grace")
        assert svc._app.oms.get_or_load(r_lost.order.order_uid).state is OrderState.UNKNOWN  # type: ignore[union-attr]
        assert any(a.code == "ORDER_UNKNOWN" for a in svc.health().recent_alerts)

        # T-REC-09: UNKNOWN order resurrected if broker later reports it? Let's test EOD first -> EXPIRED
        await svc._app.reconciler.run_eod()
        o_eod = await svc.get_order(ctx, r_lost.order.order_uid)
        assert o_eod.state is OrderState.EXPIRED and o_eod.reject_code == E_RECON_NOT_FOUND_EOD

        # 3) T-REC-19: T4 EOD offline guard -> does NOT finalize when offline; next day's full recon expires it!
        r_off = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-off", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
        )
        await _wait_until(
            lambda: svc._app.oms.get_or_load(r_off.order.order_uid).state is OrderState.ACCEPTED  # type: ignore[union-attr]
        )
        await _stop_agent_async(rt, be)
        await _wait_until(lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.OFFLINE)

        await svc._app.reconciler.run_eod()
        assert (await svc.get_order(ctx, r_off.order.order_uid)).state is OrderState.ACCEPTED
        assert any(a.code == "EOD_RECON_SKIPPED_OFFLINE" for a in svc.health().recent_alerts)

        # Next trading day: agent reconnects -> full recon expires prior-day order!
        clock.set_dt(datetime(2026, 12, 3, 9, 15, 0))
        rt, be = _start_agent(svc.bound_addresses[0], dispatch_mode="direct", backend_mode=backend_mode)
        await _wait_until(lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY)
        o_prev = await svc.get_order(ctx, r_off.order.order_uid)
        assert o_prev.state is OrderState.EXPIRED and o_prev.reject_code == E_EOD_EXPIRED

        # 4) T-TAG-03: Delete DB mid-day & restart -> recon raises tag counter above broker's existing tags
        existing_tag = make_tag("Q", "1", clock.trading_date(), 50)
        be.inject_external_order("8880001", "STOCK", "600000.SH", 100, 10.0, remark=existing_tag)
        await _stop_agent_async(rt, be)
        await svc.stop()
        for ext in ("", "-wal", "-shm"):
            p = Path(str(db_path) + ext)
            if p.exists():
                p.unlink()

        svc2 = await GatewayService.start(
            _gw_cfg(db_path, hb_timeout_ms=600000),
            clock=clock,
            auth_fail_delay_range=(0.0, 0.01),
        )
        rt, be = _start_agent(svc2.bound_addresses[0], dispatch_mode="direct", backend=be, backend_mode=backend_mode)
        try:
            await _wait_until(lambda: svc2._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY)
            r_new = await svc2.place_order(
                ctx,
                PlaceOrderCmd(
                    "s1", "cid-after-wipe", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000
                ),
            )
            from qmt_gateway.domain.broker_tag import parse_tag

            pt = parse_tag(r_new.order.broker_tag, "Q", node_id="1")
            assert pt is not None and pt.counter >= 51
            _assert_risk_zero_drift(svc2)
        finally:
            await _stop_agent_async(rt, be)
            await svc2.stop()
    finally:
        await _stop_agent_async(rt, be)
        if svc._app._running:
            await svc.stop()


@pytest.mark.e2e
@pytest.mark.parametrize("backend_mode", ["mock_backend", "real_on_mock_host"])
async def test_rec_d1_d4_resurrect_remark_truncation_and_quote_failover_diffsync(
    tmp_path: Path, backend_mode: str
) -> None:
    svc = await GatewayService.start(
        _gw_cfg(tmp_path / f"failover_{backend_mode}.db", two_agents=True, linger_s=0.05),
        auth_fail_delay_range=(0.0, 0.01),
    )
    ctx = CallerContext.internal("fo")
    rt1, be1 = _start_agent(
        svc.bound_addresses[0], agent_id="htsc-01", provider="htsc", token=TOK1, backend_mode=backend_mode
    )
    rt2 = None
    be2 = None
    try:
        # Wait for primary htsc-01 READY first so it becomes active quote source before backup gj-01 joins
        await _wait_until(lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY)
        rt2, be2 = _start_agent(
            svc.bound_addresses[0],
            agent_id="gj-01",
            provider="gjzq",
            token=TOK2,
            accounts=[{"broker_account_id": "8880001", "account_type": "STOCK"}],
            backend_mode=backend_mode,
        )
        await _wait_until(lambda: svc._app.agents.account_state("gj_stock_01") is AccountReadiness.READY)

        # T-REC-02 (D1): Order committed to DB but send failed -> same-instance recon rejects E_NOT_DELIVERED
        svc._app.oms._inject_after_commit_io_error = True
        r_d1 = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-d1", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
        )
        assert len(be1.passorder_calls) == 0
        await svc.reconcile(ctx, "htsc_stock_01")
        o_d1 = await svc.get_order(ctx, r_d1.order.order_uid)
        assert o_d1.state is OrderState.REJECTED and o_d1.reject_code == E_NOT_DELIVERED

        # T-REC-05 (D4): passorder raises -> REJECTED/GATEWAY; if broker later reports it -> RESURRECTED!
        be1.passorder_raises(RuntimeError("transient error"))
        r_d4 = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-d4", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
        )
        await _wait_until(
            lambda: svc._app.oms.get_or_load(r_d4.order.order_uid).state is OrderState.REJECTED  # type: ignore[union-attr]
        )
        assert (await svc.get_order(ctx, r_d4.order.order_uid)).reject_code == E_QMT_EXCEPTION
        # Broker actually accepted it despite exception!
        be1.inject_external_order("8880001", "STOCK", "600000.SH", 100, 10.0, remark=r_d4.order.broker_tag)
        await _wait_until(
            lambda: svc._app.oms.get_or_load(r_d4.order.order_uid).state is OrderState.ACCEPTED  # type: ignore[union-attr]
        )
        assert (await svc.get_order(ctx, r_d4.order.order_uid)).recon_flag == "RESURRECTED"

        # T-QTE-02 & T-QTE-03 & T-QTE-06: Ref-counted quote sub, failover to gj-01, and diff-sync
        c_a = CallerContext.internal("subA")
        c_b = CallerContext.internal("subB")
        await svc.subscribe_quotes(c_a, ["600000.SH"])
        await svc.subscribe_quotes(c_b, ["600000.SH"])
        assert "600000.SH" in rt1.quote_subs

        be1.push_tick(
            "600000.SH",
            {"time": 100, "lastPrice": 10.50, "bidPrice": [10.49], "bidVol": [10], "askPrice": [10.50], "askVol": [10]},
        )
        await _wait_until(lambda: svc._app.quotes.get_cached_quote("600000.SH") is not None)

        # Disconnect htsc-01 -> LVC stale & failover replays subscription onto gj-01!
        await _stop_agent_async(rt1, be1)
        await _wait_until(lambda: svc._app.quotes.active_source_agent_id == "gj-01")
        await _wait_until(lambda: "600000.SH" in rt2.quote_subs)
        assert svc._app.quotes.lvc["600000.SH"].stale is True

        # Push fresh quote from gj-01 -> clears stale
        be2.push_tick(
            "600000.SH",
            {"time": 200, "lastPrice": 10.55, "bidPrice": [10.54], "bidVol": [10], "askPrice": [10.55], "askVol": [10]},
        )
        await _wait_until(lambda: svc._app.quotes.lvc["600000.SH"].stale is False)
        assert svc._app.quotes.lvc["600000.SH"].quote.last_e4 == 105_500

        # T-TAG-04: Remark truncation detected -> REMARK_TRUNCATED + DEGRADED
        be2.set_remark_max_len(8)
        r_trunc = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-trunc", "gj_stock_01", OrderBiz.BUY, "000001.SZ", qty=100, price_e4=120_000),
        )
        await _wait_until(lambda: any(a.code == "REMARK_TRUNCATED" for a in svc.health().recent_alerts))
        assert svc._app.agents.account_state("gj_stock_01") is AccountReadiness.DEGRADED
        with pytest.raises(GatewayError) as exc_deg:
            await svc.place_order(
                ctx,
                PlaceOrderCmd("s1", "cid-deg", "gj_stock_01", OrderBiz.BUY, "000001.SZ", qty=100, price_e4=120_000),
            )
        assert exc_deg.value.code == E_AGENT_DEGRADED
        assert r_trunc.order.order_uid > 0
        _assert_risk_zero_drift(svc)
    finally:
        await _stop_agent_async(rt1, be1)
        if rt2 is not None and be2 is not None:
            await _stop_agent_async(rt2, be2)
        await svc.stop()


@pytest.mark.e2e
async def test_agt_10_23_hang_degraded_and_oversized_rpc_resp(tmp_path: Path) -> None:
    svc = await GatewayService.start(
        _gw_cfg(tmp_path / "agt_edge.db", max_frame_bytes=8192, hb_interval_ms=150),
        auth_fail_delay_range=(0.0, 0.01),
    )
    ctx = CallerContext.internal("edge")
    rt, be = _start_agent(
        svc.bound_addresses[0],
        dispatch_mode="direct",
        dispatch_hang_ms=250,
        max_frame_bytes=8192,
    )
    try:
        await _wait_until(lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY)

        # T-AGT-23: Oversized rpc_resp replaced with E_PAYLOAD_TOO_LARGE
        from qmt_gateway.core.quotes import MarketDataQuery

        with pytest.raises(GatewayError) as exc_big:
            await svc.get_market_data(ctx, MarketDataQuery(symbols=["600000.SH"], period="1m", count=300))
        assert exc_big.value.code == E_PAYLOAD_TOO_LARGE

        # T-AGT-10: passorder hangs > dispatch_hang_ms -> DEGRADED -> recovers when done
        be.passorder_hang(1.8)
        r = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-hang", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
        )
        assert r.order.order_uid > 0
        await _wait_until(
            lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.DEGRADED, timeout=10.0
        )
        await _wait_until(
            lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY, timeout=10.0
        )
        _assert_risk_zero_drift(svc)
    finally:
        await _stop_agent_async(rt, be)
        await svc.stop()


@pytest.mark.e2e
async def test_e2e_07_bounded_chaos_disconnects_and_gateway_restart(tmp_path: Path) -> None:
    """Bounded chaos loop: orders + disconnects + duplicate callbacks + Gateway restart -> exact consistency."""
    db_path = tmp_path / "chaos.db"
    svc = await GatewayService.start(_gw_cfg(db_path), auth_fail_delay_range=(0.0, 0.01))
    ctx = CallerContext.internal("chaos")
    rt, be = _start_agent(svc.bound_addresses[0], dispatch_mode="direct")
    be.set_price("600000.SH", 10.0, bid=10.0, ask=10.0)
    be.duplicate("order", 0.3)
    be.duplicate("deal", 0.3)
    placed_uids: list[int] = []
    try:
        await _wait_until(lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY)

        for i in range(20):
            if i in (6, 13):
                prev_link = svc._app.agents.current_link("htsc-01")
                prev_epoch = prev_link.link_epoch if prev_link is not None else 0
                be.disconnect_link()
                await _wait_until(
                    lambda pe=prev_epoch: (
                        svc._app.agents.current_link("htsc-01") is not None
                        and svc._app.agents.current_link("htsc-01").link_epoch > pe  # type: ignore[union-attr]
                        and svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY
                    ),
                )
            r = await svc.place_order(
                ctx,
                PlaceOrderCmd("chaos", f"c-{i}", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
            )
            placed_uids.append(r.order.order_uid)
            # Idempotent retry
            r_dup = await svc.place_order(
                ctx,
                PlaceOrderCmd("chaos", f"c-{i}", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
            )
            assert r_dup.duplicate is True and r_dup.order.order_uid == r.order.order_uid
            await asyncio.sleep(0.01)

        await _wait_until(
            lambda: all(svc._app.oms.get_or_load(u).is_terminal for u in placed_uids),  # type: ignore[union-attr]
        )

        # Verify INV-6: every broker_tag invoked passorder at most once
        tags = [c["user_order_id"] for c in be.passorder_calls]
        assert len(tags) == len(set(tags))
        mock_tags = set(tags)
        assert len(mock_tags) >= 10

        # Verify Gateway terminal states match Mock broker truth 100%
        expected_states: dict[int, OrderState] = {}
        for uid in placed_uids:
            snap = await svc.get_order(ctx, uid)
            if snap.broker_tag in mock_tags:
                assert snap.state is OrderState.FILLED and snap.filled_qty == 100
            else:
                assert snap.state is OrderState.REJECTED and snap.reject_code == E_NOT_DELIVERED
            expected_states[uid] = snap.state

        _assert_risk_zero_drift(svc)
        # Stop Agent before stopping Gateway to avoid Windows dead-port reconnect delays
        await _stop_agent_async(rt, be)
        await svc.stop()
        svc2 = await GatewayService.start(_gw_cfg(db_path), auth_fail_delay_range=(0.0, 0.01))
        try:
            events = await svc2.read_events(ctx, "htsc_stock_01", after_seq=0, limit=500)
            assert [e.seq for e in events] == list(range(1, len(events) + 1))
            for uid, exp_st in expected_states.items():
                snap = await svc2.get_order(ctx, uid)
                assert snap.state is exp_st
            _assert_risk_zero_drift(svc2)
        finally:
            await svc2.stop()
    finally:
        await _stop_agent_async(rt, be)
        if svc._app._running:
            await svc.stop()
