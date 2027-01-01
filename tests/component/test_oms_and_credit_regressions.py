"""Targeted regression tests for every Stage 3A Opus & Carbon Code Review finding (P0/P1/P2)."""

from __future__ import annotations

import asyncio
from pathlib import Path
import re
import sqlite3
import time
from typing import Any

import msgspec
import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import AlertsConfig, AlertWebhookConfig, load_config_text
from qmt_gateway.constants import (
    E_IDEMPOTENCY_CONFLICT,
    E_NOT_DELIVERED,
    MSG_HB,
    MSG_ORDER_UPDATE,
    MSG_REGISTER,
    MSG_REGISTER_ACK,
    MSG_RPC_REQ,
    MSG_RPC_RESP,
)
from qmt_gateway.core.account_cache import broker_account_to_domain, broker_debt_to_domain
from qmt_gateway.core.alerts import AlertRecord
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.metrics_hub import safe_account_keys
from qmt_gateway.core.notify import OpsNotifier
from qmt_gateway.core.order_watch import AttentionView
from qmt_gateway.core.risk import ZERO_CONTRIB, RiskContrib, order_risk_contrib
from qmt_gateway.domain.accounts import AccountRef
from qmt_gateway.domain.enums import AccountReadiness, AccountType, CancelState, OrderBiz, OrderState, StateSource
from qmt_gateway.domain.mapping import PlaceOrderCmd, normalize_and_validate_order
from qmt_gateway.domain.models import CreditAsset, ObsKey
from qmt_gateway.errors import GatewayError
from qmt_gateway.protocol.codec import CODEC_JSON, decode_envelope, decode_payload_dict, encode_envelope
from qmt_gateway.protocol.dto import (
    BrokerAccountDTO,
    BrokerDebtDTO,
    BrokerOrderDTO,
    BrokerOrderErrorDTO,
    BrokerTradeDTO,
    DispatchStatusDTO,
)
from qmt_gateway.service import GatewayService
from qmt_gateway.storage.db import UnitOfWork
from qmt_gateway.transport.registry import create_client
from qmt_gateway.transport.spi import ClientTransport, Prio, TransportOptions
from tests.helpers.metrics_kit import counts, samples

TOK_A = "review_reg_token_a_must_be_at_least_32_characters"
TOK_B = "review_reg_token_b_must_be_at_least_32_characters"


async def _wait_until(pred: Any, timeout: float = 5.0, interval: float = 0.01) -> None:
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        if pred():
            return
        await asyncio.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s")


def _cfg(
    db_path: Path,
    *,
    scheme: str = "tcp",
    sub_mode: str = "per_symbol",
    max_open_orders: int = 5000,
    grace_ms: int = 1000,
    requery_ms: int = 200,
    confirm_queries: int = 2,
    unsubscribe_linger_s: int = 1,
) -> Any:
    ep = f"{scheme}://127.0.0.1:0"
    return load_config_text(
        f"""
node_id: "1"
timezone: Asia/Shanghai
database:
  path: "{db_path.as_posix()}"
agent_listen:
  endpoints: ["{ep}"]
  hb_interval_ms: 1000
  hb_timeout_ms: 5000
  auth_timeout_ms: 2000
agents:
  htsc-01: {{provider: htsc, auth_token: "{TOK_A}"}}
  gj-01:   {{provider: gjzq, auth_token: "{TOK_B}"}}
accounts:
  htsc_stock_01:  {{agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}}
  htsc_credit_01: {{agent_id: htsc-01, broker_account_id: "8880002", account_type: CREDIT}}
  gj_stock_01:    {{agent_id: gj-01,   broker_account_id: "8880001", account_type: STOCK}}
recon:
  grace_ms: {grace_ms}
  requery_ms: {requery_ms}
  confirm_queries: {confirm_queries}
risk:
  global: {{orders_per_sec: 5000, burst: 5000}}
  accounts:
    htsc_stock_01:  {{orders_per_sec: 5000, burst: 5000, max_open_orders: {max_open_orders}}}
    htsc_credit_01: {{orders_per_sec: 5000, burst: 5000, max_open_orders: {max_open_orders}}}
    gj_stock_01:    {{orders_per_sec: 5000, burst: 5000, max_open_orders: {max_open_orders}}}
quotes:
  sub_mode: {sub_mode}
  source_agents: [htsc-01, gj-01]
  unsubscribe_linger_s: {unsubscribe_linger_s}
"""
    )


def _assert_risk_zero_drift(svc: GatewayService) -> None:
    """Assert RiskEngine incremental accumulators match pure rebuild_from_orders for every account."""
    app = svc._app
    today = app.risk.today
    expected: dict[str, RiskContrib] = {}
    for o in app.oms.orders.values():
        cur = expected.get(o.account_id, ZERO_CONTRIB)
        expected[o.account_id] = cur + order_risk_contrib(
            o, today, count_buy_to_return_in_daily_buy=app.risk.count_buy_to_return_in_daily_buy
        )
    all_accs = set(expected.keys()) | set(app.risk.state.keys())
    for acc in all_accs:
        assert app.risk.state.get(acc, ZERO_CONTRIB) == expected.get(acc, ZERO_CONTRIB), (
            f"Risk accumulator drift on {acc}: "
            f"actual={app.risk.state.get(acc)} vs rebuilt={expected.get(acc)}"
        )


def _reg_payload(
    agent_id: str,
    provider: str,
    token: str,
    accounts: list[dict[str, str]],
    instance_id: str = "inst-1",
) -> dict[str, Any]:
    return {
        "agent_id": agent_id,
        "provider": provider,
        "instance_id": instance_id,
        "auth_token": token,
        "accounts": accounts,
        "codecs": ["json"],
        "agent_version": "1.0.0",
        "py_version": "3.6.8",
        "dispatch_mode": "resident",
        "caps": [],
        "missing_api": [],
        "aseq_head": 0,
        "retx_low_aseq": 0,
        "retx_overflow": False,
        "active_quote_subs": [],
        "whole_quote_active": False,
        "boot_us": 1764630000000000,
        "host": "test-host",
    }


def _hb_payload(**kw: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "aseq_head": 0,
        "retx_len": 0,
        "retx_overflow": False,
        "disp_q": 0,
        "disp_busy_ms": 0,
        "gil_lag_p99_ms": 0.0,
        "last_cb_us": 0,
        "mode": "resident",
        "degraded": False,
    }
    base.update(kw)
    return base


class _MiniClient:
    def __init__(self, url: str) -> None:
        self.rx: asyncio.Queue[tuple[Any, str]] = asyncio.Queue()
        self.disconnected = asyncio.Event()
        self.rpc_reqs: list[tuple[int, str, dict[str, Any]]] = []
        self.cli: ClientTransport = create_client(url, TransportOptions(), self)

    async def connect(self) -> None:
        await self.cli.connect(2.0)

    def on_frame(self, frame: bytes) -> None:
        env, c = decode_envelope(frame)
        if env.t == MSG_RPC_REQ and env.id is not None and env.m is not None:
            p = decode_payload_dict(env.p, c)
            self.rpc_reqs.append((env.id, env.m, p))
            if env.m == "sys.ping":
                self.send(t=MSG_RPC_RESP, id=env.id, p={"pong": True})
            elif env.m == "query_orders":
                self.send(t=MSG_RPC_RESP, id=env.id, p={"orders": [], "count": 0, "total_seen": 0, "aseq_at": 0})
            elif env.m == "query_trades":
                self.send(t=MSG_RPC_RESP, id=env.id, p={"trades": [], "count": 0, "total_seen": 0, "aseq_at": 0})
            elif env.m == "query_positions":
                self.send(t=MSG_RPC_RESP, id=env.id, p={"positions": [], "aseq_at": 0})
            elif env.m == "query_account":
                self.send(
                    t=MSG_RPC_RESP,
                    id=env.id,
                    p={
                        "account": {
                            "broker_account_id": p["broker_account_id"],
                            "account_type": p["account_type"],
                        },
                        "aseq_at": 0,
                    },
                )
            elif env.m == "place_order":
                self.send(
                    t=MSG_RPC_RESP,
                    id=env.id,
                    p={"dispatched": True, "broker_tag": p["broker_tag"], "aseq_at": 0},
                )
            elif env.m == "cancel_order":
                self.send(t=MSG_RPC_RESP, id=env.id, p={"accepted": True, "aseq_at": 0})
            elif env.m in ("subscribe_quote", "unsubscribe_quote", "subscribe_whole_quote"):
                self.send(t=MSG_RPC_RESP, id=env.id, p={"aseq_at": 0})
        self.rx.put_nowait((env, c))

    def on_disconnect(self, reason: str) -> None:
        self.disconnected.set()

    def send(
        self,
        *,
        t: str,
        p: Any = None,
        id: int | None = None,
        aseq: int | None = None,
    ) -> None:
        raw = encode_envelope(t=t, ts_us=1764633600000000, codec=CODEC_JSON, id=id, aseq=aseq, p=p)
        self.cli.send(raw, prio=Prio.HI)

    def send_raw(self, raw: bytes) -> None:
        self.cli.send(raw, prio=Prio.HI)

    async def recv_type(self, expected_t: str, timeout: float = 2.0) -> tuple[Any, str]:
        deadline = asyncio.get_running_loop().time() + timeout
        while True:
            rem = max(0.01, deadline - asyncio.get_running_loop().time())
            env, c = await asyncio.wait_for(self.rx.get(), timeout=rem)
            if env.t == expected_t:
                return env, c

    def close(self) -> None:
        self.cli.close("test_done")


async def _connect_ready_agent(
    svc: GatewayService,
    agent_id: str = "htsc-01",
    provider: str = "htsc",
    token: str = TOK_A,
    accounts: list[dict[str, str]] | None = None,
) -> _MiniClient:
    accts = (
        accounts
        if accounts is not None
        else [
            {"broker_account_id": "8880001", "account_type": "STOCK"},
            {"broker_account_id": "8880002", "account_type": "CREDIT"},
        ]
    )
    cli = _MiniClient(svc.bound_addresses[0])
    await cli.connect()
    cli.send(t=MSG_REGISTER, id=1, p=_reg_payload(agent_id, provider, token, accts))
    await cli.recv_type(MSG_REGISTER_ACK, timeout=5.0)
    logical = [a.account_id for a in svc._app.router.accounts_for_agent(agent_id)]
    await _wait_until(lambda: all(svc._app.agents.account_state(a) is AccountReadiness.READY for a in logical))
    return cli


async def test_opus_p0_1_same_uow_multi_trades_overlay_optimistic_lock_and_closing_uow(tmp_path: Path) -> None:
    """Opus P0-1: multiple trades/mutations to the same order in ONE UoW accumulate cleanly,
    produce monotonic versions, zero risk drift, and enforce optimistic lock version checks."""
    clock = FakeClock()
    svc = await GatewayService.start(
        _cfg(tmp_path / "p01.db"), clock=clock, auth_fail_delay_range=(0.0, 0.01), run_ticker=False
    )
    ctx = CallerContext.internal("p01")
    cli = await _connect_ready_agent(svc)
    try:
        app = svc._app
        acct = app.router.get("htsc_stock_01")
        r = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-multi", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=300, price_e4=100_000),
        )
        uid = r.order.order_uid
        tag = r.order.broker_tag
        await _wait_until(lambda: app.oms.get_or_load(uid).state is OrderState.SUBMITTED)  # type: ignore[union-attr]

        # Same UoW: trade T1 claims sysid via broker_tag (qty=100), trade T2 matches via overlay by_broker
        # WITHOUT remark (qty=100) -> both MUST accumulate to filled_qty=200, distinct versions, zero risk drift!
        t1 = BrokerTradeDTO(
            broker_account_id="8880001",
            account_type="STOCK",
            trade_id="T1",
            order_sys_id="SYS_MULTI",
            exchange="SH",
            instrument="600000",
            symbol="600000.SH",
            price=10.0,
            volume=100,
            amount=1000.0,
            remark=tag,
            trade_date=clock.trading_day(),
        )
        t2 = BrokerTradeDTO(
            broker_account_id="8880001",
            account_type="STOCK",
            trade_id="T2",
            order_sys_id="SYS_MULTI",
            exchange="SH",
            instrument="600000",
            symbol="600000.SH",
            price=10.0,
            volume=100,
            amount=1000.0,
            remark=None,
            trade_date=clock.trading_day(),
        )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_trade(uow, acct, t1, "RECON")
            app.oms.ingest_trade(uow, acct, t2, "RECON")

        o_mem = app.oms.get_or_load(uid)
        o_db = app.repo.get_order(uid)
        assert o_mem is not None and o_db is not None
        assert o_mem.filled_qty == 200 and o_db.filled_qty == 200
        assert o_db.trade_qty_sum == 200
        assert o_mem.broker_order_id == "SYS_MULTI"
        assert o_mem.version == o_db.version

        # Verify order_update events have strictly increasing versions and filled_qty 100 -> 200
        evs = app.bus.read_events(ctx, "htsc_stock_01", 0)
        ou_evs = [e for e in evs if e.type == "order_update" and e.order_uid == uid]
        versions = [e.payload.version for e in ou_evs]  # type: ignore[union-attr]
        assert versions == sorted(set(versions))
        filled_seq = [e.payload.filled_qty for e in ou_evs[-2:]]  # type: ignore[union-attr]
        assert filled_seq == [100, 200]
        _assert_risk_zero_drift(svc)

        # Verify repos.update_order optimistic lock rejects stale expected_version and rolls back!
        stale_clone = o_mem.evolve()
        stale_clone.version = o_mem.version + 1
        with pytest.raises(RuntimeError, match="optimistic concurrency"):
            with UnitOfWork(app.db) as uow:
                app.repo.update_order(uow, stale_clone, expected_version=o_mem.version - 1)

        # Verify closing UoW: D1 rejects dangling order, then _eod_finalize in SAME UoW must NOT double-expire it!
        r2 = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-d1-eod", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
        )
        await _wait_until(
            lambda: app.oms.get_or_load(r2.order.order_uid).state is OrderState.SUBMITTED  # type: ignore[union-attr]
        )
        link = app.agents.current_link("htsc-01")
        assert link is not None
        o2 = app.oms.get_or_load(r2.order.order_uid)
        assert o2 is not None
        js = DispatchStatusDTO(instance_id=link.instance_id, evicted=0, boot_us=0, entries={})
        with UnitOfWork(app.db) as uow:
            app.reconciler._decide_dangling(uow, acct, o2, js, link, ObsKey(link.instance_gen, 0, 99))
            app.reconciler._eod_finalize(uow, acct, clock.trading_day())
        o2_final = app.oms.get_or_load(r2.order.order_uid)
        assert o2_final is not None
        assert o2_final.state is OrderState.REJECTED and o2_final.reject_code == E_NOT_DELIVERED
        _assert_risk_zero_drift(svc)
    finally:
        cli.close()
        await svc.stop()


async def test_opus_p0_4_trade_first_sysid_claim_links_orphan_and_flushes_deferred_cancel(tmp_path: Path) -> None:
    """Opus P0-4: when sysid is first claimed via ingest_trade, prior ORPHAN trades MUST link
    and DEFERRED cancel MUST be dispatched to agent immediately."""
    clock = FakeClock()
    svc = await GatewayService.start(
        _cfg(tmp_path / "p04.db"), clock=clock, auth_fail_delay_range=(0.0, 0.01), run_ticker=False
    )
    ctx = CallerContext.internal("p04")
    cli = await _connect_ready_agent(svc)
    try:
        app = svc._app
        acct = app.router.get("htsc_stock_01")
        r = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-p04", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=300, price_e4=100_000),
        )
        uid = r.order.order_uid
        tag = r.order.broker_tag
        await _wait_until(lambda: app.oms.get_or_load(uid).state is OrderState.SUBMITTED)  # type: ignore[union-attr]

        # Cancel before sysid arrives -> DEFERRED
        cr = await svc.cancel_order(ctx, "htsc_stock_01", order_uid=uid)
        assert cr.cancel_state is CancelState.DEFERRED
        cancels_before = [req for req in cli.rpc_reqs if req[1] == "cancel_order"]
        assert len(cancels_before) == 0

        # 1) Orphan trade TA (no remark, sysid="SYS_CLAIM") arrives first
        ta = BrokerTradeDTO(
            broker_account_id="8880001",
            account_type="STOCK",
            trade_id="TA",
            order_sys_id="SYS_CLAIM",
            exchange="SH",
            instrument="600000",
            symbol="600000.SH",
            price=10.0,
            volume=50,
            amount=500.0,
            remark=None,
            trade_date=clock.trading_day(),
        )
        # 2) Trade TB (with remark=tag, sysid="SYS_CLAIM") arrives and CLAIMS broker_order_id via trade path!
        tb = BrokerTradeDTO(
            broker_account_id="8880001",
            account_type="STOCK",
            trade_id="TB",
            order_sys_id="SYS_CLAIM",
            exchange="SH",
            instrument="600000",
            symbol="600000.SH",
            price=10.0,
            volume=100,
            amount=1000.0,
            remark=tag,
            trade_date=clock.trading_day(),
        )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_trade(uow, acct, ta, "CALLBACK")
            app.oms.ingest_trade(uow, acct, tb, "CALLBACK")

        await _wait_until(lambda: any(req[1] == "cancel_order" for req in cli.rpc_reqs))
        o_now = app.oms.get_or_load(uid)
        assert o_now is not None
        assert o_now.broker_order_id == "SYS_CLAIM"
        assert o_now.filled_qty == 150
        # Orphan count must be 0 — TA was linked in same UoW!
        assert app.repo.count_orphan_trades("htsc_stock_01", clock.trading_day()) == 0
        # DEFERRED cancel MUST have been flushed to agent!
        cancels_after = [req for req in cli.rpc_reqs if req[1] == "cancel_order"]
        assert len(cancels_after) == 1
        assert cancels_after[0][2]["broker_order_id"] == "SYS_CLAIM"
        _assert_risk_zero_drift(svc)
    finally:
        cli.close()
        await svc.stop()


async def test_opus_p1_1_order_error_guard(tmp_path: Path) -> None:
    """Opus P1-1: order_error only rejects SUBMITTING/SUBMITTED/UNKNOWN without sysid/fills;
    ACCEPTED/PARTIALLY_FILLED/CANCEL_PENDING are protected and emit ORDER_ERROR_IGNORED."""
    clock = FakeClock()
    svc = await GatewayService.start(
        _cfg(tmp_path / "p11.db"), clock=clock, auth_fail_delay_range=(0.0, 0.01), run_ticker=False
    )
    ctx = CallerContext.internal("p11")
    cli = await _connect_ready_agent(svc)
    try:
        app = svc._app
        acct = app.router.get("htsc_stock_01")

        # Order 1: SUBMITTED with no sysid, filled=0 -> order_error transitions to REJECTED/BROKER
        r1 = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-oe1", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
        )
        await _wait_until(
            lambda: app.oms.get_or_load(r1.order.order_uid).state is OrderState.SUBMITTED  # type: ignore[union-attr]
        )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order_error(
                uow, acct, BrokerOrderErrorDTO(err_msg="rejected pre-broker", raw={}, remark=r1.order.broker_tag)
            )
        o1 = app.oms.get_or_load(r1.order.order_uid)
        assert o1 is not None and o1.state is OrderState.REJECTED and o1.state_source is StateSource.BROKER

        # Order 2: PARTIALLY_FILLED (100/300 with sysid) -> order_error MUST BE IGNORED!
        r2 = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-oe2", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=300, price_e4=100_000),
        )
        await _wait_until(
            lambda: app.oms.get_or_load(r2.order.order_uid).state is OrderState.SUBMITTED  # type: ignore[union-attr]
        )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="8880001",
                    account_type="STOCK",
                    order_sys_id="SYS_OE2",
                    exchange="SH",
                    symbol="600000.SH",
                    status=55,
                    volume=300,
                    traded_volume=100,
                    traded_price=10.0,
                    remark=r2.order.broker_tag,
                    insert_date=clock.trading_day(),
                ),
                ObsKey(1, 1, 0),
                "CALLBACK",
            )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order_error(
                uow,
                acct,
                BrokerOrderErrorDTO(err_msg="spurious cancel err", raw={"x": 1}, remark=r2.order.broker_tag),
            )
        o2 = app.oms.get_or_load(r2.order.order_uid)
        assert o2 is not None and o2.state is OrderState.PARTIALLY_FILLED and o2.filled_qty == 100
        assert any(a.code == "ORDER_ERROR_IGNORED" for a in svc.health().recent_alerts)
        _assert_risk_zero_drift(svc)
    finally:
        cli.close()
        await svc.stop()


@pytest.mark.parametrize("scheme", ["tcp"])
async def test_opus_p0_3_and_carbon_p0_1_frame_isolation(tmp_path: Path, scheme: str) -> None:
    """Opus P0-3 + Carbon P0-1: bad active frame closes only the offending peer;
    DB COMMIT failure (SAFE_MODE) keeps link alive, does NOT advance ingest_last, and avoids reconnect storm."""
    clock = FakeClock()
    svc = await GatewayService.start(
        _cfg(tmp_path / f"p03_{scheme}.db", scheme=scheme),
        clock=clock,
        auth_fail_delay_range=(0.0, 0.01),
        run_ticker=False,
    )
    cli_a = await _connect_ready_agent(svc, "htsc-01", "htsc", TOK_A)
    cli_b = await _connect_ready_agent(
        svc,
        "gj-01",
        "gjzq",
        TOK_B,
        accounts=[{"broker_account_id": "8880001", "account_type": "STOCK"}],
    )
    try:
        app = svc._app

        # 1) cli_a sends a malformed quote (missing required 'p'); cli_b still handles RPCs and frames.
        cli_a.send_raw(b'{"v":1,"t":"quote","ts_us":2}')
        await _wait_until(
            lambda: (
                app.agents.current_link("htsc-01") is None
                and any(a.code == "BAD_FRAME" for a in svc.health().recent_alerts)
            )
        )
        # cli_b MUST still be completely healthy!
        pong = await app.agents.call_agent("gj-01", "sys.ping", {}, timeout_s=5.0)
        assert pong["pong"] is True

        # 2) Inject DB COMMIT failure on reliable order_update from cli_b -> SAFE_MODE entered,
        #    link stays connected (cancel/query still work), ingest_last NOT advanced, INGEST_FAILED alert!
        link_b = app.agents.current_link("gj-01")
        assert link_b is not None and link_b.ingest_last == 0
        assert link_b.session.remote_ip == "127.0.0.1"
        app.db._inject_commit_error = sqlite3.OperationalError("simulated disk full")
        cli_b.send(
            t=MSG_ORDER_UPDATE,
            aseq=1,
            p={
                "broker_account_id": "8880001",
                "account_type": "STOCK",
                "order_sys_id": "S_DB_FAIL",
                "exchange": "SH",
                "symbol": "600000.SH",
                "status": 50,
            },
        )
        await _wait_until(
            lambda: app.db.safe_mode is True and any(a.code == "INGEST_FAILED" for a in svc.health().recent_alerts)
        )
        assert app.agents.current_link("gj-01") is link_b  # Link NOT dropped!
        assert link_b.ingest_last == 0  # ingest_last NOT advanced!
        # RPC on cli_b still succeeds while in SAFE_MODE!
        pong2 = await app.agents.call_agent("gj-01", "sys.ping", {}, timeout_s=5.0)
        assert pong2["pong"] is True
    finally:
        cli_a.close()
        cli_b.close()
        await svc.stop()


async def test_fixes_cancel_idem_external_trades_debt_kind_nontrade_risk_preauth_and_ring(tmp_path: Path) -> None:
    """Regression coverage for Carbon P2-1/P2-2 and Opus P2-2/P2-3/P2-5/P2-9/P2-10/P2-11/P2-14."""
    clock = FakeClock()
    svc = await GatewayService.start(
        _cfg(tmp_path / "p2.db", max_open_orders=1),
        clock=clock,
        auth_fail_delay_range=(0.0, 0.01),
        run_ticker=False,
    )
    ctx = CallerContext.internal("p2")
    cli = await _connect_ready_agent(svc)
    cli_bad = None
    try:
        app = svc._app
        acct_s = app.router.get("htsc_stock_01")
        acct_c = app.router.get("htsc_credit_01")

        # Carbon P2-2: cross-order client_cancel_id reuse raises E_IDEMPOTENCY_CONFLICT
        r1 = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-x1", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
        )
        r2 = await svc.place_order(
            ctx,
            PlaceOrderCmd(
                "s1", "cid-x2", "htsc_credit_01", OrderBiz.COLLATERAL_BUY, "600000.SH", qty=100, price_e4=100_000
            ),
        )
        await _wait_until(
            lambda: (
                app.oms.get_or_load(r1.order.order_uid).state is OrderState.SUBMITTED  # type: ignore[union-attr]
                and app.oms.get_or_load(r2.order.order_uid).state is OrderState.SUBMITTED
            )  # type: ignore[union-attr]
        )
        await svc.cancel_order(ctx, "htsc_stock_01", order_uid=r1.order.order_uid, client_cancel_id="cc-dup")
        with pytest.raises(GatewayError) as exc_cc:
            await svc.cancel_order(ctx, "htsc_credit_01", order_uid=r2.order.order_uid, client_cancel_id="cc-dup")
        assert exc_cc.value.code == E_IDEMPOTENCY_CONFLICT

        # Opus P2-11 (PM ruling): NON_TRADE (DIRECT_REPAY / RETURN_STOCK) exempts max_open_orders=1!
        assert app.risk.get_contrib("htsc_credit_01").open_orders == 1
        norm_repay = normalize_and_validate_order(
            acct_c,
            PlaceOrderCmd("s1", "cid-rep", "htsc_credit_01", OrderBiz.DIRECT_REPAY, "", amount_e4=10_000_000),
            app.oms.policy,
        )
        assert app.risk.check(acct_c, norm_repay).ok is True

        # Opus P2-10: debt compact_type {1, 49, "1"} -> SLO, {0, 48, "0"} -> FIN, unknown -> UNKNOWN_DEBT_KIND
        assert broker_debt_to_domain(BrokerDebtDTO(compact_type=1)).kind == "SLO"
        assert broker_debt_to_domain(BrokerDebtDTO(compact_type=49)).kind == "SLO"
        assert broker_debt_to_domain(BrokerDebtDTO(compact_type=0)).kind == "FIN"
        assert broker_debt_to_domain(BrokerDebtDTO(compact_type=48)).kind == "FIN"
        unk_debt = broker_debt_to_domain(BrokerDebtDTO(compact_type=99), alerts=app.alerts, account_id="htsc_credit_01")
        assert unk_debt.kind == "FIN"
        assert any(a.code == "UNKNOWN_DEBT_KIND" for a in svc.health().recent_alerts)

        # Opus P2-9: external order -> trade stored as EXTERNAL (not ORPHAN), and earlier ORPHAN reclassified!
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_trade(
                uow,
                acct_s,
                BrokerTradeDTO(
                    broker_account_id="8880001",
                    account_type="STOCK",
                    trade_id="T_EXT1",
                    order_sys_id="EXT_SYS1",
                    exchange="SH",
                    symbol="600519.SH",
                    price=1500.0,
                    volume=100,
                    trade_date=clock.trading_day(),
                ),
                "RECON",
            )
            app.oms.ingest_order(
                uow,
                acct_s,
                BrokerOrderDTO(
                    broker_account_id="8880001",
                    account_type="STOCK",
                    order_sys_id="EXT_SYS1",
                    exchange="SH",
                    symbol="600519.SH",
                    status=56,
                    volume=100,
                    traded_volume=100,
                    remark="Q",  # Opus P2-3: short unrelated remark "Q" must NOT trigger REMARK_TRUNCATED!
                    insert_date=clock.trading_day(),
                ),
                ObsKey(1, 2, 0),
                "RECON",
            )
        assert app.repo.count_orphan_trades("htsc_stock_01", clock.trading_day()) == 0
        assert not any(a.code == "REMARK_TRUNCATED" for a in svc.health().recent_alerts)
        assert app.agents.account_state("htsc_stock_01") is AccountReadiness.READY

        # Opus P2-2: EventBus.read_range falls back to SQLite when ring has a seq hole
        ring = app.bus.ring["htsc_stock_01"]
        assert len(ring) >= 2
        ev_first = ring[0]
        ev_last = ring[-1]
        if ev_last.seq > ev_first.seq:
            # Simulate a missing middle entry in ring (e.g. skipped after_commit_state hook)
            ring.clear()
            ring.append(ev_first)
            if ev_last.seq - ev_first.seq >= 2:
                ring.append(ev_last)
                got = app.bus.read_range("htsc_stock_01", ev_first.seq, ev_last.seq)
                assert [e.seq for e in got] == list(range(ev_first.seq, ev_last.seq + 1))

        # Opus P2-5: HB retx_overflow=True triggers T6 reconciliation
        recon_triggers: list[tuple[str, str]] = []
        orig_need = app.agents._on_need_recon
        app.agents._on_need_recon = lambda aid, trig: recon_triggers.append((aid, trig))
        try:
            cli.send(t=MSG_HB, p=_hb_payload(retx_overflow=True))
            await _wait_until(lambda: ("htsc-01", "retx_overflow") in recon_triggers)
        finally:
            app.agents._on_need_recon = orig_need

        # Opus P2-14 / Carbon P2-1: DB error inside _handle_register cleans up _preauth & closes session
        app.db._inject_commit_error = sqlite3.OperationalError("reg commit fail")
        cli_bad = _MiniClient(svc.bound_addresses[0])
        await cli_bad.connect()
        cli_bad.send(
            t=MSG_REGISTER,
            id=1,
            p=_reg_payload(
                "gj-01",
                "gjzq",
                TOK_B,
                [{"broker_account_id": "8880001", "account_type": "STOCK"}],
            ),
        )
        await asyncio.wait_for(cli_bad.disconnected.wait(), timeout=5.0)
        assert len(app.agents._preauth) == 0
    finally:
        if cli_bad is not None:
            cli_bad.close()
        cli.close()
        await svc.stop()


class _MetricsEnv:
    """A started gateway with a ready Agent and short ways to place orders and report them back."""

    def __init__(self, svc: GatewayService, clock: FakeClock) -> None:
        self.svc, self.app, self.clock = svc, svc._app, clock
        self.reg = svc.telemetry.registry
        self.ctx = CallerContext.internal("metrics")
        self.acct = self.app.router.get("htsc_stock_01")
        self.seq = 0
        self.raised: list[AlertRecord] = []
        self.seen_alerts = 0
        self.app.alerts.add_hook(self.raised.append)

    async def place(self, cid: str, strategy: str = "s1") -> Any:
        res = await self.svc.place_order(
            self.ctx,
            PlaceOrderCmd(strategy, cid, "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
        )
        uid = res.order.order_uid
        await _wait_until(lambda: self.app.oms.orders[uid].state is OrderState.SUBMITTED)
        return res.order

    def report(
        self,
        order: Any,
        status: int,
        *,
        source: str = "CALLBACK",
        trigger: str | None = None,
        sysid: str | None = None,
    ) -> None:
        self.seq += 1
        dto = BrokerOrderDTO(
            broker_account_id="8880001",
            account_type="STOCK",
            order_sys_id=f"SYS{order.order_uid}" if sysid is None else sysid,
            exchange="SH",
            symbol="600000.SH",
            status=status,
            volume=100,
            traded_volume=0,
            remark=order.broker_tag,
            insert_date=self.clock.trading_day(),
        )
        with UnitOfWork(self.app.db) as uow:
            self.app.oms.ingest_order(
                uow, self.acct, dto, ObsKey(1, self.seq, 0), source, recon_trigger=trigger
            )

    def lose(self, order: Any, *, end_of_day: bool = False) -> None:
        """The last query after the grace period finds nothing; optionally the same commit then ends the day."""
        oms, recon, now_us = self.app.oms, self.app.reconciler, self.clock.now_us()
        old = oms.orders[order.order_uid]
        new = old.evolve()
        new.recon_flag, new.grace_misses, new.grace_deadline_us = "GRACE", 99, now_us
        new.grace_enter_gen, new.grace_enter_aseq = 0, 0
        new.version = old.version + 1
        with UnitOfWork(self.app.db) as uow:
            oms._commit_order_change(uow, old, new)
        link = self.app.agents.current_link("htsc-01")
        with UnitOfWork(self.app.db) as uow:
            recon._advance_grace(uow, self.acct, None, link, ObsKey(1, 10_000, 0), trigger="grace")
            if end_of_day:
                lost = oms.reload_in_uow(uow, order.order_uid)
                assert lost is not None and lost.state is OrderState.UNKNOWN
                recon._expire_order_eod(uow, lost, now_us)

    def alerts(self, code: str) -> list[AlertRecord]:
        """Alerts since the last call."""
        new, self.seen_alerts = self.raised[self.seen_alerts :], len(self.raised)
        return [r for r in new if r.code == code]

    def trade(self, remark: str | None, trade_id: str, sysid: str) -> BrokerTradeDTO:
        return BrokerTradeDTO(
            broker_account_id="8880001",
            account_type="STOCK",
            trade_id=trade_id,
            order_sys_id=sysid,
            exchange="SH",
            instrument="600000",
            symbol="600000.SH",
            price=10.0,
            volume=100,
            amount=1000.0,
            remark=remark,
            trade_date=self.clock.trading_day(),
        )


async def _metrics_env(path: Path, **cfg: Any) -> tuple[_MetricsEnv, _MiniClient]:
    clock = FakeClock()
    svc = await GatewayService.start(
        _cfg(path, **cfg), clock=clock, auth_fail_delay_range=(0.0, 0.01), run_ticker=False
    )
    return _MetricsEnv(svc, clock), await _connect_ready_agent(svc)


ST = ("htsc_stock_01", "strategy")


async def test_submit_metrics_tell_refused_rejected_and_duplicate_orders_apart(tmp_path: Path) -> None:
    env, cli = await _metrics_env(tmp_path / "submit.db", max_open_orders=2)
    try:
        await env.place("c1")
        await env.place("c1")
        await env.place("c2", strategy="wb_probe")
        over_limit = PlaceOrderCmd("s1", "c3", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000)
        assert (await env.svc.place_order(env.ctx, over_limit)).order.state is OrderState.REJECTED
        env.app.agents.set_account_state("htsc_stock_01", AccountReadiness.DEGRADED)
        with pytest.raises(GatewayError):
            await env.place("c4")
        assert counts(env.reg, "order_submit_total") == {
            ("strategy", "ok", "OK"): 1,
            ("strategy", "dup", "DUPLICATE"): 1,
            ("diag", "ok", "OK"): 1,
            ("strategy", "rejected", "E_RISK_OPEN_ORDERS"): 1,
            ("strategy", "refused", "E_AGENT_DEGRADED"): 1,
        }
        assert samples(env.reg, "order_local_latency_us") == {("strategy",): 1, ("diag",): 1}
        assert counts(env.reg, "order_final_total") == {("strategy", "REJECTED", "GATEWAY"): 1}
    finally:
        cli.close()
        await env.svc.stop()


async def test_broker_ack_latency_covers_only_live_callbacks_of_accepted_orders(tmp_path: Path) -> None:
    env, cli = await _metrics_env(tmp_path / "ack.db")
    try:
        acked, repaired, rejected, restored = [await env.place(f"c{i}") for i in range(4)]
        env.clock.advance(0.2)
        env.report(acked, 50)
        assert samples(env.reg, "order_broker_ack_latency_us") == {ST: 1}
        (hist,) = [h for h in env.svc.telemetry.window_view().histograms if h.name == "order_broker_ack_latency_us"]
        assert hist.sum_us == 200_000

        env.report(repaired, 50, source="RECON", trigger="periodic")
        env.report(rejected, 57)
        env.app.oms.metrics.place_marks.clear()  # as after a restart
        env.report(restored, 50)
        assert samples(env.reg, "order_broker_ack_latency_us") == {ST: 1}
        assert counts(env.reg, "recon_repair_total") == {(*ST, "periodic", "order"): 1}
        assert counts(env.reg, "order_final_total") == {("strategy", "REJECTED", "BROKER"): 1}
        assert env.app.oms.metrics.place_marks == {}
    finally:
        cli.close()
        await env.svc.stop()


async def test_recon_repairs_count_only_committed_changes_of_our_orders(tmp_path: Path) -> None:
    env, cli = await _metrics_env(tmp_path / "repair.db")
    oms, db = env.app.oms, env.app.db
    try:
        order = await env.place("c1")
        ours = env.trade(order.broker_tag, "T1", f"SYS{order.order_uid}")
        with pytest.raises(RuntimeError, match="abort"):
            with UnitOfWork(db) as uow:
                oms.ingest_trade(uow, env.acct, ours, "RECON", recon_trigger="eod")
                raise RuntimeError("abort")
        with UnitOfWork(db) as uow:
            oms.ingest_trade(uow, env.acct, env.trade("manual", "T2", "EXT1"), "RECON", recon_trigger="eod")
        assert counts(env.reg, "recon_repair_total") == {}
        for _ in range(2):  # the second one is a known trade
            with UnitOfWork(db) as uow:
                oms.ingest_trade(uow, env.acct, ours, "RECON", recon_trigger="eod")
        assert counts(env.reg, "recon_repair_total") == {(*ST, "eod", "order"): 1, (*ST, "eod", "trade"): 1}
        assert counts(env.reg, "order_final_total") == {("strategy", "FILLED", "BROKER"): 1}
    finally:
        cli.close()
        await env.svc.stop()


async def test_cancel_latency_is_recorded_only_when_one_cancel_can_be_credited(tmp_path: Path) -> None:
    env, cli = await _metrics_env(tmp_path / "cancel.db")
    oms = env.app.oms
    link = env.app.agents.current_link("htsc-01")
    assert link is not None
    sent: list[asyncio.Future[dict[str, Any]]] = []
    real_send = link.rpc.send_request

    def send(method: str, params: dict[str, Any], **kw: Any) -> Any:
        if method != "cancel_order":
            return real_send(method, params, **kw)
        sent.append(asyncio.get_running_loop().create_future())
        return 10_000 + len(sent), sent[-1]

    link.rpc.send_request = send  # type: ignore[method-assign]

    async def cancel(order: Any, answer: bool | str | None) -> int:
        """Send one cancel; ``answer`` is the Agent's ``accepted``, an error code, or None for no reply yet."""
        env.clock.advance(5)  # past the resend window
        res = await env.svc.cancel_order(env.ctx, "htsc_stock_01", order_uid=order.order_uid)
        if isinstance(answer, str):
            sent[-1].set_exception(GatewayError(answer, ""))
        elif answer is not None:
            sent[-1].set_result({"accepted": answer})
        await asyncio.sleep(0.01)
        return res.cancel_uid

    try:
        orders = [await env.place(f"c{i}") for i in range(6)]
        for o in orders:
            env.report(o, 50)
        single, resent, repeated, refused, superseded, external = orders

        await cancel(single, True)
        env.clock.advance(0.3)
        env.report(single, 54)
        assert samples(env.reg, "cancel_effective_latency_us") == {ST: 1}
        (hist,) = [h for h in env.svc.telemetry.window_view().histograms if h.name == "cancel_effective_latency_us"]
        assert hist.sum_us == 300_000
        assert counts(env.reg, "metrics_dropped_total") == {}

        # A timed out and B was accepted: either may be the one that worked.
        await cancel(resent, "E_TIMEOUT")
        await cancel(resent, True)
        assert oms.metrics.cancel_tracks[resent.order_uid].accepted is False
        env.report(resent, 54)
        # Both accepted.
        await cancel(repeated, True)
        await cancel(repeated, True)
        env.report(repeated, 54)
        # Refused, then cancelled by something else.
        await cancel(refused, False)
        env.report(refused, 54)
        # The late reply of a replaced cancel must not count as the acceptance of the newer one, nor of itself.
        old_uid = await cancel(superseded, None)
        await cancel(superseded, None)
        oms._apply_cancel_rpc_result(superseded.order_uid, old_uid, accepted=True, err_code=None, err_msg="")
        track = oms.metrics.cancel_tracks[superseded.order_uid]
        assert (track.first_cancel_uid, track.dispatches, track.accepted) == (old_uid, 2, False)
        env.report(superseded, 54)
        env.report(external, 54)

        assert samples(env.reg, "cancel_effective_latency_us") == {ST: 1}
        assert counts(env.reg, "metrics_dropped_total") == {("unattributed",): 5}
        assert counts(env.reg, "cancel_ack_total") == {(*ST, "accepted"): 4, (*ST, "timeout"): 1, (*ST, "refused"): 1}
        assert oms.metrics.cancel_tracks == {}
    finally:
        cli.close()
        await env.svc.stop()


async def test_attention_tells_unconfirmed_orders_from_accepted_ones_and_follows_them_to_unknown(
    tmp_path: Path,
) -> None:
    env, cli = await _metrics_env(tmp_path / "attention.db")
    oms, watch, hub = env.app.oms, env.app.order_watch, env.svc.telemetry

    def attention(advance_s: float = 0.0) -> AttentionView:
        env.clock.advance(advance_s)
        watch.tick()
        return env.svc.metrics_view(only="attention").attention

    def to_unknown(uid: int) -> None:
        old = oms.orders[uid]
        new = old.evolve()
        new.set_state(OrderState.UNKNOWN, StateSource.GATEWAY, now_us=env.clock.now_us())
        new.version = old.version + 1
        with UnitOfWork(env.app.db) as uow:
            oms._commit_order_change(uow, old, new)

    try:
        before = env.svc.metrics_view(only="attention").attention
        assert (before.available, before.unknown.count, before.unconfirmed.no_evidence) == (False, None, None)

        silent, auction, done, restored = [await env.place(f"c{i}") for i in range(4)]
        probe = await env.place("c4", strategy="wb_probe")
        env.report(done, 50)
        env.report(auction, 48, sysid="")  # known to the broker, which has not numbered it yet
        del oms.metrics.place_marks[restored.order_uid]
        a = attention(9).unconfirmed
        assert (a.no_evidence, a.over_threshold, a.pending_sysid, a.inherited) == (3, 0, 1, 1)
        assert (a.oldest_no_evidence_ms, a.oldest_pending_sysid_ms) == (9_000, 9_000)
        a = attention(1).unconfirmed
        assert (a.threshold_ms, a.over_threshold, a.pending_sysid) == (10_000, 3, 1)
        assert [(g.account, g.strategy, g.origin, g.over_threshold) for g in a.groups] == [
            ("htsc_stock_01", "s1", "strategy", 2),
            ("htsc_stock_01", "wb_probe", "diag", 1),
        ]

        # The same order, first overdue and then unknown, is one that got worse; the other was never overdue.
        to_unknown(silent.order_uid)
        to_unknown(auction.order_uid)
        now = attention(1)
        assert (now.unknown.count, now.unknown.oldest_age_ms, now.unconfirmed.no_evidence) == (2, 11_000, 2)
        assert [g.escalated_from_timeout for g in now.unknown.groups] == [1]
        assert now.as_of_us == env.clock.now_us()
        gauges = {(n, *(v for _k, v in labels)): x for (n, labels), x in hub.registry.collect().items()}
        assert gauges[("orders_unresolved", "unknown", "strategy")] == 2
        assert gauges[("orders_unconfirmed", "no_evidence", "diag")] == 1

        # Neither a failing nor a stalled scan may look like "nothing is wrong".
        for o in (silent, auction, restored, probe):
            env.report(o, 54)
        assert oms.metrics.broker_seen == set()
        assert attention(1).unknown.count == 0
        env.clock.advance(6)
        stale = env.svc.metrics_view(only="attention").attention
        assert (stale.available, stale.unknown.count, stale.as_of_us) == (False, None, env.clock.now_us() - 6_000_000)
        assert attention().available is True
        watch._open_orders = lambda: 1 / 0  # type: ignore[assignment,return-value]
        assert attention(1).available is False
        assert ("orders_unresolved", "unknown", "strategy") not in {
            (n, *(v for _k, v in labels)) for n, labels in hub.registry.collect()
        }
    finally:
        cli.close()
        await env.svc.stop()


async def test_every_order_with_an_unknown_outcome_is_pushed_once(tmp_path: Path) -> None:
    env, cli = await _metrics_env(tmp_path / "unknown.db")
    oms, recon = env.app.oms, env.app.reconciler
    sent: list[int] = []
    notifier = OpsNotifier(
        AlertsConfig(webhooks=(AlertWebhookConfig(type="generic", url="http://127.0.0.1/x", min_level="CRITICAL"),)),
        env.app.alerts,
        clock=env.clock,
        post_fn=lambda _url, payload, _timeout: sent.append(payload["data"]["order_uid"]),
    )
    try:
        first, second, expired, late = [await env.place(f"c{i}") for i in range(4)]
        env.clock.advance(3)
        env.lose(first)
        env.lose(second)
        env.lose(expired, end_of_day=True)
        assert oms.orders.get(expired.order_uid) is None or oms.orders[expired.order_uid].is_terminal
        one, two = env.alerts("ORDER_UNKNOWN")
        assert (one.level, one.data) == (
            "ERROR",
            {
                "order_uid": first.order_uid,
                "account_id": "htsc_stock_01",
                "agent_id": "htsc-01",
                "strategy_id": "s1",
                "origin": "strategy",
                "age_ms": 3_000,
                "was_timeout_reported": False,
            },
        )
        assert two.data["order_uid"] == second.order_uid
        await _wait_until(lambda: len(sent) == 2)
        assert sent == [first.order_uid, second.order_uid]

        # Known again and lost again is news; merely still being unknown is not, nor is it after a restart.
        recon.tick()
        recon._alert_unknown(second.order_uid)
        env.report(first, 50, sysid="")
        assert oms.orders[first.order_uid].state is not OrderState.UNKNOWN
        recon.tick()
        env.lose(first)
        assert [r.data["order_uid"] for r in env.alerts("ORDER_UNKNOWN")] == [first.order_uid]
        recon._unknown_alerted.clear()
        recon.load_from_db()
        recon._alert_unknown(second.order_uid)
        assert env.alerts("ORDER_UNKNOWN") == []

        env.clock.advance(7)
        env.app.order_watch.tick()
        env.lose(late)
        assert [r.data["was_timeout_reported"] for r in env.alerts("ORDER_UNKNOWN")] == [True]
    finally:
        notifier.close()
        cli.close()
        await env.svc.stop()


async def test_unconfirmed_orders_alert_once_then_grow_and_close_by_what_became_of_them(tmp_path: Path) -> None:
    env, cli = await _metrics_env(tmp_path / "unconfirmed.db")

    def scan(advance_s: float = 0.0) -> list[AlertRecord]:
        env.clock.advance(advance_s)
        env.app.order_watch.tick()
        return env.alerts("ORDER_UNCONFIRMED_TIMEOUT")

    def brief(recs: list[AlertRecord]) -> list[tuple[Any, ...]]:
        return [(r.level, r.data["state"], r.data["origin"], r.data["count"], r.data["added"]) for r in recs]

    try:
        a, auction, probe = await env.place("a"), await env.place("auction"), await env.place("p", strategy="wb_probe")
        env.report(auction, 48, sysid="0")  # known to the broker, which has not numbered it yet
        assert scan(9.9) == []
        opened = scan(1)
        assert sorted(brief(opened)) == [("ERROR", "opened", "diag", 1, 1), ("ERROR", "opened", "strategy", 1, 1)]
        (rec,) = [r for r in opened if r.data["origin"] == "strategy"]
        assert rec.notify and rec.dedupe_key == "ORDER_UNCONFIRMED_TIMEOUT:htsc_stock_01:strategy"
        assert rec.data == {
            "state": "opened",
            "account_id": "htsc_stock_01",
            "agent_id": "htsc-01",
            "origin": "strategy",
            "count": 1,
            "added": 1,
            "oldest_age_ms": 10_900,
            "threshold_ms": 10_000,
            "inherited": 0,
            "pending_sysid": 1,
            "order_uids": [a.order_uid],
        }

        # Later ones are saved up for a minute; one that is settled by then only counts at the end.
        b, c, settled = [await env.place(x) for x in ("b", "c", "settled")]
        assert scan(20) == []
        env.report(settled, 50)
        assert scan(39) == []
        (grown,) = scan(1)
        assert brief([grown]) == [("ERROR", "grown", "strategy", 3, 2)]
        assert grown.data["order_uids"] == [b.order_uid, c.order_uid, a.order_uid]
        assert scan(120) == []

        # A failing scan is no all-clear.
        open_orders, env.app.order_watch._open_orders = env.app.order_watch._open_orders, lambda: 1 / 0  # type: ignore
        assert scan(1) == []
        env.app.order_watch._open_orders = open_orders

        env.report(probe, 50)
        env.report(a, 50)
        env.report(b, 48, sysid="0")
        (resolved,) = scan(1)
        assert brief([resolved]) == [("INFO", "resolved", "diag", 0, 0)]
        env.report(c, 54)
        (resolved,) = scan(1)
        assert brief([resolved]) == [("INFO", "resolved", "strategy", 0, 0)]
        assert [resolved.data[k] for k in ("confirmed", "terminal", "escalated")] == [3, 1, 0]

        # An order that ends up unknown is no recovery, even if the others did recover.
        lost, fine = await env.place("lost"), await env.place("fine")
        assert brief(scan(11)) == [("ERROR", "opened", "strategy", 2, 2)]
        env.lose(lost)
        assert scan(1) == []
        env.report(fine, 50)
        (closed,) = scan(1)
        assert brief([closed]) == [("ERROR", "escalated", "strategy", 0, 0)]
        assert [closed.data[k] for k in ("confirmed", "terminal", "escalated")] == [1, 0, 1]
        assert closed.data["order_uids"] == [lost.order_uid]
        assert env.app.order_watch.attention().unknown.groups[0].escalated_from_timeout == 1

        env.app.order_watch._threshold_ms = 0
        await env.place("off")
        assert scan(600) == []
    finally:
        cli.close()
        await env.svc.stop()


async def test_orders_of_an_earlier_process_alert_only_after_the_broker_was_asked(tmp_path: Path) -> None:
    env, cli = await _metrics_env(tmp_path / "inherited.db")
    asked: set[str] = set()
    env.app.order_watch._is_reconciled = asked.__contains__

    def scan(advance_s: float) -> list[AlertRecord]:
        env.clock.advance(advance_s)
        env.app.order_watch.tick()
        return env.alerts("ORDER_UNCONFIRMED_TIMEOUT")

    try:
        order = await env.place("c1")
        env.app.oms.metrics.place_marks.clear()
        for known in (True, False):  # the query answers in time, or no Agent is there to be asked
            old = env.app.oms.orders[order.order_uid]
            new = old.evolve()
            new.sent_us = env.clock.now_us() - 300_000_000
            new.version = old.version + 1
            with UnitOfWork(env.app.db) as uow:
                env.app.oms._commit_order_change(uow, old, new)
            watch = env.app.order_watch
            watch._started_mono, watch._overdue, watch._episodes = env.clock.mono(), set(), {}
            asked.clear()
            assert scan(1) == []
            if known:
                asked.add("htsc_stock_01")
            (rec,) = scan(1 if known else 9)
            assert (rec.data["state"], rec.data["inherited"]) == ("opened", 1)
            assert rec.data["oldest_age_ms"] == (302_000 if known else 310_000)
    finally:
        cli.close()
        await env.svc.stop()


async def test_failing_metrics_never_disturb_orders(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env, cli = await _metrics_env(tmp_path / "broken.db")

    def broken(*_a: Any, **_kw: Any) -> None:
        raise RuntimeError("metrics bug")

    try:
        for target in ("order_origin", "_error_code"):
            monkeypatch.setattr(f"qmt_gateway.core.order_metrics.{target}", broken)
        order = await env.place("c1")
        env.report(order, 50)
        with pytest.raises(GatewayError, match=E_IDEMPOTENCY_CONFLICT):
            await env.svc.place_order(
                env.ctx,
                PlaceOrderCmd("s1", "c1", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=200, price_e4=100_000),
            )
        await env.svc.cancel_order(env.ctx, "htsc_stock_01", order_uid=order.order_uid)
        env.report(order, 54)
        stored = env.app.repo.get_order(order.order_uid)
        assert stored is not None and stored.state is OrderState.CANCELLED
        assert env.app.db.safe_mode is False
        assert counts(env.reg, "metrics_dropped_total")[("exception",)] >= 4
    finally:
        cli.close()
        await env.svc.stop()


def test_account_numbers_never_become_labels() -> None:
    def ref(alias: str, number: str) -> AccountRef:
        return AccountRef(alias, "htsc", "htsc-01", number, AccountType.STOCK)

    accounts = [ref("main", "8880001"), ref("8880002", "8880002"), ref("old_8880001", "8880003"), ref("123", "77")]
    keys = safe_account_keys(accounts, "uuid-1")
    assert keys["main"] == "main"
    hashed = [keys[a] for a in ("8880002", "old_8880001", "123")]
    assert all(re.fullmatch(r"acct-[0-9a-f]{10}", k) for k in hashed) and len(set(hashed)) == 3
    assert keys == safe_account_keys(accounts, "uuid-1")
    assert keys["8880002"] != safe_account_keys(accounts, "uuid-2")["8880002"]


def test_credit_debt_and_asset_domain_mapping() -> None:
    """#21: repaid / interest / rate / renewal fields map to fixed-point domain fields with range guards."""
    debt = broker_debt_to_domain(
        BrokerDebtDTO(
            compact_id="C1",
            compact_type=48,
            business_balance=18669.77,
            real_compact_balance=8000.0,
            real_compact_interest=17.05,
            year_rate=0.0329,
            repaid_balance=10669.77,
            repaid_interest=14.59,
            business_interest=31.64,
            renewal_status=50,
            defer_times=1,
        )
    )
    assert debt.kind == "FIN"
    assert debt.rate_bp == 329
    assert debt.repaid_amount_e4 == 106_697_700
    assert debt.repaid_interest_e4 == 145_900
    assert debt.total_interest_e4 == 316_400
    assert debt.interest_e4 == 170_500
    assert debt.renewal_status == 50
    assert debt.defer_times == 1

    rate_cases: list[tuple[float, int | None]] = [
        (0.0, 0),
        (0.04555, 456),
        (0.06995, 700),
        (1.0, 10_000),
        (-0.01, None),
        (3.29, None),
        (float("nan"), None),
        (float("inf"), None),
        (1.7976931348623157e308, None),
    ]
    for rate, want in rate_cases:
        assert broker_debt_to_domain(BrokerDebtDTO(compact_type=48, year_rate=rate)).rate_bp == want, rate
    for bad in (-1, 256, 2**31 - 1):
        assert broker_debt_to_domain(BrokerDebtDTO(compact_type=48, renewal_status=bad)).renewal_status is None
    assert broker_debt_to_domain(BrokerDebtDTO(compact_type=48, defer_times=1000)).defer_times is None
    assert broker_debt_to_domain(BrokerDebtDTO(compact_type=48, defer_times=999)).defer_times == 999

    ref = AccountRef(
        account_id="htsc_credit_01",
        provider="htsc",
        agent_id="htsc-01",
        broker_account_id="8880002",
        account_type=AccountType.CREDIT,
    )
    asset = broker_account_to_domain(
        ref,
        BrokerAccountDTO(broker_account_id="8880002", account_type="CREDIT", fin_interest=1161.19, slo_interest=0.0),
        obs_us=1,
    )
    assert isinstance(asset, CreditAsset)
    assert asset.fin_interest_e4 == 11_611_900
    assert asset.slo_interest_e4 == 0
    assert asset.fin_fee_e4 is None

    # Old Agent rows (no #21 keys) and future unknown keys stay compatible; absent fields never hit the wire.
    old = broker_debt_to_domain(
        msgspec.convert({"compact_type": 48, "real_compact_balance": 1.0, "future": 1}, BrokerDebtDTO, strict=False)
    )
    new_keys = (
        "repaid_amount_e4",
        "total_interest_e4",
        "repaid_interest_e4",
        "rate_bp",
        "renewal_status",
        "defer_times",
    )
    assert all(getattr(old, k) is None for k in new_keys)
    wire = msgspec.json.decode(msgspec.json.encode(old))
    assert not set(new_keys) & set(wire)
