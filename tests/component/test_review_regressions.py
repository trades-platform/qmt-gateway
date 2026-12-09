"""Targeted regression tests for every Stage 3A Opus & Carbon Code Review finding (P0/P1/P2)."""

from __future__ import annotations

import asyncio
from pathlib import Path
import sqlite3
import time
from typing import Any

import msgspec
import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.constants import (
    E_AGENT_OFFLINE,
    E_IDEMPOTENCY_CONFLICT,
    E_NOT_DELIVERED,
    E_TIMEOUT,
    MSG_HB,
    MSG_ORDER_UPDATE,
    MSG_REGISTER,
    MSG_REGISTER_ACK,
    MSG_RPC_REQ,
    MSG_RPC_RESP,
)
from qmt_gateway.core.account_cache import broker_account_to_domain, broker_debt_to_domain
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.risk import ZERO_CONTRIB, RiskContrib, order_risk_contrib
from qmt_gateway.domain.accounts import AccountRef
from qmt_gateway.domain.broker_tag import make_tag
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
    DispatchStatusEntryDTO,
)
from qmt_gateway.service import GatewayService
from qmt_gateway.storage.db import UnitOfWork
from qmt_gateway.transport.registry import create_client
from qmt_gateway.transport.spi import ClientTransport, Prio, TransportOptions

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


async def test_opus_p1_2_grace_hit_status_48_zero_sysid_and_miss_interval(tmp_path: Path) -> None:
    """Opus P1-2: GRACE order returned by broker as status=48 with sysid='0' clears GRACE (no false UNKNOWN),
    and non-grace triggers within requery_ms do NOT increment grace_misses."""
    clock = FakeClock()
    svc = await GatewayService.start(
        _cfg(tmp_path / "p12.db", grace_ms=1000, requery_ms=500, confirm_queries=2),
        clock=clock,
        auth_fail_delay_range=(0.0, 0.01),
        run_ticker=False,
    )
    ctx = CallerContext.internal("p12")
    cli = await _connect_ready_agent(svc)
    try:
        app = svc._app
        acct = app.router.get("htsc_stock_01")
        r = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-gr48", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
        )
        uid = r.order.order_uid
        tag = r.order.broker_tag
        await _wait_until(lambda: app.oms.get_or_load(uid).state is OrderState.SUBMITTED)  # type: ignore[union-attr]

        link = app.agents.current_link("htsc-01")
        assert link is not None

        # Put order into GRACE via D6 (DONE_OK, not yet seen at broker)
        async def _mock_call(method: str, params: dict[str, Any], **kw: Any) -> dict[str, Any]:
            if method == "sys.dispatch_status":
                return {
                    "instance_id": link.instance_id,
                    "evicted": 0,
                    "boot_us": 0,
                    "entries": {tag: {"state": "DONE_OK", "sid": 1, "t_recv_us": 1}},
                    "aseq_at": 0,
                }
            if method == "query_orders":
                return {"orders": [], "count": 0, "total_seen": 0, "aseq_at": 0}
            if method == "query_trades":
                return {"trades": [], "count": 0, "total_seen": 0, "aseq_at": 0}
            if method == "query_positions":
                return {"positions": [], "aseq_at": 0}
            if method == "query_account":
                return {"account": {"broker_account_id": "8880001", "account_type": "STOCK"}, "aseq_at": 0}
            return {"aseq_at": 0}

        link.rpc.call = _mock_call  # type: ignore[method-assign]
        await app.reconciler.reconcile(acct, "manual")
        o = app.oms.get_or_load(uid)
        assert o is not None and o.recon_flag == "GRACE" and o.grace_misses == 0

        # Rapid non-grace triggers within requery_ms (500ms) must NOT increment grace_misses!
        clock.advance(0.1)
        await app.reconciler.reconcile(acct, "periodic")
        await app.reconciler.reconcile(acct, "aseq_gap")
        o_mid = app.oms.get_or_load(uid)
        assert o_mid is not None and o_mid.grace_misses == 0

        # Now broker returns status=48 with order_sys_id="0" matching tag -> GRACE MUST be cleared!
        async def _mock_call_hit(method: str, params: dict[str, Any], **kw: Any) -> dict[str, Any]:
            if method == "query_orders":
                return {
                    "orders": [
                        {
                            "broker_account_id": "8880001",
                            "account_type": "STOCK",
                            "order_sys_id": "0",
                            "exchange": "SH",
                            "symbol": "600000.SH",
                            "status": 48,
                            "volume": 100,
                            "traded_volume": 0,
                            "remark": tag,
                            "insert_date": clock.trading_day(),
                        }
                    ],
                    "count": 1,
                    "total_seen": 1,
                    "aseq_at": 0,
                }
            return await _mock_call(method, params, **kw)

        link.rpc.call = _mock_call_hit  # type: ignore[method-assign]
        clock.advance(2.0)
        await app.reconciler.reconcile(acct, "grace")
        o_hit = app.oms.get_or_load(uid)
        assert o_hit is not None
        assert o_hit.state is OrderState.SUBMITTED
        assert o_hit.recon_flag is None
        assert o_hit.grace_misses == 0
    finally:
        cli.close()
        await svc.stop()


async def test_opus_p1_4_chunked_dispatch_status_and_only_tags(tmp_path: Path) -> None:
    """Opus P1-4: >2000 dangling orders chunk sys.dispatch_status (<=2000) and >1000 GRACE orders
    chunk only_tags (<=1000)."""
    clock = FakeClock()
    svc = await GatewayService.start(
        _cfg(tmp_path / "p14.db"), clock=clock, auth_fail_delay_range=(0.0, 0.01), run_ticker=False
    )
    cli = await _connect_ready_agent(svc)
    try:
        app = svc._app
        acct = app.router.get("htsc_stock_01")
        link = app.agents.current_link("htsc-01")
        assert link is not None

        # Spy RPC calls and assert chunk sizes strictly obey protocol limits
        ds_sizes: list[int] = []
        ot_sizes: list[int] = []

        async def _spy_rpc(method: str, params: dict[str, Any], **kw: Any) -> dict[str, Any]:
            if method == "sys.dispatch_status":
                keys = params["keys"]
                assert len(keys) <= 2000
                ds_sizes.append(len(keys))
                return {
                    "instance_id": link.instance_id,
                    "evicted": 1 if len(ds_sizes) == 2 else 0,
                    "boot_us": 123,
                    "entries": {k: {"state": "DONE_OK", "sid": 1, "t_recv_us": 1} for k in keys[:1]},
                    "aseq_at": 5,
                }
            if method == "query_orders":
                if "only_tags" in params:
                    assert len(params["only_tags"]) <= 1000
                    ot_sizes.append(len(params["only_tags"]))
                return {"orders": [], "count": 0, "total_seen": 0, "aseq_at": 5 + len(ot_sizes)}
            if method == "query_trades":
                if "only_tags" in params:
                    assert len(params["only_tags"]) <= 1000
                return {"trades": [], "count": 0, "total_seen": 0, "aseq_at": 5}
            return {"aseq_at": 5}

        link.rpc.call = _spy_rpc  # type: ignore[method-assign]

        # Test _fetch_dispatch_status_chunked with 2500 keys -> chunks [2000, 500], evicted=max(0,1)=1
        keys_2500 = [make_tag("Q", "1", clock.trading_date(), i) for i in range(1, 2501)]
        merged = await app.reconciler._fetch_dispatch_status_chunked(link, keys_2500)
        assert ds_sizes == [2000, 500]
        assert merged.evicted == 1
        assert len(merged.entries) == 2

        # Test _query_orders_trades_chunked with 1200 tags -> chunks [1000, 200], aseq_at from first chunk
        _, _, aseq_at = await app.reconciler._query_orders_trades_chunked(
            link, acct, "grace", only_tags=keys_2500[:1200]
        )
        assert ot_sizes == [1000, 200]
        assert aseq_at == 6
    finally:
        cli.close()
        await svc.stop()


async def test_opus_p0_2_ticker_nonblocking_linger_and_rpc_wait_for_fallback(tmp_path: Path) -> None:
    """Opus P0-2: hanging/failing linger unsubscribe RPC NEVER deadlocks or kills Ticker;
    RpcChannel.call() also times out via asyncio.wait_for even without Ticker."""
    clock = FakeClock()
    svc = await GatewayService.start(
        _cfg(tmp_path / "p02.db", unsubscribe_linger_s=1),
        clock=clock,
        auth_fail_delay_range=(0.0, 0.01),
    )
    ctx = CallerContext.internal("p02")
    cli = await _connect_ready_agent(svc)
    try:
        app = svc._app
        await svc.subscribe_quotes(ctx, ["600000.SH"])

        # Make unsubscribe_quote raise E_AGENT_OFFLINE on first call, hang forever on second call
        call_num = 0
        hang_started = asyncio.Event()

        async def _faulty_quote_rpc(agent_id: str, method: str, params: dict[str, Any]) -> dict[str, Any]:
            nonlocal call_num
            if method == "unsubscribe_quote":
                call_num += 1
                if call_num == 1:
                    raise GatewayError(E_AGENT_OFFLINE, "simulated disconnect during unsub")
                hang_started.set()
                await asyncio.sleep(60.0)
            return await app.agents.call_agent(agent_id, method, params)

        app.quotes._rpc_caller = _faulty_quote_rpc

        # 1) Failing unsubscribe_quote during Ticker -> Ticker MUST survive and emit QUOTE_UNSUB_FAILED
        await svc.unsubscribe_quotes(ctx, ["600000.SH"])
        clock.advance(2.0)
        await _wait_until(lambda: any(a.code == "QUOTE_UNSUB_FAILED" for a in svc.health().recent_alerts))
        assert app._ticker_task is not None and not app._ticker_task.done()

        # 2) Hanging unsubscribe_quote during Ticker -> Ticker STILL ticks and scans other RPC timeouts!
        await svc.subscribe_quotes(ctx, ["000001.SZ"])
        await svc.unsubscribe_quotes(ctx, ["000001.SZ"])
        clock.advance(2.0)
        await asyncio.wait_for(hang_started.wait(), timeout=5.0)
        assert app._ticker_task is not None and not app._ticker_task.done()

        # Verify RpcChannel.call() wait_for fallback works even if Ticker is stopped!
        link = app.agents.current_link("htsc-01")
        assert link is not None
        app._ticker_task.cancel()
        await asyncio.gather(app._ticker_task, return_exceptions=True)
        app._ticker_task = None
        # Disable auto-response on client for custom method
        with pytest.raises(GatewayError) as exc_to:
            await link.rpc.call("non_responded_method", {}, timeout_s=0.1)
        assert exc_to.value.code == E_TIMEOUT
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


async def test_carbon_p1_3_quotes_whole_market_empty_and_degraded_failover(tmp_path: Path) -> None:
    """Carbon P1-3: whole_market empty sub sends filter_symbols=[] (never None);
    DEGRADED primary triggers failover with full diff-sync of pre-existing symbols to backup."""
    # Part 1: whole_market empty sub sends [] not None
    clock = FakeClock()
    svc_w = await GatewayService.start(
        _cfg(tmp_path / "q_whole.db", sub_mode="whole_market"),
        clock=clock,
        auth_fail_delay_range=(0.0, 0.01),
        run_ticker=False,
    )
    cli_w = await _connect_ready_agent(svc_w)
    try:
        await _wait_until(lambda: any(req[1] == "subscribe_whole_quote" for req in cli_w.rpc_reqs))
        swq_reqs = [req[2] for req in cli_w.rpc_reqs if req[1] == "subscribe_whole_quote"]
        assert len(swq_reqs) >= 1
        assert swq_reqs[0]["filter_symbols"] == []  # MUST be [], NEVER None!
    finally:
        cli_w.close()
        await svc_w.stop()

    # Part 2: per_symbol live remote subs tracking + DEGRADED failover syncs existing symbols to backup
    svc = await GatewayService.start(
        _cfg(tmp_path / "q_deg.db", sub_mode="per_symbol"),
        clock=clock,
        auth_fail_delay_range=(0.0, 0.01),
        run_ticker=False,
    )
    ctx = CallerContext.internal("qdeg")
    cli_a = await _connect_ready_agent(svc, "htsc-01", "htsc", TOK_A)
    cli_b = await _connect_ready_agent(
        svc,
        "gj-01",
        "gjzq",
        TOK_B,
        accounts=[{"broker_account_id": "8880001", "account_type": "STOCK"}],
    )
    try:
        # Subscribe 600000.SH on primary htsc-01
        await svc.subscribe_quotes(ctx, ["600000.SH"])
        link_a = svc._app.agents.current_link("htsc-01")
        assert link_a is not None and "600000.SH" in link_a.active_quote_subs

        # Primary htsc-01 reports degraded=True via heartbeat -> QuoteHub fails over to gj-01
        # and automatically syncs 600000.SH to gj-01 AND unsubscribes htsc-01!
        cli_a.send(t=MSG_HB, p=_hb_payload(degraded=True))
        await _wait_until(
            lambda: (
                svc._app.quotes.active_source_agent_id == "gj-01"
                and any("600000.SH" in req[2]["symbols"] for req in cli_b.rpc_reqs if req[1] == "subscribe_quote")
                and any("600000.SH" in req[2]["symbols"] for req in cli_a.rpc_reqs if req[1] == "unsubscribe_quote")
            )
        )
    finally:
        cli_a.close()
        cli_b.close()
        await svc.stop()



async def test_single_source_degraded_defers_release_and_recovery_resyncs(tmp_path: Path) -> None:
    """Review P1-1 / R2-P2-1: with the only quote source DEGRADED, release_quotes_now defers (queued for unsubscribe)
    instead of pretending success; DEGRADED -> READY re-syncs held subscriptions without re-subscribing the
    released symbol, which the Ticker then reclaims."""
    clock = FakeClock()
    svc = await GatewayService.start(
        _cfg(tmp_path / "q_rec.db", sub_mode="per_symbol"),
        clock=clock,
        auth_fail_delay_range=(0.0, 0.01),
        run_ticker=False,
    )
    holder = CallerContext.internal("holder")
    bench = CallerContext.internal("bench")
    cli = await _connect_ready_agent(svc)  # gj-01 never connects: htsc-01 is the only source
    try:
        await svc.subscribe_quotes(holder, ["600000.SH"])
        await svc.subscribe_quotes(bench, ["000001.SZ"])
        cli.send(t=MSG_HB, p=_hb_payload(degraded=True))
        await _wait_until(lambda: any(r[1] == "unsubscribe_quote" for r in cli.rpc_reqs))
        assert svc.quote_source_status().active_agent_id is None
        cli.rpc_reqs.clear()

        rel = await svc.release_quotes_now(bench, ["000001.SZ"])
        assert (rel.released, rel.deferred, rel.retained) == ([], ["000001.SZ"], [])
        assert "000001.SZ" in svc._app.quotes._pending_unsub
        assert "000001.SZ" not in svc._app.quotes._desired_symbols()
        assert not any(r[1] == "unsubscribe_quote" for r in cli.rpc_reqs)

        cli.send(t=MSG_HB, p=_hb_payload(degraded=False))
        await _wait_until(
            lambda: any(r[1] == "subscribe_quote" and "600000.SH" in r[2]["symbols"] for r in cli.rpc_reqs)
        )
        assert svc.quote_source_status().active_agent_id == "htsc-01"
        assert not any(r[1] == "subscribe_quote" and "000001.SZ" in r[2]["symbols"] for r in cli.rpc_reqs)

        clock.advance(2.0)  # past the retry backoff max(1.0, unsubscribe_linger_s=1)
        svc._app.quotes.tick()
        await _wait_until(
            lambda: any(r[1] == "unsubscribe_quote" and r[2]["symbols"] == ["000001.SZ"] for r in cli.rpc_reqs)
        )
        assert "000001.SZ" not in svc._app.quotes._pending_unsub
    finally:
        cli.close()
        await svc.stop()

async def test_p2_fixes_cancel_idem_external_trades_debt_kind_nontrade_risk_preauth_and_ring(tmp_path: Path) -> None:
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


async def test_opus_p1_7_d2_d3_d5_decision_table_and_suspect(tmp_path: Path) -> None:
    """Opus P1-7: cover D2 (STALE/DROPPED_STALE), D3 (DEADLINE), D5 (DISPATCHING keeps waiting,
    no GRACE), and SUSPECT flagging when a known broker_order_id disappears from query_orders."""
    from qmt_gateway.constants import E_DEADLINE_EXCEEDED

    clock = FakeClock()
    svc = await GatewayService.start(
        _cfg(tmp_path / "d235.db"), clock=clock, auth_fail_delay_range=(0.0, 0.01), run_ticker=False
    )
    ctx = CallerContext.internal("d235")
    cli = await _connect_ready_agent(svc)
    try:
        app = svc._app
        acct = app.router.get("htsc_stock_01")
        link = app.agents.current_link("htsc-01")
        assert link is not None

        r_d2 = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-d2", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
        )
        r_d3 = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-d3", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
        )
        r_d5 = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-d5", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
        )
        r_sus = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-sus", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
        )
        await _wait_until(
            lambda: all(
                app.oms.get_or_load(r.order.order_uid).state is OrderState.SUBMITTED  # type: ignore[union-attr]
                for r in (r_d2, r_d3, r_d5, r_sus)
            )
        )

        # Confirm r_sus with broker sysid so _flag_missing_known marks it SUSPECT when absent
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="8880001",
                    account_type="STOCK",
                    order_sys_id="SYS_SUS",
                    exchange="SH",
                    symbol="600000.SH",
                    status=50,
                    volume=100,
                    traded_volume=0,
                    remark=r_sus.order.broker_tag,
                    insert_date=clock.trading_day(),
                ),
                ObsKey(link.instance_gen, 1, 0),
                "CALLBACK",
            )

        js = DispatchStatusDTO(
            instance_id=link.instance_id,
            evicted=0,
            boot_us=0,
            entries={
                r_d2.order.broker_tag: DispatchStatusEntryDTO(state="DROPPED_STALE", sid=1, t_recv_us=1),
                r_d3.order.broker_tag: DispatchStatusEntryDTO(
                    state="DEADLINE", sid=1, t_recv_us=1, err_code=E_DEADLINE_EXCEEDED, err_msg="ttl"
                ),
                r_d5.order.broker_tag: DispatchStatusEntryDTO(state="DISPATCHING", sid=1, t_recv_us=1),
            },
        )
        with UnitOfWork(app.db) as uow:
            for uid in (r_d2.order.order_uid, r_d3.order.order_uid, r_d5.order.order_uid):
                o = app.oms.reload_in_uow(uow, uid)
                assert o is not None
                app.reconciler._decide_dangling(uow, acct, o, js, link, ObsKey(link.instance_gen, 2, 1))
            app.reconciler._flag_missing_known(uow, acct, [])

        o_d2 = app.oms.get_or_load(r_d2.order.order_uid)
        o_d3 = app.oms.get_or_load(r_d3.order.order_uid)
        o_d5 = app.oms.get_or_load(r_d5.order.order_uid)
        o_sus = app.oms.get_or_load(r_sus.order.order_uid)
        assert o_d2 is not None and o_d2.state is OrderState.REJECTED and o_d2.reject_code == E_NOT_DELIVERED
        assert o_d3 is not None and o_d3.state is OrderState.REJECTED and o_d3.reject_code == E_DEADLINE_EXCEEDED
        assert o_d5 is not None and o_d5.state is OrderState.SUBMITTED and o_d5.recon_flag is None
        assert o_sus is not None and o_sus.recon_flag == "SUSPECT"
        assert any(a.code == "ORDER_SUSPECT" for a in svc.health().recent_alerts)
        _assert_risk_zero_drift(svc)
    finally:
        cli.close()
        await svc.stop()


def test_issue21_credit_debt_and_asset_domain_mapping() -> None:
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
