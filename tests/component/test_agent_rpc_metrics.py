"""Southbound RPC metrics: every request ends exactly once, and is charged to whoever really caused it."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import GatewayConfig, QuotesConfig, load_config_text
from qmt_gateway.core.agent_manager import _AgentMetrics, _AgentRpcObserver
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.quotes import QuoteHub
from qmt_gateway.domain.enums import OrderBiz, OrderState
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.domain.models import ObsKey
from qmt_gateway.errors import GatewayError
from qmt_gateway.protocol.codec import CODEC_JSON, decode_envelope, encode_envelope
from qmt_gateway.protocol.dto import BrokerOrderDTO
from qmt_gateway.protocol.envelope import ErrorBody
from qmt_gateway.protocol.errors import BadFrameError
from qmt_gateway.protocol.rpc import RpcChannel
from qmt_gateway.service import GatewayService
from qmt_gateway.storage.db import UnitOfWork
from qmt_gateway.telemetry import Registry, reset_origin, set_origin
from tests.helpers.b_series_kit import FakeSession
from tests.helpers.metrics_kit import counts, samples
from tests.helpers.scripted_agent import TOK_A, connect_ready_agent, wait_until

A, B, C = "600000.SH", "600001.SH", "600002.SH"


class _Wire:
    """An ``RpcChannel`` on a fake session, with replies injected by hand."""

    def __init__(self) -> None:
        self.clock = FakeClock()
        self.registry = Registry()
        self.session: Any = FakeSession()
        self.session.send = lambda *_a, **_kw: True
        self.rpc = RpcChannel(
            self.session,
            link_epoch=1,
            clock=self.clock,
            max_inflight=2,
            on_late_response=lambda *_a: None,
            observer=_AgentRpcObserver(_AgentMetrics(self.registry, ["a1"]), "a1"),
        )

    def send(self, method: str, **kw: Any) -> tuple[int, asyncio.Future[dict[str, Any]]]:
        return self.rpc.send_request(method, {}, timeout_s=1.0, **kw)

    def reply(self, rid: int, p: Any = None, e: ErrorBody | None = None) -> None:
        env, codec = decode_envelope(encode_envelope(t="rpc_resp", ts_us=1, codec=CODEC_JSON, id=rid, p=p, e=e))
        self.rpc.on_response(env, codec)


async def test_each_request_is_settled_once_and_only_real_success_has_a_latency() -> None:
    async def ok(x: _Wire) -> None:
        rid, _ = x.send("place_order")
        x.reply(rid, {"dispatched": True})
        x.reply(rid, {"dispatched": True})  # replayed: no longer attributable
        assert counts(x.registry, "agent_rpc_unmatched_total") == {("a1",): 1}

    async def late_reply(x: _Wire) -> None:
        rid, _ = x.send("place_order", deliver_late=True)
        x.clock.advance(2)
        x.rpc.scan_timeouts()
        x.reply(rid, {"dispatched": True})
        assert counts(x.registry, "agent_rpc_late_total") == {("a1", "internal", "delivered"): 1}
        assert counts(x.registry, "agent_rpc_unmatched_total") == {}

    async def link_lost(x: _Wire) -> None:
        x.send("place_order")
        x.rpc.fail_all()
        x.rpc.scan_timeouts()

    async def caller_gone(x: _Wire) -> None:
        rid, fut = x.send("place_order")
        fut.cancel()
        x.reply(rid, {"dispatched": True})

    async def unreadable(x: _Wire) -> None:
        rid, _ = x.send("place_order")
        with pytest.raises(BadFrameError):
            x.reply(rid, [1, 2])
        x.rpc.fail_all()

    async def agent_error(x: _Wire) -> None:
        rid, fut = x.send("place_order")
        x.reply(rid, e=ErrorBody(code="E_QMT_EXCEPTION", msg="boom"))
        assert isinstance(fut.exception(), GatewayError)
        assert counts(x.registry, "agent_rpc_error_total") == {("a1", "internal", "E_QMT_EXCEPTION"): 1}

    async def not_sent(x: _Wire) -> None:
        x.session.send = lambda *_a, **_kw: False
        with pytest.raises(GatewayError):
            x.send("place_order")

    async def cancel_refused(x: _Wire) -> None:
        rid, _ = x.send("cancel_order")
        x.reply(rid, {"accepted": False})

    async def all_symbols_failed(x: _Wire) -> None:
        rid, _ = x.send("subscribe_quote")
        x.reply(rid, {"subscribed": {}, "already": [], "failed": {A: "E_QMT_EXCEPTION"}})

    async def some_symbols_failed(x: _Wire) -> None:
        rid, _ = x.send("subscribe_quote")
        x.reply(rid, {"subscribed": {B: 1}, "already": [], "failed": {A: "E_QMT_EXCEPTION"}})

    for case, method, outcome in (
        (ok, "place_order", "ok"),
        (late_reply, "place_order", "timeout"),
        (link_lost, "place_order", "offline"),
        (caller_gone, "place_order", "abandoned"),
        (unreadable, "place_order", "bad_payload"),
        (agent_error, "place_order", "error"),
        (not_sent, "place_order", "not_sent"),
        (cancel_refused, "cancel_order", "negative"),
        (all_symbols_failed, "subscribe_quote", "negative"),
        (some_symbols_failed, "subscribe_quote", "partial"),
    ):
        x = _Wire()
        await case(x)
        assert counts(x.registry, "agent_rpc_total") == {("a1", method, "internal", outcome): 1}, case.__name__
        assert samples(x.registry, "agent_rpc_latency_us") == (
            {("a1", method, "internal"): 1} if outcome == "ok" else {}
        ), case.__name__


# ---- origin of orders and background work


def _cfg(db_path: Path) -> GatewayConfig:
    return load_config_text(
        f'node_id: "1"\ndatabase: {{path: "{db_path.as_posix()}"}}\n'
        'agent_listen: {endpoints: ["tcp://127.0.0.1:0"]}\n'
        f'agents: {{htsc-01: {{provider: htsc, auth_token: "{TOK_A}"}}}}\n'
        "accounts:\n"
        '  stock: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
        '  credit: {agent_id: htsc-01, broker_account_id: "8880002", account_type: CREDIT}\n'
    )


def _cmd(strategy: str, cid: str) -> PlaceOrderCmd:
    return PlaceOrderCmd(strategy, cid, "stock", OrderBiz.BUY, A, qty=100, price_e4=100_000)


async def test_follow_up_work_is_not_charged_to_the_request_that_triggered_it(tmp_path: Path) -> None:
    clock = FakeClock()
    svc = await GatewayService.start(
        _cfg(tmp_path / "gw.db"), clock=clock, auth_fail_delay_range=(0.0, 0.01), run_ticker=False
    )
    app, ctx, reg = svc._app, CallerContext.internal("t"), svc.telemetry.registry
    agent = await connect_ready_agent(svc, handlers={"place_order": lambda *_a: None})
    try:
        token = set_origin("strategy")
        try:
            await svc.place_order(ctx, _cmd("alpha", "c1"))
        finally:
            reset_origin(token)
        clock.advance(4)
        app.agents.tick()
        await wait_until(lambda: any(m == "sys.dispatch_status" for _i, m, _p in agent.rpc_reqs))
        rpcs = counts(reg, "agent_rpc_total")
        assert rpcs[("htsc-01", "place_order", "strategy", "timeout")] == 1
        link = app.agents.current_link("htsc-01")
        assert link is not None
        link.rpc.fail_all()
        rpcs = counts(reg, "agent_rpc_total")
        assert {k[2] for k in rpcs if k[1] == "sys.dispatch_status"} == {"internal"}

        # A probe order's cancel, deferred until the order id is known, is sent by the event path: still ``diag``.
        del agent.handlers["place_order"]
        res = await svc.place_order(ctx, _cmd("wb_probe", "c2"))
        uid = res.order.order_uid
        await wait_until(lambda: app.oms.orders[uid].state is OrderState.SUBMITTED)
        assert (await svc.cancel_order(ctx, "stock", order_uid=uid)).cancel_state.value == "DEFERRED"
        dto = BrokerOrderDTO(
            broker_account_id="8880001", account_type="STOCK", order_sys_id="S2", exchange="SH", symbol=A,
            status=50, volume=100, traded_volume=0, remark=res.order.broker_tag, insert_date=clock.trading_day(),
        )  # fmt: skip
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(uow, app.router.get("stock"), dto, ObsKey(1, 1, 0), "CALLBACK")
        ok = ("htsc-01", "cancel_order", "diag", "ok")
        await wait_until(lambda: counts(reg, "agent_rpc_total").get(ok) == 1)
        assert {k[2] for k in counts(reg, "agent_rpc_total") if k[1] == "cancel_order"} == {"diag"}

        # Counters belong to the configured Agent, not to one connection.
        before = counts(reg, "agent_rpc_total")
        agent.close()
        await wait_until(lambda: app.agents.current_link("htsc-01") is None)
        hosts = {dict(labels)["field"]: v for (name, labels), v in reg.collect().items() if name == "agent_host"}
        assert hosts == {"connected": 0}, "no stale readings of an Agent that is gone"
        status = {"instance_id": "inst-2", "evicted": 1, "boot_us": 1, "entries": {}}
        agent = await connect_ready_agent(
            svc,
            instance_id="inst-2",
            handlers={"sys.dispatch_status": lambda a, rid, _p: a.send(t="rpc_resp", id=rid, p=status)},
        )
        after = counts(reg, "agent_rpc_total")
        assert all(after[k] >= n for k, n in before.items())
        assert counts(reg, "agent_link_total") == {("htsc-01", "registered"): 2, ("htsc-01", "lost"): 1}
    finally:
        agent.close()
        await svc.stop()


# ---- origin of batched quote requests


class _QuoteAgent:
    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[str, ...], str | None]] = []
        self.gate: asyncio.Event | None = None

    async def rpc(self, _aid: str, method: str, params: dict[str, Any], *, origin: str | None = None) -> dict[str, Any]:
        self.calls.append((method, tuple(params.get("symbols", params.get("filter_symbols", ()))), origin))
        if self.gate is not None and method != "subscribe_quote":
            await self.gate.wait()
        return {"f": 1, "rows": []}

    def of(self, method: str) -> list[tuple[tuple[str, ...], str | None]]:
        return [(syms, origin) for m, syms, origin in self.calls if m == method]


def _hub(up: _QuoteAgent, sub_mode: str = "per_symbol") -> tuple[QuoteHub, FakeClock]:
    clock = FakeClock()
    hub = QuoteHub(
        QuotesConfig(source_agents=["a1"], sub_mode=sub_mode, unsubscribe_linger_s=5.0), AlertSink(clock), clock=clock
    )
    hub.bind_agent_bridge(
        rpc_caller=up.rpc,
        is_agent_ready=lambda _a: True,
        agent_subs_getter=lambda _a: (set(), False),
        agent_caps_getter=lambda _a: frozenset({"get_full_tick"}),
    )
    return hub, clock


async def _as(origin: str, coro: Any) -> Any:
    token = set_origin(origin)
    try:
        return await coro
    finally:
        reset_origin(token)


async def _settle() -> None:
    for _ in range(20):
        await asyncio.sleep(0)


async def test_queued_quote_requests_keep_the_origin_of_their_own_batch() -> None:
    probe, strat = CallerContext.internal("probe"), CallerContext.internal("strat")

    # One long-lived prefill worker, started by the strategy, serves the probe and then a shared batch.
    up = _QuoteAgent()
    hub, clock = _hub(up)
    up.gate = asyncio.Event()
    await _as("strategy", hub.subscribe(strat, [A]))
    await _settle()
    await _as("diag", hub.subscribe(probe, [B]))
    up.gate.set()
    await _settle()
    assert up.of("get_full_tick") == [((A,), "strategy"), ((B,), "diag")]
    up.gate = asyncio.Event()
    await _as("web", hub.subscribe(strat, [C]))
    await _settle()
    await _as("strategy", hub.subscribe(strat, ["600003.SH"]))
    await _as("diag", hub.subscribe(probe, ["600004.SH"]))
    up.gate.set()
    await _settle()
    assert up.of("get_full_tick")[2:] == [((C,), "web"), (("600003.SH", "600004.SH"), "mixed")]
    up.gate = None

    # Released symbols are unsubscribed by the Ticker, for their last holder.
    await _as("diag", hub.unsubscribe(probe, [B]))
    clock.advance(6)
    hub.tick()
    await _settle()
    await _as("strategy", hub.unsubscribe(strat, [A]))
    await _as("diag", hub.unsubscribe(probe, ["600004.SH"]))
    clock.advance(6)
    hub.tick()
    await _settle()
    assert up.of("unsubscribe_quote") == [((B,), "diag"), ((A, "600004.SH"), "mixed")]

    # Whole-market filter updates share one runner as well.
    up = _QuoteAgent()
    hub, clock = _hub(up, "whole_market")
    up.gate = asyncio.Event()
    first = asyncio.create_task(_as("strategy", hub.subscribe(strat, [A], prefill=False)))
    await _settle()
    others = [
        asyncio.create_task(_as(origin, hub.subscribe(ctx, [sym], prefill=False)))
        for origin, ctx, sym in (("diag", probe, B), ("strategy", strat, C))
    ]
    await _settle()
    up.gate.set()
    await asyncio.gather(first, *others)
    await _as("diag", hub.unsubscribe(probe, [B]))
    clock.advance(6)
    hub.tick()
    await _settle()
    assert [origin for _syms, origin in up.of("subscribe_whole_quote")] == ["strategy", "mixed", "diag"]
    await hub.shutdown()


def test_mixed_batches_are_counted_apart_from_every_origin() -> None:
    reg = Registry()
    obs = _AgentRpcObserver(_AgentMetrics(reg, ["a1"]), "a1")
    obs.done("get_full_tick", "mixed", "ok", 10, {"rows": []})
    obs.error_code("mixed", "E_BUSY")
    obs.late("mixed", True)
    assert counts(reg, "agent_rpc_mixed_total") == {("a1", "get_full_tick", "ok"): 1}
    for name in ("agent_rpc_total", "agent_rpc_error_total", "agent_rpc_late_total"):
        assert counts(reg, name) == {}
    assert samples(reg, "agent_rpc_latency_us") == {}
