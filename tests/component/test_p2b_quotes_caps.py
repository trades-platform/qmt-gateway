"""Component tests for QuoteHub get_full_tick fallback, prefill, and caps gating (T-P2B-12)."""

from __future__ import annotations

import asyncio
from typing import Any

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import QuotesConfig
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.quotes import QuoteHub


def _sample_f1_row(sym: str, last: float = 10.50) -> list[Any]:
    return [
        sym,
        1764639000500,
        last,
        10.40,
        10.60,
        10.30,
        10.45,
        50000,
        525000.0,
        [10.49, 10.48, 10.47, 10.46, 10.45],
        [100, 200, 300, 400, 500],
        [10.50, 10.51, 10.52, 10.53, 10.54],
        [150, 250, 350, 450, 550],
        0,
    ]


async def test_p2b_12_full_tick_fallback_prefill_and_caps_gating() -> None:
    clock = FakeClock()
    alerts = AlertSink(clock=clock)
    calls: list[tuple[str, str, dict[str, Any]]] = []
    caps_by_agent: dict[str, frozenset[str]] = {
        "new-ag": frozenset({"get_full_tick", "whole_quote_release"}),
        "old-ag": frozenset({"get_market_data_ex"}),
    }

    async def _rpc(agent_id: str, method: str, params: dict[str, Any]) -> dict[str, Any]:
        calls.append((agent_id, method, dict(params)))
        if method == "get_full_tick":
            return {"f": 1, "rows": [_sample_f1_row(s) for s in params["symbols"]], "missing": [], "aseq_at": 1}
        if method == "get_market_data":
            return {
                "data": {
                    s: {
                        "columns": ["time", "lastPrice", "open", "high", "low", "lastClose", "volume", "amount"],
                        "index": ["20261202093000"],
                        "rows": [[1764639000500, 10.50, 10.40, 10.60, 10.30, 10.45, 50000, 525000.0]],
                    }
                    for s in params["symbols"]
                },
                "aseq_at": 1,
            }
        if method in ("subscribe_quote", "subscribe_whole_quote", "unsubscribe_quote"):
            return {"subscribed": {}, "already": [], "aseq_at": 1}
        raise AssertionError(f"unexpected {method}")

    # 1) New agent with get_full_tick -> fallback snapshot populates real 5-level book
    hub_new = QuoteHub(QuotesConfig(source_agents=["new-ag"], prefill_on_subscribe=True), alerts, clock=clock)
    hub_new.bind_agent_bridge(
        rpc_caller=_rpc,
        is_agent_ready=lambda aid: aid == "new-ag",
        agent_subs_getter=lambda aid: (set(), False),
        agent_caps_getter=lambda aid: caps_by_agent[aid],
    )
    snaps = await hub_new.get_snapshot(["600000.SH"], fallback=True)
    q = snaps["600000.SH"].quote
    assert q is not None
    assert q.bid_px_e4 == [104900, 104800, 104700, 104600, 104500]
    assert q.ask_vol == [150, 250, 350, 450, 550]
    assert calls[-1][1] == "get_full_tick"

    # Subscribe prefills LVC asynchronously when symbol not yet in LVC
    calls.clear()
    ctx = CallerContext.internal("test")
    await hub_new.subscribe(ctx, ["000001.SZ"])
    await asyncio.sleep(0.05)
    assert "000001.SZ" in hub_new.lvc
    assert hub_new.lvc["000001.SZ"].quote.bid_px_e4[0] == 104900
    assert any(m == "get_full_tick" for _a, m, _p in calls)
    await hub_new.shutdown()

    # 2) Legacy agent without get_full_tick -> falls back to get_market_data (5-level 0s)
    calls.clear()
    hub_old = QuoteHub(QuotesConfig(source_agents=["old-ag"], prefill_on_subscribe=True), alerts, clock=clock)
    hub_old.bind_agent_bridge(
        rpc_caller=_rpc,
        is_agent_ready=lambda aid: aid == "old-ag",
        agent_subs_getter=lambda aid: (set(), False),
        agent_caps_getter=lambda aid: caps_by_agent[aid],
    )
    snaps_old = await hub_old.get_snapshot(["600000.SH"], fallback=True)
    q_old = snaps_old["600000.SH"].quote
    assert q_old is not None and q_old.last_e4 == 105000
    assert q_old.bid_px_e4 == [0, 0, 0, 0, 0]
    assert calls[-1][1] == "get_market_data"
    await hub_old.shutdown()

    # 3) whole_quote_release caps-gating on demoted source cleanup
    whole_states: dict[str, bool] = {}

    def _upd(aid: str, *, added: Any = (), removed: Any = (), whole_active: bool | None = None) -> None:
        if whole_active is not None:
            whole_states[aid] = whole_active

    calls.clear()
    hub_w = QuoteHub(QuotesConfig(source_agents=["new-ag", "old-ag"], sub_mode="whole_market"), alerts, clock=clock)
    hub_w.bind_agent_bridge(
        rpc_caller=_rpc,
        is_agent_ready=lambda aid: True,
        agent_subs_getter=lambda aid: (set(), True),
        agent_subs_updater=_upd,
        agent_caps_getter=lambda aid: caps_by_agent[aid],
    )
    await hub_w._cleanup_demoted_source("new-ag")
    assert calls[-1] == ("new-ag", "subscribe_whole_quote", {"codes": [], "filter_symbols": []})
    assert whole_states["new-ag"] is False

    await hub_w._cleanup_demoted_source("old-ag")
    assert calls[-1][2]["codes"] == ["SH", "SZ"]
    assert whole_states["old-ag"] is True
    await hub_w.shutdown()


async def test_p2b_review_lvc_monotonic_guard_and_stale_refresh() -> None:
    """Opus P1-1 + Carbon P1-3: pulled snapshots never regress LVC; stale entries refresh without sink fan-out."""
    from qmt_gateway.core.quotes import LatestValueQueue

    clock = FakeClock(now_us=1_000_000_000)
    alerts = AlertSink(clock=clock)
    full_tick_rows: list[list[Any]] = []
    rpc_calls: list[tuple[str, dict[str, Any]]] = []

    async def _rpc(agent_id: str, method: str, params: dict[str, Any]) -> dict[str, Any]:
        rpc_calls.append((method, dict(params)))
        if method == "get_full_tick":
            return {"f": 1, "rows": list(full_tick_rows), "missing": [], "aseq_at": 1}
        if method in ("subscribe_quote", "unsubscribe_quote"):
            return {"subscribed": {}, "already": [], "aseq_at": 1}
        raise AssertionError(f"unexpected {method}")

    hub = QuoteHub(
        QuotesConfig(source_agents=["ag-1"], prefill_on_subscribe=True, stale_after_ms=10_000),
        alerts,
        clock=clock,
    )
    hub.bind_agent_bridge(
        rpc_caller=_rpc,
        is_agent_ready=lambda aid: aid == "ag-1",
        agent_subs_getter=lambda aid: (set(), False),
        agent_caps_getter=lambda aid: frozenset({"get_full_tick"}),
    )
    sink = LatestValueQueue(["600000.SH"])
    hub._sinks.add(sink)

    def _row(ts_ms: int, last: float) -> list[Any]:
        r = _sample_f1_row("600000.SH", last=last)
        r[1] = ts_ms
        return r

    try:
        # 1) Push T2 -> populates LVC and fans out to sink
        hub.ingest_rows("ag-1", [_row(2000, 10.80)], clock.now_us(), pulled=False)
        first_push = await asyncio.wait_for(sink.get(), timeout=0.2)
        assert first_push is not None and first_push.last_e4 == 108_000 and first_push.exch_ts_ms == 2000

        # 2) Pulled older T1 (1000 < 2000) and T0 (0 < 2000) must NOT regress LVC or fan out
        clock.advance_ms(500)
        res_old = hub.ingest_rows("ag-1", [_row(1000, 10.50)], clock.now_us(), pulled=True)
        assert res_old["600000.SH"].last_e4 == 108_000
        assert hub.lvc["600000.SH"].quote.last_e4 == 108_000
        res_zero = hub.ingest_rows("ag-1", [_row(0, 10.10)], clock.now_us(), pulled=True)
        assert res_zero["600000.SH"].last_e4 == 108_000
        assert not sink._buf

        # 3) Pulled equal T2 while NOT stale -> keeps cur.quote, zero fan-out
        clock.advance_ms(500)
        t_before = hub.lvc["600000.SH"].updated_us
        hub.ingest_rows("ag-1", [_row(2000, 10.80)], clock.now_us(), pulled=True)
        assert hub.lvc["600000.SH"].updated_us == t_before
        assert not sink._buf

        # 4) Advance past stale_after_ms -> get_snapshot(fallback=True) refreshes LVC without sink fan-out
        clock.advance_ms(15_000)
        snap_stale = await hub.get_snapshot(["600000.SH"], fallback=False)
        assert snap_stale["600000.SH"].stale is True

        full_tick_rows[:] = [_row(2000, 10.80)]
        rpc_calls.clear()
        snap_fresh = await hub.get_snapshot(["600000.SH"], fallback=True)
        assert any(m == "get_full_tick" for m, _p in rpc_calls)
        assert snap_fresh["600000.SH"].stale is False
        assert snap_fresh["600000.SH"].quote is not None
        assert snap_fresh["600000.SH"].quote.recv_us == clock.now_us()
        assert hub.lvc["600000.SH"].stale is False
        assert not sink._buf  # zero duplicate tick fan-out on stale same-ts refresh!

        # 5) subscribe() also prefills stale LVC entries (e.g. explicitly marked stale after disconnect)
        hub.lvc["600000.SH"].stale = True
        rpc_calls.clear()
        ctx = CallerContext.internal("sub-stale")
        await hub.subscribe(ctx, ["600000.SH"])
        await asyncio.sleep(0.05)
        assert any(m == "get_full_tick" for m, _p in rpc_calls)
        assert hub.lvc["600000.SH"].stale is False
        assert not sink._buf
    finally:
        hub._sinks.discard(sink)
        sink.close()
        await hub.shutdown()
