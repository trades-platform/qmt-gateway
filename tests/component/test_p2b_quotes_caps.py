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


async def test_release_now_keeps_shared_subscriptions_and_push_only_sinks() -> None:
    """Bench teardown support: immediate release of unowned symbols only, 1->0 sink drops, push-only fan-out,
    newly_subscribed / upstream failures on subscribe, side-effect-free source peek, linger re-arm on RPC failure."""
    from qmt_gateway.core.quotes import LatestValueQueue
    from qmt_gateway.errors import GatewayError

    clock = FakeClock()
    alerts = AlertSink(clock=clock)
    calls: list[tuple[str, list[str]]] = []
    fail_unsub = {"n": 0}

    async def _rpc(agent_id: str, method: str, params: dict[str, Any]) -> dict[str, Any]:
        if method == "subscribe_quote":
            calls.append((method, list(params["symbols"])))
            failed = {s: "E_QMT_PERMISSION" for s in params["symbols"] if s == "000002.SZ"}
            return {"subscribed": {}, "already": [], "failed": failed, "aseq_at": 1}
        if method == "unsubscribe_quote":
            calls.append((method, list(params["symbols"])))
            if fail_unsub["n"] > 0:
                fail_unsub["n"] -= 1
                raise GatewayError("E_AGENT_OFFLINE", "simulated link loss")
            return {"unsubscribed": list(params["symbols"]), "aseq_at": 1}
        raise AssertionError(f"unexpected {method}")

    hub = QuoteHub(
        QuotesConfig(source_agents=["ag-1", "ag-2"], prefill_on_subscribe=False, unsubscribe_linger_s=60),
        alerts,
        clock=clock,
    )
    hub.bind_agent_bridge(
        rpc_caller=_rpc,
        is_agent_ready=lambda aid: aid == "ag-1",
        agent_subs_getter=lambda aid: (set(), False),
    )
    holder = CallerContext.internal("holder")
    leaver = CallerContext.internal("leaver")
    bench = CallerContext.internal("bench")

    # Pure peek: no source is activated and no failover alert is emitted
    assert hub.peek_source_agent() == "ag-1"
    assert hub.active_source_agent_id is None and not alerts.recent(10)

    await hub.subscribe(holder, ["600000.SH"])
    holder_sink = LatestValueQueue(["600000.SH"])
    hub.add_sink(holder_sink)
    await hub.subscribe(leaver, ["000001.SZ"])
    await hub.unsubscribe(leaver, ["000001.SZ"])  # lingering, still subscribed upstream
    calls.clear()

    res = await hub.subscribe(bench, ["600000.SH", "000001.SZ", "000002.SZ", "600519.SH"])
    assert res.newly_subscribed == ["000002.SZ", "600519.SH"]
    assert res.failed == {"000002.SZ": "E_QMT_PERMISSION"}
    assert calls == [("subscribe_quote", ["000002.SZ", "600519.SH"])]

    # Push-only sinks never see pulled refreshes
    push_sink = LatestValueQueue(["600519.SH"])
    hub.add_sink(push_sink, push_only=True)
    hub.ingest_rows("ag-1", [_sample_f1_row("600519.SH")], clock.now_us(), pulled=True)
    assert not push_sink._buf
    row = _sample_f1_row("600519.SH")
    row[1] += 3000
    hub.ingest_rows("ag-1", [row], clock.now_us(), pulled=False)
    assert list(push_sink._buf) == ["600519.SH"]
    hub.remove_sink(push_sink)

    # Exclusive symbols are unsubscribed upstream right away; shared ones keep their holders and streams
    calls.clear()
    rel = await hub.release_now(bench, ["000002.SZ", "600519.SH"])
    assert (rel.released, rel.deferred, rel.retained) == (["000002.SZ", "600519.SH"], [], [])
    assert calls == [("unsubscribe_quote", ["000002.SZ", "600519.SH"])]
    await hub.unsubscribe(bench, ["600000.SH", "000001.SZ"])
    assert calls == [("unsubscribe_quote", ["000002.SZ", "600519.SH"])]  # no upstream RPC for shared symbols
    assert hub._sub_owners["600000.SH"] == {holder.caller_id}
    assert "000001.SZ" in hub._linger_deadlines
    assert "600000.SH" in holder_sink.symbols  # another caller's release must not cut this stream
    hub.ingest_rows("ag-1", [_sample_f1_row("600000.SH")], clock.now_us())
    assert "600000.SH" in holder_sink._buf

    # A failed immediate release is queued for retry (not desired) so the Ticker retries instead of orphaning it
    await hub.subscribe(bench, ["300750.SZ"])
    calls.clear()
    fail_unsub["n"] = 1
    try:
        await hub.release_now(bench, ["300750.SZ"])
    except GatewayError as exc:
        assert exc.code == "E_AGENT_OFFLINE"
    else:
        raise AssertionError("release_now must surface the upstream failure")
    assert "300750.SZ" in hub._pending_unsub and "300750.SZ" not in hub._linger_deadlines
    assert "300750.SZ" not in hub._desired_symbols()
    hub.tick()
    await asyncio.sleep(0.01)
    assert calls == [("unsubscribe_quote", ["300750.SZ"]), ("unsubscribe_quote", ["300750.SZ"])]
    assert "300750.SZ" not in hub._linger_deadlines and "300750.SZ" not in hub._pending_unsub
    hub.remove_sink(holder_sink)
    await hub.shutdown()


async def test_linger_retry_backoff_market_data_chunking_and_subscribe_without_prefill() -> None:
    """Review P1-1/P1-2/P1-3: failed Ticker unsubscribes are retried with backoff (never dropped), get_market_data
    fallback is chunked by 50, and subscribe(prefill=False) issues no background get_full_tick."""
    from qmt_gateway.errors import GatewayError

    clock = FakeClock()
    alerts = AlertSink(clock=clock)
    calls: list[tuple[str, list[str]]] = []
    fail_unsub = {"n": 2}
    caps = {"ag-1": frozenset({"get_full_tick"})}
    reown = CallerContext.internal("reown")
    reown_during_rpc = {"on": False}

    async def _rpc(agent_id: str, method: str, params: dict[str, Any]) -> dict[str, Any]:
        calls.append((method, list(params.get("symbols", []))))
        if method == "unsubscribe_quote" and fail_unsub["n"] > 0:
            fail_unsub["n"] -= 1
            if reown_during_rpc["on"]:
                reown_during_rpc["on"] = False
                await hub.subscribe(reown, list(params["symbols"]), prefill=False)
            raise GatewayError("E_TIMEOUT", "rpc unsubscribe_quote timed out")
        if method == "get_full_tick":
            return {"f": 1, "rows": [_sample_f1_row(s) for s in params["symbols"]], "missing": [], "aseq_at": 1}
        if method == "get_market_data":
            row = [1764639000500, 10.50, 10.40, 10.60, 10.30, 10.45, 50000, 525000.0]
            cols = ["time", "lastPrice", "open", "high", "low", "lastClose", "volume", "amount"]
            return {"data": {s: {"columns": cols, "rows": [row]} for s in params["symbols"]}, "aseq_at": 1}
        return {"subscribed": {}, "already": [], "unsubscribed": [], "aseq_at": 1}

    hub = QuoteHub(
        QuotesConfig(source_agents=["ag-1"], prefill_on_subscribe=True, unsubscribe_linger_s=5),
        alerts,
        clock=clock,
    )
    hub.bind_agent_bridge(
        rpc_caller=_rpc,
        is_agent_ready=lambda aid: aid == "ag-1",
        agent_subs_getter=lambda aid: (set(), False),
        agent_caps_getter=lambda aid: caps[aid],
    )
    ctx = CallerContext.internal("retry")
    try:
        # prefill=False: no background get_full_tick even with prefill_on_subscribe=True
        await hub.subscribe(ctx, ["600000.SH"], prefill=False)
        await asyncio.sleep(0.02)
        assert [m for m, _ in calls] == ["subscribe_quote"]

        # Ticker unsubscribe fails twice: re-armed with backoff max(1.0, linger_s) each time, then succeeds
        await hub.unsubscribe(ctx, ["600000.SH"])
        for attempt in range(3):
            clock.advance(5.0)
            hub.tick()
            await asyncio.sleep(0.01)
            n_unsub = sum(1 for m, _ in calls if m == "unsubscribe_quote")
            assert n_unsub == attempt + 1
            if attempt < 2:
                assert "600000.SH" not in hub._linger_deadlines
                assert hub._pending_unsub["600000.SH"] == clock.mono() + 5.0  # max(1, min(5, linger_s=5))
        assert "600000.SH" not in hub._linger_deadlines and "600000.SH" not in hub._pending_unsub
        assert sum(1 for a in alerts.recent(10) if a.code == "QUOTE_UNSUB_FAILED") == 2

        # Re-subscribed while the failing unsubscribe RPC was in flight: never re-armed (would drop a live holder)
        fail_unsub["n"] = 1
        reown_during_rpc["on"] = True
        await hub.subscribe(ctx, ["000001.SZ"], prefill=False)
        await hub.unsubscribe(ctx, ["000001.SZ"])
        clock.advance(5.0)
        hub.tick()
        await asyncio.sleep(0.01)
        assert hub._sub_owners["000001.SZ"] == {reown.caller_id}
        assert "000001.SZ" not in hub._linger_deadlines and "000001.SZ" not in hub._pending_unsub

        # Legacy Agent without get_full_tick: fallback get_market_data is chunked by 50
        caps["ag-1"] = frozenset()
        calls.clear()
        syms = [f"{600000 + i:06d}.SH" for i in range(120)]
        snaps = await hub.get_snapshot(syms, fallback=True)
        assert [len(s) for m, s in calls if m == "get_market_data"] == [50, 50, 20]
        assert all(snaps[s].quote is not None for s in syms)
    finally:
        await hub.shutdown()


def _tracked_hub(
    rpc: Any, ready: dict[str, bool], reported: set[str], *, linger_s: float = 60
) -> tuple[QuoteHub, AlertSink, FakeClock]:
    """QuoteHub whose Agent-reported subscription set is tracked like AgentManager.active_quote_subs."""
    clock = FakeClock()
    alerts = AlertSink(clock=clock)

    def _upd(aid: str, *, added: Any = (), removed: Any = (), whole_active: bool | None = None) -> None:
        reported.update(added)
        reported.difference_update(removed)

    hub = QuoteHub(
        QuotesConfig(source_agents=["a1"], prefill_on_subscribe=False, unsubscribe_linger_s=linger_s),
        alerts,
        clock=clock,
    )
    hub.bind_agent_bridge(
        rpc_caller=rpc,
        is_agent_ready=lambda aid: ready.get(aid, False),
        agent_subs_getter=lambda aid: (set(reported), False),
        agent_subs_updater=_upd,
    )
    return hub, alerts, clock


async def test_degraded_cleanup_and_recovery_resync_are_serialized() -> None:
    """R2-P1-1: a recovery resync waits for the in-flight demoted-source cleanup, then re-subscribes what it removed."""
    ready = {"a1": True}
    reported: set[str] = set()
    calls: list[tuple[str, list[str]]] = []
    cleanup_gate = asyncio.Event()

    async def _rpc(_aid: str, method: str, params: dict[str, Any]) -> dict[str, Any]:
        calls.append((method, list(params.get("symbols", []))))
        if method == "unsubscribe_quote":
            await cleanup_gate.wait()  # demoted-source cleanup hangs in flight
        return {"subscribed": {}, "already": [], "unsubscribed": [], "aseq_at": 1}

    hub, _alerts, _clock = _tracked_hub(_rpc, ready, reported)
    try:
        await hub.subscribe(CallerContext.internal("holder"), ["600000.SH"])
        assert reported == {"600000.SH"}
        calls.clear()

        ready["a1"] = False
        degrade = asyncio.create_task(hub.on_agent_degraded("a1"))
        for _ in range(50):
            if calls:
                break
            await asyncio.sleep(0.005)
        assert calls == [("unsubscribe_quote", ["600000.SH"])]
        ready["a1"] = True  # HB recovers while the cleanup RPC is still in flight
        resync = asyncio.create_task(hub.sync_after_ready("a1"))
        await asyncio.sleep(0.02)
        assert not resync.done() and len(calls) == 1  # never diff-syncs against the stale reported set

        cleanup_gate.set()
        await asyncio.wait_for(asyncio.gather(degrade, resync), timeout=2.0)
        assert calls[-1] == ("subscribe_quote", ["600000.SH"])
        assert reported == {"600000.SH"} and hub.active_source_agent_id == "a1"

        # A degrade event handled only after the Agent already recovered demotes nothing
        calls.clear()
        await hub.on_agent_degraded("a1")
        assert calls == [] and hub.active_source_agent_id == "a1"
    finally:
        await hub.shutdown()


async def test_cross_chunk_flush_skips_symbols_resubscribed_midflight() -> None:
    """R2-P1-2: a symbol re-subscribed while an earlier 500-chunk unsubscribe is in flight is never unsubscribed."""
    ready = {"a1": True}
    reported: set[str] = set()
    calls: list[tuple[str, list[str]]] = []
    syms = [f"{600000 + i:06d}.SH" for i in range(600)]
    target = syms[550]
    other = CallerContext.internal("other")
    resub_during_first_unsub = {"on": True}
    hub_box: list[QuoteHub] = []

    async def _rpc(_aid: str, method: str, params: dict[str, Any]) -> dict[str, Any]:
        calls.append((method, list(params["symbols"])))
        if method == "unsubscribe_quote" and resub_during_first_unsub["on"]:
            resub_during_first_unsub["on"] = False
            await hub_box[0].subscribe(other, [target])
        return {"subscribed": {}, "already": [], "unsubscribed": [], "aseq_at": 1}

    hub, _alerts, _clock = _tracked_hub(_rpc, ready, reported)
    hub_box.append(hub)
    bench = CallerContext.internal("bench")
    try:
        await hub.subscribe(bench, syms)
        calls.clear()
        rel = await hub.release_now(bench, syms)
        assert [(m, len(s)) for m, s in calls] == [("unsubscribe_quote", 500), ("subscribe_quote", 1),
                                                   ("unsubscribe_quote", 99)]
        assert target not in calls[2][1]
        assert hub._sub_owners == {target: {other.caller_id}} and reported == {target}
        assert len(rel.released) == 599 and target not in rel.released
        assert hub._pending_unsub == {} and hub._linger_deadlines == {}
    finally:
        await hub.shutdown()


async def test_pending_unsub_is_not_desired_and_resync_reclaims_it() -> None:
    """R2-P2-1: released-but-not-yet-unsubscribed symbols are excluded from desired: a resync unsubscribes the
    residue instead of re-subscribing it, and a new subscription takes the symbol back out of the queue."""
    ready = {"a1": True}
    reported: set[str] = set()
    calls: list[tuple[str, list[str]]] = []

    async def _rpc(_aid: str, method: str, params: dict[str, Any]) -> dict[str, Any]:
        calls.append((method, list(params["symbols"])))
        return {"subscribed": {}, "already": [], "unsubscribed": [], "aseq_at": 1}

    hub, _alerts, clock = _tracked_hub(_rpc, ready, reported, linger_s=3)
    holder = CallerContext.internal("holder")
    bench = CallerContext.internal("bench")
    try:
        await hub.subscribe(holder, ["600000.SH"])
        await hub.subscribe(bench, ["000001.SZ", "000002.SZ"])
        ready["a1"] = False  # only source unusable; its subscriptions remain on the Agent
        rel = await hub.release_now(bench, ["000001.SZ", "000002.SZ"])
        assert rel.deferred == ["000001.SZ", "000002.SZ"] and rel.released == []
        assert set(hub._pending_unsub) == {"000001.SZ", "000002.SZ"} and hub._linger_deadlines == {}
        assert hub._desired_symbols() == {"600000.SH"}
        hub.tick()  # before the backoff max(1, min(5, 3)) nothing is retried
        await asyncio.sleep(0.01)
        assert set(hub._pending_unsub) == {"000001.SZ", "000002.SZ"}

        ready["a1"] = True
        calls.clear()
        await hub.sync_after_ready("a1")
        assert calls == [("unsubscribe_quote", ["000001.SZ", "000002.SZ"])]  # residue reclaimed, never re-subscribed
        assert hub._pending_unsub == {} and reported == {"600000.SH"}

        # Re-subscribing a queued symbol removes it from the queue and re-subscribes upstream
        ready["a1"] = False
        await hub.release_now(holder, ["600000.SH"])
        assert "600000.SH" in hub._pending_unsub
        ready["a1"] = True
        calls.clear()
        res = await hub.subscribe(bench, ["600000.SH"])
        assert res.newly_subscribed == ["600000.SH"] and calls == [("subscribe_quote", ["600000.SH"])]
        assert hub._pending_unsub == {}
        clock.advance(10.0)
        hub.tick()
        await asyncio.sleep(0.01)
        assert calls == [("subscribe_quote", ["600000.SH"])]  # no stale unsubscribe of the re-held symbol
    finally:
        await hub.shutdown()
