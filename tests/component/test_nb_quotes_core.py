"""QuoteHub rollback scope, shared upstream single-flight and confirmed-upstream semantics (D14, tasks §12.6).

IDs: T-NB-QTE-01, T-NB-QTE-02, T-NB-QTE-03, T-NB-QTE-18, T-NB-QTE-19, T-NB-QTE-20, T-NB-QTE-24.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterable
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import QuotesConfig
from qmt_gateway.constants import E_AGENT_OFFLINE, E_QUOTE_SOURCE_UNAVAILABLE, E_TIMEOUT
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.quotes import LatestValueQueue, QuoteHub, SubscribeResult
from qmt_gateway.errors import GatewayError

X = "600519.SH"
REJ = "000002.SZ"


class _Upstream:
    """Scriptable quote-source Agent RPC with per-agent subscription accounting (like AgentManager)."""

    def __init__(self, *agents: str) -> None:
        self.ready: dict[str, bool] = {a: True for a in agents}
        self.calls: list[tuple[str, str, list[str]]] = []
        self.rejects: dict[str, str] = {}
        self.fail: dict[str, BaseException] = {}
        self.hold: set[tuple[str, str]] = set()  # (agent_id, method) whose calls wait for an explicit release
        self.held: list[tuple[str, str, list[str], asyncio.Future[dict[str, Any]]]] = []
        self.reported: dict[str, set[str]] = {}
        self.whole: dict[str, bool] = {}
        self.added_log: list[tuple[str, list[str]]] = []

    async def rpc(self, agent_id: str, method: str, params: dict[str, Any]) -> dict[str, Any]:
        syms = list(params["symbols"]) if "symbols" in params else list(params.get("filter_symbols", []))
        self.calls.append((agent_id, method, syms))
        if (agent_id, method) in self.hold:
            fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
            self.held.append((agent_id, method, syms, fut))
            return await fut
        if method in self.fail:
            raise self.fail[method]
        return self.reply(method, syms)

    def reply(self, method: str, syms: list[str]) -> dict[str, Any]:
        if method == "subscribe_quote":
            failed = {s: self.rejects[s] for s in syms if s in self.rejects}
            return {"subscribed": {}, "already": [], "failed": failed, "aseq_at": 1}
        return {"aseq_at": 1}

    def release(self, idx: int = 0, *, exc: BaseException | None = None) -> None:
        _aid, method, syms, fut = self.held.pop(idx)
        if exc is not None:
            fut.set_exception(exc)
        else:
            fut.set_result(self.reply(method, syms))

    def updater(
        self, aid: str, *, added: Iterable[str] = (), removed: Iterable[str] = (), whole_active: bool | None = None
    ) -> None:
        added_l, removed_l = list(added), list(removed)
        if added_l:
            self.added_log.append((aid, added_l))
        rep = self.reported.setdefault(aid, set())
        rep.update(added_l)
        rep.difference_update(removed_l)
        if whole_active is not None:
            self.whole[aid] = whole_active

    def getter(self, aid: str) -> tuple[set[str], bool]:
        return set(self.reported.get(aid, set())), self.whole.get(aid, False)

    def n(self, method: str, sym: str | None = None, agent: str | None = None) -> int:
        return sum(
            1 for a, m, s in self.calls if m == method and (sym is None or sym in s) and (agent is None or a == agent)
        )


def _hub(
    up: _Upstream, *, sources: tuple[str, ...] = ("s1",), linger_s: float = 60.0, sub_mode: str = "per_symbol"
) -> tuple[QuoteHub, FakeClock, AlertSink]:
    clock = FakeClock()
    alerts = AlertSink(clock=clock)
    hub = QuoteHub(
        QuotesConfig(
            source_agents=list(sources),
            sub_mode=sub_mode,
            prefill_on_subscribe=False,
            unsubscribe_linger_s=linger_s,
        ),
        alerts,
        clock=clock,
    )
    hub.bind_agent_bridge(
        rpc_caller=up.rpc,
        is_agent_ready=lambda aid: up.ready.get(aid, False),
        agent_subs_getter=up.getter,
        agent_subs_updater=up.updater,
    )
    return hub, clock, alerts


def _nb(name: str) -> CallerContext:
    return CallerContext(
        caller_id=f"strategy:{name}:sess-{name}",
        caller_kind="strategy",
        allowed_accounts=frozenset(),
        allowed_owners=frozenset({name}),
        can_trade=False,
        observe_all=False,
    )


async def _until(pred: Any, rounds: int = 200) -> None:
    for _ in range(rounds):
        if pred():
            return
        await asyncio.sleep(0)
    raise AssertionError("condition not reached")


def _row(sym: str, ts_ms: int) -> list[Any]:
    return [sym, ts_ms, 10.5, 10.4, 10.6, 10.3, 10.45, 100, 1050.0, [10.49] * 5, [1] * 5, [10.51] * 5, [1] * 5, 0]


def _receives(hub: QuoteHub, sym: str, ts_ms: int) -> bool:
    """An Agent-pushed row for ``sym`` reaches a QuoteSink listening for it."""
    sink = LatestValueQueue([sym])
    hub.add_sink(sink)
    try:
        hub.ingest_rows(hub.active_source_agent_id or "", [_row(sym, ts_ms)], ts_ms * 1000)
        return sym in sink._buf
    finally:
        hub.remove_sink(sink)


def _owned_by(hub: QuoteHub, ctx: CallerContext) -> set[str]:
    return {s for s, owners in hub._sub_owners.items() if ctx.caller_id in owners}


def _assert_owned_are_confirmed(hub: QuoteHub, *callers: CallerContext) -> None:
    """No northbound caller holds a symbol the current source never confirmed."""
    for ctx in callers:
        assert _owned_by(hub, ctx) <= hub._confirmed_upstream, (ctx.caller_id, _owned_by(hub, ctx))


async def test_nb_qte_01_rollback_failed_leaves_no_owner_after_timeout_cancel_or_partial_failure() -> None:
    """T-NB-QTE-01: with rollback_failed=True an upstream timeout, a cancelled caller and a per-symbol failure all
    leave no residual owner of the newly added symbols."""
    up = _Upstream("s1")
    hub, _clock, _alerts = _hub(up)
    a = _nb("a")
    try:
        # 1) Upstream timeout: error surfaces, nothing held; unknown upstream state -> best-effort unsubscribe queued
        up.fail["subscribe_quote"] = GatewayError(E_TIMEOUT, "rpc subscribe_quote timed out")
        with pytest.raises(GatewayError) as ei:
            await hub.subscribe(a, [X], rollback_failed=True)
        assert ei.value.code == E_TIMEOUT
        assert X not in hub._sub_owners and X not in hub._confirmed_upstream
        assert X in hub._pending_unsub and X not in hub._linger_deadlines
        del up.fail["subscribe_quote"]

        # 2) Caller cancelled while the upstream subscribe is in flight: owner gone, shared request not cancelled
        up.hold.add(("s1", "subscribe_quote"))
        task = asyncio.create_task(hub.subscribe(a, ["000001.SZ"], rollback_failed=True))
        await _until(lambda: len(up.held) == 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert "000001.SZ" not in hub._sub_owners
        assert not up.held[0][3].cancelled()
        up.hold.clear()
        up.release()
        await _until(lambda: "000001.SZ" not in hub._upstream_inflight)
        # Confirmed after everyone left: plain debounce, unsubscribed upstream once the linger expires
        assert "000001.SZ" in hub._confirmed_upstream and "000001.SZ" in hub._linger_deadlines
        assert "000001.SZ" not in hub._sub_owners

        # 3) Per-symbol failure: only the rejected, newly added symbol is rolled back
        up.rejects[REJ] = "E_QMT_PERMISSION"
        res = await hub.subscribe(a, [REJ, "600000.SH"], rollback_failed=True)
        assert res.failed == {REJ: "E_QMT_PERMISSION"} and res.subscribed == ["600000.SH"]
        assert REJ not in hub._sub_owners and hub._sub_owners["600000.SH"] == {a.caller_id}
        assert _owned_by(hub, a) == {"600000.SH"}
        _assert_owned_are_confirmed(hub, a)
    finally:
        await hub.shutdown()


async def test_nb_qte_02_release_caller_releases_subscribed_and_inflight_synchronously() -> None:
    """T-NB-QTE-02: release_caller synchronously drops every symbol of the caller, subscribed and in flight."""
    up = _Upstream("s1")
    hub, _clock, _alerts = _hub(up)
    a, b = _nb("a"), _nb("b")
    sink = LatestValueQueue(["600000.SH", "000001.SZ"])
    hub.add_sink(sink)
    try:
        await hub.subscribe(a, ["600000.SH", "000001.SZ"], rollback_failed=True)
        await hub.subscribe(b, ["000001.SZ"], rollback_failed=True)
        up.hold.add(("s1", "subscribe_quote"))
        task = asyncio.create_task(hub.subscribe(a, [X], rollback_failed=True))
        await _until(lambda: len(up.held) == 1)
        assert _owned_by(hub, a) == {"600000.SH", "000001.SZ", X}

        released = hub.release_caller(a.caller_id)  # synchronous: no await needed
        assert sorted(released) == sorted(["600000.SH", "000001.SZ", X])
        assert _owned_by(hub, a) == set()
        assert hub._sub_owners["000001.SZ"] == {b.caller_id}  # other holder untouched
        assert "600000.SH" in hub._linger_deadlines  # confirmed -> debounce
        assert "600000.SH" not in sink.symbols and "000001.SZ" in sink.symbols  # only 1 -> 0 leaves local streams
        assert X in hub._upstream_inflight and X not in hub._linger_deadlines and X not in hub._pending_unsub
        assert not any(m == "unsubscribe_quote" for _a, m, _s in up.calls)  # local only

        up.hold.clear()
        up.release()
        res = await task  # the subscribe finishing after the release keeps no owner (handler releases again)
        assert res.subscribed == [X]
        assert X not in hub._sub_owners and _owned_by(hub, a) == set()
        assert X in hub._confirmed_upstream and X in hub._linger_deadlines
        assert hub.release_caller(a.caller_id) == []
    finally:
        hub.remove_sink(sink)
        await hub.shutdown()


async def test_nb_qte_03_unsubscribe_succeeds_while_upstream_offline_and_tick_retries() -> None:
    """T-NB-QTE-03: unsubscribe / release_caller are local; the expiry unsubscribe runs (and is retried) in tick()."""
    for linger_s in (5.0, 0.0):
        up = _Upstream("s1")
        hub, clock, alerts = _hub(up, linger_s=linger_s)
        a = _nb("a")
        try:
            await hub.subscribe(a, ["600000.SH", "000001.SZ"], rollback_failed=True)
            up.fail["unsubscribe_quote"] = GatewayError(E_AGENT_OFFLINE, "agent offline")
            n_calls = len(up.calls)
            assert await hub.unsubscribe(a, ["600000.SH"]) == ["600000.SH"]
            assert hub.release_caller(a.caller_id) == ["000001.SZ"]
            assert len(up.calls) == n_calls  # nothing reached the (offline) Agent inline
            queued = hub._linger_deadlines if linger_s > 0 else hub._pending_unsub
            assert set(queued) == {"600000.SH", "000001.SZ"}

            clock.advance(linger_s)
            hub.tick()  # never raises: the failed upstream unsubscribe is re-queued with backoff
            await _until(lambda: up.n("unsubscribe_quote") == 1 and not hub._bg_tasks)
            assert set(hub._pending_unsub) == {"600000.SH", "000001.SZ"} and not hub._linger_deadlines
            assert any(al.code == "QUOTE_UNSUB_FAILED" for al in alerts.recent(10))
            assert not ({"600000.SH", "000001.SZ"} & hub._confirmed_upstream)

            del up.fail["unsubscribe_quote"]
            clock.advance(5.0)
            hub.tick()
            await _until(lambda: up.n("unsubscribe_quote") == 2 and not hub._bg_tasks)
            assert up.calls[-1] == ("s1", "unsubscribe_quote", ["600000.SH", "000001.SZ"])
            assert hub._pending_unsub == {} and hub._linger_deadlines == {} and hub._sub_owners == {}
        finally:
            await hub.shutdown()


async def test_nb_qte_18_previously_held_symbols_survive_whole_call_failure_and_no_source() -> None:
    """T-NB-QTE-18: whole-call failures (upstream error, no source) roll back only owners added by the call."""
    for rollback_failed in (True, False):
        up = _Upstream("s1")
        hub, _clock, _alerts = _hub(up)
        a, b = _nb("a"), _nb("b")
        try:
            await hub.subscribe(a, ["600000.SH"], rollback_failed=rollback_failed)
            await hub.subscribe(b, ["300750.SZ"], rollback_failed=rollback_failed)
            await hub.unsubscribe(b, ["300750.SZ"])
            linger_dl = hub._linger_deadlines["300750.SZ"]

            # Upstream error (explicit rejection of the whole request)
            up.fail["subscribe_quote"] = GatewayError("E_QMT_REJECTED", "rejected")
            with pytest.raises(GatewayError):
                await hub.subscribe(a, ["600000.SH", X, "300750.SZ"], rollback_failed=rollback_failed)
            assert hub._sub_owners["600000.SH"] == {a.caller_id} and "600000.SH" in hub._confirmed_upstream
            assert X not in hub._sub_owners and X not in hub._pending_unsub  # explicit failure: nothing to undo
            assert "300750.SZ" not in hub._sub_owners and hub._linger_deadlines == {"300750.SZ": linger_dl}
            del up.fail["subscribe_quote"]

            # No ready quote source
            up.ready["s1"] = False
            with pytest.raises(GatewayError) as ei:
                await hub.subscribe(a, ["600000.SH", "000001.SZ", "300750.SZ"], rollback_failed=rollback_failed)
            assert ei.value.code == E_QUOTE_SOURCE_UNAVAILABLE
            assert hub._sub_owners == {"600000.SH": {a.caller_id}}
            assert hub._linger_deadlines == {"300750.SZ": linger_dl} and hub._pending_unsub == {}
        finally:
            await hub.shutdown()


async def test_nb_qte_19_rollback_failed_results_disjoint_and_legacy_accounting_unchanged() -> None:
    """T-NB-QTE-19: rollback_failed=True keeps subscribed/failed disjoint and failed keys out of the Agent
    accounting; rollback_failed=False keeps the legacy single-call result and owner/updater accounting."""
    up = _Upstream("s1")
    up.rejects[REJ] = "E_QMT_PERMISSION"
    hub, _clock, _alerts = _hub(up)
    nb = _nb("n")
    try:
        res = await hub.subscribe(nb, [REJ, X], rollback_failed=True)
        assert res == SubscribeResult(
            subscribed=[X], source_agent_id="s1", newly_subscribed=[X], failed={REJ: "E_QMT_PERMISSION"}
        )
        assert not set(res.subscribed) & set(res.failed)
        assert REJ not in hub._sub_owners and hub._sub_owners[X] == {nb.caller_id}
        assert up.added_log == [("s1", [X])] and up.reported["s1"] == {X}
    finally:
        await hub.shutdown()

    # Legacy (Workbench) call: field-for-field the pre-change result and accounting
    up = _Upstream("s1")
    up.rejects[REJ] = "E_QMT_PERMISSION"
    hub, _clock, _alerts = _hub(up)
    holder, leaver = CallerContext.internal("holder"), CallerContext.internal("leaver")
    bench = CallerContext.internal("bench")
    try:
        await hub.subscribe(holder, ["600000.SH"])
        await hub.subscribe(leaver, ["000001.SZ"])
        await hub.unsubscribe(leaver, ["000001.SZ"])  # lingering
        up.calls.clear()
        up.added_log.clear()
        res = await hub.subscribe(bench, ["600000.SH", "000001.SZ", REJ, X, "600519.sh"])
        assert res == SubscribeResult(
            subscribed=["600000.SH", "000001.SZ", REJ, X, X],
            source_agent_id="s1",
            newly_subscribed=[REJ, X],
            failed={REJ: "E_QMT_PERMISSION"},
        )
        assert up.calls == [("s1", "subscribe_quote", [REJ, X])]
        assert up.added_log == [("s1", [REJ, X])]  # failed key still recorded, as before
        assert hub._sub_owners == {
            "600000.SH": {holder.caller_id, bench.caller_id},
            "000001.SZ": {bench.caller_id},
            REJ: {bench.caller_id},
            X: {bench.caller_id},
        }
        assert hub._linger_deadlines == {} and hub._pending_unsub == {}
        rel = await hub.release_now(bench, [REJ])  # the held failed symbol is still unsubscribed upstream
        assert rel.released == [REJ] and up.calls[-1] == ("s1", "unsubscribe_quote", [REJ])
    finally:
        await hub.shutdown()


async def test_nb_qte_20_shared_inflight_zero_to_one_across_sessions() -> None:
    """T-NB-QTE-20: A's 0 -> 1 in flight when B subscribes the same symbol: one upstream request, same outcome,
    a cancelled A does not cancel B; whole_market filter updates and source switches keep the invariant."""
    a, b, c = _nb("a"), _nb("b"), CallerContext.internal("bench")

    # 1) Upstream success: one request, both hold
    up = _Upstream("s1")
    hub, _clock, _alerts = _hub(up)
    try:
        up.hold.add(("s1", "subscribe_quote"))
        ta = asyncio.create_task(hub.subscribe(a, [X], rollback_failed=True))
        await _until(lambda: len(up.held) == 1)
        tb = asyncio.create_task(hub.subscribe(b, [X], rollback_failed=True))
        await asyncio.sleep(0.01)
        assert up.n("subscribe_quote") == 1 and not tb.done()
        up.release()
        ra, rb = await asyncio.gather(ta, tb)
        assert ra.subscribed == rb.subscribed == [X] and ra.newly_subscribed == [X] and rb.newly_subscribed == []
        assert hub._sub_owners[X] == {a.caller_id, b.caller_id}
        _assert_owned_are_confirmed(hub, a, b)
    finally:
        await hub.shutdown()

    # 2) Upstream failure: both roll back and see the same error
    up = _Upstream("s1")
    hub, _clock, _alerts = _hub(up)
    try:
        up.hold.add(("s1", "subscribe_quote"))
        ta = asyncio.create_task(hub.subscribe(a, [X], rollback_failed=True))
        await _until(lambda: len(up.held) == 1)
        tb = asyncio.create_task(hub.subscribe(b, [X], rollback_failed=True))
        await asyncio.sleep(0.01)
        up.release(exc=GatewayError("E_QMT_REJECTED", "rejected"))
        ea, eb = await asyncio.gather(ta, tb, return_exceptions=True)
        assert isinstance(ea, GatewayError) and ea is eb and ea.code == "E_QMT_REJECTED"
        assert X not in hub._sub_owners and X not in hub._confirmed_upstream and X not in hub._linger_deadlines

        # Per-symbol failure: each waiter applies its own rollback_failed (legacy keeps it, NB does not)
        up.rejects[X] = "E_QMT_PERMISSION"
        ta = asyncio.create_task(hub.subscribe(a, [X], rollback_failed=True))
        await _until(lambda: len(up.held) == 1)
        tc = asyncio.create_task(hub.subscribe(c, [X]))
        await asyncio.sleep(0.01)
        up.release()
        ra, rc = await asyncio.gather(ta, tc)
        assert ra.failed == rc.failed == {X: "E_QMT_PERMISSION"} and ra.subscribed == [] and rc.subscribed == [X]
        assert hub._sub_owners[X] == {c.caller_id} and X not in hub._confirmed_upstream
        assert up.added_log[-1] == ("s1", [X])  # a legacy holder keeps it: still recorded as before
        _assert_owned_are_confirmed(hub, a)
    finally:
        await hub.shutdown()

    # 3) A cancelled while in flight, upstream then succeeds: B holds, A does not
    up = _Upstream("s1")
    hub, _clock, _alerts = _hub(up)
    try:
        up.hold.add(("s1", "subscribe_quote"))
        ta = asyncio.create_task(hub.subscribe(a, [X], rollback_failed=True))
        await _until(lambda: len(up.held) == 1)
        tb = asyncio.create_task(hub.subscribe(b, [X], rollback_failed=True))
        await asyncio.sleep(0.01)
        ta.cancel()
        with pytest.raises(asyncio.CancelledError):
            await ta
        assert hub._sub_owners[X] == {b.caller_id}
        up.release()
        rb = await tb
        assert rb.subscribed == [X] and hub._sub_owners[X] == {b.caller_id} and up.n("subscribe_quote") == 1
        _assert_owned_are_confirmed(hub, a, b)
    finally:
        await hub.shutdown()

    # 4) whole_market: filter updates are serialized and shared the same way
    up = _Upstream("s1")
    hub, _clock, _alerts = _hub(up, sub_mode="whole_market")
    try:
        up.hold.add(("s1", "subscribe_whole_quote"))
        ta = asyncio.create_task(hub.subscribe(a, [X], rollback_failed=True))
        await _until(lambda: len(up.held) == 1)
        tb = asyncio.create_task(hub.subscribe(b, [X], rollback_failed=True))
        await asyncio.sleep(0.01)
        assert len(up.held) == 1  # B's update waits for the in-flight one (serialized)
        up.release(exc=GatewayError("E_QMT_REJECTED", "filter update rejected"))
        ea = await asyncio.gather(ta, return_exceptions=True)
        await _until(lambda: len(up.held) == 1)  # B's own (later) filter round still runs
        up.release()
        eb = await asyncio.gather(tb, return_exceptions=True)
        assert isinstance(ea[0], GatewayError) and ea[0] is eb[0]  # B shared A's step and its error
        assert X not in hub._sub_owners
        _assert_owned_are_confirmed(hub, a, b)

        ta = asyncio.create_task(hub.subscribe(a, [X], rollback_failed=True))
        await _until(lambda: len(up.held) == 1)
        tb = asyncio.create_task(hub.subscribe(b, [X], rollback_failed=True))
        await asyncio.sleep(0.01)
        ta.cancel()
        with pytest.raises(asyncio.CancelledError):
            await ta
        assert up.held[0][2] == [X]
        up.release()
        await _until(lambda: len(up.held) == 1)
        up.release()
        rb = await tb
        assert rb.subscribed == [X] and hub._sub_owners[X] == {b.caller_id}
        assert hub._remote_whole_filter["s1"] == {X}
        _assert_owned_are_confirmed(hub, a, b)
    finally:
        await hub.shutdown()

    # 5) Source switch while the 0 -> 1 request is in flight on the old source
    for old_ok in (False, True):
        up = _Upstream("s1", "s2")
        hub, _clock, _alerts = _hub(up, sources=("s1", "s2"))
        try:
            await hub.subscribe(c, ["600000.SH"])
            up.hold.add(("s1", "subscribe_quote"))
            ta = asyncio.create_task(hub.subscribe(a, [X], rollback_failed=True))
            await _until(lambda: len(up.held) == 1)
            tb = asyncio.create_task(hub.subscribe(b, [X], rollback_failed=True))
            await asyncio.sleep(0.01)
            up.ready["s1"] = False
            await hub.on_agent_disconnected("s1")  # failover: resync desired (incl. X) onto s2
            assert hub.active_source_agent_id == "s2" and up.n("subscribe_quote", X, agent="s2") == 1
            # The replaced source's late reply (success or error) decides nothing: X is judged by s2's confirmation.
            if old_ok:
                up.release()
            else:
                up.release(exc=GatewayError(E_AGENT_OFFLINE, "agent disconnected"))
            ra, rb = await asyncio.gather(ta, tb)
            assert ra.subscribed == rb.subscribed == [X] and ra.source_agent_id == "s2"
            assert hub._sub_owners[X] == {a.caller_id, b.caller_id} and X in hub._confirmed_upstream
            assert up.n("subscribe_quote", X, agent="s2") == 1
            _assert_owned_are_confirmed(hub, a, b)
        finally:
            await hub.shutdown()

    # 6) The replaced source's late success never confirms for the current source (R1 P1-7):
    #    a) s2 rejected X in the failover resync -> both see the rejection and roll back their own owners;
    #    b) no source at failover, s2 ready later -> the late s1 success re-subscribes X on s2;
    #    c) as b) but s2 fails the re-subscribe -> both get the error, exact rollback (c keeps its own symbol).
    for case in ("rejected", "resubscribe", "resubscribe_fails"):
        up = _Upstream("s1", "s2")
        hub, _clock, _alerts = _hub(up, sources=("s1", "s2"))
        try:
            await hub.subscribe(c, ["600000.SH"])
            up.hold.add(("s1", "subscribe_quote"))
            ta = asyncio.create_task(hub.subscribe(a, [X], rollback_failed=True))
            await _until(lambda: len(up.held) == 1)
            tb = asyncio.create_task(hub.subscribe(b, [X], rollback_failed=True))
            await asyncio.sleep(0.01)
            up.ready["s1"] = False
            if case == "rejected":
                up.rejects[X] = "E_QMT_PERMISSION"
            else:
                up.ready["s2"] = False
            await hub.on_agent_disconnected("s1")
            if case != "rejected":
                assert hub.active_source_agent_id is None
                up.ready["s2"] = True
                if case == "resubscribe_fails":
                    up.fail["subscribe_quote"] = GatewayError("E_QMT_REJECTED", "rejected by s2")
            up.release()  # s1's success arrives after the switch
            if case == "rejected":
                ra, rb = await asyncio.gather(ta, tb)
                assert ra.failed == rb.failed == {X: "E_QMT_PERMISSION"} and ra.subscribed == rb.subscribed == []
                assert X not in hub._sub_owners and X not in hub._confirmed_upstream
            elif case == "resubscribe":
                ra, rb = await asyncio.gather(ta, tb)
                assert ra.subscribed == rb.subscribed == [X] and ra.source_agent_id == "s2"
                assert up.n("subscribe_quote", X, agent="s2") == 1 and X in hub._confirmed_upstream
                assert hub._sub_owners[X] == {a.caller_id, b.caller_id}
            else:
                ea, eb = await asyncio.gather(ta, tb, return_exceptions=True)
                assert isinstance(ea, GatewayError) and ea is eb and ea.code == "E_QMT_REJECTED"
                assert X not in hub._sub_owners and X not in hub._confirmed_upstream
                assert hub._sub_owners["600000.SH"] == {c.caller_id}
            _assert_owned_are_confirmed(hub, a, b)
        finally:
            await hub.shutdown()


async def test_nb_qte_24_only_confirmed_upstream_counts_as_subscribed() -> None:
    """T-NB-QTE-24: lingering / reuse is limited to upstream-confirmed symbols; anything else re-subscribes."""
    a, b = _nb("a"), _nb("b")
    bench = CallerContext.internal("bench")

    # 1) A (sole owner) leaves while its 0 -> 1 is in flight; the shared request then fails explicitly
    for b_outcome in ("ok", "rejected", "error"):
        up = _Upstream("s1")
        hub, _clock, _alerts = _hub(up)
        try:
            up.hold.add(("s1", "subscribe_quote"))
            ta = asyncio.create_task(hub.subscribe(a, [X], rollback_failed=True))
            await _until(lambda: len(up.held) == 1)
            assert hub.release_caller(a.caller_id) == [X]
            up.hold.clear()
            up.release(exc=GatewayError("E_QMT_REJECTED", "rejected"))
            with pytest.raises(GatewayError):
                await ta
            assert X not in hub._linger_deadlines and X not in hub._confirmed_upstream and X not in hub._sub_owners

            # B within the original linger period really subscribes upstream
            if b_outcome == "rejected":
                up.rejects[X] = "E_QMT_PERMISSION"
            elif b_outcome == "error":
                up.fail["subscribe_quote"] = GatewayError("E_QMT_REJECTED", "rejected")
            n = up.n("subscribe_quote", X)
            if b_outcome == "error":
                with pytest.raises(GatewayError):
                    await hub.subscribe(b, [X], rollback_failed=True)
            else:
                res = await hub.subscribe(b, [X], rollback_failed=True)
                assert res.subscribed == ([X] if b_outcome == "ok" else [])
            assert up.n("subscribe_quote", X) == n + 1
            if b_outcome == "ok":
                assert hub._sub_owners[X] == {b.caller_id} and _receives(hub, X, 1_000)
            else:
                assert X not in hub._sub_owners
            _assert_owned_are_confirmed(hub, b)
        finally:
            await hub.shutdown()

    # 2) Control: success -> confirmed + linger, B reuses it; unknown outcome -> queued unsubscribe
    for outcome in ("ok", "timeout"):
        up = _Upstream("s1")
        hub, _clock, _alerts = _hub(up)
        try:
            up.hold.add(("s1", "subscribe_quote"))
            ta = asyncio.create_task(hub.subscribe(a, [X], rollback_failed=True))
            await _until(lambda: len(up.held) == 1)
            hub.release_caller(a.caller_id)
            up.hold.clear()
            up.release(exc=GatewayError(E_TIMEOUT, "timed out") if outcome == "timeout" else None)
            await asyncio.gather(ta, return_exceptions=True)
            if outcome == "ok":
                assert X in hub._confirmed_upstream and X in hub._linger_deadlines
                await hub.subscribe(b, [X], rollback_failed=True)
                assert up.n("subscribe_quote", X) == 1 and hub._sub_owners[X] == {b.caller_id}
            else:
                assert X in hub._pending_unsub and X not in hub._linger_deadlines
                assert X not in hub._confirmed_upstream
        finally:
            await hub.shutdown()

    # 3) Legacy failed owner: release -> pending unsubscribe; a NB subscribe never trusts the legacy holder
    up = _Upstream("s1")
    up.rejects[REJ] = "E_QMT_PERMISSION"
    hub, _clock, _alerts = _hub(up)
    try:
        res = await hub.subscribe(bench, [REJ])
        assert res.failed == {REJ: "E_QMT_PERMISSION"} and hub._sub_owners[REJ] == {bench.caller_id}
        res = await hub.subscribe(a, [REJ], rollback_failed=True)
        assert up.n("subscribe_quote", REJ) == 2  # really asked again
        assert res.failed == {REJ: "E_QMT_PERMISSION"} and res.subscribed == []
        assert hub._sub_owners[REJ] == {bench.caller_id}
        assert up.added_log == [("s1", [REJ])]  # only the legacy call recorded the rejected key
        await hub.unsubscribe(bench, [REJ])
        assert REJ in hub._pending_unsub and REJ not in hub._linger_deadlines
    finally:
        await hub.shutdown()

    # 4) Source switch cleared the confirmations, old owner still there, resync not done: NB reaches upstream
    up = _Upstream("s1", "s2")
    hub, _clock, _alerts = _hub(up, sources=("s1", "s2"))
    try:
        await hub.subscribe(bench, [X])
        up.ready["s1"] = False
        up.hold.add(("s2", "subscribe_quote"))
        failover = asyncio.create_task(hub.on_agent_disconnected("s1"))
        await _until(lambda: len(up.held) == 1)  # resync on s2 in flight
        assert hub.active_source_agent_id == "s2" and X not in hub._confirmed_upstream
        tb = asyncio.create_task(hub.subscribe(b, [X], rollback_failed=True))
        await _until(lambda: len(up.held) == 2)
        assert up.n("subscribe_quote", X, agent="s2") == 2
        up.hold.clear()
        up.release()
        up.release()
        await failover
        rb = await tb
        assert rb.subscribed == [X] and hub._sub_owners[X] == {bench.caller_id, b.caller_id}
        _assert_owned_are_confirmed(hub, b)
    finally:
        await hub.shutdown()

    # 5) Linger expiry: tick() unsubscribes upstream and drops the confirmation; re-subscribing asks again
    up = _Upstream("s1")
    hub, clock, _alerts = _hub(up, linger_s=5.0)
    try:
        await hub.subscribe(a, [X], rollback_failed=True)
        await hub.unsubscribe(a, [X])
        assert X in hub._linger_deadlines and X in hub._confirmed_upstream
        clock.advance(5.0)
        hub.tick()
        assert X not in hub._confirmed_upstream  # popped synchronously, before the async unsubscribe
        await _until(lambda: up.n("unsubscribe_quote", X) == 1 and not hub._bg_tasks)
        assert hub._pending_unsub == {} and X not in hub._confirmed_upstream
        await hub.subscribe(b, [X], rollback_failed=True)
        assert up.n("subscribe_quote", X) == 2 and _receives(hub, X, 2_000)

        # Re-subscribing while the expiry unsubscribe RPC is still in flight also reaches upstream
        await hub.unsubscribe(b, [X])
        up.hold.add(("s1", "unsubscribe_quote"))
        clock.advance(5.0)
        hub.tick()
        await _until(lambda: len(up.held) == 1)
        await hub.subscribe(a, [X], rollback_failed=True)
        assert up.n("subscribe_quote", X) == 3 and X in hub._confirmed_upstream
        up.hold.clear()
        up.release()
        await _until(lambda: not hub._bg_tasks)
        assert hub._sub_owners[X] == {a.caller_id}
    finally:
        await hub.shutdown()

    # 6) Ready resync: a rejected key a legacy caller still holds is never confirmed
    up = _Upstream("s1")
    up.rejects[REJ] = "E_QMT_PERMISSION"
    hub, _clock, _alerts = _hub(up)
    try:
        await hub.subscribe(bench, [REJ, "600000.SH"])
        assert up.reported["s1"] == {REJ, "600000.SH"}  # legacy accounting records the rejected key
        await hub.sync_after_ready("s1")  # local report lists REJ: still not confirmed
        assert REJ not in hub._confirmed_upstream and "600000.SH" in hub._confirmed_upstream

        up.ready["s1"] = False
        await hub.on_agent_disconnected("s1")
        up.reported["s1"] = set()  # re-registered with no active subscriptions
        up.ready["s1"] = True
        await hub.sync_after_ready("s1")
        assert up.calls[-1] == ("s1", "subscribe_quote", [REJ, "600000.SH"])
        assert REJ not in hub._confirmed_upstream and "600000.SH" in hub._confirmed_upstream
        assert hub._sub_owners[REJ] == {bench.caller_id}
        res = await hub.subscribe(a, [REJ], rollback_failed=True)
        assert up.n("subscribe_quote", REJ) == 3 and res.failed == {REJ: "E_QMT_PERMISSION"}
    finally:
        await hub.shutdown()
