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
from qmt_gateway.constants import E_AGENT_OFFLINE, E_TIMEOUT
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.quotes import LatestValueQueue, QuoteHub
from qmt_gateway.domain.models import QuoteSnapshot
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

    async def rpc(self, agent_id: str, method: str, params: dict[str, Any], **_kw: Any) -> dict[str, Any]:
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


def _owned_by(hub: QuoteHub, ctx: CallerContext) -> set[str]:
    return {s for s, owners in hub._sub_owners.items() if ctx.caller_id in owners}


def _assert_owned_are_confirmed(hub: QuoteHub, *callers: CallerContext) -> None:
    """No northbound caller holds a symbol the current source never confirmed."""
    for ctx in callers:
        assert _owned_by(hub, ctx) <= hub._confirmed_upstream, (ctx.caller_id, _owned_by(hub, ctx))


async def test_rollback_failed_leaves_no_owner_after_timeout_cancel_or_partial_failure() -> None:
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


async def test_release_caller_releases_subscribed_and_inflight_synchronously() -> None:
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


async def test_unsubscribe_succeeds_while_upstream_offline_and_tick_retries() -> None:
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


# ---- LVC writer isolation across quote sources ----


def _row(sym: str, ts_ms: int, last: float) -> list[Any]:
    return [sym, ts_ms, last, last, last, last, last, 1, 1.0, [last] * 5, [1] * 5, [last] * 5, [1] * 5, 0]


def _standby_quote(sym: str, ts_ms: int, last_e4: int) -> QuoteSnapshot:
    return QuoteSnapshot(
        symbol=sym, level="LEVEL_1", exch_ts_ms=ts_ms, recv_us=0, last_e4=last_e4,
        bid_px_e4=[], bid_vol=[], ask_px_e4=[], ask_vol=[], stale=False,
    )


def _drain(sink: LatestValueQueue) -> list[int | None]:
    out = [q.last_e4 for q in sink._buf.values()]
    sink._buf.clear()
    return out


async def test_agent_failover_accepts_slower_clock_and_drops_replaced_agent_rows() -> None:
    up = _Upstream("s1", "s2")
    hub, clock, _alerts = _hub(up, sources=("s1", "s2"))
    sink = LatestValueQueue([X])
    hub.add_sink(sink)
    await hub.subscribe(_nb("a"), [X])
    hub.ingest_rows("s1", [_row(X, 9_000, 10.0)], clock.now_us())
    hub.ingest_rows("s2", [_row(X, 9_500, 99.0)], clock.now_us())  # not the selected source
    assert _drain(sink) == [100_000]

    # A reconnect of the same Agent keeps the epoch, hence its timestamp guard.
    up.ready["s1"] = False
    up.ready["s2"] = False
    await hub.on_agent_disconnected("s1")
    up.ready["s1"] = True
    await hub.sync_after_ready("s1")
    hub.ingest_rows("s1", [_row(X, 8_000, 9.0)], clock.now_us())
    assert hub.source_epoch == 0 and _drain(sink) == []

    up.ready.update(s1=False, s2=True)
    await hub.on_agent_disconnected("s1")
    assert hub.source_epoch == 1
    hub.ingest_rows("s2", [_row(X, 5_000, 11.0)], clock.now_us())
    assert _drain(sink) == [110_000]
    hub.ingest_rows("s1", [_row(X, 9_900, 10.0)], clock.now_us())  # late row of the replaced Agent
    hub.ingest_rows("s2", [_row(X, 4_000, 12.0)], clock.now_us())  # regression within the epoch
    assert _drain(sink) == []
    assert hub.lvc[X].quote.last_e4 == 110_000 and hub.lvc[X].stale is False


async def test_standby_owns_lvc_until_ended_and_new_subscriptions_reach_qmt_afterwards() -> None:
    up = _Upstream("s1")
    hub, clock, _alerts = _hub(up)
    sink = LatestValueQueue([X, REJ])
    hub.add_sink(sink)
    await hub.subscribe(_nb("a"), [X])
    hub.ingest_rows("s1", [_row(X, 9_000, 10.0)], clock.now_us())
    _drain(sink)

    epoch = hub.begin_standby("tickflow")
    assert hub.lvc[X].stale is True
    assert hub.ingest_standby(epoch, [_standby_quote(X, 5_000, 101_000)]) == 1  # slower clock than QMT
    assert _drain(sink) == [101_000]
    q = hub.lvc[X].quote
    assert (q.source, q.source_epoch, q.bid_px_e4, q.stale) == ("tickflow", epoch, [], False)

    # QMT rows and QMT link flaps must not touch standby quotes.
    for pulled in (False, True):
        hub.ingest_rows("s1", [_row(X, 9_100, 88.0)], clock.now_us(), pulled=pulled)
    up.ready["s1"] = False
    await hub.on_agent_disconnected("s1")
    assert _drain(sink) == [] and hub.lvc[X].quote == q and hub.lvc[X].stale is False

    # An unchanged poll only proves freshness; same timestamp with a new price is still delivered.
    clock.advance(8.0)
    hub.ingest_standby(epoch, [_standby_quote(X, 5_000, 101_000)])
    clock.advance(8.0)
    assert _drain(sink) == [] and (await hub.get_snapshot([X], fallback=True))[X].stale is False
    hub.ingest_standby(epoch, [_standby_quote(X, 5_000, 102_000)])
    assert _drain(sink) == [102_000]

    # Subscribing works without any QMT source, and a symbol without data is reported as unavailable.
    calls_before = len(up.calls)
    res = await hub.subscribe(_nb("b"), [REJ])
    assert res.subscribed == [REJ] and res.source_agent_id is None and len(up.calls) == calls_before
    with pytest.raises(GatewayError):
        await hub.get_snapshot([REJ], fallback=True)
    hub.ingest_standby(epoch, [_standby_quote(REJ, 5_000, 50_000)])
    _drain(sink)

    up.ready["s1"] = True
    hub.end_standby("s1", [_row(X, 4_000, 10.3)])
    assert _drain(sink) == [103_000]  # seeded despite the older QMT clock
    assert hub.lvc[X].quote.source == "" and hub.lvc[X].stale is False
    assert hub.lvc[REJ].stale is True and hub.lvc[REJ].quote.source == "tickflow"
    assert hub.ingest_standby(epoch, [_standby_quote(X, 9_999, 1)]) == 0  # late poll result
    await _until(lambda: {X, REJ} <= hub._confirmed_upstream)
    assert up.n("subscribe_quote", REJ) == 1
    await hub.shutdown()


async def test_ending_standby_on_another_agent_hands_lvc_and_subscriptions_to_it() -> None:
    for s1_ready in (False, True):  # link loss vs. silent stall with s1 still READY
        up = _Upstream("s1", "s2")
        up.ready["s2"] = False
        hub, clock, _alerts = _hub(up, sources=("s1", "s2"))
        sink = LatestValueQueue([X])
        hub.add_sink(sink)
        await hub.subscribe(_nb("a"), [X])
        hub.ingest_rows("s1", [_row(X, 9_000, 10.0)], clock.now_us())
        if not s1_ready:
            up.ready["s1"] = False
            await hub.on_agent_disconnected("s1")
        standby_epoch = hub.begin_standby("tickflow")
        _drain(sink)

        up.ready["s2"] = True
        hub.end_standby("s2", [_row(X, 4_000, 11.5)])
        assert _drain(sink) == [115_000], s1_ready
        hub.ingest_rows("s2", [_row(X, 4_100, 11.6)], clock.now_us())  # live push before the resync ran
        hub.ingest_rows("s1", [_row(X, 9_900, 10.0)], clock.now_us())
        assert _drain(sink) == [116_000] and hub.lvc[X].stale is False, s1_ready
        assert X not in hub._confirmed_upstream, s1_ready  # s1's confirmation says nothing about s2

        await _until(lambda: not hub._bg_tasks)
        assert up.n("subscribe_quote", X, "s2") == 1 and X in hub._confirmed_upstream, s1_ready
        assert hub.active_source_agent_id == "s2" and hub.source_epoch == standby_epoch + 1, s1_ready
        if s1_ready:
            assert up.n("unsubscribe_quote", X, "s1") == 1
