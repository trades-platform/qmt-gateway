"""SDK handler fail-stop and background re-subscription (design D21 "重订阅任务", tasks §20.6): T-NB-SDK-36..39 and
T-NB-SDK-58.

Batch/lock/desired-set races are scripted on a :class:`FakeNbServer` (async ``rpc_handler`` gates hold a batch in
flight); T-NB-SDK-37/38 also run against the real hub (``NbHarness`` + ``ScriptedAgent`` as the quote source; quotes
enter through ``QuoteHub.ingest_rows``).
"""

from __future__ import annotations

import asyncio
import itertools
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.constants import E_BUSY, E_FORBIDDEN, E_QUOTE_SOURCE_UNAVAILABLE
from qmt_gateway.core.quotes import QuoteHub
from qmt_gateway.errors import GatewayError
from qmt_gateway.sdk import ClientFailedError, ClientHandlers, ClientState, NbEvent
from tests.helpers.nb_client import Frame
from tests.helpers.nb_fake_server import EPOCH_A, NO_REPLY, STOCK, FakeConn, FakeNbServer, sdk_client
from tests.helpers.nb_harness import NbHarness
from tests.helpers.nb_sdk_kit import advance, drop_session, handshake, hub_client, live, read_store, tick_until
from tests.helpers.scripted_agent import connect_ready_agent
from tests.helpers.transport_kit import wait_until

SRC = "htsc-01"
QUOTES_CFG: dict[str, Any] = {"source_agents": [SRC], "prefill_on_subscribe": False, "unsubscribe_linger_s": 5}
SYMS_1200 = [f"{600000 + i:06d}.SH" for i in range(1200)]
_TS = itertools.count(1765000000000)


def _ok(syms: list[str]) -> dict[str, Any]:
    return {"subscribed": syms, "newly_subscribed": syms, "failed": {}}


def _m(f: Frame) -> str | None:
    return f.env.m if f.env is not None else None


def _push(h: NbHarness, *syms: str) -> None:
    """One LVC update per symbol through the quote hub (synchronous fan-out to subscribed sessions)."""
    ts = next(_TS)
    book: list[Any] = [[10.49] * 5, [1] * 5, [10.51] * 5, [1] * 5]
    rows = [[s, ts, 10.5, 10.4, 10.6, 10.3, 10.45, 100, 1050.0, *book, 0] for s in syms]
    _qh(h).ingest_rows(SRC, rows, h.clock.now_us())


def _qh(h: NbHarness) -> QuoteHub:
    qh: QuoteHub = h.svc._app.quotes
    return qh


async def _reconnect_live(srv: FakeNbServer, index: int, clock: FakeClock) -> FakeConn:
    conn, _ = await handshake(srv, index, clock=clock)
    conn.replay_done_all()
    return conn


# ============================================================================================ 36


async def test_nb_sdk_36_handler_exception_fail_stop_and_redelivery(tmp_path: Path) -> None:
    clock = FakeClock()
    store = tmp_path / "seq.json"
    poison = {3}
    seen: list[int] = []

    def on_event(ev: NbEvent) -> None:
        if ev.seq in poison:
            raise ValueError("strategy bug")
        seen.append(ev.seq)

    async with FakeNbServer("tcp") as srv:
        cli, conn = await live(srv, clock, seq_store_path=str(store), handlers=ClientHandlers(on_event=on_event))
        for seq in (1, 2, 3, 4):
            conn.event(STOCK, seq, pseq=seq - 1)
        with pytest.raises(ClientFailedError) as ei:
            await asyncio.wait_for(cli.wait_closed(), 5)
        assert ei.value.reason == "handler_error" and isinstance(ei.value.__cause__, ValueError)
        assert cli.state is ClientState.FAILED and seen == [1, 2] and cli.cursors == {STOCK: 2}
        await conn.wait_closed()
        await advance(clock, 30.0, step=1.0)
        assert srv.connections == 1  # fail-stop: no reconnect
        await cli.close()
        assert read_store(store)["accounts"][STOCK]["seq"] == 2  # the failed event did not advance the cursor

        poison.clear()  # the strategy is fixed and restarted: event 3 is delivered again
        cli2 = sdk_client(srv, clock=clock, seq_store_path=str(store), handlers=ClientHandlers(on_event=on_event))
        await cli2.start()
        conn2, hello = await handshake(srv, 1)
        assert hello["last_seq_map"] == {STOCK: 2}
        conn2.event(STOCK, 3, pseq=2)
        conn2.event(STOCK, 4, pseq=3)
        conn2.replay_done(STOCK, 4, owner_head=4)
        await asyncio.wait_for(cli2.wait_ready(), 5)
        assert seen == [1, 2, 3, 4]
        await cli2.close()

    # Any handler: an async on_account_status raising stops the client the same way.
    async def on_status(st: Any) -> None:
        raise RuntimeError("status handler bug")

    async with FakeNbServer("tcp") as srv:
        cli3, conn3 = await live(srv, clock, handlers=ClientHandlers(on_account_status=on_status))
        conn3.account_status(STOCK, state_ver=1)
        with pytest.raises(ClientFailedError) as ei:
            await asyncio.wait_for(cli3.wait_closed(), 5)
        assert ei.value.reason == "handler_error" and isinstance(ei.value.__cause__, RuntimeError)
        await cli3.close()


# ============================================================================================ 37 / 38


async def test_nb_sdk_37_resubscribe_1200_in_batches_live_not_waiting(tmp_path: Path) -> None:
    clock = FakeClock()
    gate = asyncio.Event()
    wire: list[int] = []

    async def rpc(c: FakeConn, f: Frame) -> Any:
        if _m(f) != "subscribe_quotes":
            return NO_REPLY
        syms = list(f.p["symbols"])
        if c.index > 1:
            wire.append(len(syms))
            await gate.wait()
        return _ok(syms)

    quotes: list[str] = []
    async with FakeNbServer("tcp") as srv:
        srv.rpc_handler = rpc
        cli, conn = await live(srv, clock, handlers=ClientHandlers(on_quote=lambda q: quotes.append(q.symbol)))
        for i in range(0, 1200, 400):
            await cli.subscribe_quotes(SYMS_1200[i : i + 400])
        assert len(cli.desired_symbols) == 1200
        conn.abort()
        conn2 = await _reconnect_live(srv, 1, clock)
        await asyncio.wait_for(cli.wait_ready(), 5)
        await wait_until(lambda: wire == [500])
        assert cli.state is ClientState.LIVE and wire == [500]  # LIVE while the first batch is still in flight
        gate.set()
        await wait_until(lambda: wire == [500, 500, 200])
        await wait_until(lambda: cli.stats.resubscribe_batches[-3:] == [500, 500, 200])
        sent = [s for f in conn2.received("rpc_req") if _m(f) == "subscribe_quotes" for s in f.p["symbols"]]
        assert sorted(sent) == SYMS_1200
        conn2.quote(SYMS_1200[-1])
        await wait_until(lambda: quotes == [SYMS_1200[-1]])
        await cli.close()

    # The real hub accepts the three batches: every symbol is held by the new session and quotes flow.
    got: list[str] = []
    async with NbHarness(tmp_path, extra={"quotes": dict(QUOTES_CFG)}) as h:
        hc = hub_client(h, handlers=ClientHandlers(on_quote=lambda q: got.append(q.symbol)))
        await hc.start()
        await asyncio.wait_for(hc.wait_ready(), 5)
        for i in range(0, 1200, 400):
            res = await hc.subscribe_quotes(SYMS_1200[i : i + 400])
            assert res.failed == {}
        drop_session(h)
        await tick_until(h.clock, lambda: hc.stats.sessions == 2 and hc.state is ClientState.LIVE)
        await wait_until(lambda: hc.stats.resubscribe_batches[-3:] == [500, 500, 200])
        sess = h.session_of("alpha1")
        assert sess is not None and sess.ctx is not None
        caller = sess.ctx.caller_id
        await wait_until(lambda: sum(caller in o for o in _qh(h)._sub_owners.values()) == 1200)
        # The owners are held inside the facade call; the session joins the fan-out index only once it returned.
        await wait_until(lambda: sess.quote_symbols >= set(SYMS_1200))
        _push(h, SYMS_1200[0], SYMS_1200[-1])
        await wait_until(lambda: sorted(got) == [SYMS_1200[0], SYMS_1200[-1]])
        await hc.close()


async def test_nb_sdk_38_resubscribe_quote_source_unavailable_stays_live(tmp_path: Path) -> None:
    syms = ["600000.SH", "000001.SZ"]
    failed: list[tuple[list[str], str]] = []
    got: list[str] = []
    async with NbHarness(tmp_path, extra={"quotes": dict(QUOTES_CFG)}) as h:
        hc = hub_client(
            h,
            handlers=ClientHandlers(
                on_quote=lambda q: got.append(q.symbol),
                on_subscribe_failed=lambda s, err: failed.append((list(s), err.code)),
            ),
        )
        await hc.start()
        await asyncio.wait_for(hc.wait_ready(), 5)
        await hc.subscribe_quotes(syms)
        assert h.agent is not None
        h.agent.close()  # the only quote source goes away
        await wait_until(lambda: _qh(h)._select_source_agent_ex()[0] is None)
        drop_session(h)
        await tick_until(h.clock, lambda: hc.stats.sessions == 2 and bool(failed))
        assert failed[0] == (syms, E_QUOTE_SOURCE_UNAVAILABLE)
        assert hc.state is ClientState.LIVE and hc.stats.sessions == 2  # the failure never ends the session
        await advance(h.clock, 6.0, step=0.5)  # in-session retries keep failing meanwhile
        assert len(failed) >= 2 and hc.state is ClientState.LIVE and hc.stats.sessions == 2

        h.agent = await connect_ready_agent(h.svc)  # the source is back: the next retry completes
        n_failed = len(failed)

        def delivered() -> bool:
            _push(h, *syms)
            return sorted(set(got)) == sorted(syms)

        await tick_until(h.clock, delivered, step=0.5)
        await asyncio.sleep(0.05)
        assert hc.state is ClientState.LIVE and hc.stats.sessions == 2 and len(failed) <= n_failed + 1
        await hc.close()


# ============================================================================================ 39


async def test_nb_sdk_39_unknown_frame_type_ignored() -> None:
    clock = FakeClock()
    seen: list[int] = []
    async with FakeNbServer("tcp") as srv:
        cli = sdk_client(srv, clock=clock, handlers=ClientHandlers(on_event=lambda e: seen.append(e.seq)))
        await cli.start()
        conn, _ = await handshake(srv, 0)
        conn.send_env("x_future", p={"anything": 1})  # during REPLAYING
        conn.replay_done(STOCK, 0)
        await asyncio.wait_for(cli.wait_ready(), 5)
        conn.send_env("x_future", p={"anything": 2})
        conn.send_env("quote_v9", acc=STOCK, seq=99, p=[1, 2, 3])
        conn.event(STOCK, 1, pseq=0)
        await wait_until(lambda: seen == [1])
        assert cli.stats.unknown_frames == 3
        assert cli.state is ClientState.LIVE and srv.connections == 1 and cli.stats.session_ends == []
        assert cli._book.stall.entries == {}
        await cli.close()


# ============================================================================================ 58


async def test_nb_sdk_58_unsubscribe_during_inflight_resubscribe_never_revives() -> None:
    clock = FakeClock()
    gate = asyncio.Event()
    failed: list[tuple[list[str], str]] = []
    quotes: list[str] = []

    async def rpc(c: FakeConn, f: Frame) -> Any:
        m = _m(f)
        if m == "unsubscribe_quotes":
            return {"unsubscribed": list(f.p["symbols"])}
        if m != "subscribe_quotes":
            return NO_REPLY
        syms = list(f.p["symbols"])
        if c.index == 2 and len([x for x in c.received("rpc_req") if _m(x) == "subscribe_quotes"]) == 1:
            await gate.wait()  # the background batch is in flight ...
            raise GatewayError(E_BUSY, "busy")  # ... and then fails
        return _ok(syms)

    async with FakeNbServer("tcp") as srv:
        srv.rpc_handler = rpc
        cli, conn = await live(
            srv,
            clock,
            handlers=ClientHandlers(
                on_quote=lambda q: quotes.append(q.symbol),
                on_subscribe_failed=lambda s, err: failed.append((list(s), err.code)),
            ),
        )
        await cli.subscribe_quotes(["600000.SH", "000001.SZ"])
        conn.abort()
        conn2 = await _reconnect_live(srv, 1, clock)
        await asyncio.wait_for(cli.wait_ready(), 5)
        first = await conn2.recv("rpc_req", pred=lambda f: _m(f) == "subscribe_quotes")
        assert sorted(first.p["symbols"]) == ["000001.SZ", "600000.SH"]
        unsub = asyncio.create_task(cli.unsubscribe_quotes(["600000.SH"]))
        await asyncio.sleep(0.05)
        assert cli.desired_symbols == ["000001.SZ"] and not unsub.done()  # removed first, sent after the batch
        gate.set()
        assert (await asyncio.wait_for(unsub, 5)).unsubscribed == ["600000.SH"]
        await wait_until(lambda: len(failed) == 1)
        assert failed == [(["000001.SZ"], E_BUSY)]  # only still-desired symbols are reported
        await tick_until(clock, lambda: len([f for f in conn2.received("rpc_req") if _m(f) == "subscribe_quotes"]) == 2)
        reqs = [(_m(f), sorted(f.p["symbols"])) for f in conn2.received("rpc_req")]
        assert reqs == [
            ("subscribe_quotes", ["000001.SZ", "600000.SH"]),
            ("unsubscribe_quotes", ["600000.SH"]),
            ("subscribe_quotes", ["000001.SZ"]),  # the retry never revives 600000.SH
        ]
        conn2.quote("600000.SH", 5)
        conn2.quote("000001.SZ", 6)
        await wait_until(lambda: quotes == ["000001.SZ"])
        await advance(clock, 20.0, step=0.5)
        later = [s for f in conn2.received("rpc_req") if _m(f) == "subscribe_quotes" for s in f.p["symbols"]][3:]
        assert "600000.SH" not in later and quotes == ["000001.SZ"] and cli.desired_symbols == ["000001.SZ"]
        await cli.close()

    # A whole-call rejection only undoes what the call added: symbols desired before stay desired and keep quoting.
    rejected = asyncio.Event()

    def rpc2(c: FakeConn, f: Frame) -> Any:
        if _m(f) != "subscribe_quotes":
            return NO_REPLY
        syms = list(f.p["symbols"])
        if len(syms) > 1:
            rejected.set()
            raise GatewayError(E_FORBIDDEN, "quota", data={"reason": "max_quote_symbols"})
        return _ok(syms)

    quotes.clear()
    async with FakeNbServer("tcp") as srv:
        srv.rpc_handler = rpc2
        cli, conn = await live(srv, clock, handlers=ClientHandlers(on_quote=lambda q: quotes.append(q.symbol)))
        await cli.subscribe_quotes(["600000.SH"])
        with pytest.raises(GatewayError) as ei:
            await cli.subscribe_quotes(["600000.SH", "000001.SZ"])
        assert ei.value.code == E_FORBIDDEN and rejected.is_set()
        assert cli.desired_symbols == ["600000.SH"]
        conn.quote("000001.SZ", 1)
        conn.quote("600000.SH", 2)
        await wait_until(lambda: quotes == ["600000.SH"])
        conn.abort()  # and it is still re-subscribed after a reconnect
        conn2 = await _reconnect_live(srv, 1, clock)
        req = await conn2.recv("rpc_req", pred=lambda f: _m(f) == "subscribe_quotes")
        assert req.p["symbols"] == ["600000.SH"]
        await cli.close()

    # Two overlapping subscribes of a NEW symbol, both rejected (per-symbol failed, then whole-call E_FORBIDDEN):
    # the second rejection must not fall back to the first call's pending entry -- nothing left to retry.
    mode = ["failed"]

    def rpc3(c: FakeConn, f: Frame) -> Any:
        if _m(f) != "subscribe_quotes":
            return NO_REPLY
        syms = list(f.p["symbols"])
        if "000001.SZ" not in syms:
            return _ok(syms)
        if mode[0] == "failed":
            ok = [x for x in syms if x != "000001.SZ"]
            return {"subscribed": ok, "newly_subscribed": ok, "failed": {"000001.SZ": "E_INVALID_PARAM"}}
        raise GatewayError(E_FORBIDDEN, "quota", data={"reason": "max_quote_symbols"})

    failed.clear()
    async with FakeNbServer("tcp") as srv:
        srv.rpc_handler = rpc3
        cli, conn = await live(
            srv, clock, handlers=ClientHandlers(on_subscribe_failed=lambda s, err: failed.append((list(s), err.code)))
        )
        await cli.subscribe_quotes(["600000.SH"])
        r1, r2 = await asyncio.gather(cli.subscribe_quotes(["000001.SZ"]), cli.subscribe_quotes(["000001.SZ"]))
        assert r1.failed == r2.failed == {"000001.SZ": "E_INVALID_PARAM"}
        assert cli.desired_symbols == ["600000.SH"]
        mode[0] = "forbidden"
        outs = await asyncio.gather(
            cli.subscribe_quotes(["000001.SZ", "600519.SH"]),
            cli.subscribe_quotes(["000001.SZ"]),
            return_exceptions=True,
        )
        assert all(isinstance(o, GatewayError) and o.code == E_FORBIDDEN for o in outs)
        assert cli.desired_symbols == ["600000.SH"]  # the confirmed symbol survives, the rejected ones are gone
        conn.abort()
        conn2 = await _reconnect_live(srv, 1, clock)
        await asyncio.wait_for(cli.wait_ready(), 5)
        await advance(clock, 60.0, step=0.5)
        subs = [f.p["symbols"] for f in conn2.received("rpc_req") if _m(f) == "subscribe_quotes"]
        assert subs == [["600000.SH"]] and failed == []
        await cli.close()

    # A subscribe answered by a session that ended before the call resumed, while the next session is already
    # established: the stale answer never marks the new session confirmed -- the new session re-subscribes it.
    async with FakeNbServer("tcp") as srv:
        srv.rpc_handler = lambda c, f: _ok(list(f.p["symbols"])) if _m(f) == "subscribe_quotes" else NO_REPLY
        cli, conn = await live(srv, clock)
        srv.auto_ack = {"seq_epoch": EPOCH_A}
        srv.on_established = lambda c: c.replay_done_all()
        orig = cli._call_with_gen
        stale: list[Any] = []

        async def racing(*a: Any, **kw: Any) -> Any:
            used, res = await orig(*a, **kw)
            if not stale:
                stale.append(used)
                conn.abort()  # the answer arrived; the session dies before the caller resumes
                await tick_until(clock, lambda: cli._gen is not used and cli._gen is not None and cli._gen.usable)
            return used, res

        cli._call_with_gen = racing  # type: ignore[method-assign]
        res = await cli.subscribe_quotes(["600000.SH"])
        assert res.subscribed == ["600000.SH"] and cli.desired_symbols == ["600000.SH"]
        gen2 = cli._gen
        assert gen2 is not None and gen2 is not stale[0]
        conn2 = srv.conns[-1]
        req = await conn2.recv("rpc_req", pred=lambda f: _m(f) == "subscribe_quotes")
        assert req.p["symbols"] == ["600000.SH"]
        await wait_until(lambda: "600000.SH" in gen2.sub_confirmed)
        await cli.close()

    # Cancellation: before the request left this process the desire is rolled back (no ghost re-subscription);
    # after it was sent the outcome is unknown and the background re-subscription converges instead.
    hold = asyncio.Event()

    async def rpc4(c: FakeConn, f: Frame) -> Any:
        if _m(f) != "subscribe_quotes":
            return NO_REPLY
        syms = list(f.p["symbols"])
        if "600519.SH" in syms and not hold.is_set():
            await hold.wait()
        return _ok(syms)

    async with FakeNbServer("tcp") as srv:
        srv.rpc_handler = rpc4
        cli, conn = await live(srv, clock)
        first = asyncio.create_task(cli.subscribe_quotes(["600519.SH"]))  # sent, answer held: owns the lock
        await conn.recv("rpc_req", pred=lambda f: _m(f) == "subscribe_quotes")
        queued = asyncio.create_task(cli.subscribe_quotes(["000002.SZ"]))  # waits for the lock: never sent
        await asyncio.sleep(0.02)
        queued.cancel()
        with pytest.raises(asyncio.CancelledError):
            await queued
        assert "000002.SZ" not in cli.desired_symbols
        first.cancel()  # already sent: kept desired, re-subscribed in the background
        with pytest.raises(asyncio.CancelledError):
            await first
        assert cli.desired_symbols == ["600519.SH"]
        hold.set()
        await wait_until(lambda: len([f for f in conn.received("rpc_req") if _m(f) == "subscribe_quotes"]) == 2)
        await wait_until(lambda: cli._gen is not None and "600519.SH" in cli._gen.sub_confirmed)
        # not sent because no session exists: cancelled while waiting for one -> rolled back
        conn.abort()
        await wait_until(lambda: cli.state is ClientState.BACKOFF)
        waiting = asyncio.create_task(cli.subscribe_quotes(["000003.SZ"]))
        await asyncio.sleep(0.02)
        assert "000003.SZ" in cli.desired_symbols
        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting
        assert cli.desired_symbols == ["600519.SH"]
        await cli.close()
        subs = [
            s for c in srv.conns for f in c.received("rpc_req") if _m(f) == "subscribe_quotes" for s in f.p["symbols"]
        ]
        assert "000002.SZ" not in subs and "000003.SZ" not in subs
