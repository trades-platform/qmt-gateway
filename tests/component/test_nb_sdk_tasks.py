"""SDK task model (design D21 "任务模型", tasks §20.2): T-NB-SDK-10..14, T-NB-SDK-47..50 and T-NB-SDK-61.

Wire scripting uses :class:`tests.helpers.nb_fake_server.FakeNbServer` on a FakeClock (every SDK timer polls the
FakeClock, so heartbeats/liveness/backoff are driven by ``clock.advance``); T-NB-SDK-11 also idles against the real
hub (``NbHarness``). Real-time bounds (500 ms ping, 1 s RPC) are measured with ``time.perf_counter``.
"""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.constants import E_SESSION_CLOSED
from qmt_gateway.domain.models import OrderSnapshot
from qmt_gateway.sdk import ClientHandlers, ClientState, GatewayError, NbEvent, SdkUsageError
from tests.helpers.nb_client import Frame
from tests.helpers.nb_fake_server import (
    EPOCH_A,
    EPOCH_B,
    NO_REPLY,
    STOCK,
    FakeConn,
    FakeNbServer,
    sample_order,
    sdk_client,
)
from tests.helpers.nb_harness import NbHarness
from tests.helpers.nb_sdk_kit import (
    Gate,
    advance,
    handshake,
    hub_client,
    live,
    store_doc,
    tick_until,
    write_store,
)
from tests.helpers.transport_kit import wait_until

MiB = 1 << 20


def _events(conn: FakeConn, first: int, last: int, *, blob: int = 0) -> None:
    for seq in range(first, last + 1):
        conn.event(STOCK, seq, pseq=seq - 1, blob=blob)


def _subscribe_ok(c: FakeConn, f: Frame) -> Any:
    if f.env is not None and f.env.m == "subscribe_quotes":
        syms = list(f.p["symbols"])
        return {"subscribed": syms, "newly_subscribed": syms, "failed": {}}
    return NO_REPLY


# ============================================================================================ 10 / 11 / 12


async def _ping_rtt(conn: FakeConn, rid: int) -> float:
    t0 = time.perf_counter()
    conn.ping(rid)
    resp = await conn.recv("rpc_resp", pred=lambda f: f.id == rid, timeout=2)
    assert resp.e is None and isinstance(resp.p["server_us"], int)
    return time.perf_counter() - t0


async def test_nb_sdk_10_ping_answered_within_500ms_while_async_handler_blocked() -> None:
    clock = FakeClock()
    gate = Gate()

    async def on_event(ev: NbEvent) -> None:
        if ev.seq == 1:
            await gate.wait()

    async with FakeNbServer("tcp") as srv:
        cli, conn = await live(srv, clock, handlers=ClientHandlers(on_event=on_event))
        conn.event(STOCK, 1, pseq=0)
        await wait_until(lambda: gate.entered == 1)
        for rid in (101, 102, 103):
            if rid == 103:  # events queued behind the blocked handler (queue not full)
                _events(conn, 2, 4)
                await wait_until(lambda: cli.queue_depth()[0] == 3)
            assert await _ping_rtt(conn, rid) < 0.5
        assert gate.entered == 1 and cli.queue_depth()[2] is False  # still blocked, reading never paused
        assert cli.stats.pings_answered == 3
        gate.open()
        await wait_until(lambda: cli.cursors.get(STOCK) == 4)
        assert cli.state is ClientState.LIVE and srv.connections == 1
        await cli.close()


async def test_nb_sdk_11_idle_30s_session_not_hb_timeout(tmp_path: Path) -> None:
    clock = FakeClock()
    async with FakeNbServer("tcp") as srv:
        cli, conn = await live(srv, clock)  # hello_ack: hb_interval_ms=1000, hb_timeout_ms=10000
        for i in range(300):  # 30 s idle: only the server heartbeat (every 1 s) arrives
            if i % 10 == 0:
                conn.hb({STOCK: 0})
            await advance(clock, 0.1, pause=0.003)
        assert cli.state is ClientState.LIVE and srv.connections == 1 and cli.stats.session_ends == []
        assert len(conn.received("hb")) >= 29  # the client heartbeat kept going
        # Control: without any inbound frame the same session is ended after hb_timeout_ms.
        await tick_until(clock, lambda: bool(cli.stats.session_ends), step=0.1)
        assert cli.stats.session_ends == ["hb_timeout"]
        await cli.close()

    # The real hub: neither side ends an idle 30 s session (server hb + client hb, 1 s / 10 s defaults).
    async with NbHarness(tmp_path) as h:
        hc = hub_client(h)
        await hc.start()
        await asyncio.wait_for(hc.wait_ready(), 5)
        sess = h.session_of("alpha1")
        for _ in range(150):
            h.advance(200)
            await asyncio.sleep(0.008)
        assert hc.state is ClientState.LIVE and h.session_of("alpha1") is sess and hc.stats.sessions == 1
        assert hc.stats.hb_sent >= 29 and hc.stats.session_ends == []
        await hc.close()


async def test_nb_sdk_12_read_pause_15s_no_self_disconnect_keeps_sending_hb() -> None:
    clock = FakeClock()
    gate = Gate()
    seen: list[int] = []

    async def on_event(ev: NbEvent) -> None:
        if ev.seq == 1:
            await gate.wait()
        seen.append(ev.seq)

    async with FakeNbServer("tcp") as srv:
        cli, conn = await live(srv, clock, event_queue_max=4, handlers=ClientHandlers(on_event=on_event))
        conn.event(STOCK, 1, pseq=0)
        await wait_until(lambda: gate.entered == 1)
        _events(conn, 2, 5)  # 4 queued = soft limit; nothing left in flight
        await wait_until(lambda: cli.queue_depth()[::2] == (4, True))
        hb0 = len(conn.received("hb"))
        await advance(clock, 15.0, pause=0.004)  # hb_timeout_ms is 10 s: the liveness timer is suspended
        assert cli.queue_depth()[2] is True and cli.state is ClientState.LIVE
        assert srv.connections == 1 and not conn.closed.is_set() and cli.stats.session_ends == []
        assert len(conn.received("hb")) - hb0 >= 14  # hb kept flowing while reading was paused
        gate.open()
        await wait_until(lambda: seen == [1, 2, 3, 4, 5] and not cli.queue_depth()[2])
        # The liveness timer restarted at resume: 5 s later (still no inbound frame) the session is up.
        await advance(clock, 5.0, pause=0.004)
        assert cli.state is ClientState.LIVE and srv.connections == 1
        await cli.close()


# ============================================================================================ 13 / 14


async def _pause_case(clock: FakeClock, total: int, blob: int, *, hbs: int = 0, **kw: Any) -> tuple[int, int]:
    """Blocked handler on event 1, then one burst (``hbs`` small ``hb`` frames and events ``2..total``): returns
    ``(items, bytes)`` of the queue while reading is paused; afterwards every event is delivered exactly once."""
    gate = Gate()
    seen: list[int] = []

    async def on_event(ev: NbEvent) -> None:
        if ev.seq == 1:
            await gate.wait()
        seen.append(ev.seq)

    async with FakeNbServer("tcp") as srv:
        cli, conn = await live(srv, clock, handlers=ClientHandlers(on_event=on_event), **kw)
        conn.event(STOCK, 1, pseq=0, blob=blob)
        await wait_until(lambda: gate.entered == 1)
        for _ in range(hbs):
            conn.hb({STOCK: 1})
        _events(conn, 2, total, blob=blob)  # one burst, far beyond the soft limit
        await wait_until(lambda: cli.queue_depth()[2])
        await asyncio.sleep(0.1)
        items, nbytes, paused = cli.queue_depth()
        assert paused and srv.connections == 1 and cli.stats.session_ends == [] and cli.stats.pauses >= 1
        gate.open()
        await wait_until(lambda: len(seen) == total)
        assert seen == list(range(1, total + 1))
        assert cli.state is ClientState.LIVE and srv.connections == 1 and cli.cursors[STOCK] == total
        await cli.close()
    return items, nbytes


async def test_nb_sdk_13_full_event_queue_pauses_reading_without_loss() -> None:
    clock = FakeClock()
    items, _ = await _pause_case(clock, 600, 0, event_queue_max=16)  # count bound
    assert items == 16
    _, nbytes = await _pause_case(clock, 120, 16 << 10, event_queue_max_bytes=128 << 10)  # byte bound
    assert 128 << 10 <= nbytes < (128 << 10) + (20 << 10)
    # Many tiny frames in one transport read (more than one 256-frame router turn): frames already handed over by
    # the transport wait as well once the soft limit is hit -- no client_overflow without an in-flight RPC.
    items, _ = await _pause_case(clock, 10, 0, hbs=2000, event_queue_max=300)
    assert items == 300


async def test_nb_sdk_14_blocked_quote_handler_no_order_update_delay_latest_only() -> None:
    clock = FakeClock()
    gate = Gate()
    quotes: list[tuple[str, int]] = []
    seen: list[int] = []

    async def on_quote(q: Any) -> None:
        quotes.append((q.symbol, q.last_e4))
        if len(quotes) == 1:
            await gate.wait()

    async with FakeNbServer("tcp") as srv:
        srv.rpc_handler = _subscribe_ok
        cli, conn = await live(
            srv, clock, handlers=ClientHandlers(on_quote=on_quote, on_event=lambda e: seen.append(e.seq))
        )
        await cli.subscribe_quotes(["600000.SH", "000001.SZ"])
        conn.quote("600000.SH", 1)
        await wait_until(lambda: gate.entered == 1)
        for px in range(2, 51):
            conn.quote("600000.SH", px)
        conn.quote("000001.SZ", 7)
        conn.quote("000001.SZ", 8)
        conn.event(STOCK, 1, pseq=0)
        await wait_until(lambda: seen == [1])
        assert quotes == [("600000.SH", 1)]  # order_update delivered while the quote handler is still blocked
        gate.open()
        await wait_until(lambda: len(quotes) == 3)
        await asyncio.sleep(0.05)
        assert quotes == [("600000.SH", 1), ("600000.SH", 50), ("000001.SZ", 8)]  # only the latest per symbol
        await cli.close()


# ============================================================================================ 47 / 48


async def test_nb_sdk_47_rpc_from_handler_returns_with_queue_at_soft_limit() -> None:
    clock = FakeClock()
    gate = Gate()
    marks: dict[str, float] = {}
    results: list[Any] = []
    seen: list[int] = []
    holder: dict[str, Any] = {}

    def rpc(c: FakeConn, f: Frame) -> Any:
        if f.env is not None and f.env.m == "get_positions":
            marks["resp"] = time.perf_counter()
            return {"positions": []}
        return NO_REPLY

    async def on_event(ev: NbEvent) -> None:
        if ev.seq == 1:
            await gate.wait()
            marks["paused_before_call"] = float(holder["cli"].queue_depth()[2])
            results.append(await holder["cli"].get_positions(account_id=STOCK))
            marks["ret"] = time.perf_counter()
        seen.append(ev.seq)

    async with FakeNbServer("tcp") as srv:
        srv.rpc_handler = rpc
        cli, conn = await live(srv, clock, event_queue_max=4, handlers=ClientHandlers(on_event=on_event))
        holder["cli"] = cli
        _events(conn, 1, 7)
        await wait_until(lambda: cli.queue_depth()[2])  # soft limit reached, reading paused
        gate.open()
        await wait_until(lambda: "ret" in marks, timeout=3)
        assert marks["paused_before_call"] == 1.0
        assert marks["ret"] - marks["resp"] < 1.0 and results[0].positions == []
        await wait_until(lambda: seen == [1, 2, 3, 4, 5, 6, 7])
        assert srv.connections == 1 and cli.state is ClientState.LIVE
        await cli.close()


async def _flood(conn: FakeConn, first: int, last: int, blob: int, *, every: int = 32) -> None:
    for seq in range(first, last + 1):
        conn.event(STOCK, seq, pseq=seq - 1, blob=blob)
        if seq % every == 0:
            await asyncio.sleep(0.002)  # keep the fake server's HI queue below its 64 MiB limit


async def test_nb_sdk_48_byte_bound_pause_and_overflow_reconnect_without_loss() -> None:
    clock = FakeClock()
    blob = (64 << 10) - 640  # ~64 KiB event frames

    # (a) 1,000 x 64 KiB with a blocked handler: reading pauses at 32 MiB, the queue never nears the hard limit.
    gate = Gate()
    seen: list[int] = []

    async def on_event(ev: NbEvent) -> None:
        if ev.seq == 1:
            await gate.wait()
        seen.append(ev.seq)

    async with FakeNbServer("tcp") as srv:
        cli, conn = await live(srv, clock, handlers=ClientHandlers(on_event=on_event))
        peak = [0]
        stop = asyncio.Event()

        async def sample() -> None:
            while not stop.is_set():
                peak[0] = max(peak[0], cli.queue_depth()[1])
                await asyncio.sleep(0.001)

        sampler = asyncio.create_task(sample())
        await _flood(conn, 1, 1000, blob)
        await wait_until(lambda: cli.queue_depth()[2] and cli.queue_depth()[1] >= 32 * MiB, timeout=10)
        await asyncio.sleep(0.2)
        items, nbytes, paused = cli.queue_depth()
        stop.set()
        await sampler
        frame_len = len(conn.encode("order_update", acc=STOCK, seq=1000, pseq=999, own="alpha1", p=_payload(blob)))
        assert paused and 32 * MiB <= nbytes < 32 * MiB + frame_len and items < 1000
        assert peak[0] < 32 * MiB + frame_len < 64 * MiB
        assert srv.connections == 1 and cli.stats.session_ends == []
        gate.open()
        await wait_until(lambda: len(seen) == 1000, timeout=20)
        assert seen == list(range(1, 1001)) and cli.state is ClientState.LIVE and srv.connections == 1
        await cli.close()

    # (b) An in-flight RPC keeps reading on (no pause) up to the hard limit: client_overflow, the next hello carries
    # the unadvanced cursor and the replay delivers everything exactly once.
    gate2 = Gate()
    done: list[int] = []

    async def on_event2(ev: NbEvent) -> None:
        if ev.seq == 5 and gate2.entered == 0:
            await gate2.wait()
        done.append(ev.seq)

    async with FakeNbServer("tcp") as srv:
        srv.rpc_handler = lambda c, f: NO_REPLY
        cli, conn = await live(srv, clock, event_queue_max_bytes=8 * MiB, handlers=ClientHandlers(on_event=on_event2))
        rpc = asyncio.create_task(cli.get_positions(account_id=STOCK))
        await conn.recv("rpc_req")
        await _flood(conn, 1, 1000, blob)
        await wait_until(lambda: cli.state is ClientState.BACKOFF, timeout=10)
        assert cli.state_detail == "client_overflow" and cli.stats.pauses == 0
        with pytest.raises(GatewayError) as ei:
            await rpc
        assert ei.value.code == E_SESSION_CLOSED and ei.value.data["outcome"] == "unknown"
        assert done == [1, 2, 3, 4]
        gate2.open()
        conn2, hello = await handshake(srv, 1, clock=clock)
        assert hello["last_seq_map"] == {STOCK: 4}
        await _flood(conn2, 5, 1000, blob)
        conn2.replay_done(STOCK, 1000, owner_head=1000)
        await asyncio.wait_for(cli.wait_ready(), 20)
        assert done == list(range(1, 1001)) and cli.cursors[STOCK] == 1000
        await cli.close()


def _payload(blob: int) -> OrderSnapshot:
    return sample_order(STOCK, uid=1000, blob=blob)


# ============================================================================================ 49 / 50


async def test_nb_sdk_49_gap_in_consumer_reconnects_without_self_join() -> None:
    clock = FakeClock()
    seen: list[int] = []
    async with FakeNbServer("tcp") as srv:
        cli, conn = await live(srv, clock, handlers=ClientHandlers(on_event=lambda e: seen.append(e.seq)))
        gen1 = cli._gen
        assert gen1 is not None
        tasks1 = list(gen1.tasks)
        consumer1 = next(t for t in tasks1 if t.get_name().endswith("-events"))
        conn.event(STOCK, 1, pseq=0)
        conn.event(STOCK, 3, pseq=2)  # chain break detected by the event consumer
        await wait_until(lambda: cli.state is ClientState.BACKOFF)
        assert cli.state_detail == f"gap:{STOCK}:3" and seen == [1]
        conn2, hello = await handshake(srv, 1, clock=clock)
        # The supervisor joined every task of generation 1 before starting generation 2.
        assert all(t.done() for t in tasks1) and consumer1.done() and not consumer1.cancelled()
        assert cli._gen is not gen1 and hello["last_seq_map"] == {STOCK: 1}
        conn2.event(STOCK, 2, pseq=1)
        conn2.event(STOCK, 3, pseq=2)
        conn2.replay_done(STOCK, 3, owner_head=3)
        await asyncio.wait_for(cli.wait_ready(), 5)

        # The same through an hb verdict (also produced inside the consumer).
        gen2 = cli._gen
        assert gen2 is not None
        tasks2 = list(gen2.tasks)
        conn2.hb({STOCK: 9})
        await wait_until(lambda: cli.state is ClientState.BACKOFF)
        assert cli.state_detail == f"gap:hb:{STOCK}"
        conn3, hello3 = await handshake(srv, 2, clock=clock)
        assert all(t.done() for t in tasks2) and hello3["last_seq_map"] == {STOCK: 3}
        conn3.replay_done(STOCK, 3, owner_head=3)
        await asyncio.wait_for(cli.wait_ready(), 5)
        assert seen == [1, 2, 3] and cli._supervisor is not None and not cli._supervisor.done()
        await asyncio.wait_for(cli.close(), 5)


async def test_nb_sdk_50_handler_rpc_during_replaying_and_usage_errors(tmp_path: Path) -> None:
    clock = FakeClock()
    store = tmp_path / "seq.json"
    write_store(store, store_doc({STOCK: (EPOCH_A, 5)}, latest=EPOCH_B))  # stale account epoch -> -2
    states: list[ClientState] = []
    results: list[Any] = []
    usage: list[tuple[str, type[BaseException], float]] = []
    holder: dict[str, Any] = {}

    async def on_resync(acc: str, nxt: int, why: str) -> None:
        cli = holder["cli"]
        states.append(cli.state)
        results.append(await cli.query_orders(account_id=STOCK))

    async def on_event(ev: NbEvent) -> None:
        cli = holder["cli"]
        for name in ("wait_ready", "close", "wait_closed"):
            t0 = time.perf_counter()
            try:
                await getattr(cli, name)()
            except BaseException as exc:  # noqa: BLE001 - recorded and asserted below
                usage.append((name, type(exc), time.perf_counter() - t0))

    async with FakeNbServer("tcp") as srv:
        srv.rpc_handler = lambda c, f: {"orders": []} if f.env is not None and f.env.m == "query_orders" else NO_REPLY
        cli = sdk_client(
            srv, clock=clock, seq_store_path=str(store), handlers=ClientHandlers(on_event=on_event, on_resync=on_resync)
        )
        holder["cli"] = cli
        await cli.start()
        conn, hello = await handshake(srv, 0, seq_epoch=EPOCH_B)
        assert hello["last_seq_map"] == {STOCK: -2}
        conn.resync(STOCK, 10)
        await wait_until(lambda: len(results) == 1)
        assert states == [ClientState.REPLAYING] and results[0].orders == []
        assert cli.state is ClientState.REPLAYING and [f.env.m for f in conn.received("rpc_req") if f.env] == [
            "query_orders"
        ]
        conn.event(STOCK, 10, pseq=9)
        await wait_until(lambda: len(usage) == 3)
        assert [(n, e) for n, e, _ in usage] == [
            ("wait_ready", SdkUsageError),
            ("close", SdkUsageError),
            ("wait_closed", SdkUsageError),
        ]
        assert all(dt < 0.1 for _, _, dt in usage)
        conn.replay_done(STOCK, 10, owner_head=10)
        await asyncio.wait_for(cli.wait_ready(), 5)
        assert cli.cursors == {STOCK: 10}
        await cli.close()


# ============================================================================================ 61


async def test_nb_sdk_61_large_frame_then_rpc_resp_and_small_frames_read_quantum() -> None:
    clock = FakeClock()
    seen: list[NbEvent] = []
    async with FakeNbServer("tcp") as srv:
        srv.rpc_handler = lambda c, f: NO_REPLY
        cli, conn = await live(
            srv,
            clock,
            max_frame_bytes=8 * MiB,
            ack={"max_frame_bytes": 8 * MiB},
            handlers=ClientHandlers(on_event=seen.append),
        )
        turns: list[list[tuple[str, int]]] = [[]]
        orig_route, orig_turn = cli._route, cli._next_turn

        def route(gen: Any, frame: bytes) -> None:
            t = "rpc_resp" if b"rpc_resp" in frame[:64] else ("big" if len(frame) > MiB else "small")
            turns[-1].append((t, len(frame)))
            orig_route(gen, frame)

        def next_turn(gen: Any) -> None:
            turns.append([])
            orig_turn(gen)

        cli._route = route  # type: ignore[method-assign]
        cli._next_turn = next_turn  # type: ignore[method-assign]
        rpc = asyncio.create_task(cli.get_positions(account_id=STOCK))
        req = await conn.recv("rpc_req")
        big = conn.event(STOCK, 1, pseq=0, blob=4 * MiB)
        assert 4 * MiB < len(big) < 8 * MiB
        conn.rpc_resp(req.id, {"positions": []})
        _events(conn, 2, 301)  # 300 small frames
        res = await asyncio.wait_for(rpc, 5)
        assert res.positions == []
        await wait_until(lambda: len(seen) == 301)
        payload = seen[0].payload
        assert isinstance(payload, OrderSnapshot) and payload.tags is not None
        assert len(payload.tags["blob"]) == 4 * MiB  # the large frame was delivered complete
        assert [e.seq for e in seen] == list(range(1, 302))
        groups = [g for g in turns if g]
        where = {t: i for i, g in enumerate(groups) for t, _ in g if t in ("big", "rpc_resp")}
        assert where["rpc_resp"] > where["big"]  # the response completes its waiter in a later turn
        for g in groups:
            assert len(g) <= 256 and sum(n for _, n in g[:-1]) < MiB  # >= 1 frame, then yield at 256 / 1 MiB
        assert sum(len(g) for g in groups) >= 302
        assert cli._book.stall.entries == {} and cli.stats.session_ends == [] and srv.connections == 1
        assert cli.state is ClientState.LIVE
        await cli.close()
