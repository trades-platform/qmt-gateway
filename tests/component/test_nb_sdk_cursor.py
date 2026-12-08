"""SDK cursor, de-duplication, gap detection and ``resync`` (design D21 "游标、去重与查漏", tasks §20.3):
T-NB-SDK-15..23 and T-NB-SDK-51..54.

Gap/visibility cases script a :class:`FakeNbServer` on a FakeClock; T-NB-SDK-15, -52 and -54 also run against the real
hub (``NbHarness``: events committed through the service event bus, abrupt server-side resets).
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.sdk import ClientFailedError, ClientHandlers, ClientState, NbEvent
from tests.helpers.nb_fake_server import CREDIT, EPOCH_A, EPOCH_B, STOCK, FakeConn, FakeNbServer, sdk_client
from tests.helpers.nb_harness import NbHarness
from tests.helpers.nb_sdk_kit import (
    Gate,
    drop_session,
    emit,
    handshake,
    hub_client,
    live,
    read_store,
    store_doc,
    tick_until,
    write_store,
)
from tests.helpers.transport_kit import wait_until

EPOCH_OLD = "db-" + "0" * 32


def _chain(conn: FakeConn, acc: str, seqs: list[int], *, start_pseq: int = 0) -> None:
    """Own events ``seqs`` whose ``pseq`` chain starts at ``start_pseq``."""
    prev = start_pseq
    for seq in seqs:
        conn.event(acc, seq, pseq=prev)
        prev = seq


async def _ended(cli: Any, n: int) -> str:
    """Wait until the client recorded ``n`` session ends; returns the last detail."""
    await wait_until(lambda: len(cli.stats.session_ends) >= n)
    return str(cli.stats.session_ends[n - 1])


# ============================================================================================ 15


async def test_nb_sdk_15_reconnect_no_loss_no_dup_real_hub(tmp_path: Path) -> None:
    seen: dict[str, list[int]] = {STOCK: [], CREDIT: []}
    expect: dict[str, list[int]] = {STOCK: [], CREDIT: []}
    nxt = {STOCK: 1, CREDIT: 1}

    def produce(h: NbHarness, acc: str, n: int, sid: str = "alpha1") -> None:
        emit(h, acc, n, strategy_id=sid)
        if sid == "alpha1":
            expect[acc].extend(range(nxt[acc], nxt[acc] + n))
        nxt[acc] += n

    async with NbHarness(tmp_path) as h:
        cli = hub_client(
            h,
            accounts=[STOCK, CREDIT],
            initial_replay="earliest",
            handlers=ClientHandlers(on_event=lambda e: seen[e.acc].append(e.seq)),
        )
        produce(h, STOCK, 3)
        produce(h, STOCK, 2, "beta2")  # foreign events: skipped by the owner chain, never a false gap
        produce(h, CREDIT, 2)
        await cli.start()
        await asyncio.wait_for(cli.wait_ready(), 5)
        for rnd in range(3):
            produce(h, STOCK, 2)
            produce(h, CREDIT, 1, "beta2")
            produce(h, CREDIT, 1)
            await wait_until(lambda: seen == expect)
            drop_session(h)
            await wait_until(lambda: len(cli.stats.session_ends) == rnd + 1)  # noqa: B023
            produce(h, STOCK, 3)  # committed while the client is disconnected
            produce(h, STOCK, 1, "beta2")
            produce(h, CREDIT, 2)
            await tick_until(h.clock, lambda: cli.state is ClientState.LIVE, step=0.2)
            await wait_until(lambda: seen == expect)
        assert len(cli.stats.session_ends) == 3 and all(d.startswith("transport:") for d in cli.stats.session_ends)
        assert seen == expect and len(seen[STOCK]) == 3 + 5 * 3 and len(seen[CREDIT]) == 2 + 3 * 3
        assert cli.stats.sessions == 4
        await cli.close()


# ============================================================================================ 16 / 17 / 18 / 19


async def test_nb_sdk_16_owner_chain_break_reconnects() -> None:
    clock = FakeClock()
    seen: list[int] = []
    async with FakeNbServer("tcp") as srv:
        cli, conn = await live(srv, clock, handlers=ClientHandlers(on_event=lambda e: seen.append(e.seq)))
        conn.event(STOCK, 1, pseq=0)
        conn.event(STOCK, 4, pseq=1)  # 2 and 3 belong to other strategies: the chain holds
        conn.event(STOCK, 7, pseq=5)  # own event 5 is missing
        assert await _ended(cli, 1) == f"gap:{STOCK}:7"
        assert seen == [1, 4]
        conn2, hello = await handshake(srv, 1, clock=clock)
        assert hello["last_seq_map"] == {STOCK: 4}
        conn2.event(STOCK, 7, pseq=6)  # first event of a session: pseq above the base is a break as well
        assert await _ended(cli, 2) == f"gap:{STOCK}:7"
        conn3, hello3 = await handshake(srv, 2, clock=clock)
        assert hello3["last_seq_map"] == {STOCK: 4}
        conn3.event(STOCK, 5, pseq=4)
        conn3.event(STOCK, 7, pseq=5)
        conn3.replay_done(STOCK, 7, owner_head=7)
        await asyncio.wait_for(cli.wait_ready(), 5)
        assert seen == [1, 4, 5, 7] and cli.cursors == {STOCK: 7}
        await cli.close()

    # Inbound seq/pseq/heads are int64-range checked and, without observe_all, an event must be the strategy's own:
    # every violation is a protocol error (reconnect), nothing is delivered and the cursor never moves.
    bad: list[tuple[Any, str]] = [
        (lambda c: c.event(STOCK, 1, pseq=0, own="beta2"), f"protocol:{STOCK}:1"),
        (lambda c: c.event(STOCK, 1, pseq=0, own=None), f"protocol:{STOCK}:1"),
        (lambda c: c.event(STOCK, 2**63, pseq=0), f"protocol:{STOCK}:{2**63}"),
        (lambda c: c.event(STOCK, 0, pseq=0), f"protocol:{STOCK}:0"),
        (lambda c: c.event(STOCK, 1, pseq=1), f"protocol:{STOCK}:1"),
        (lambda c: c.event(STOCK, 1, pseq=-1), f"protocol:{STOCK}:1"),
        (lambda c: c.resync(STOCK, 2**63), f"protocol:resync:{STOCK}"),
        (lambda c: c.resync(STOCK, -3), f"protocol:resync:{STOCK}"),
        (lambda c: c.replay_done(STOCK, -5), f"protocol:replay_done:{STOCK}"),
        (lambda c: c.replay_done(STOCK, 2**63), f"protocol:replay_done:{STOCK}"),
        (lambda c: c.replay_done(STOCK, 2, owner_head=3), f"protocol:replay_done:{STOCK}"),
    ]
    seen2: list[int] = []
    async with FakeNbServer("tcp") as srv:
        cli, conn = await live(srv, clock, handlers=ClientHandlers(on_event=lambda e: seen2.append(e.seq)))
        for i, (send_bad, detail) in enumerate(bad):
            if i:
                conn, _hello = await handshake(srv, i, clock=clock)
                conn.replay_done_all()
                await tick_until(clock, lambda: cli.state is ClientState.LIVE, step=0.1)
            send_bad(conn)
            assert await _ended(cli, i + 1) == detail
            assert seen2 == [] and cli.cursors == {STOCK: 0}
        assert cli.state is ClientState.BACKOFF
        await cli.close()


async def test_nb_sdk_17_replay_tail_missing_cursor_not_advanced_then_completed() -> None:
    clock = FakeClock()
    seen: list[int] = []
    async with FakeNbServer("tcp") as srv:
        cli = sdk_client(
            srv, clock=clock, initial_replay="earliest", handlers=ClientHandlers(on_event=lambda e: seen.append(e.seq))
        )
        await cli.start()
        conn, hello = await handshake(srv, 0)
        assert hello["last_seq_map"] == {STOCK: 0}
        _chain(conn, STOCK, [1, 2, 3])
        conn.replay_done(STOCK, 5, owner_head=5)  # own events 4 and 5 never arrived
        assert await _ended(cli, 1) == f"gap:replay_done:{STOCK}"
        assert seen == [1, 2, 3] and cli.cursors == {STOCK: 3} and cli.state is not ClientState.LIVE
        conn2, hello2 = await handshake(srv, 1, clock=clock)
        assert hello2["last_seq_map"] == {STOCK: 3}  # not advanced to the replay head
        _chain(conn2, STOCK, [4, 5], start_pseq=3)
        conn2.replay_done(STOCK, 5, owner_head=5)
        await asyncio.wait_for(cli.wait_ready(), 5)
        assert seen == [1, 2, 3, 4, 5] and cli.cursors == {STOCK: 5}
        await cli.close()


async def test_nb_sdk_18_hb_owner_head_tail_missing_reconnects() -> None:
    clock = FakeClock()
    gate = Gate()
    seen: list[int] = []

    async def on_event(ev: NbEvent) -> None:
        if ev.seq == 3:
            await gate.wait()
        seen.append(ev.seq)

    async with FakeNbServer("tcp") as srv:
        cli, conn = await live(srv, clock, handlers=ClientHandlers(on_event=on_event))
        _chain(conn, STOCK, [1, 2])
        conn.hb({STOCK: 2})
        await wait_until(lambda: seen == [1, 2])
        # hb is ordered after the events before it: with a slow handler hb{4} still compares against 4.
        _chain(conn, STOCK, [3, 4], start_pseq=2)
        conn.hb({STOCK: 4})
        await wait_until(lambda: gate.entered == 1)
        gate.open()
        await wait_until(lambda: seen == [1, 2, 3, 4])
        await asyncio.sleep(0.05)
        assert cli.state is ClientState.LIVE and cli.stats.session_ends == []
        conn.hb({STOCK: 6})  # the strategy's own head is 6: events 5..6 are missing
        assert await _ended(cli, 1) == f"gap:hb:{STOCK}"
        conn2, hello = await handshake(srv, 1, clock=clock)
        assert hello["last_seq_map"] == {STOCK: 4}
        _chain(conn2, STOCK, [5, 6], start_pseq=4)
        conn2.replay_done(STOCK, 6, owner_head=6)
        await asyncio.wait_for(cli.wait_ready(), 5)
        assert seen == [1, 2, 3, 4, 5, 6]
        await cli.close()


async def _live_only_case(clock: FakeClock, observe_all: bool) -> None:
    seen: list[tuple[str, int]] = []
    async with FakeNbServer("tcp") as srv:
        cli = sdk_client(
            srv,
            clock=clock,
            accounts=(STOCK, CREDIT),
            handlers=ClientHandlers(on_event=lambda e: seen.append((e.acc, e.seq))),
        )
        await cli.start()
        conn, hello = await handshake(srv, 0, observe_all=observe_all)
        assert hello["last_seq_map"] == {STOCK: -1, CREDIT: -1} and "seq_epoch" not in hello

        def hb(stock: int, credit: int) -> None:
            conn.hb({STOCK: stock, CREDIT: credit}, {STOCK: stock, CREDIT: credit} if observe_all else None)

        conn.hb({STOCK: 57}, {STOCK: 100} if observe_all else None)  # before replay_done: not checked
        conn.replay_done(STOCK, 100, owner_head=57)
        conn.replay_done(CREDIT, 0, owner_head=0)
        await asyncio.wait_for(cli.wait_ready(), 5)
        assert cli.cursors == {STOCK: 100, CREDIT: 0}
        conn.event(STOCK, 101, pseq=57)  # own chain continues from an event before the live point
        conn.event(CREDIT, 1, pseq=0)
        hb(101, 1)
        conn.event(STOCK, 102, pseq=101)
        await wait_until(lambda: len(seen) == 3)
        hb(102, 1)
        await asyncio.sleep(0.05)
        assert seen == [(STOCK, 101), (CREDIT, 1), (STOCK, 102)]
        assert cli.state is ClientState.LIVE and cli.stats.session_ends == [] and srv.connections == 1
        await cli.close()


async def test_nb_sdk_19_live_only_minus1_no_false_gap() -> None:
    clock = FakeClock()
    await _live_only_case(clock, observe_all=False)
    await _live_only_case(clock, observe_all=True)


# ============================================================================================ 20 / 21 / 22 / 23


async def test_nb_sdk_20_observe_all_missing_foreign_event_detected_by_continuity() -> None:
    clock = FakeClock()
    seen: list[tuple[int, str | None]] = []
    async with FakeNbServer("tcp") as srv:
        cli = sdk_client(
            srv,
            clock=clock,
            initial_replay="earliest",
            handlers=ClientHandlers(on_event=lambda e: seen.append((e.seq, e.own))),
        )
        await cli.start()
        conn, _ = await handshake(srv, 0, observe_all=True)
        conn.event(STOCK, 1, pseq=0, own="alpha1")
        conn.event(STOCK, 2, pseq=0, own="beta2")
        conn.event(STOCK, 4, pseq=1, own="alpha1")  # own chain intact, foreign event 3 missing
        assert await _ended(cli, 1) == f"gap:{STOCK}:4"
        assert seen == [(1, "alpha1"), (2, "beta2")]
        conn2, hello = await handshake(srv, 1, clock=clock, observe_all=True)
        assert hello["last_seq_map"] == {STOCK: 2}
        conn2.event(STOCK, 3, pseq=0, own="beta2")
        conn2.event(STOCK, 4, pseq=1, own="alpha1")
        conn2.replay_done(STOCK, 4, owner_head=4)
        await asyncio.wait_for(cli.wait_ready(), 5)
        conn2.hb({STOCK: 4}, {STOCK: 6})  # account head 6: foreign events 5..6 missing
        assert await _ended(cli, 2) == f"gap:hb:{STOCK}"
        conn3, hello3 = await handshake(srv, 2, clock=clock, observe_all=True)
        assert hello3["last_seq_map"] == {STOCK: 4}
        conn3.event(STOCK, 5, pseq=4, own="beta2")
        conn3.event(STOCK, 6, pseq=4, own="beta2")
        conn3.replay_done(STOCK, 6, owner_head=4)
        await asyncio.wait_for(cli.wait_ready(), 5)
        assert [s for s, _ in seen] == [1, 2, 3, 4, 5, 6]
        await cli.close()


async def test_nb_sdk_21_observe_all_replay_done_seq_mismatch_detected() -> None:
    clock = FakeClock()
    seen: list[int] = []
    async with FakeNbServer("tcp") as srv:
        cli = sdk_client(
            srv, clock=clock, initial_replay="earliest", handlers=ClientHandlers(on_event=lambda e: seen.append(e.seq))
        )
        await cli.start()
        conn, _ = await handshake(srv, 0, observe_all=True)
        conn.event(STOCK, 1, pseq=0)
        conn.event(STOCK, 2, pseq=1, own="beta2")
        conn.replay_done(STOCK, 3, owner_head=1)  # head 3 > cursor 2
        assert await _ended(cli, 1) == f"gap:replay_done:{STOCK}"
        assert cli.cursors == {STOCK: 2}
        conn2, hello = await handshake(srv, 1, clock=clock, observe_all=True)
        assert hello["last_seq_map"] == {STOCK: 2}
        conn2.event(STOCK, 3, pseq=1, own="beta2")
        conn2.replay_done(STOCK, 3, owner_head=1)
        await asyncio.wait_for(cli.wait_ready(), 5)
        conn2.abort()
        conn3, hello3 = await handshake(srv, 2, clock=clock, observe_all=True)
        assert hello3["last_seq_map"] == {STOCK: 3}
        conn3.replay_done(STOCK, 2, owner_head=1)  # head 2 < cursor 3: also a mismatch
        assert await _ended(cli, 3) == f"gap:replay_done:{STOCK}"
        assert cli.cursors == {STOCK: 3}
        conn4, _ = await handshake(srv, 3, clock=clock, observe_all=True)
        conn4.replay_done(STOCK, 3, owner_head=1)
        await asyncio.wait_for(cli.wait_ready(), 5)
        assert seen == [1, 2, 3]
        await cli.close()


async def test_nb_sdk_22_server_resync_callback_before_events_cursor_s_minus_1(tmp_path: Path) -> None:
    clock = FakeClock()
    store = tmp_path / "seq.json"
    write_store(store, store_doc({STOCK: (EPOCH_A, 50)}))
    gate = Gate()
    calls: list[tuple[Any, ...]] = []
    holder: dict[str, Any] = {}

    async def on_resync(acc: str, nxt: int, why: str, /) -> None:  # positional-only: three positional arguments
        calls.append(("resync", acc, nxt, why))
        await gate.wait()

    def on_event(ev: NbEvent) -> None:
        calls.append(("event", ev.seq, dict(holder["cli"].cursors)))

    async with FakeNbServer("tcp") as srv:
        cli = sdk_client(
            srv, clock=clock, seq_store_path=str(store), handlers=ClientHandlers(on_event=on_event, on_resync=on_resync)
        )
        holder["cli"] = cli
        await cli.start()
        conn, hello = await handshake(srv, 0, seq_epoch=EPOCH_B)
        assert hello["last_seq_map"] == {STOCK: 50} and hello["seq_epoch"] == EPOCH_A
        conn.resync(STOCK, 7)
        conn.event(STOCK, 7, pseq=3)
        conn.event(STOCK, 8, pseq=7)
        await wait_until(lambda: gate.entered == 1)
        await asyncio.sleep(0.05)
        assert calls == [("resync", STOCK, 7, "server_resync")]  # events wait for the callback
        gate.open()
        await wait_until(lambda: len(calls) == 3)
        assert calls[1:] == [("event", 7, {STOCK: 6}), ("event", 8, {STOCK: 7})]  # cursor = S - 1 at the first
        conn.replay_done(STOCK, 8, owner_head=8)
        await asyncio.wait_for(cli.wait_ready(), 5)
        await cli.close()
    doc = read_store(store)
    assert doc["latest_epoch"] == EPOCH_B and doc["accounts"] == {STOCK: {"epoch": EPOCH_B, "seq": 8}}


async def _visibility_case(store: Path, clock: FakeClock, old: bool, new: bool) -> None:
    write_store(store, store_doc({STOCK: (EPOCH_A, 10), CREDIT: (EPOCH_A, 20)}, observe_all=old))
    calls: list[tuple[Any, ...]] = []

    async def on_resync(acc: str, nxt: int, why: str) -> None:
        await asyncio.sleep(0.02)  # slow callbacks: the events queued meanwhile still wait
        calls.append(("resync", acc, nxt, why))

    async with FakeNbServer("tcp") as srv:
        cli = sdk_client(
            srv,
            clock=clock,
            accounts=(STOCK, CREDIT),
            seq_store_path=str(store),
            handlers=ClientHandlers(on_resync=on_resync, on_event=lambda e: calls.append(("event", e.acc, e.seq))),
        )
        await cli.start()
        conn, hello = await handshake(srv, 0, observe_all=new)
        assert hello["last_seq_map"] == {STOCK: 10, CREDIT: 20}
        conn.event(STOCK, 11, pseq=10)
        conn.event(CREDIT, 21, pseq=20)
        conn.replay_done(STOCK, 11, owner_head=11)
        conn.replay_done(CREDIT, 21, owner_head=21)
        await asyncio.wait_for(cli.wait_ready(), 5)
        assert calls == [
            ("resync", CREDIT, 21, "visibility_changed"),  # every stored account, sorted, stored seq + 1
            ("resync", STOCK, 11, "visibility_changed"),
            ("event", STOCK, 11),
            ("event", CREDIT, 21),
        ]
        await cli.close()
    assert read_store(store)["observe_all"] is new


async def test_nb_sdk_23_visibility_change_callbacks_before_any_event(tmp_path: Path) -> None:
    clock = FakeClock()
    await _visibility_case(tmp_path / "a.json", clock, False, True)
    await _visibility_case(tmp_path / "b.json", clock, True, False)


# ============================================================================================ 51 / 52 / 53 / 54


async def test_nb_sdk_51_visibility_crash_between_accounts_repeats_all(tmp_path: Path) -> None:
    clock = FakeClock()
    accounts = (STOCK, CREDIT)  # sorted: A = CREDIT, B = STOCK
    stored = store_doc({STOCK: (EPOCH_A, 10), CREDIT: (EPOCH_A, 20)}, observe_all=False)

    async def run(path: Path, *, crash: str | None) -> list[tuple[str, int, str]]:
        calls: list[tuple[str, int, str]] = []
        gate = Gate()

        async def on_resync(acc: str, nxt: int, why: str) -> None:
            calls.append((acc, nxt, why))
            if acc == STOCK and crash == "raise":
                raise RuntimeError("handler crash")
            if acc == STOCK and crash == "kill":
                await gate.wait()

        async with FakeNbServer("tcp") as srv:
            cli = sdk_client(
                srv,
                clock=clock,
                accounts=accounts,
                seq_store_path=str(path),
                handlers=ClientHandlers(on_resync=on_resync),
            )
            await cli.start()
            conn, _ = await handshake(srv, 0, observe_all=True)
            if crash == "raise":
                with pytest.raises(ClientFailedError) as ei:
                    await asyncio.wait_for(cli.wait_closed(), 5)
                assert ei.value.reason == "handler_error"
            elif crash == "kill":
                await wait_until(lambda: gate.entered == 1)
                await _ticks(clock, 1.0)  # periodic flushes run meanwhile
                image = path.read_bytes()  # the process is killed here
                await cli.close()
                path.write_bytes(image)
            else:
                conn.replay_done_all({STOCK: (10, 10), CREDIT: (20, 20)})
                await asyncio.wait_for(cli.wait_ready(), 5)
            await cli.close()
        return calls

    for crash in ("raise", "kill"):
        path = tmp_path / f"seq-{crash}.json"
        write_store(path, stored)
        first = await run(path, crash=crash)
        assert first == [(CREDIT, 21, "visibility_changed"), (STOCK, 11, "visibility_changed")]
        assert read_store(path)["observe_all"] is False  # A completed, B did not: nothing persisted
        again = await run(path, crash=None)
        assert again == first  # both accounts are notified again after the restart
        assert read_store(path)["observe_all"] is True


async def _ticks(clock: FakeClock, seconds: float) -> None:
    for _ in range(int(seconds / 0.1)):
        clock.advance(0.1)
        await asyncio.sleep(0.01)


async def test_nb_sdk_52_observe_all_earliest_first_connect_no_false_gap(tmp_path: Path) -> None:
    clock = FakeClock()
    seen: list[tuple[str, int]] = []
    async with FakeNbServer("tcp") as srv:
        cli = sdk_client(
            srv,
            clock=clock,
            accounts=(STOCK, CREDIT),
            initial_replay="earliest",
            handlers=ClientHandlers(on_event=lambda e: seen.append((e.acc, e.seq))),
        )
        await cli.start()
        conn, hello = await handshake(srv, 0, observe_all=True)
        assert hello["last_seq_map"] == {STOCK: 0, CREDIT: 0} and "seq_epoch" not in hello
        conn.event(STOCK, 1, pseq=0, own="beta2")
        conn.event(STOCK, 2, pseq=0, own="alpha1")
        conn.event(STOCK, 3, pseq=2, own="alpha1")
        conn.replay_done(STOCK, 3, owner_head=3)
        conn.replay_done(CREDIT, 0, owner_head=0)  # empty account
        await asyncio.wait_for(cli.wait_ready(), 5)
        assert seen == [(STOCK, 1), (STOCK, 2), (STOCK, 3)] and cli.cursors == {STOCK: 3, CREDIT: 0}
        assert cli.stats.session_ends == [] and srv.connections == 1
        await cli.close()

    # The same against the real hub with an observe_all strategy.
    async with NbHarness(tmp_path, strategies={"alpha1": {"observe_all": True}}) as h:
        emit(h, STOCK, 2, strategy_id="beta2")
        emit(h, STOCK, 3)
        hub_seen: list[tuple[str, int]] = []
        hc = hub_client(
            h,
            accounts=[STOCK, CREDIT],
            initial_replay="earliest",
            handlers=ClientHandlers(on_event=lambda e: hub_seen.append((e.acc, e.seq))),
        )
        await hc.start()
        await asyncio.wait_for(hc.wait_ready(), 5)
        await wait_until(lambda: len(hub_seen) == 5)
        assert hub_seen == [(STOCK, s) for s in range(1, 6)] and hc.cursors == {STOCK: 5, CREDIT: 0}
        assert hc.stats.sessions == 1 and hc.stats.session_ends == []
        await hc.close()


async def test_nb_sdk_53_minus2_replay_done_without_resync_not_accepted(tmp_path: Path) -> None:
    clock = FakeClock()
    store = tmp_path / "seq.json"
    raw = write_store(store, store_doc({STOCK: (EPOCH_A, 5)}, latest=EPOCH_B))
    resyncs: list[tuple[str, int, str]] = []
    async with FakeNbServer("tcp") as srv:
        cli = sdk_client(
            srv,
            clock=clock,
            seq_store_path=str(store),
            handlers=ClientHandlers(on_resync=lambda a, n, w: resyncs.append((a, n, w))),
        )
        await cli.start()
        conn, hello = await handshake(srv, 0, seq_epoch=EPOCH_B)
        assert hello["last_seq_map"] == {STOCK: -2} and hello["seq_epoch"] == EPOCH_B
        conn.replay_done(STOCK, 9, owner_head=9)  # the required resync is missing
        assert await _ended(cli, 1) == f"protocol:replay_done:{STOCK}"
        assert STOCK not in cli.cursors and resyncs == []
        assert store.read_bytes() == raw  # neither cursor nor account epoch updated
        assert cli.state is ClientState.BACKOFF and cli.stats.backoff_delays[0] <= 5.0  # ordinary backoff
        conn2, hello2 = await handshake(srv, 1, clock=clock, seq_epoch=EPOCH_B)
        assert hello2["last_seq_map"] == {STOCK: -2} and hello2["seq_epoch"] == EPOCH_B
        conn2.resync(STOCK, 10)
        conn2.replay_done(STOCK, 9, owner_head=9)
        await asyncio.wait_for(cli.wait_ready(), 5)
        assert resyncs == [(STOCK, 10, "server_resync")] and cli.cursors == {STOCK: 9}
        await cli.close()
    assert read_store(store)["accounts"] == {STOCK: {"epoch": EPOCH_B, "seq": 9}}

    # A stored cursor of the store's epoch is sent (N > 0) but hello_ack brings a new epoch and the server omits the
    # mandatory resync: the first event or replay_done is a protocol error and the stored (epoch, cursor) is never
    # rebound to the new epoch; the next hello sends -2 and the resync then completes normally.
    for omitted in ("event", "replay_done"):
        store2 = tmp_path / f"seq-{omitted}.json"
        write_store(store2, store_doc({STOCK: (EPOCH_A, 5000)}))
        resyncs2: list[tuple[str, int, str]] = []
        seen: list[int] = []
        async with FakeNbServer("tcp") as srv:
            cli = sdk_client(
                srv,
                clock=clock,
                seq_store_path=str(store2),
                handlers=ClientHandlers(
                    on_resync=lambda a, n, w: resyncs2.append((a, n, w)), on_event=lambda e: seen.append(e.seq)
                ),
            )
            await cli.start()
            conn, hello = await handshake(srv, 0, seq_epoch=EPOCH_B)
            assert hello["last_seq_map"] == {STOCK: 5000} and hello["seq_epoch"] == EPOCH_A
            if omitted == "event":
                conn.event(STOCK, 5001, pseq=5000)
                assert await _ended(cli, 1) == f"protocol:{STOCK}:5001"
            else:
                conn.replay_done(STOCK, 100, owner_head=80)
                assert await _ended(cli, 1) == f"protocol:replay_done:{STOCK}"
            assert seen == [] and resyncs2 == [] and STOCK not in cli.cursors
            await wait_until(lambda: read_store(store2)["latest_epoch"] == EPOCH_B)  # noqa: B023
            assert read_store(store2)["accounts"] == {STOCK: {"epoch": EPOCH_A, "seq": 5000}}
            conn2, hello2 = await handshake(srv, 1, clock=clock, seq_epoch=EPOCH_B)
            assert hello2["last_seq_map"] == {STOCK: -2} and hello2["seq_epoch"] == EPOCH_B
            conn2.resync(STOCK, 101)
            conn2.replay_done(STOCK, 100, owner_head=80)
            await asyncio.wait_for(cli.wait_ready(), 5)
            assert resyncs2 == [(STOCK, 101, "server_resync")] and cli.cursors == {STOCK: 100}
            await cli.close()
        assert read_store(store2)["accounts"] == {STOCK: {"epoch": EPOCH_B, "seq": 100}}


async def test_nb_sdk_54_old_epoch_account_resync_and_new_earliest_account_replays(tmp_path: Path) -> None:
    async with NbHarness(tmp_path) as h:
        emit(h, STOCK, 3)
        emit(h, CREDIT, 2)
        epoch = h.svc.seq_epoch
        assert epoch != EPOCH_OLD
        store = tmp_path / "seq.json"
        write_store(store, store_doc({STOCK: (EPOCH_OLD, 2)}, latest=EPOCH_OLD, gateway_id="qgw-test"))
        resyncs: list[tuple[str, int, str]] = []
        seen: list[tuple[str, int]] = []
        cli = hub_client(
            h,
            accounts=[STOCK, CREDIT],
            initial_replay="earliest",
            seq_store_path=str(store),
            handlers=ClientHandlers(
                on_resync=lambda a, n, w: resyncs.append((a, n, w)), on_event=lambda e: seen.append((e.acc, e.seq))
            ),
        )
        await cli.start()
        await asyncio.wait_for(cli.wait_ready(), 5)
        await wait_until(lambda: len(seen) == 2)
        assert resyncs == [(STOCK, 4, "server_resync")]  # A: old epoch -> resync{head + 1}
        assert seen == [(CREDIT, 1), (CREDIT, 2)]  # B: replayed from seq 1
        assert cli.cursors == {STOCK: 3, CREDIT: 2}
        emit(h, STOCK, 1)
        await wait_until(lambda: seen[-1] == (STOCK, 4))
        await cli.close()
    doc = read_store(store)
    assert doc["latest_epoch"] == epoch
    assert doc["accounts"] == {STOCK: {"epoch": epoch, "seq": 4}, CREDIT: {"epoch": epoch, "seq": 2}}

    # A first earliest replay (N = 0, no record) persists processed progress before replay_done via the periodic
    # flush; killed mid-replay and the server then rotated its epoch: the restart sends the stored cursor with the
    # stored epoch (never 0 again) and the server resync reaches on_resync.
    clock = FakeClock()
    store3 = tmp_path / "seq-earliest.json"
    seen3: list[int] = []
    async with FakeNbServer("tcp") as srv:
        cli = sdk_client(
            srv,
            clock=clock,
            initial_replay="earliest",
            seq_store_path=str(store3),
            handlers=ClientHandlers(on_event=lambda e: seen3.append(e.seq)),
        )
        await cli.start()
        conn, hello = await handshake(srv, 0, seq_epoch=EPOCH_A)
        assert hello["last_seq_map"] == {STOCK: 0}
        _chain(conn, STOCK, [1, 2, 3])
        await wait_until(lambda: seen3 == [1, 2, 3])

        def _flushed() -> bool:
            return store3.exists() and read_store(store3)["accounts"] == {STOCK: {"epoch": EPOCH_A, "seq": 3}}

        await tick_until(clock, _flushed, step=0.1)
        image = store3.read_bytes()  # the process is killed here, before replay_done
        await cli.close()
    store3.write_bytes(image)
    resyncs3: list[tuple[str, int, str]] = []
    async with FakeNbServer("tcp") as srv:
        cli = sdk_client(
            srv,
            clock=clock,
            initial_replay="earliest",
            seq_store_path=str(store3),
            handlers=ClientHandlers(on_resync=lambda a, n, w: resyncs3.append((a, n, w))),
        )
        await cli.start()
        conn, hello = await handshake(srv, 0, seq_epoch=EPOCH_B)
        assert hello["last_seq_map"] == {STOCK: 3} and hello["seq_epoch"] == EPOCH_A
        conn.resync(STOCK, 101)
        conn.replay_done(STOCK, 100, owner_head=0)
        await asyncio.wait_for(cli.wait_ready(), 5)
        assert resyncs3 == [(STOCK, 101, "server_resync")] and cli.cursors == {STOCK: 100}
        await cli.close()
    assert read_store(store3)["accounts"] == {STOCK: {"epoch": EPOCH_B, "seq": 100}}
