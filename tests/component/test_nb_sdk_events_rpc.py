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
import json
import logging
import sys
import threading
from collections.abc import Callable, Mapping, Sequence
from qmt_gateway.constants import E_SESSION_REPLACED
from qmt_gateway.sdk import (
    GatewayClient,
    GatewayError,
    SeqStoreError,
    SeqStoreFailedError,
)
from qmt_gateway.sdk.client import ClientHooks
from qmt_gateway.sdk.seqstore import AccountRecord, SeqStore, StoreState
from tests.helpers.nb_fake_server import (
    fake_secret,
    sample_order,
)
from qmt_gateway.storage.db import UnitOfWork
from tests.helpers.nb_harness import run_python
import itertools
from qmt_gateway.constants import E_BUSY, E_FORBIDDEN, E_QUOTE_SOURCE_UNAVAILABLE
from qmt_gateway.core.quotes import QuoteHub
from tests.helpers.nb_client import Frame
from tests.helpers.nb_fake_server import NO_REPLY
from tests.helpers.nb_sdk_kit import advance
from tests.helpers.scripted_agent import connect_ready_agent
import inspect
import re
import msgspec
import qmt_gateway.sdk.client as sdk_client_mod
import qmt_gateway.sdk.rpc as sdk_rpc_mod
from qmt_gateway.constants import E_SESSION_CLOSED, E_TIMEOUT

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


# --- Merged from tests/component/test_nb_sdk_store.py ---

SECRET = fake_secret("alpha1")


def _doc(
    accounts: Mapping[str, tuple[str, int]],
    *,
    latest: str = EPOCH_A,
    observe_all: bool = False,
    gateway_id: str = "qgw-fake",
    strategy_id: str = "alpha1",
) -> dict[str, Any]:
    return {
        "v": 1,
        "strategy_id": strategy_id,
        "gateway_id": gateway_id,
        "observe_all": observe_all,
        "latest_epoch": latest,
        "accounts": {acc: {"epoch": e, "seq": s} for acc, (e, s) in accounts.items()},
    }


def _write(path: Path, doc: Mapping[str, Any]) -> bytes:
    raw = json.dumps(doc).encode()
    path.write_bytes(raw)
    return raw


def _read(path: Path) -> dict[str, Any]:
    out: dict[str, Any] = json.loads(path.read_bytes())
    return out


def _seq(path: Path, acc: str) -> int | None:
    try:
        rec = _read(path)["accounts"].get(acc)
    except (OSError, ValueError):
        return None
    return None if rec is None else int(rec["seq"])


def _emit(h: NbHarness, acc: str, n: int) -> None:
    """Commit ``n`` order_update events of ``alpha1`` on ``acc`` through the service event bus (as the OMS does)."""
    app = h.svc._app
    with UnitOfWork(app.db) as uow:
        for _ in range(n):
            app.bus.emit(uow, acc, "alpha1", "order_update", None, sample_order(acc))


async def _tick_until(clock: FakeClock, pred: Callable[[], bool], step: float = 0.25, timeout: float = 5.0) -> None:
    """Advance the FakeClock in ``step`` increments (letting the SDK timers run) until ``pred()`` holds."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not pred():
        assert loop.time() < deadline, "condition not met"
        clock.advance(step)
        await asyncio.sleep(0.02)


def _tmp_files(path: Path) -> list[Path]:
    return sorted(path.parent.glob(path.name + ".tmp-*"))


async def _connect(
    srv: FakeNbServer,
    clock: FakeClock,
    store: Path,
    *,
    accounts: Sequence[str] = (STOCK,),
    handlers: ClientHandlers | None = None,
    hooks: ClientHooks | None = None,
    **kw: Any,
) -> tuple[GatewayClient, FakeConn, dict[str, Any]]:
    cli = sdk_client(
        srv, clock=clock, seq_store_path=str(store), accounts=accounts, handlers=handlers, hooks=hooks, **kw
    )
    await cli.start()
    conn = await srv.accept()
    hello = await conn.expect_hello()
    return cli, conn, hello


async def _live(
    srv: FakeNbServer, clock: FakeClock, store: Path, *, heads: Mapping[str, tuple[int, int]] | None = None, **kw: Any
) -> tuple[GatewayClient, FakeConn]:
    cli, conn, _hello = await _connect(srv, clock, store, **kw)
    conn.ack(seq_epoch=EPOCH_A)
    conn.replay_done_all(heads)
    await asyncio.wait_for(cli.wait_ready(), 5)
    return cli, conn


# ============================================================================================ 24 / 25


async def test_nb_sdk_24_crash_replays_from_persisted_cursor(tmp_path: Path) -> None:
    clock = FakeClock()
    store = tmp_path / "seq.json"
    seen: list[int] = []
    async with FakeNbServer("tcp") as srv:
        cli, conn = await _live(srv, clock, store, handlers=ClientHandlers(on_event=lambda e: seen.append(e.seq)))
        for seq in range(1, 11):
            conn.event(STOCK, seq, pseq=seq - 1)
        await wait_until(lambda: seen == list(range(1, 11)))
        await _tick_until(clock, lambda: _seq(store, STOCK) == 10)  # periodic flush (seq_flush_interval_ms=200)
        for seq in range(11, 16):
            conn.event(STOCK, seq, pseq=seq - 1)
        await wait_until(lambda: len(seen) == 15)
        crash_image = store.read_bytes()  # processed up to 15, persisted 10: the process dies here
        assert _read(store)["accounts"][STOCK] == {"epoch": EPOCH_A, "seq": 10}
        await cli.close()

        restarted = tmp_path / "restart.json"
        restarted.write_bytes(crash_image)
        again: list[int] = []
        cli2, conn2, hello = await _connect(
            srv, clock, restarted, handlers=ClientHandlers(on_event=lambda e: again.append(e.seq))
        )
        assert hello["last_seq_map"] == {STOCK: 10} and hello["seq_epoch"] == EPOCH_A
        conn2.ack(seq_epoch=EPOCH_A)
        for seq in range(11, 16):
            conn2.event(STOCK, seq, pseq=seq - 1)
        conn2.replay_done(STOCK, 15, owner_head=15)
        await asyncio.wait_for(cli2.wait_ready(), 5)
        assert again == [11, 12, 13, 14, 15]  # at least once: 11..15 again, nothing skipped
        await cli2.close()
        assert _read(restarted)["accounts"][STOCK] == {"epoch": EPOCH_A, "seq": 15}

    # The same crash injection against the real hub (events committed on the service event bus).
    async with NbHarness(tmp_path / "hub") as h:
        hub_store = tmp_path / "hub_seq.json"
        got: list[int] = []

        def hub_client(path: Path, sink: list[int]) -> GatewayClient:
            return GatewayClient(
                h.url(),
                "alpha1",
                h.secret("alpha1"),
                accounts=[STOCK],
                clock=h.clock,
                seq_store_path=str(path),
                initial_replay="earliest",
                handlers=ClientHandlers(on_event=lambda e: sink.append(e.seq)),
            )

        _emit(h, STOCK, 10)
        live = hub_client(hub_store, got)
        await live.start()
        await asyncio.wait_for(live.wait_ready(), 5)
        await wait_until(lambda: got == list(range(1, 11)))
        await _tick_until(h.clock, lambda: _seq(hub_store, STOCK) == 10)
        _emit(h, STOCK, 5)
        await wait_until(lambda: len(got) == 15)
        image = hub_store.read_bytes()
        await live.close()
        crashed = tmp_path / "hub_restart.json"
        crashed.write_bytes(image)
        replayed: list[int] = []
        again_cli = hub_client(crashed, replayed)
        await again_cli.start()
        await asyncio.wait_for(again_cli.wait_ready(), 5)
        await wait_until(lambda: replayed == [11, 12, 13, 14, 15])
        await again_cli.close()
        assert _seq(crashed, STOCK) == 15


async def test_nb_sdk_25_epoch_switch_crash_sends_minus2_and_resyncs(tmp_path: Path) -> None:
    clock = FakeClock()
    store = tmp_path / "seq.json"
    _write(store, _doc({STOCK: (EPOCH_A, 5000), CREDIT: (EPOCH_A, 3000)}))
    calls: list[tuple[str, int, str]] = []
    handlers = ClientHandlers(on_resync=lambda acc, nxt, why: calls.append((acc, nxt, why)))
    async with FakeNbServer("tcp") as srv:
        cli, conn, hello = await _connect(srv, clock, store, accounts=(STOCK, CREDIT), handlers=handlers)
        assert hello["last_seq_map"] == {STOCK: 5000, CREDIT: 3000} and hello["seq_epoch"] == EPOCH_A
        conn.ack(seq_epoch=EPOCH_B)
        conn.resync(STOCK, 4001)  # the crash happens before CREDIT's resync is handled
        await wait_until(lambda: calls == [(STOCK, 4001, "server_resync")])
        await _tick_until(clock, lambda: _read(store)["accounts"][STOCK]["epoch"] == EPOCH_B)
        image = store.read_bytes()
        doc = json.loads(image)
        assert doc["latest_epoch"] == EPOCH_B
        assert doc["accounts"] == {STOCK: {"epoch": EPOCH_B, "seq": 4000}, CREDIT: {"epoch": EPOCH_A, "seq": 3000}}
        await cli.close()

        restarted = tmp_path / "restart.json"
        restarted.write_bytes(image)
        calls.clear()
        cli2, conn2, hello2 = await _connect(srv, clock, restarted, accounts=(STOCK, CREDIT), handlers=handlers)
        assert hello2["last_seq_map"] == {STOCK: 4000, CREDIT: -2} and hello2["seq_epoch"] == EPOCH_B
        conn2.ack(seq_epoch=EPOCH_B)
        conn2.resync(CREDIT, 3101)
        conn2.replay_done(CREDIT, 3100)
        conn2.replay_done(STOCK, 4000)
        await asyncio.wait_for(cli2.wait_ready(), 5)
        assert calls == [(CREDIT, 3101, "server_resync")]
        await cli2.close()
        assert _read(restarted)["accounts"] == {
            STOCK: {"epoch": EPOCH_B, "seq": 4000},
            CREDIT: {"epoch": EPOCH_B, "seq": 3100},
        }


# ============================================================================================ 26 / 27 / 28


class _WriteProbe:
    """Store write hook: counts concurrent writers and blocks at ``block_stage`` while ``gate`` is clear."""

    def __init__(self, block_stage: str = "fsync") -> None:
        self.block_stage = block_stage
        self.gate = threading.Event()
        self.gate.set()
        self.entered = threading.Event()
        self.lock = threading.Lock()
        self.active = 0
        self.max_active = 0
        self.stages: list[str] = []

    def __call__(self, stage: str) -> None:
        with self.lock:
            self.stages.append(stage)
            if stage == "write":
                self.active += 1
                self.max_active = max(self.max_active, self.active)
            elif stage == "replace":
                self.active -= 1
        if stage == self.block_stage and not self.gate.is_set():
            self.entered.set()
            assert self.gate.wait(10)


async def test_nb_sdk_26_concurrent_flushes_serialized_latest_wins(tmp_path: Path) -> None:
    clock = FakeClock()
    store = tmp_path / "seq.json"
    probe = _WriteProbe("fsync")
    seen: list[int] = []
    async with FakeNbServer("tcp") as srv:
        cli, conn, _ = await _connect(
            srv,
            clock,
            store,
            accounts=(STOCK, CREDIT),
            hooks=ClientHooks(store_write_hook=probe),
            handlers=ClientHandlers(on_event=lambda e: seen.append(e.seq)),
        )
        conn.ack(seq_epoch=EPOCH_A)
        conn.replay_done(STOCK, 0)
        await wait_until(lambda: _seq(store, STOCK) == 0)
        for seq in (1, 2, 3):
            conn.event(STOCK, seq, pseq=seq - 1)
        await wait_until(lambda: seen == [1, 2, 3])
        probe.gate.clear()
        probe.entered.clear()
        await _tick_until(clock, probe.entered.is_set)  # timed flush -> blocks inside fsync
        for seq in (4, 5):
            conn.event(STOCK, seq, pseq=seq - 1)
        conn.replay_done(CREDIT, 7)  # replay_done flush request while the timed write is in flight
        await wait_until(lambda: seen == [1, 2, 3, 4, 5] and cli.cursors.get(CREDIT) == 7)
        assert cli.state is ClientState.LIVE
        closing = asyncio.create_task(cli.close())  # close flush on top
        await asyncio.sleep(0.05)
        assert not closing.done()
        probe.gate.set()
        await asyncio.wait_for(closing, 5)
    assert probe.max_active == 1
    assert _read(store)["accounts"] == {STOCK: {"epoch": EPOCH_A, "seq": 5}, CREDIT: {"epoch": EPOCH_A, "seq": 7}}
    assert _tmp_files(store) == []


_LOCK_SCRIPT = """
import asyncio, os, sys
from qmt_gateway.sdk import GatewayClient, SeqStoreError

async def main() -> None:
    c = GatewayClient("tcp://127.0.0.1:9", "alpha1", os.environ["QGW_TEST_SECRET"], accounts=["htsc_stock_01"],
                      seq_store_path=sys.argv[1])
    try:
        await c.start()
    except SeqStoreError as exc:
        print("LOCKED", exc)
        return
    print("STARTED")
    await c.close()

asyncio.run(main())
"""


async def test_nb_sdk_27_store_locked_by_other_process_and_same_process(tmp_path: Path) -> None:
    store = tmp_path / "seq.json"

    def client() -> GatewayClient:
        return GatewayClient(
            "tcp://127.0.0.1:9", "alpha1", SECRET, accounts=[STOCK], seq_store_path=str(store), clock=FakeClock()
        )

    a = client()
    await a.start()
    b = client()
    with pytest.raises(SeqStoreError, match="locked"):
        await b.start()
    assert b.state is ClientState.CLOSED
    proc = await run_python("-c", _LOCK_SCRIPT, str(store), env={"QGW_TEST_SECRET": SECRET})
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.startswith("LOCKED"), proc.stdout
    await a.close()

    proc = await run_python("-c", _LOCK_SCRIPT, str(store), env={"QGW_TEST_SECRET": SECRET})
    assert proc.returncode == 0 and proc.stdout.startswith("STARTED"), (proc.stdout, proc.stderr)
    c = client()
    await c.start()
    await c.close()


async def test_nb_sdk_28_corrupt_store_fails_start_without_overwrite(tmp_path: Path) -> None:
    good = _doc({STOCK: (EPOCH_A, 5)})
    variants: list[bytes] = [
        b"not json{",
        b"",
        b'{"v":1}',
        json.dumps({**good, "v": 2}).encode(),
        json.dumps({**good, "strategy_id": "beta2"}).encode(),
        json.dumps(_doc({STOCK: (EPOCH_A, -1)})).encode(),
        json.dumps(_doc({STOCK: ("db-xyz", 1)})).encode(),
        json.dumps(_doc({STOCK: (EPOCH_A, True)})).encode(),  # type: ignore[dict-item]
        b'{"v":1,"v":1,' + json.dumps(good).encode()[1:],
    ]
    for i, raw in enumerate(variants):
        store = tmp_path / f"bad{i}.json"
        store.write_bytes(raw)
        cli = GatewayClient(
            "tcp://127.0.0.1:9", "alpha1", SECRET, accounts=[STOCK], seq_store_path=str(store), clock=FakeClock()
        )
        with pytest.raises(SeqStoreError):
            await cli.start()
        assert store.read_bytes() == raw and _tmp_files(store) == []
        probe = SeqStore(str(store) + ".probe", "alpha1")  # the lock of the failed client was released
        assert not cli._store.locked and probe.open() is None
        probe.close()

    # expected_gateway_id contradicts the stored gateway id: start fails.
    store = tmp_path / "gw.json"
    raw = _write(store, _doc({STOCK: (EPOCH_A, 5)}, gateway_id="qgw-a"))
    cli = GatewayClient(
        "tcp://127.0.0.1:9",
        "alpha1",
        SECRET,
        accounts=[STOCK],
        seq_store_path=str(store),
        expected_gateway_id="qgw-b",
        clock=FakeClock(),
    )
    with pytest.raises(SeqStoreError):
        await cli.start()
    assert store.read_bytes() == raw

    # The peer names another gateway than the store. The challenge is unauthenticated: a peer that cannot prove the
    # hello_ack only causes a bounded (auth-class) delay; a verified hello_ack naming another gateway -> FAILED
    # before the session starts, file untouched.
    async with FakeNbServer("tcp", gateway_id="qgw-fake") as srv:
        store = tmp_path / "other.json"
        raw = _write(store, _doc({STOCK: (EPOCH_A, 5)}, gateway_id="qgw-other"))
        srv.on_hello = lambda c: c.ack(seq_epoch=EPOCH_A, proof="A" * 43 if c.index == 1 else None)
        clock = FakeClock()
        cli2 = sdk_client(srv, clock=clock, seq_store_path=str(store))
        await cli2.start()
        await wait_until(lambda: cli2.stats.session_ends == ["server_auth_failed"])
        assert cli2.state is ClientState.BACKOFF and cli2.failure is None
        await _tick_until(clock, lambda: cli2.state is ClientState.FAILED, step=1.0)
        with pytest.raises(ClientFailedError) as ei:
            await asyncio.wait_for(cli2.wait_closed(), 5)
        assert ei.value.reason == "seq_store" and srv.handshakes == 2 and cli2.stats.sessions == 0
        assert isinstance(ei.value, SeqStoreFailedError) and isinstance(ei.value, SeqStoreError)
        await cli2.close()
        assert store.read_bytes() == raw and _tmp_files(store) == []


# ============================================================================================ 29 / 30 / 55


async def test_nb_sdk_29_store_write_failure_enters_failed(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    clock = FakeClock()
    store = tmp_path / "seq.json"
    fail = [False]

    def hook(stage: str) -> None:
        if fail[0] and stage == "fsync":
            raise OSError(5, "injected EIO")

    seen: list[NbEvent] = []
    async with FakeNbServer("tcp") as srv:
        cli, conn = await _live(
            srv, clock, store, hooks=ClientHooks(store_write_hook=hook), handlers=ClientHandlers(on_event=seen.append)
        )
        await wait_until(lambda: _seq(store, STOCK) == 0)
        before = store.read_bytes()
        fail[0] = True
        conn.event(STOCK, 1, pseq=0)
        await wait_until(lambda: len(seen) == 1)
        await _tick_until(clock, lambda: cli.state is ClientState.FAILED)
        with pytest.raises(ClientFailedError) as ei:
            await asyncio.wait_for(cli.wait_closed(), 5)
        assert ei.value.reason == "seq_store" and isinstance(ei.value.__cause__, SeqStoreError)
        assert isinstance(ei.value, SeqStoreFailedError) and isinstance(ei.value, SeqStoreError)
        assert cli.state is ClientState.FAILED
        await conn.wait_closed()
        with pytest.raises(GatewayError) as ge:
            await cli.place_order(account_id=STOCK, biz="BUY", symbol="600000.SH", qty=100, price_e4=100000)
        assert ge.value.data["outcome"] == "not_sent" and "client_order_id" in ge.value.data
        await cli.close()
        assert store.read_bytes() == before and _tmp_files(store) == []

    # A flush cancelled by the session teardown whose writer thread fails afterwards: FAILED, no reconnect.
    store2 = tmp_path / "seq2.json"
    gate = threading.Event()
    entered = threading.Event()
    arm = [False]

    def late_fail(stage: str) -> None:
        if arm[0] and stage == "fsync":
            entered.set()
            assert gate.wait(10)
            raise OSError(5, "injected EIO after cancel")

    seen.clear()
    async with FakeNbServer("tcp") as srv:
        cli, conn = await _live(
            srv,
            clock,
            store2,
            hooks=ClientHooks(store_write_hook=late_fail),
            handlers=ClientHandlers(on_event=seen.append),
        )
        await wait_until(lambda: _seq(store2, STOCK) == 0)
        arm[0] = True
        conn.event(STOCK, 1, pseq=0)
        await wait_until(lambda: len(seen) == 1)
        await _tick_until(clock, entered.is_set)  # timed flush blocked inside fsync
        conn.abort()
        await asyncio.sleep(0.05)
        assert cli.state is not ClientState.FAILED  # teardown waits for the writer thread
        gate.set()
        await _tick_until(clock, lambda: cli.state is ClientState.FAILED or srv.connections > 1)
        assert cli.state is ClientState.FAILED and srv.connections == 1
        with pytest.raises(SeqStoreError) as se:  # `except SeqStoreError` catches every FAILED("seq_store")
            await asyncio.wait_for(cli.wait_closed(), 5)
        assert isinstance(se.value, ClientFailedError) and se.value.reason == "seq_store"
        assert isinstance(se.value.__cause__, SeqStoreError)
        await cli.close()

    # The final snapshot of close() cannot be written: close() returns, wait_closed() raises (FAILED).
    store3 = tmp_path / "seq3.json"
    broken = [False]

    def final_fail(stage: str) -> None:
        if broken[0] and stage == "write":
            raise OSError(28, "injected ENOSPC")

    seen.clear()
    async with FakeNbServer("tcp") as srv:
        cli, conn = await _live(
            srv,
            clock,
            store3,
            hooks=ClientHooks(store_write_hook=final_fail),
            handlers=ClientHandlers(on_event=seen.append),
        )
        await wait_until(lambda: _seq(store3, STOCK) == 0)
        broken[0] = True
        conn.event(STOCK, 1, pseq=0)
        await wait_until(lambda: len(seen) == 1)
        await asyncio.wait_for(cli.close(), 5)
        assert cli.state is ClientState.FAILED
        with pytest.raises(ClientFailedError) as ei:
            await asyncio.wait_for(cli.wait_closed(), 5)
        assert ei.value.reason == "seq_store" and isinstance(ei.value.__cause__, SeqStoreError)
        assert isinstance(ei.value, SeqStoreFailedError) and isinstance(ei.value, SeqStoreError)
        await cli.close()  # still idempotent
    assert _seq(store3, STOCK) == 0 and _tmp_files(store3) == []

    # Already REPLACED when close() runs and the final snapshot cannot be written: the persistence failure is
    # still logged and recorded (FAILED("seq_store")), never reported as a clean CLOSED.
    store4 = tmp_path / "seq4.json"
    broken4 = [False]

    def final_fail4(stage: str) -> None:
        if broken4[0] and stage == "write":
            raise OSError(28, "injected ENOSPC")

    seen.clear()
    async with FakeNbServer("tcp") as srv:
        cli, conn = await _live(
            srv,
            clock,
            store4,
            hooks=ClientHooks(store_write_hook=final_fail4),
            handlers=ClientHandlers(on_event=seen.append),
        )
        await wait_until(lambda: _seq(store4, STOCK) == 0)
        conn.event(STOCK, 1, pseq=0)
        await wait_until(lambda: len(seen) == 1)
        conn.bye(E_SESSION_REPLACED, "replaced")
        await wait_until(lambda: cli.state is ClientState.REPLACED)
        assert _seq(store4, STOCK) == 1  # the teardown flush still worked
        cli._store._last_written = None  # the final snapshot is not known to be on disk: close() must write it
        broken4[0] = True
        caplog.clear()
        with caplog.at_level(logging.ERROR, logger="qmt_gateway.sdk"):
            await asyncio.wait_for(cli.close(), 5)
        assert cli.state is ClientState.FAILED and cli.state_detail == "seq_store"
        assert any("final cursor snapshot could not be written" in r.getMessage() for r in caplog.records)
        with pytest.raises(SeqStoreFailedError) as ei4:
            await asyncio.wait_for(cli.wait_closed(), 5)
        assert isinstance(ei4.value.__cause__, SeqStoreError)
    assert _seq(store4, STOCK) == 1 and _tmp_files(store4) == []


_WIN_LOCK_SCRIPT = """
import sys
from qmt_gateway.sdk.seqstore import SeqStore
from qmt_gateway.sdk.errors import SeqStoreError
s = SeqStore(sys.argv[1], "alpha1")
try:
    s.open()
except SeqStoreError:
    print("LOCKED")
else:
    print("OPENED")
    s.close()
"""


@pytest.mark.skipif(sys.platform != "win32", reason="Windows lock path: msvcrt.locking on the first byte of .lock")
async def test_nb_sdk_30_windows_lock_path(tmp_path: Path) -> None:
    path = tmp_path / "seq.json"
    lock = Path(str(path) + ".lock")
    lock.write_bytes(b"\0" * 16)  # a non-empty lock file: the lock still targets byte 0 (lseek before locking)
    a = SeqStore(str(path), "alpha1")
    assert a.open() is None and a.locked
    with pytest.raises(SeqStoreError):
        SeqStore(str(path), "alpha1").open()
    proc = await run_python("-c", _WIN_LOCK_SCRIPT, str(path))
    assert proc.stdout.startswith("LOCKED"), (proc.stdout, proc.stderr)
    a.close()
    proc = await run_python("-c", _WIN_LOCK_SCRIPT, str(path))
    assert proc.stdout.startswith("OPENED"), (proc.stdout, proc.stderr)
    b = SeqStore(str(path), "alpha1")
    assert b.open() is None
    st = StoreState("alpha1", "qgw-fake", False, EPOCH_A, {STOCK: AccountRecord(EPOCH_A, 3)})
    assert await b.write(lambda: st)
    assert _read(path)["accounts"][STOCK]["seq"] == 3 and _tmp_files(path) == []

    # A reader holding the store open without FILE_SHARE_DELETE (plain open()) makes os.replace fail with
    # WinError 5/32: a short hold is ridden out by the bounded retry, one outlasting it fails the write.
    with open(path, "rb"):
        writing = asyncio.create_task(b.write(lambda: _state(4)))
        await asyncio.sleep(0.15)
        assert not writing.done()
    assert await asyncio.wait_for(writing, 5) is True
    assert _read(path)["accounts"][STOCK]["seq"] == 4 and _tmp_files(path) == []
    with open(path, "rb"):
        with pytest.raises(SeqStoreError):
            await asyncio.wait_for(b.write(lambda: _state(5)), 10)
    b.close()
    assert _read(path)["accounts"][STOCK]["seq"] == 4 and _tmp_files(path) == []


def _state(seq: int) -> StoreState:
    return StoreState("alpha1", "qgw-fake", False, EPOCH_A, {STOCK: AccountRecord(EPOCH_A, seq)})


async def test_nb_sdk_55_cancelled_write_drains_before_newer_snapshot(tmp_path: Path) -> None:
    path = tmp_path / "seq.json"
    probe = _WriteProbe("replace")
    store = SeqStore(str(path), "alpha1", write_hook=probe)
    assert store.open() is None
    probe.gate.clear()
    snap: Callable[[int], Callable[[], StoreState]] = lambda n: lambda: _state(n)  # noqa: E731
    w1 = asyncio.create_task(store.write(snap(1)))
    assert await asyncio.to_thread(probe.entered.wait, 5)  # thread is about to os.replace snapshot 1
    w1.cancel()
    await asyncio.sleep(0.05)
    assert not w1.done()  # the writer lock is held until the thread really finished
    w2 = asyncio.create_task(store.write(snap(2)))
    await asyncio.sleep(0.05)
    assert not w2.done() and probe.stages.count("write") == 1  # the newer write has not started
    probe.gate.set()
    with pytest.raises(asyncio.CancelledError):
        await w1
    assert await asyncio.wait_for(w2, 5) is True
    assert probe.stages == ["write", "fsync", "replace", "write", "fsync", "replace"]
    assert _read(path)["accounts"][STOCK]["seq"] == 2 and _tmp_files(path) == []
    store.close()

    # close() returns only after an in-flight write ended (and then writes the final snapshot).
    clock = FakeClock()
    cstore = tmp_path / "client.json"
    cprobe = _WriteProbe("replace")
    seen: list[int] = []
    async with FakeNbServer("tcp") as srv:
        cli, conn = await _live(
            srv,
            clock,
            cstore,
            hooks=ClientHooks(store_write_hook=cprobe),
            handlers=ClientHandlers(on_event=lambda e: seen.append(e.seq)),
        )
        await wait_until(lambda: _seq(cstore, STOCK) == 0)
        cprobe.gate.clear()
        conn.event(STOCK, 1, pseq=0)
        await wait_until(lambda: seen == [1])
        await _tick_until(clock, cprobe.entered.is_set)
        conn.event(STOCK, 2, pseq=1)
        await wait_until(lambda: seen == [1, 2])
        closing = asyncio.create_task(cli.close())
        await asyncio.sleep(0.05)
        assert not closing.done()
        cprobe.gate.set()
        await asyncio.wait_for(closing, 5)
        assert cprobe.max_active == 1
    assert _read(cstore)["accounts"][STOCK]["seq"] == 2 and _tmp_files(cstore) == []


# --- Merged from tests/component/test_nb_sdk_resub.py ---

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


# --- Merged from tests/component/test_nb_sdk_rpc.py ---

REPO = Path(__file__).resolve().parents[2]


def _auto(srv: FakeNbServer, handler: Callable[[FakeConn, Frame], Any] | None = None) -> None:
    srv.auto_ack = {"seq_epoch": EPOCH_A}
    srv.on_established = lambda c: c.replay_done_all()
    srv.rpc_handler = handler


def _rpc_methods(srv: FakeNbServer, conn_index: int | None = None) -> list[str]:
    out: list[str] = []
    for c in srv.conns:
        if conn_index is None or c.index == conn_index:
            out.extend(str(f.env.m) for f in c.received("rpc_req") if f.env is not None)
    return out


def _order_result(duplicate: bool) -> dict[str, Any]:
    return {"order": msgspec.to_builtins(sample_order()), "ack_seq": 1, "duplicate": duplicate}


# ============================================================================================ 40 / 41 / 42


async def test_nb_sdk_40_query_during_backoff_returns_after_recovery() -> None:
    clock = FakeClock()
    async with FakeNbServer("tcp") as srv:
        _auto(srv, lambda c, f: {"positions": []} if f.env is not None and f.env.m == "get_positions" else NO_REPLY)
        cli = sdk_client(srv, clock=clock)
        await cli.start()
        await asyncio.wait_for(cli.wait_ready(), 5)
        srv.conns[0].abort()
        await wait_until(lambda: cli.state is ClientState.BACKOFF)
        task = asyncio.create_task(cli.get_positions(account_id=STOCK))
        await asyncio.sleep(0.05)
        assert not task.done() and srv.connections == 1
        clock.advance(3.0)  # the session recovers three seconds later
        res = await asyncio.wait_for(task, 5)
        assert res.positions == []
        assert _rpc_methods(srv, 1) == [] and _rpc_methods(srv, 2) == ["get_positions"]

        # No session within the call timeout: never sent -> E_SESSION_CLOSED{not_sent} (E_TIMEOUT would claim an
        # unknown outcome), for trade commands and queries alike.
        srv.auto_ack = None  # the next handshake hangs
        srv.conns[1].abort()
        await wait_until(lambda: cli.state is ClientState.BACKOFF)
        calls = [
            asyncio.create_task(
                cli.place_order(account_id=STOCK, biz="BUY", symbol="600000.SH", qty=100, price_e4=1, timeout=1.0)
            ),
            asyncio.create_task(cli.cancel_all(account_id=STOCK, timeout=1.0)),
            asyncio.create_task(cli.get_positions(account_id=STOCK, timeout=1.0)),
        ]
        await _tick_until(clock, lambda: all(t.done() for t in calls), step=0.1)
        for t in calls:
            err = t.exception()
            assert isinstance(err, GatewayError) and err.code == E_SESSION_CLOSED, err
            assert err.data["outcome"] == "not_sent"
        assert "client_order_id" in calls[0].exception().data  # type: ignore[union-attr]
        assert _rpc_methods(srv) == ["get_positions"]
        await cli.close()


async def test_nb_sdk_41_place_order_unknown_after_disconnect_not_resent() -> None:
    clock = FakeClock()
    executed: dict[str, int] = {}

    def handler(c: FakeConn, f: Frame) -> Any:
        if f.env is None or f.env.m != "place_order":
            return NO_REPLY
        cid = f.p["client_order_id"]
        dup = cid in executed
        executed[cid] = executed.get(cid, 0) + (0 if dup else 1)
        if c.index == 1:
            c.abort()  # executed, but the response is lost with the connection
            return NO_REPLY
        return _order_result(dup)

    async with FakeNbServer("tcp") as srv:
        _auto(srv, handler)
        cli = sdk_client(srv, clock=clock)
        await cli.start()
        await asyncio.wait_for(cli.wait_ready(), 5)
        with pytest.raises(GatewayError) as ei:
            await cli.place_order(account_id=STOCK, biz="BUY", symbol="600000.SH", qty=100, price_e4=100000)
        err = ei.value
        assert err.code == E_SESSION_CLOSED and err.data["outcome"] == "unknown"
        cid = err.data["client_order_id"]
        assert list(executed) == [cid] and re.fullmatch(r"[0-9a-f]{32}", cid)
        await _tick_until(clock, lambda: cli.state is ClientState.LIVE)
        await asyncio.sleep(0.1)
        assert _rpc_methods(srv) == ["place_order"]  # never re-sent automatically
        res = await cli.place_order(
            account_id=STOCK, client_order_id=cid, biz="BUY", symbol="600000.SH", qty=100, price_e4=100000
        )
        assert res.duplicate is True and executed == {cid: 1}
        assert _rpc_methods(srv, 2) == ["place_order"]

        # A trading request that never entered the local send queue (its own HI frame overflows the queue, the
        # transport closes as slow_consumer) is reported at once as not_sent with its idempotency key -- never
        # "unknown" -- and never reaches the wire.
        for method in ("place_order", "cancel_order"):
            gen = cli._gen
            assert gen is not None and gen.transport is not None
            sched = gen.transport._proto._sched  # type: ignore[attr-defined]
            sched.hi_max = sched.hi_bytes  # the next HI frame overflows the local queue
            before = len(srv.conns)
            with pytest.raises(GatewayError) as ei2:
                if method == "place_order":
                    await cli.place_order(
                        account_id=STOCK, client_order_id="cid-ns", biz="BUY", symbol="600000.SH", qty=1, price_e4=1
                    )
                else:
                    await cli.cancel_order(account_id=STOCK, order_uid=7, client_cancel_id="cc-ns")
            key = {"place_order": ("client_order_id", "cid-ns"), "cancel_order": ("client_cancel_id", "cc-ns")}[method]
            assert ei2.value.code == E_SESSION_CLOSED and ei2.value.data == {"outcome": "not_sent", key[0]: key[1]}
            await _tick_until(clock, lambda: cli.state is ClientState.LIVE and len(srv.conns) > before)  # noqa: B023
            await asyncio.sleep(0.05)
            sent_keys = [f.p.get(key[0]) for c in srv.conns for f in c.received("rpc_req") if isinstance(f.p, dict)]
            assert key[1] not in sent_keys  # never reached the wire on any session
            assert "cid-ns" not in executed
        await cli.close()


async def test_nb_sdk_42_cancel_order_local_timeout_unknown_late_response_dropped() -> None:
    clock = FakeClock()
    async with FakeNbServer("tcp") as srv:
        _auto(srv, lambda c, f: {"server_us": 7} if f.env is not None and f.env.m == "sys.ping" else NO_REPLY)
        cli = sdk_client(srv, clock=clock)
        await cli.start()
        await asyncio.wait_for(cli.wait_ready(), 5)
        conn = srv.conns[0]
        task = asyncio.create_task(cli.cancel_order(account_id=STOCK, order_uid=7))
        req = await conn.recv("rpc_req")
        ccid = req.p["client_cancel_id"]
        assert re.fullmatch(r"[0-9a-f]{32}", ccid)
        clock.advance(4.9)
        await asyncio.sleep(0.05)
        assert not task.done()
        clock.advance(0.2)  # default trade timeout: 5 s
        with pytest.raises(GatewayError) as ei:
            await asyncio.wait_for(task, 5)
        assert ei.value.code == E_TIMEOUT
        assert ei.value.data == {"outcome": "unknown", "client_cancel_id": ccid}
        late = {"cancel_uid": 1, "order": msgspec.to_builtins(sample_order()), "cancel_state": "REQUESTED"}
        conn.rpc_resp(req.id, late)
        await wait_until(lambda: cli.stats.late_responses == 1)
        assert cli.state is ClientState.LIVE
        assert (await cli.sys_ping()).server_us == 7
        assert _rpc_methods(srv) == ["cancel_order", "sys.ping"]
        await cli.close()


# ============================================================================================ 43 / 44 / 45


async def test_nb_sdk_43_trade_calls_in_failed_state_not_sent() -> None:
    clock = FakeClock()
    async with FakeNbServer("tcp") as srv:
        _auto(srv)
        cli = sdk_client(srv, clock=clock)
        await cli.start()
        await asyncio.wait_for(cli.wait_ready(), 5)
        srv.conns[0].bye("E_PAYLOAD_TOO_LARGE", "event_too_large", {"acc": STOCK, "seq": 9})
        with pytest.raises(ClientFailedError) as ei:
            await asyncio.wait_for(cli.wait_closed(), 5)
        assert ei.value.reason == "event_too_large" and cli.state is ClientState.FAILED
        calls: list[tuple[Any, str | None]] = [
            (cli.place_order(account_id=STOCK, biz="BUY", symbol="600000.SH", qty=100, price_e4=1), "client_order_id"),
            (cli.cancel_order(account_id=STOCK, order_uid=1), "client_cancel_id"),
            (cli.cancel_all(account_id=STOCK), None),
            (cli.query_orders(), None),
        ]
        for coro, key in calls:
            with pytest.raises(GatewayError) as ge:
                await coro
            assert ge.value.code == E_SESSION_CLOSED and ge.value.data["outcome"] == "not_sent"
            if key is not None:
                assert re.fullmatch(r"[0-9a-f]{32}", ge.value.data[key])
        for _ in range(4):
            clock.advance(30)
            await asyncio.sleep(0.02)
        assert srv.connections == 1 and _rpc_methods(srv) == []
        await cli.close()


async def test_nb_sdk_44_close_idempotent_releases_tasks_and_lock(tmp_path: Path) -> None:
    store = tmp_path / "seq.json"
    async with FakeNbServer("tcp") as srv:
        _auto(srv, lambda c, f: NO_REPLY)
        cli = sdk_client(srv, clock=FakeClock(), seq_store_path=str(store))
        await cli.start()
        await asyncio.wait_for(cli.wait_ready(), 5)
        inflight = asyncio.create_task(cli.get_asset(account_id=STOCK))
        await srv.conns[0].recv("rpc_req")
        await asyncio.wait_for(cli.close(), 5)
        with pytest.raises(GatewayError) as ei:
            await inflight
        assert ei.value.code == E_SESSION_CLOSED and ei.value.data["outcome"] == "unknown"
        loop = asyncio.get_running_loop()
        t0 = loop.time()
        await cli.close()  # second call returns at once
        await cli.wait_closed()
        await cli.wait_closed()
        assert loop.time() - t0 < 0.05
        assert cli.state is ClientState.CLOSED
        assert [t for t in asyncio.all_tasks() if t.get_name().startswith("qgw-sdk-")] == []
        await srv.conns[0].wait_closed()
        again = sdk_client(srv, clock=FakeClock(), seq_store_path=str(store))  # the store lock was released
        await again.start()
        await asyncio.wait_for(again.wait_ready(), 5)
        await again.close()
        with pytest.raises(GatewayError):
            await cli.sys_ping()


async def test_nb_sdk_45_two_accounts_live_after_replay_done(tmp_path: Path) -> None:
    states: list[ClientState] = []
    handlers = ClientHandlers(on_connection_state=lambda s, d: states.append(s))
    async with FakeNbServer("tcp") as srv:
        cli = sdk_client(srv, clock=FakeClock(), accounts=(STOCK, CREDIT), handlers=handlers)
        await cli.start()
        conn = await srv.accept()
        await conn.expect_hello()
        conn.ack(seq_epoch=EPOCH_A)
        conn.replay_done(STOCK, 3, owner_head=0)
        await wait_until(lambda: cli.cursors.get(STOCK) == 3)
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(cli.wait_ready(), 0.2)
        assert cli.state is ClientState.REPLAYING
        conn.replay_done(CREDIT, 0, owner_head=0)
        await asyncio.wait_for(cli.wait_ready(), 5)
        assert cli.state is ClientState.LIVE
        assert states == [
            ClientState.CONNECTING,
            ClientState.AUTHENTICATING,
            ClientState.REPLAYING,
            ClientState.LIVE,
        ]
        await cli.close()

    # Same against the real hub: both negotiated accounts verified -> LIVE, wait_ready() returns.
    async with NbHarness(tmp_path) as h:
        live = GatewayClient(
            h.url(), "alpha1", h.secret("alpha1"), accounts=[STOCK, CREDIT], clock=h.clock, initial_replay="earliest"
        )
        await live.start()
        await asyncio.wait_for(live.wait_ready(), 5)
        assert live.state is ClientState.LIVE and live.cursors == {STOCK: 0, CREDIT: 0}
        status = await live.get_account_status()
        assert sorted(s.account_id for s in status.accounts) == sorted([STOCK, CREDIT])
        await live.close()


# ============================================================================================ 59


_SAFE_REPEAT = re.compile(
    r"(?i)(safe(ly)?\s+(to\s+)?(retry|repeat|re-?send)|can\s+be\s+(safely\s+)?(retried|repeated)|可安全重复|可以安全重复|可安全重试)"
)


def _cancel_all_claims(text: str) -> list[str]:
    bad: list[str] = []
    for sentence in re.split(r"(?<=[.。;；\n])", text):
        if "cancel_all" not in sentence:
            continue
        if _SAFE_REPEAT.search(sentence):
            bad.append(sentence.strip())
        if re.search(r"(?i)idempotent", sentence) and not re.search(
            r"(?i)(not\*{0,2}\s+idempotent|non-idempotent|不幂等)", sentence
        ):
            bad.append(sentence.strip())
    return bad


async def test_nb_sdk_59_cancel_all_unknown_not_resent_and_docs() -> None:
    clock = FakeClock()

    def handler(c: FakeConn, f: Frame) -> Any:
        if f.env is not None and f.env.m == "cancel_all" and c.index == 1:
            c.abort()
            return NO_REPLY
        if f.env is not None and f.env.m == "query_orders":
            return {"orders": []}
        return NO_REPLY

    async with FakeNbServer("tcp") as srv:
        _auto(srv, handler)
        cli = sdk_client(srv, clock=clock)
        await cli.start()
        await asyncio.wait_for(cli.wait_ready(), 5)
        with pytest.raises(GatewayError) as ei:
            await cli.cancel_all(account_id=STOCK)
        assert ei.value.code == E_SESSION_CLOSED and ei.value.data == {"outcome": "unknown"}
        await _tick_until(clock, lambda: cli.state is ClientState.LIVE)
        assert (await cli.query_orders(account_id=STOCK)).orders == []
        await asyncio.sleep(0.1)
        assert _rpc_methods(srv) == ["cancel_all", "query_orders"]  # no automatic re-send after reconnect
        await cli.close()

    doc = inspect.getdoc(GatewayClient.cancel_all) or ""
    assert "Not idempotent" in doc and "query_orders" in doc
    texts = {
        "cancel_all docstring": doc,
        "sdk.rpc": inspect.getdoc(sdk_rpc_mod) or "",
        "sdk.client": inspect.getdoc(sdk_client_mod) or "",
        "README.md": (REPO / "README.md").read_text(encoding="utf-8"),
    }
    for name, text in texts.items():
        assert _cancel_all_claims(text) == [], name
    assert _cancel_all_claims("cancel_all is safe to retry.") and _cancel_all_claims("cancel_all is idempotent.")


async def test_nb_cat_06_sdk_catalog_roundtrip_and_old_server_method_not_found(tmp_path: Path) -> None:
    """T-NB-CAT-06: SDK ``get_account_mappings`` & ``get_discovered_accounts`` round-trip typed DTOs against a real
    hub (``NbHarness``), and against an older server returning ``E_METHOD_NOT_FOUND`` raise ``GatewayError`` cleanly
    without closing the session."""
    from qmt_gateway.constants import E_METHOD_NOT_FOUND
    from qmt_gateway.sdk import (
        AccountMappingDTO,
        DiscoveredAccountDTO,
        DiscoveryAgentDTO,
        GetAccountMappingsResultDTO,
        GetDiscoveredAccountsResultDTO,
    )

    # 1. End-to-end against real hub
    async with NbHarness(
        tmp_path,
        strategies={"alpha1": {"allowed_accounts": [STOCK], "can_trade": False, "allow_account_catalog": True}},
    ) as h:
        h.svc._app.account_discovery.on_declared_accounts(
            "htsc-01",
            "htsc",
            "inst-sdk-1",
            [("8880001", "STOCK"), ("8880002", "CREDIT"), ("8880009", "STOCK")],
            [("8880009", "STOCK")],
            False,
        )
        cli = GatewayClient(h.url(), "alpha1", h.secret("alpha1"), accounts=[STOCK])
        await cli.start()
        try:
            await cli.wait_ready(timeout=5.0)
            m_res = await cli.get_account_mappings()
            assert isinstance(m_res, GetAccountMappingsResultDTO)
            assert all(isinstance(m, AccountMappingDTO) for m in m_res.mappings)
            assert {m.account_id for m in m_res.mappings} == {STOCK, CREDIT}

            d_res = await cli.get_discovered_accounts(status="pending")
            assert isinstance(d_res, GetDiscoveredAccountsResultDTO)
            assert all(isinstance(a, DiscoveryAgentDTO) for a in d_res.agents)
            assert all(isinstance(i, DiscoveredAccountDTO) for i in d_res.items)
            assert len(d_res.items) == 1 and d_res.items[0].broker_account_mask == "****0009"
            assert d_res.agents[0].register_state == "REJECTED_ACCOUNT_MISMATCH"
        finally:
            await cli.close()

    # 2. Old server simulation: returns E_METHOD_NOT_FOUND without breaking the session
    clock = FakeClock()

    def _old_server(_c: FakeConn, f: Frame) -> Any:
        if f.env is not None and f.env.m in ("get_account_mappings", "get_discovered_accounts"):
            raise GatewayError(E_METHOD_NOT_FOUND, "method not found")
        if f.env is not None and f.env.m == "sys.ping":
            return {"server_us": 12345}
        return NO_REPLY

    async with FakeNbServer("tcp") as srv:
        _auto(srv, _old_server)
        cli2 = sdk_client(srv, clock=clock)
        await cli2.start()
        try:
            await _tick_until(clock, lambda: cli2.state is ClientState.LIVE)
            for call in (cli2.get_account_mappings, cli2.get_discovered_accounts):
                with pytest.raises(GatewayError) as ei:
                    await call()
                assert ei.value.code == E_METHOD_NOT_FOUND
            # Session remains healthy after E_METHOD_NOT_FOUND
            assert cli2.state is ClientState.LIVE
            assert (await cli2.sys_ping()).server_us == 12345
        finally:
            await cli2.close()
