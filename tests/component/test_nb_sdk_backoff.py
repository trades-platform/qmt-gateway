"""SDK ``initial_replay``, reconnect backoff and no-progress detection (design D21 "退避"/"毒事件与协议错误防循环",
tasks §20.5): T-NB-SDK-31..35, T-NB-SDK-56, T-NB-SDK-57 and T-NB-SDK-60.

Backoff runs on a FakeClock (``clock.advance`` drives every SDK timer; ``rng`` is seeded). Real-server behaviour (full
replay, live-only start, no ban for a wrong secret, ``bye{replaced}``) is checked against the real hub (``NbHarness``,
same FakeClock for hub and SDK; ``h.advance`` also runs the hub tick).
"""

from __future__ import annotations

import asyncio
import random
from collections.abc import Callable
from pathlib import Path
from typing import Any

import msgspec
import pytest

import qmt_gateway.sdk.client as sdk_client_mod
from qmt_gateway.clock import FakeClock
from qmt_gateway.constants import E_PAYLOAD_TOO_LARGE, E_SESSION_CLOSED, E_SESSION_REPLACED, NB_SCHEMES
from qmt_gateway.sdk import ClientFailedError, ClientHandlers, ClientState, GatewayClient, GatewayError
from qmt_gateway.sdk.client import ClientHooks
from qmt_gateway.transport import registry
from qmt_gateway.transport.spi import ClientHandler, ClientTransport, TransportOptions
from tests.helpers.nb_fake_server import (
    CREDIT,
    EPOCH_A,
    EPOCH_B,
    STOCK,
    FakeConn,
    FakeNbServer,
    sample_payload,
    sdk_client,
)
from tests.helpers.nb_harness import NbHarness, secret_for
from tests.helpers.nb_sdk_kit import (
    Gate,
    advance,
    conn_at,
    emit,
    handshake,
    hub_client,
    live,
    store_doc,
    tick_until,
    write_store,
)
from tests.helpers.transport_kit import wait_until

MiB = 1 << 20


async def _first_hello(srv: FakeNbServer, clock: FakeClock, **kw: Any) -> tuple[GatewayClient, dict[str, Any]]:
    cli = sdk_client(srv, clock=clock, **kw)
    await cli.start()
    conn = await conn_at(srv, 0)
    return cli, await conn.expect_hello()


# ============================================================================================ 31 / 32


async def test_nb_sdk_31_default_live_sends_minus1(tmp_path: Path) -> None:
    async with FakeNbServer("tcp") as srv:
        cli, hello = await _first_hello(srv, FakeClock(), accounts=(STOCK, CREDIT))
        assert hello["last_seq_map"] == {STOCK: -1, CREDIT: -1} and "seq_epoch" not in hello
        await cli.close()

    async with NbHarness(tmp_path) as h:  # live only: history before the start is not replayed
        emit(h, STOCK, 3)
        seen: list[int] = []
        hc = hub_client(h, handlers=ClientHandlers(on_event=lambda e: seen.append(e.seq)))
        await hc.start()
        await asyncio.wait_for(hc.wait_ready(), 5)
        assert hc.cursors == {STOCK: 3}
        emit(h, STOCK, 2)
        await wait_until(lambda: seen == [4, 5])
        await hc.close()


async def test_nb_sdk_32_earliest_omits_epoch_sends_zero_full_replay(tmp_path: Path) -> None:
    async with FakeNbServer("tcp") as srv:
        cli, hello = await _first_hello(srv, FakeClock(), accounts=(STOCK, CREDIT), initial_replay="earliest")
        assert hello["last_seq_map"] == {STOCK: 0, CREDIT: 0} and "seq_epoch" not in hello
        await cli.close()

    async with NbHarness(tmp_path) as h:
        emit(h, STOCK, 4)
        emit(h, CREDIT, 2)
        seen: list[tuple[str, int]] = []
        hc = hub_client(
            h,
            accounts=[STOCK, CREDIT],
            initial_replay="earliest",
            handlers=ClientHandlers(on_event=lambda e: seen.append((e.acc, e.seq))),
        )
        await hc.start()
        await asyncio.wait_for(hc.wait_ready(), 5)
        await wait_until(lambda: len(seen) == 6)
        assert sorted(seen) == [(CREDIT, 1), (CREDIT, 2), (STOCK, 1), (STOCK, 2), (STOCK, 3), (STOCK, 4)]
        assert hc.cursors == {STOCK: 4, CREDIT: 2}
        await hc.close()


# ============================================================================================ 33 / 34 / 35


async def test_nb_sdk_33_wrong_secret_at_most_two_attempts_per_60s_no_ban(tmp_path: Path) -> None:
    async with NbHarness(tmp_path) as h:
        attempts: list[float] = []

        def on_state(state: ClientState, detail: str | None) -> None:
            if state is ClientState.AUTHENTICATING:
                attempts.append(h.clock.mono())

        cli = GatewayClient(
            h.url(),
            "alpha1",
            secret_for("not-alpha1"),  # well-formed, wrong
            accounts=[STOCK],
            clock=h.clock,
            rng=random.Random(33),
            handlers=ClientHandlers(on_connection_state=on_state),
        )
        await cli.start()
        for _ in range(240):  # 240 s of FakeClock time with a hub tick every second
            h.advance(1000)
            await asyncio.sleep(0.008)
        assert len(attempts) >= 7
        for t0 in attempts:
            assert len([t for t in attempts if t0 <= t < t0 + 60.0]) <= 2
        ends = cli.stats.session_ends
        assert len(ends) >= len(attempts) - 1 and all(d == "auth_fail:E_AUTH_FAILED" for d in ends)
        assert all(30.0 <= d <= 32.0 for d in cli.stats.backoff_delays)
        for lim in h.hub.pools.values():  # every attempt reached the hub and was answered: never banned
            assert not lim._banned_until and lim.rejected_counts.get("banned", 0) == 0
        assert cli.state in (ClientState.BACKOFF, ClientState.CONNECTING, ClientState.AUTHENTICATING)
        await cli.close()


async def test_nb_sdk_34_quarantine_waits_retry_after_ms() -> None:
    for ms in (7000, 1000, 45000):
        clock = FakeClock()
        async with FakeNbServer("tcp", clock=clock) as srv:
            srv.auto_auth_fail = ("E_SESSION_QUARANTINED", ms)
            cli = sdk_client(srv, clock=clock, rng=random.Random(ms))
            await cli.start()
            await wait_until(lambda: len(cli.stats.backoff_delays) == 1)
            delay = cli.stats.backoff_delays[0]
            assert ms / 1000 <= delay <= ms / 1000 + 0.5
            assert cli.stats.session_ends == ["auth_fail:E_SESSION_QUARANTINED"]
            clock.advance(delay - 0.05)
            await asyncio.sleep(0.05)
            assert srv.connections == 1  # nothing before retry_after_ms
            clock.advance(0.1)
            await wait_until(lambda: srv.handshakes == 2)
            assert ms / 1000 <= srv.hello_times[1] - srv.hello_times[0] <= ms / 1000 + 0.6
            await cli.close()


async def _replaced_by_bye(reason: str) -> None:
    clock = FakeClock()
    async with FakeNbServer("tcp") as srv:
        cli, conn = await live(srv, clock)
        if reason == "replaced":
            conn.bye(E_SESSION_REPLACED, "replaced")
        else:
            conn.bye(E_SESSION_CLOSED, "superseded")
        await wait_until(lambda: cli.state is ClientState.REPLACED)
        assert cli.state_detail == reason
        with pytest.raises(GatewayError) as ei:
            await asyncio.wait_for(cli.wait_closed(), 5)
        assert ei.value.code == (E_SESSION_REPLACED if reason == "replaced" else E_SESSION_CLOSED)
        await advance(clock, 120.0, step=1.0)
        assert srv.connections == 1 and cli.state is ClientState.REPLACED  # never reconnects
        with pytest.raises(GatewayError) as ge:
            await cli.get_positions(account_id=STOCK)
        assert ge.value.data["outcome"] == "not_sent"
        await cli.close()


class _HoldUntilClose:
    """Client handler wrapper: every frame after the challenge is held and handed over together with the
    disconnect, as when ``hello_ack + bye + EOF`` arrive in one read before the SDK task resumes."""

    def __init__(self, inner: Any) -> None:
        self.inner = inner
        self.seen = 0
        self.held: list[bytes] = []

    def on_frame(self, frame: bytes) -> None:
        self.seen += 1
        if self.seen == 1:
            self.inner.on_frame(frame)
        else:
            self.held.append(frame)

    def on_disconnect(self, reason: str) -> None:
        for f in self.held:
            self.inner.on_frame(f)
        self.held.clear()
        self.inner.on_disconnect(reason)


async def _terminal_bye_coalesced_with_hello_ack() -> None:
    """``hello_ack`` + ``bye{replaced|event_too_large}`` + EOF delivered before the client processed the ack: the
    verified session's trailing bye still decides the terminal state (no reconnect loop)."""
    for code, reason, state in (
        (E_SESSION_REPLACED, "replaced", ClientState.REPLACED),
        (E_PAYLOAD_TOO_LARGE, "event_too_large", ClientState.FAILED),
    ):
        clock = FakeClock()

        def factory(url: str, opts: TransportOptions, handler: ClientHandler) -> ClientTransport:
            return registry.create_client(url, opts, _HoldUntilClose(handler), allowed_schemes=NB_SCHEMES)

        async with FakeNbServer("tcp") as srv:
            data = {"acc": STOCK, "seq": 1} if reason == "event_too_large" else None
            srv.on_hello = lambda c: (c.ack(seq_epoch=EPOCH_A), c.bye(code, reason, data))  # noqa: B023
            cli = sdk_client(srv, clock=clock, hooks=ClientHooks(transport_factory=factory))
            await cli.start()
            await wait_until(lambda: cli.state is state)  # noqa: B023
            assert cli.state_detail == reason and cli.stats.session_ends == [f"bye:{reason}"]
            await advance(clock, 60.0, step=1.0)
            assert srv.connections == 1 and cli.state is state  # never reconnects
            await cli.close()


async def _terminal_bye_while_reading_paused(scheme: str) -> None:
    """The SDK paused reading (slow handler, queue at its soft limit) when the server sent events, then
    ``bye{replaced}`` and closed: the bye already decoded by the transport is still delivered before the
    disconnect and the client stops as REPLACED."""
    clock = FakeClock()
    gate = Gate()

    async def on_event(ev: Any) -> None:
        await gate.wait()

    async with FakeNbServer(scheme) as srv:
        cli, conn = await live(srv, clock, handlers=ClientHandlers(on_event=on_event), event_queue_max=2)
        frames = [
            conn.encode(
                "order_update",
                acc=STOCK,
                seq=n,
                pseq=n - 1,
                own="alpha1",
                p=sample_payload("order_update", STOCK, uid=n),
            )
            for n in (1, 2, 3)
        ]
        bye = conn.encode("bye", p={"code": E_SESSION_REPLACED, "reason": "replaced"})
        for f in frames:
            conn.send_raw(f)
        conn.peer.close("bye", terminal=bye)
        await wait_until(lambda: gate.entered == 1)
        await tick_until(clock, lambda: cli.state is ClientState.REPLACED, step=0.5, timeout=10)
        assert cli.state_detail == "replaced" and cli.stats.pauses >= 1
        gate.open()
        await advance(clock, 30.0, step=1.0)
        assert srv.connections == 1 and cli.state is ClientState.REPLACED
        await cli.close()


async def test_nb_sdk_35_replaced_stops_reconnecting(tmp_path: Path) -> None:
    await _replaced_by_bye("replaced")
    await _replaced_by_bye("superseded")
    await _terminal_bye_coalesced_with_hello_ack()
    for scheme in ("tcp", "ws"):
        await _terminal_bye_while_reading_paused(scheme)

    # Before server_proof is verified a bye is unauthenticated: only revoked (auth backoff) and server_stop (normal
    # backoff) are honoured; replaced/superseded/event_too_large are protocol errors -- never terminal.
    clock = FakeClock()
    pre_auth: list[tuple[str, str, dict[str, Any] | None]] = [
        (E_SESSION_REPLACED, "replaced", None),
        (E_SESSION_CLOSED, "superseded", None),
        (E_PAYLOAD_TOO_LARGE, "event_too_large", {"acc": STOCK, "seq": 1}),
        (E_SESSION_CLOSED, "revoked", None),
        (E_SESSION_CLOSED, "server_stop", None),
    ]
    async with FakeNbServer("tcp") as srv:
        srv.on_hello = lambda c: c.bye(*pre_auth[c.index - 1]) if c.index <= len(pre_auth) else c.ack(seq_epoch=EPOCH_A)
        srv.on_established = lambda c: c.replay_done_all()
        cli = sdk_client(srv, clock=clock, rng=random.Random(35))
        await cli.start()
        await tick_until(clock, lambda: cli.state is ClientState.LIVE, step=0.5, timeout=15)
        assert cli.failure is None and srv.connections == len(pre_auth) + 1
        assert cli.stats.session_ends == [
            "protocol:unauthenticated bye replaced",
            "protocol:unauthenticated bye superseded",
            "protocol:unauthenticated bye event_too_large",
            "bye:revoked",
            "bye:server_stop",
        ]
        d = cli.stats.backoff_delays
        assert all(x <= 5.0 for x in d[:3] + d[4:]) and 30.0 <= d[3] <= 32.0
        await cli.close()

    # The real hub: a second instance of a duplicate_session=replace strategy takes over; the first one stops.
    async with NbHarness(tmp_path, strategies={"alpha1": {"duplicate_session": "replace"}}) as h:
        a = hub_client(h)
        await a.start()
        await asyncio.wait_for(a.wait_ready(), 5)
        b = hub_client(h)
        await b.start()
        await asyncio.wait_for(b.wait_ready(), 5)
        await wait_until(lambda: a.state is ClientState.REPLACED)
        with pytest.raises(GatewayError) as ei:
            await asyncio.wait_for(a.wait_closed(), 5)
        assert ei.value.code == E_SESSION_REPLACED
        for _ in range(60):
            h.advance(1000)
            await asyncio.sleep(0.005)
        assert a.stats.connect_attempts == 1 and b.state is ClientState.LIVE and b.stats.sessions == 1
        await a.close()
        await b.close()


# ============================================================================================ 56


def _auth_fail_frame(data: Any) -> bytes:
    e: dict[str, Any] = {"code": "E_SESSION_QUARANTINED", "msg": "quarantined"}
    if data is not ...:
        e["data"] = data
    return msgspec.json.encode({"v": 1, "t": "auth_fail", "ts_us": 1, "e": e})


async def test_nb_sdk_56_quarantine_before_server_proof_capped_and_strictly_decoded() -> None:
    clock = FakeClock()
    async with FakeNbServer("tcp", clock=clock) as srv:
        srv.auto_auth_fail = ("E_SESSION_QUARANTINED", 86_400_000)  # one day, unauthenticated hint
        cli = sdk_client(srv, clock=clock, rng=random.Random(56))
        await cli.start()
        await wait_until(lambda: len(cli.stats.backoff_delays) == 1)
        delay = cli.stats.backoff_delays[0]
        assert 120.0 <= delay <= 120.5
        clock.advance(delay - 0.05)
        await asyncio.sleep(0.05)
        assert srv.connections == 1
        clock.advance(0.1)
        await wait_until(lambda: srv.handshakes == 2)
        assert srv.hello_times[1] - srv.hello_times[0] <= 120.6
        await cli.close()

    # Non-integer or out-of-range retry_after_ms (and a malformed data object): protocol error, ordinary backoff.
    bad: list[Any] = ["5000", 5000.5, -1, 2**31, True, None, ..., {"retry_after_ms": 5000, "x": 1}]
    clock = FakeClock()
    async with FakeNbServer("tcp", clock=clock) as srv:

        def on_hello(c: FakeConn) -> None:
            if c.index <= len(bad):
                v = bad[c.index - 1]
                data = v if v is ... or isinstance(v, dict) else {"retry_after_ms": v}
                c.auth_fail("E_SESSION_QUARANTINED", raw=_auth_fail_frame(data))
            else:
                c.ack(seq_epoch=EPOCH_A)

        srv.on_hello = on_hello
        srv.on_established = lambda c: c.replay_done_all()
        cli = sdk_client(srv, clock=clock, rng=random.Random(560))
        await cli.start()
        await tick_until(clock, lambda: cli.state is ClientState.LIVE, step=0.5, timeout=15)
        ends = cli.stats.session_ends
        assert len(ends) == len(bad) and all(d.startswith("protocol:auth_fail") for d in ends), ends
        assert all(d <= 5.0 for d in cli.stats.backoff_delays)
        await cli.close()


# ============================================================================================ 57


async def _no_progress_case(scheme: str, inject: Callable[[FakeConn, int], None], expect_end: str) -> None:
    clock = FakeClock()
    async with FakeNbServer(scheme) as srv:
        cli = sdk_client(srv, clock=clock, initial_replay="earliest", rng=random.Random(57))
        await cli.start()
        for i in range(3):
            n = cli.stats.sessions
            conn, _ = await handshake(srv, i, clock=clock)
            await wait_until(lambda: cli.stats.sessions == n + 1 and cli.state is ClientState.REPLAYING)
            inject(conn, i)  # injected only after REPLAYING (never in the same read as hello_ack)
            await wait_until(lambda: len(cli.stats.session_ends) == i + 1)
            assert cli.stats.session_ends[i].startswith(expect_end), cli.stats.session_ends
            if i < 2:
                assert cli.failure is None and cli._book.stall.count(EPOCH_A, STOCK) == i + 1
        with pytest.raises(ClientFailedError) as ei:
            await asyncio.wait_for(cli.wait_closed(), 5)
        assert ei.value.reason == "no_progress" and ei.value.detail == STOCK
        assert cli.state is ClientState.FAILED and cli.state_detail == "no_progress"
        await advance(clock, 30.0, step=1.0)
        assert srv.connections == 3  # stopped reconnecting
        await cli.close()


async def test_nb_sdk_57_three_deterministic_failures_at_same_cursor_fail() -> None:
    # Length prefix beyond hello.max_frame_bytes (client parser).
    await _no_progress_case("tcp", lambda c, i: c.oversize_prefix(64 * MiB), "transport:bad_frame")
    # WebSocket: an oversized frame header (client parser) and server closes with 1002/1009.
    ws_faults: list[Callable[[FakeConn], None]] = [
        lambda c: c.oversize_prefix(64 * MiB),
        lambda c: c.ws_close(1009),
        lambda c: c.ws_close(1002),
    ]
    await _no_progress_case("ws", lambda c, i: ws_faults[i](c), "transport:")
    # gap at the same seq.
    await _no_progress_case("tcp", lambda c, i: c.event(STOCK, 2, pseq=1), f"gap:{STOCK}:2")

    # bye{event_too_large} of an authenticated session: FAILED at once.
    clock = FakeClock()
    async with FakeNbServer("tcp") as srv:
        cli = sdk_client(srv, clock=clock, initial_replay="earliest")
        await cli.start()
        conn, _ = await handshake(srv, 0)
        await wait_until(lambda: cli.state is ClientState.REPLAYING)
        conn.bye(E_PAYLOAD_TOO_LARGE, "event_too_large", {"acc": STOCK, "seq": 1})
        with pytest.raises(ClientFailedError) as ei:
            await asyncio.wait_for(cli.wait_closed(), 5)
        assert ei.value.reason == "event_too_large" and cli.state is ClientState.FAILED
        await advance(clock, 30.0, step=1.0)
        assert srv.connections == 1
        await cli.close()


# ============================================================================================ 60


class _Stall:
    """One client on a cursor store (each account at ``seq=100`` of EPOCH_A unless ``store=False``) and helpers to
    open sessions and end them with deterministic evidence (``gap``) or an ordinary reset (``abort``)."""

    def __init__(self, srv: FakeNbServer, clock: FakeClock, cli: GatewayClient) -> None:
        self.srv, self.clock, self.cli = srv, clock, cli
        self.i = 0

    @classmethod
    async def start(
        cls, srv: FakeNbServer, clock: FakeClock, path: Path, accounts: tuple[str, ...] = (STOCK,), store: bool = True
    ) -> _Stall:
        if store:
            write_store(path, store_doc({acc: (EPOCH_A, 100) for acc in accounts}))
        cli = sdk_client(
            srv, clock=clock, accounts=accounts, seq_store_path=str(path) if store else None, rng=random.Random(60)
        )
        await cli.start()
        return cls(srv, clock, cli)

    async def open(self, **ack: Any) -> FakeConn:
        n = self.cli.stats.sessions
        conn, _ = await handshake(self.srv, self.i, clock=self.clock, **ack)
        self.i += 1
        await wait_until(lambda: self.cli.stats.sessions == n + 1)
        return conn

    def count(self, acc: str = STOCK, epoch: str = EPOCH_A) -> int:
        return self.cli._book.stall.count(epoch, acc)

    async def gap(self, acc: str = STOCK, **ack: Any) -> None:
        conn = await self.open(**ack)
        conn.event(acc, 102, pseq=101)  # first event of the session: pseq above the base -> gap at cursor 100
        await wait_until(lambda: self.cli._gen is None or self.cli._gen.ended)

    async def reset(self, *, live: bool = False, **ack: Any) -> None:
        conn = await self.open(**ack)
        if live:
            conn.replay_done_all({acc: (100, 100) for acc in self.cli.accounts})
            await wait_until(lambda: self.cli.state is ClientState.LIVE)
        conn.abort()
        await wait_until(lambda: self.cli._gen is None or self.cli._gen.ended)

    async def go_live(self, **ack: Any) -> None:
        conn = await self.open(**ack)
        conn.replay_done_all({acc: (100, 100) for acc in self.cli.accounts})
        await asyncio.wait_for(self.cli.wait_ready(), 5)

    async def settle(self) -> None:
        """Wait until the supervisor finished the ended session (teardown and no-progress accounting)."""
        await wait_until(lambda: self.cli.state in (ClientState.BACKOFF, ClientState.FAILED))


async def test_nb_sdk_60_ordinary_disconnects_never_count_no_progress_exact(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = FakeClock()

    # (a) cursor 100, no new events: 5x LIVE then network loss -> back to LIVE every time. The diagnostics lists
    # stay bounded in such reconnect loops (STATS_HISTORY, lowered here).
    with monkeypatch.context() as m:
        m.setattr(sdk_client_mod, "STATS_HISTORY", 3)
        async with FakeNbServer("tcp") as srv:
            st = await _Stall.start(srv, clock, tmp_path / "a.json")
            for _ in range(5):
                await st.reset(live=True)
                await st.settle()
                assert st.cli._book.stall.entries == {} and st.cli.failure is None
            await st.go_live()
            assert srv.connections == 6 and st.cli.stats.sessions == 6
            assert len(st.cli.stats.session_ends) == 3 and len(st.cli.stats.backoff_delays) == 3
            await st.cli.close()

    # (b) cursor 100, head 100: 5x TCP reset after hello_ack and before replay_done -> ordinary backoff, then LIVE.
    async with FakeNbServer("tcp") as srv:
        st = await _Stall.start(srv, clock, tmp_path / "b.json")
        for _ in range(5):
            await st.reset()
            await st.settle()
            assert st.cli._book.stall.entries == {} and st.cli.failure is None
        assert all(d <= 5.0 for d in st.cli.stats.backoff_delays)
        await st.go_live()
        await st.cli.close()

    # (c) deterministic, ordinary, deterministic, ordinary, deterministic -> FAILED at the third deterministic one.
    async with FakeNbServer("tcp") as srv:
        st = await _Stall.start(srv, clock, tmp_path / "c.json")
        for k, step in enumerate(("gap", "reset", "gap", "reset")):
            await (st.gap() if step == "gap" else st.reset())
            await st.settle()
            assert st.count() == (1, 1, 2, 2)[k] and st.cli.failure is None
        await st.gap()
        with pytest.raises(ClientFailedError) as ei:
            await asyncio.wait_for(st.cli.wait_closed(), 5)
        assert ei.value.reason == "no_progress"
        await st.cli.close()

    # (d) account A fails twice, passes replay_done, fails twice again -> not FAILED.
    async with FakeNbServer("tcp") as srv:
        st = await _Stall.start(srv, clock, tmp_path / "d.json")
        for _ in range(2):
            await st.gap()
            await st.settle()
        assert st.count() == 2
        await st.reset(live=True)
        await st.settle()
        assert st.count() == 0
        for _ in range(2):
            await st.gap()
            await st.settle()
        assert st.count() == 2 and st.cli.failure is None
        await st.go_live()
        await st.cli.close()

    # (e1) accounts A and B fail twice each: counted per account, not merged.
    async with FakeNbServer("tcp") as srv:
        st = await _Stall.start(srv, clock, tmp_path / "e1.json", accounts=(STOCK, CREDIT))
        for acc in (STOCK, STOCK, CREDIT, CREDIT):
            await st.gap(acc)
            await st.settle()
        assert st.count(STOCK) == 2 and st.count(CREDIT) == 2 and st.cli.failure is None
        await st.go_live()
        assert st.cli._book.stall.entries == {}
        await st.cli.close()

    # (e2) twice before and twice after an epoch switch at the same cursor value: not merged.
    async with FakeNbServer("tcp") as srv:
        st = await _Stall.start(srv, clock, tmp_path / "e2.json")
        for _ in range(2):
            await st.gap()
            await st.settle()
        for k in range(2):
            conn = await st.open(seq_epoch=EPOCH_B)
            if k == 0:
                conn.resync(STOCK, 101)  # new epoch, cursor S - 1 = 100 again
            conn.event(STOCK, 102, pseq=101)
            await st.settle()
        assert st.count(epoch=EPOCH_A) == 2 and st.count(epoch=EPOCH_B) == 2 and st.cli.failure is None
        await st.go_live(seq_epoch=EPOCH_B)
        await st.cli.close()

    # (f) N=-1 accounts: disconnects (before or after replay_done) never count.
    async with FakeNbServer("tcp") as srv:
        st = await _Stall.start(srv, clock, tmp_path / "f.json", store=False)
        for k in range(10):
            await st.reset(live=k >= 5)
            await st.settle()
            assert st.cli._book.stall.entries == {} and st.cli.failure is None
        await st.go_live()
        await st.cli.close()
