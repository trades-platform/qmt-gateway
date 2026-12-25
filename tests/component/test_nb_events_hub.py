"""Northbound event delivery over real sessions (design D13/D18/D22, doc §7.7/§20.9): frame cache and golden event
frames, ``event_too_large``, the per-account epoch/cursor table, the round-robin replay pump and its flow control,
slow consumers, LIVE-only ``hb`` heads and the HI barrier.

T-NB-EVT-07 .. T-NB-EVT-26, T-NB-EVT-32 .. T-NB-EVT-35.

Events are committed straight through the event bus (``UnitOfWork`` + ``bus.emit``) of the harness' service, exactly
as the OMS does; every test runs on the harness FakeClock (``run_ticker=False``).
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import msgspec
import pytest
from hypothesis import HealthCheck, Phase, given, settings
from hypothesis import strategies as st

from qmt_gateway.core.event_bus import StoredEvent
from qmt_gateway.domain.models import AckPayload, OrderSnapshot, TradeReport
from qmt_gateway.domain.nb_wire import MIN_CLIENT_MAX_FRAME_BYTES
from qmt_gateway.northbound.events import EventFrameEncoder, StrategyEventSink
from qmt_gateway.northbound.session import NbState
from qmt_gateway.sdk import ClientFailedError, ClientHandlers, ClientState, GatewayClient
from qmt_gateway.storage.db import UnitOfWork
from tests.helpers.nb_client import MISSING, Frame, NbTestClient
from tests.helpers.nb_harness import CREDIT, STOCK, NbHarness
from tests.unit.test_state_machine import _order

GOLDEN = Path(__file__).resolve().parents[1] / "fixtures" / "wire_golden" / "northbound" / "frames"
EVENT_T = frozenset({"ack", "order_update", "trade"})
SNAP = _order().snapshot()
KIB64 = 65536
# Small replay budgets so that flow control engages with a few hundred events.
SMALL_REPLAY: dict[str, Any] = {"session": {"replay_hi_watermark_bytes": KIB64, "replay_batch_max_bytes": KIB64}}
FOREIGN_EPOCH = "db-" + "0" * 32
PAYLOAD_TYPES: dict[str, type[msgspec.Struct]] = {
    "ack": AckPayload,
    "order_update": OrderSnapshot,
    "trade": TradeReport,
}


# ============================================================================================ helpers


def _big(nbytes: int) -> OrderSnapshot:
    """An order snapshot whose JSON payload is about ``nbytes`` larger than the plain sample."""
    return msgspec.structs.replace(SNAP, tags={"blob": "x" * nbytes})


def _emit(
    h: NbHarness,
    acc: str,
    n: int = 1,
    owner: str | None = "alpha1",
    *,
    owners: tuple[str | None, ...] | None = None,
    payload: msgspec.Struct | None = None,
    etype: str = "order_update",
    per_uow: int = 1000,
) -> list[StoredEvent]:
    """Commit ``n`` events on ``acc`` (owners cycle through ``owners`` when given)."""
    app = h.svc._app
    body: Any = payload if payload is not None else SNAP
    out: list[StoredEvent] = []
    while len(out) < n:
        with UnitOfWork(app.db) as uow:
            for _ in range(min(per_uow, n - len(out))):
                o = owners[len(out) % len(owners)] if owners else owner
                out.append(app.bus.emit(uow, acc, o, etype, None, body))
    return out


def _seqs(evs: list[StoredEvent]) -> list[int]:
    return [e.seq for e in evs]


def _evs(cli: NbTestClient, acc: str) -> list[int]:
    return [f.seq for f in cli.frames if f.t in EVENT_T and f.acc == acc and f.seq is not None]


def _stream(cli: NbTestClient, acc: str) -> list[tuple[str, int | None]]:
    """Event (``"ev"``) and marker frames of ``acc`` in arrival order."""
    return [
        ("ev" if f.t in EVENT_T else f.t, f.seq)
        for f in cli.frames
        if f.acc == acc and (f.t in EVENT_T or f.t in ("replay_done", "resync"))
    ]


async def _wait_for(cli: NbTestClient, pred: Callable[[Frame], bool], timeout: float = 10.0) -> Frame:
    """First frame in :attr:`NbTestClient.frames` (already received or arriving later) matching ``pred``."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    i = 0
    while True:
        frames = cli.frames
        while i < len(frames):
            if pred(frames[i]):
                return frames[i]
            i += 1
        if loop.time() >= deadline:
            raise AssertionError("expected frame not received")
        await asyncio.sleep(0.001)


async def _done(cli: NbTestClient, acc: str, timeout: float = 10.0) -> Frame:
    return await _wait_for(cli, lambda f: f.t == "replay_done" and f.acc == acc, timeout)


async def _ev(cli: NbTestClient, acc: str, seq: int, timeout: float = 10.0) -> Frame:
    return await _wait_for(cli, lambda f: f.t in EVENT_T and f.acc == acc and f.seq == seq, timeout)


def _hb_ms(h: NbHarness) -> int:
    """One heartbeat interval plus 1 ms (FakeClock float drift)."""
    nb = h.cfg.northbound
    assert nb is not None
    return nb.hb_interval_ms + 1


async def _hb(h: NbHarness, *clis: NbTestClient) -> list[Frame]:
    """Advance one heartbeat interval, tick, and return the new ``hb`` of every client."""
    before = [len(c.received("hb")) for c in clis]
    h.advance(_hb_ms(h))
    out: list[Frame] = []
    for c, n in zip(clis, before, strict=True):
        await h.wait_until(lambda c=c, n=n: len(c.received("hb")) > n)
        out.append(c.received("hb")[n])
    return out


async def _gone(h: NbHarness, sid: str) -> None:
    await h.wait_until(lambda: sid not in h.hub.active)


class _Pump:
    """Class-level instrumentation of :class:`StrategyEventSink`: logs every queued event frame with the session's HI
    backlog right after it (``("ev", sid, acc, seq, size, backlog, replay)``) and every batch boundary
    (``("wait", sid, n)``, i.e. ``wait_capacity``); ``hold(n)`` parks a pump after its n-th batch until
    :meth:`release`; ``on_batch`` runs (and is awaited) at every boundary."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.log: list[tuple[Any, ...]] = []
        self.batches: dict[str, int] = {}
        self.peak: dict[str, int] = {}
        self.on_batch: Callable[[StrategyEventSink, int], Awaitable[None] | None] | None = None
        self.held = asyncio.Event()
        self._hold_at: int | None = None
        self._release = asyncio.Event()
        real_deliver = StrategyEventSink.deliver
        real_wait = StrategyEventSink.wait_capacity
        pump = self

        def deliver(sink: StrategyEventSink, ev: StoredEvent) -> bool:
            replay = not sink.is_live(ev.account_id)
            ok = real_deliver(sink, ev)
            if ok:
                sid = sink.session.strategy_id or ""
                backlog = sink.session.peer.hi_backlog_bytes()
                pump.peak[sid] = max(pump.peak.get(sid, 0), backlog)
                pump.log.append(("ev", sid, ev.account_id, ev.seq, sink.frame_size(ev), backlog, replay))
            return ok

        async def wait_capacity(sink: StrategyEventSink) -> None:
            sid = sink.session.strategy_id or ""
            n = pump.batches[sid] = pump.batches.get(sid, 0) + 1
            pump.log.append(("wait", sid, n))
            if pump.on_batch is not None:
                r = pump.on_batch(sink, n)
                if r is not None:
                    await r
            if pump._hold_at is not None and n >= pump._hold_at and not pump._release.is_set():
                pump.held.set()
                await pump._release.wait()
            await real_wait(sink)

        monkeypatch.setattr(StrategyEventSink, "deliver", deliver)
        monkeypatch.setattr(StrategyEventSink, "wait_capacity", wait_capacity)

    def hold(self, n: int) -> None:
        self._hold_at = n
        self._release.clear()
        self.held.clear()

    def release(self) -> None:
        self._release.set()

    def replay_batches(self, sid: str) -> list[list[tuple[str, int, int]]]:
        """Replay batches of ``sid`` as lists of ``(acc, seq, frame size)``, closed by each ``wait``."""
        out: list[list[tuple[str, int, int]]] = [[]]
        for entry in self.log:
            if entry[1] != sid:
                continue
            if entry[0] == "wait":
                out.append([])
            elif entry[6]:
                out[-1].append((entry[2], entry[3], entry[4]))
        return [b for b in out if b]


def _golden(name: str) -> tuple[bytes, bytes]:
    return (GOLDEN / f"{name}.json").read_bytes(), (GOLDEN / f"{name}.msgpack").read_bytes()


def _stored_from_golden(raw: bytes) -> StoredEvent:
    """The StoredEvent the bus would persist for a golden event frame (typed payload re-encoded like ``emit``)."""
    d = msgspec.json.decode(raw)
    typed = msgspec.json.decode(msgspec.json.encode(d["p"]), type=PAYLOAD_TYPES[d["t"]])
    return StoredEvent(
        account_id=d["acc"],
        seq=d["seq"],
        pseq=d["pseq"],
        owner_strategy_id=d.get("own"),
        type=d["t"],
        order_uid=None,
        trading_day="20261202",
        ts_us=d["ts_us"],
        payload_json=msgspec.json.encode(typed).decode("utf-8"),
    )


# ============================================================================================ §16.1 frames


async def test_nb_evt_08_event_frames_match_golden_vectors(tmp_path: Path) -> None:
    """T-NB-EVT-08: the frame cache encodes the persisted events of the golden samples to the golden JSON bytes and
    to MessagePack frames equal to the golden ones (structural comparison, README); frames of events committed
    through the bus have the golden shape in both codecs (``own`` omitted for owner-less events)."""
    names = ("ack", "order_update", "trade", "trade_no_owner")
    for name in names:
        gj, gm = _golden(name)
        ev = _stored_from_golden(gj)
        enc = EventFrameEncoder(1 << 20)
        assert enc.frame_for(ev, "json") == gj, name
        assert msgspec.msgpack.decode(enc.frame_for(ev, "msgpack")) == msgspec.msgpack.decode(gm), name
        assert msgspec.msgpack.decode(gm) == msgspec.json.decode(gj)

    strategies = {"alpha1": {}, "obs1": {"observe_all": True}}
    async with NbHarness(tmp_path, strategies=strategies) as h:
        a = await h.connect("alpha1", accounts=[STOCK])
        o = await h.connect("obs1", accounts=[STOCK], codecs=("msgpack",))
        for c in (a, o):
            await _done(c, STOCK)
        emitted: list[tuple[str, StoredEvent]] = []
        for name in names:
            g = msgspec.json.decode(_golden(name)[0])
            payload = msgspec.json.decode(msgspec.json.encode(g["p"]), type=PAYLOAD_TYPES[g["t"]])
            owner = g.get("own")
            emitted.append((name, _emit(h, STOCK, owner=owner, payload=payload, etype=g["t"])[0]))
        await _ev(o, STOCK, emitted[-1][1].seq)
        await _ev(a, STOCK, emitted[-2][1].seq)
        prev_own = 0
        for name, ev in emitted:
            g = msgspec.json.decode(_golden(name)[0])
            for cli in (a, o):
                if ev.owner_strategy_id is None and cli is a:
                    continue
                f = await _ev(cli, STOCK, ev.seq)
                got = msgspec.json.decode(f.raw) if f.codec == "json" else msgspec.msgpack.decode(f.raw)
                assert f.codec == ("json" if cli is a else "msgpack")
                assert set(got) == set(g) and got["t"] == g["t"] and got["p"] == g["p"], name
                assert got["ts_us"] == ev.ts_us and got["acc"] == STOCK
                assert got["pseq"] == (prev_own if ev.owner_strategy_id == "alpha1" else 0)
            if ev.owner_strategy_id == "alpha1":
                prev_own = ev.seq


async def test_nb_evt_10_event_too_large_bye_and_sdk_failed(tmp_path: Path) -> None:
    """T-NB-EVT-10: an event frame longer than the client's ``hello.max_frame_bytes`` closes the session with
    ``bye{E_PAYLOAD_TOO_LARGE, event_too_large, data={acc, seq}}`` as the last frame — live and during replay, JSON
    and MessagePack, WebSocket close code 1009 — never skipping the event; a frame of exactly the limit is delivered.
    Reconnecting deterministically hits the same ``bye`` again, which is why the SDK half asserts that a
    ``GatewayClient`` receiving it (live and on replay) enters ``FAILED("event_too_large")`` and never reconnects."""
    listeners = [{"url": "tcp://127.0.0.1:0"}, {"url": "ws://127.0.0.1:0/qgw"}]
    cap = MIN_CLIENT_MAX_FRAME_BYTES
    async with NbHarness(tmp_path, listeners=listeners) as h:
        epoch = h.svc.seq_epoch

        async def expect_bye(cli: NbTestClient, seq: int) -> None:
            bye = await _wait_for(cli, lambda f: f.t == "bye")
            assert bye.p == {
                "code": "E_PAYLOAD_TOO_LARGE",
                "reason": "event_too_large",
                "data": {"acc": STOCK, "seq": seq},
            }
            await cli.wait_closed()
            assert cli.frames[-1] is bye and seq not in _evs(cli, STOCK)
            await _gone(h, "alpha1")

        # (a) live, JSON
        cli = await h.connect("alpha1", accounts=[STOCK], max_frame_bytes=cap)
        await _done(cli, STOCK)
        s = h.session_of("alpha1")
        assert s is not None and s.client_max_frame_bytes == cap
        small = _emit(h, STOCK)[0]
        big = _emit(h, STOCK, payload=_big(cap))[0]
        big_len = len(EventFrameEncoder.encode(big, "json"))
        assert big_len > cap
        await expect_bye(cli, big.seq)
        assert _evs(cli, STOCK) == [small.seq]
        assert s.state is NbState.CLOSED and s.close_reason == "event_too_large"
        assert h.metric("nb_event_too_large_total") == 1 and h.metric("nb_slow_consumer_total") == 0

        # (b) replay with the cursor just before the event: same bye again (no infinite progress for a reconnect)
        cli = await h.connect("alpha1", accounts=[STOCK], max_frame_bytes=cap, last_seq_map={STOCK: 0}, seq_epoch=epoch)
        await expect_bye(cli, big.seq)
        assert _evs(cli, STOCK) == [small.seq] and cli.received("replay_done") == []
        assert h.metric("nb_event_too_large_total") == 2

        # (c) boundary: a limit equal to the frame length delivers it, one byte less does not
        cli = await h.connect(
            "alpha1", accounts=[STOCK], max_frame_bytes=big_len, last_seq_map={STOCK: small.seq}, seq_epoch=epoch
        )
        f = await _ev(cli, STOCK, big.seq)
        assert len(f.raw) == big_len
        await _done(cli, STOCK)
        cli.close()
        await _gone(h, "alpha1")
        cli = await h.connect(
            "alpha1", accounts=[STOCK], max_frame_bytes=big_len - 1, last_seq_map={STOCK: small.seq}, seq_epoch=epoch
        )
        await expect_bye(cli, big.seq)

        # (d) MessagePack session, live
        cli = await h.connect("alpha1", accounts=[STOCK], max_frame_bytes=cap, codecs=("msgpack",))
        await _done(cli, STOCK)
        big2 = _emit(h, STOCK, payload=_big(cap))[0]
        assert len(EventFrameEncoder.encode(big2, "msgpack")) > cap
        await expect_bye(cli, big2.seq)
        assert cli.received("bye")[0].codec == "msgpack"

        # (e) WebSocket: bye, then Close 1009
        cli = await h.connect("alpha1", listener=1, accounts=[STOCK], max_frame_bytes=cap)
        await _done(cli, STOCK)
        ws = h.session_of("alpha1")
        assert ws is not None and ws.security.transport == "ws"
        trailers: list[bytes | None] = []
        real_trailer = ws.peer._close_trailer  # type: ignore[attr-defined]

        def spy_trailer() -> bytes | None:
            trailers.append(real_trailer())
            return trailers[-1]

        ws.peer._close_trailer = spy_trailer  # type: ignore[attr-defined]
        big3 = _emit(h, STOCK, payload=_big(cap))[0]
        await expect_bye(cli, big3.seq)
        close_frame = trailers[0]
        assert close_frame is not None and close_frame[0] == 0x88  # FIN + Close, written after the bye
        assert int.from_bytes(close_frame[2:4], "big") == 1009
        assert h.metric("nb_event_too_large_total") == 5 and h.metric("nb_slow_consumer_total") == 0

        # (f) SDK half: a GatewayClient receiving the bye — live, and while replaying from the beginning — stops in
        # FAILED("event_too_large") and never reconnects, although every backoff cap elapses many times over.
        for initial_replay in ("live", "earliest"):
            delivered: list[int] = []
            sdk = GatewayClient(
                h.url(),
                "alpha1",
                h.secret("alpha1"),
                accounts=[STOCK],
                clock=h.clock,
                max_frame_bytes=cap,
                initial_replay=initial_replay,
                handlers=ClientHandlers(on_event=lambda e: delivered.append(e.seq)),
            )
            await sdk.start()
            try:
                if initial_replay == "live":
                    await asyncio.wait_for(sdk.wait_ready(), 5)
                    oversize = _emit(h, STOCK, payload=_big(cap))[0].seq
                else:
                    oversize = big.seq  # the first oversize event of the replay
                with pytest.raises(ClientFailedError) as ei:
                    await asyncio.wait_for(sdk.wait_closed(), 5)
                assert ei.value.reason == "event_too_large"
                assert (sdk.state, sdk.state_detail) == (ClientState.FAILED, "event_too_large")
                assert oversize not in delivered and set(delivered) <= {small.seq}
                await _gone(h, "alpha1")
                for _ in range(20):  # 100 s of FakeClock time: beyond the 5 s normal and 32 s auth backoff caps
                    h.clock.advance(5.0)
                    await asyncio.sleep(0.01)
                assert sdk.stats.connect_attempts == 1 and sdk.stats.sessions == 1
                assert sdk.state is ClientState.FAILED and "alpha1" not in h.hub.active
            finally:
                await sdk.close()
        assert h.metric("nb_event_too_large_total") == 7


# ============================================================================================ §16.2 epoch table


async def test_nb_evt_11_replay_then_live_seamless(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """T-NB-EVT-11: resuming at ``N=1203`` while new events are committed during the replay yields every visible
    event ``1204..head`` exactly once in order, ``replay_done{head}``, then live events; a live-only account of the
    same session keeps receiving its events in between."""
    pump = _Pump(monkeypatch)
    async with NbHarness(tmp_path) as h:
        _emit(h, STOCK, 2000)
        pump.hold(1)
        cli = await h.connect(
            "alpha1", last_seq_map={STOCK: 1203, CREDIT: -1}, seq_epoch=h.svc.seq_epoch, codecs=("msgpack",)
        )
        await asyncio.wait_for(pump.held.wait(), 5)
        await _done(cli, CREDIT)
        during = _emit(h, STOCK, 7) + _emit(h, STOCK, 5, owner="zz")  # REPLAYING: covered by the replay
        credit_live = _emit(h, CREDIT, 3)  # LIVE: pushed immediately
        for ev in credit_live:
            await _ev(cli, CREDIT, ev.seq)
        assert max(_evs(cli, STOCK)) < during[0].seq and cli.received("replay_done")[-1].acc == CREDIT
        pump.release()
        done = await _done(cli, STOCK)
        assert done.seq == 2012 and done.p == {"owner_head": 2007}
        after = _emit(h, STOCK, 4)
        await _ev(cli, STOCK, after[-1].seq)
        assert _evs(cli, STOCK) == list(range(1204, 2008)) + _seqs(after)
        stream = _stream(cli, STOCK)
        assert stream.index(("replay_done", 2012)) == len(range(1204, 2008))
        assert _evs(cli, CREDIT) == _seqs(credit_live)
        replayed = [e for e in pump.log if e[0] == "ev" and e[2] == STOCK and e[6]]
        assert [e[3] for e in replayed] == list(range(1204, 2008))  # in-replay commits came from the replay


async def test_nb_evt_14_epoch_change_resyncs_head_plus_one(tmp_path: Path) -> None:
    """T-NB-EVT-14: ``N > 0`` with a different or empty ``seq_epoch`` → ``resync{head+1}`` first, then
    ``replay_done{head}`` and only new events (``nb_gap_resync_total{kind=epoch}``); the current epoch resumes."""
    async with NbHarness(tmp_path) as h:
        _emit(h, STOCK, 30)
        for n, (epoch, resync) in enumerate(((FOREIGN_EPOCH, True), ("", True), (MISSING, True), (None, False))):
            e = h.svc.seq_epoch if epoch is None else epoch
            cli = await h.connect("alpha1", accounts=[STOCK], last_seq_map={STOCK: 20}, seq_epoch=e)
            done = await _done(cli, STOCK)
            head = h.svc.event_cursor(STOCK).head
            if resync:
                assert _stream(cli, STOCK) == [("resync", head + 1), ("replay_done", head)]
                assert h.metric("nb_gap_resync_total{kind=epoch}") == n + 1
            else:
                assert _stream(cli, STOCK) == [("ev", s) for s in range(21, head + 1)] + [("replay_done", head)]
            assert done.p == {"owner_head": head}
            new = _emit(h, STOCK)[0]
            await _ev(cli, STOCK, new.seq)
            cli.close()
            await _gone(h, "alpha1")
        assert h.metric("nb_gap_resync_total{kind=epoch}") == 3


async def test_nb_evt_18_cursor_below_retention_resyncs_to_low(tmp_path: Path) -> None:
    """T-NB-EVT-18: a cursor below the retention lower bound (``10`` vs ``800``) first gets ``resync{800}`` and the
    replay continues from 800 (``kind=retention``)."""
    async with NbHarness(tmp_path) as h:
        _emit(h, STOCK, 799)
        h.clock.advance(86_400)
        _emit(h, STOCK, 201)
        assert await h.svc._app.bus.prune_before_trading_day(h.clock.trading_day()) == 799
        assert h.svc.event_cursor(STOCK) == (1000, 800)
        cli = await h.connect("alpha1", accounts=[STOCK], last_seq_map={STOCK: 10}, seq_epoch=h.svc.seq_epoch)
        await _done(cli, STOCK)
        assert _stream(cli, STOCK) == [("resync", 800)] + [("ev", s) for s in range(800, 1001)] + [
            ("replay_done", 1000)
        ]
        assert h.metric("nb_gap_resync_total{kind=retention}") == 1


# ============================================================================================ §16.3 flow control


async def test_nb_evt_21_live_overflow_slow_consumer_then_cursor_reconnect(tmp_path: Path) -> None:
    """T-NB-EVT-21: a live session that stops reading overflows ``hi_queue_max_bytes`` and is closed as
    ``slow_consumer`` (no ``bye``, counted once, no event silently dropped); reconnecting with its cursor replays
    the rest without gap or duplicate."""
    nb = {
        "session": {"hi_queue_max_bytes": 1 << 20, "replay_hi_watermark_bytes": KIB64, "replay_batch_max_bytes": KIB64}
    }
    async with NbHarness(tmp_path, northbound=nb) as h:
        epoch = h.svc.seq_epoch
        cli = await h.connect("alpha1", accounts=[STOCK])
        await _done(cli, STOCK)
        s = h.session_of("alpha1")
        assert s is not None
        cli.pause_reading()
        emitted: list[StoredEvent] = []
        while not s.closed and len(emitted) < 4000:
            emitted += _emit(h, STOCK, 4, payload=_big(30_000))
            await asyncio.sleep(0.001)
        assert s.closed and s.close_reason == "slow_consumer"
        assert h.metric("nb_slow_consumer_total") == 1 and h.metric("nb_event_too_large_total") == 0
        cli.resume_reading()
        await cli.wait_closed()
        assert cli.received("bye") == []
        await _gone(h, "alpha1")
        got = _evs(cli, STOCK)
        assert got == list(range(1, len(got) + 1)) and len(got) < len(emitted)
        last = got[-1] if got else 0
        more = _emit(h, STOCK, 3)
        again = await h.connect("alpha1", accounts=[STOCK], last_seq_map={STOCK: last}, seq_epoch=epoch)
        done = await _done(again, STOCK, timeout=20)
        head = more[-1].seq
        assert done.seq == head and got + _evs(again, STOCK) == list(range(1, head + 1))
        assert h.metric("nb_slow_consumer_total") == 1

        # Any other HI frame (here a sys.ping rpc_resp) overflowing hi_queue_max_bytes closes the same way: counted
        # exactly once and detached synchronously -- before the transport reports the disconnect.
        s2 = h.session_of("alpha1")
        assert s2 is not None and s2 is not s
        active_at_disconnect: list[bool] = []
        real_on_disconnect = h.hub.on_disconnect

        def spy(peer: Any, reason: str) -> None:
            if h.hub.session_for(peer) is s2:
                active_at_disconnect.append(h.hub.active.get("alpha1") is s2)
            real_on_disconnect(peer, reason)

        h.hub.on_disconnect = spy  # type: ignore[method-assign]
        sched = s2.peer._sched  # type: ignore[attr-defined]
        sched.hi_max = sched.hi_bytes  # the next HI frame overflows the session's queue
        again.send_rpc("sys.ping")
        await h.wait_until(lambda: s2.closed)
        assert s2.close_reason == "slow_consumer" and s2.close_metric == "slow_consumer"
        await again.wait_closed()
        await h.wait_until(lambda: active_at_disconnect != [])
        assert active_at_disconnect == [False] and "alpha1" not in h.hub.active
        assert h.metric("nb_slow_consumer_total") == 2 and h.metric("nb_event_too_large_total") == 0


async def test_nb_evt_23_observe_all_false_hides_foreign_events(tmp_path: Path) -> None:
    """T-NB-EVT-23: an ``observe_all=false`` session sees only its own events — in the replay and live — with an
    unbroken ``pseq`` chain, ``owner_head`` = its own last seq and no ``account_heads``; an observer sees all."""
    async with NbHarness(tmp_path, strategies={"alpha1": {}, "obs1": {"observe_all": True}}) as h:
        owners: tuple[str | None, ...] = ("alpha1", "beta1", None, "zz", "alpha1")
        hist = _emit(h, STOCK, 30, owners=owners)
        cli = await h.connect("alpha1", accounts=[STOCK], last_seq_map={STOCK: 0})
        obs = await h.connect("obs1", accounts=[STOCK], last_seq_map={STOCK: 0})
        done = await _done(cli, STOCK)
        await _done(obs, STOCK)
        live = _emit(h, STOCK, 10, owners=owners)
        await _ev(obs, STOCK, live[-1].seq)
        own = [e for e in hist + live if e.owner_strategy_id == "alpha1"]
        await _ev(cli, STOCK, own[-1].seq)
        assert _evs(cli, STOCK) == _seqs(own) and _evs(obs, STOCK) == _seqs(hist + live)
        frames = [f for f in cli.frames if f.t in EVENT_T]
        assert all(f.env is not None and f.env.own == "alpha1" for f in frames)
        assert [f.env.pseq for f in frames if f.env is not None] == [0] + _seqs(own)[:-1]
        assert done.seq == 30 and done.p == {"owner_head": max(e.seq for e in hist if e.owner_strategy_id == "alpha1")}
        hb_a, hb_o = await _hb(h, cli, obs)
        assert hb_a.p == {"owner_heads": {STOCK: own[-1].seq}}
        assert hb_o.p == {"owner_heads": {STOCK: 0}, "account_heads": {STOCK: 40}}


# ============================================================================================ §16.4 gap watermarks


_CURSOR_KINDS = ("live", "zero", "resume", "stale", "ahead")
_OWNERS: tuple[str | None, ...] = ("alpha1", "obs1", "zz", None)


@st.composite
def _barrier_scenario(draw: st.DrawFn) -> dict[str, Any]:
    commit = st.tuples(st.just("commit"), st.sampled_from((STOCK, CREDIT)), st.sampled_from(_OWNERS), st.integers(1, 4))
    ops = draw(
        st.lists(
            st.one_of(
                commit,
                commit,  # twice: commits are the interesting interleaving partner of hb / replay batches
                st.tuples(st.just("hb"), st.just(""), st.none(), st.just(0)),
                st.tuples(st.just("yield"), st.just(""), st.none(), st.integers(1, 8)),
            ),
            min_size=2,
            max_size=24,
        )
    )
    return {
        "codec": draw(st.sampled_from(("json", "msgpack"))),
        "epoch": draw(st.sampled_from(("same", "empty", "foreign"))),
        "cursors": {acc: (draw(st.sampled_from(_CURSOR_KINDS)), draw(st.integers(0, 250))) for acc in (CREDIT, STOCK)},
        "ops": ops,
    }


async def test_nb_evt_26_hi_barrier_property(tmp_path: Path) -> None:
    """T-NB-EVT-26 (hypothesis, derandomized): under random interleavings of commits (own/foreign/owner-less, both
    accounts), heartbeats and loop turns during the replay of random cursors, whenever ``hb`` or ``replay_done``
    carries a head ``H`` for an account, every event visible to the session with ``baseline < seq <= H`` was queued
    on HI before it; heads only cover LIVE accounts; per account the events are strictly increasing, gap-free and
    complete."""
    scenarios: list[dict[str, Any]] = []

    @settings(
        max_examples=30,
        deadline=None,
        derandomize=True,
        database=None,
        phases=(Phase.explicit, Phase.generate),
        suppress_health_check=list(HealthCheck),
    )
    @given(sc=_barrier_scenario())
    def collect(sc: dict[str, Any]) -> None:
        scenarios.append(sc)

    collect()
    assert len(scenarios) == 30

    nb = dict(SMALL_REPLAY, hb_interval_ms=200, hb_timeout_ms=120_000)
    async with NbHarness(tmp_path, strategies={"alpha1": {}, "obs1": {"observe_all": True}}, northbound=nb) as h:
        history: dict[str, list[tuple[int, str | None]]] = {STOCK: [], CREDIT: []}

        def commit(acc: str, owner: str | None, k: int, owners: tuple[str | None, ...] | None = None) -> None:
            history[acc] += [(e.seq, e.owner_strategy_id) for e in _emit(h, acc, k, owner, owners=owners)]

        commit(STOCK, None, 600, owners=_OWNERS)
        commit(CREDIT, None, 300, owners=_OWNERS)
        for i, sc in enumerate(scenarios):  # sessions alternate between a normal strategy and an observer
            await _run_barrier_scenario(h, sc, "obs1" if i % 2 else "alpha1", history, commit)


async def _run_barrier_scenario(
    h: NbHarness,
    sc: dict[str, Any],
    sid: str,
    history: dict[str, list[tuple[int, str | None]]],
    commit: Callable[..., None],
) -> None:
    epoch = {"same": h.svc.seq_epoch, "empty": "", "foreign": FOREIGN_EPOCH}[sc["epoch"]]
    lsm: dict[str, int] = {}
    baseline: dict[str, int] = {}
    resync: dict[str, int] = {}
    for acc, (kind, k) in sc["cursors"].items():
        head = h.svc.event_cursor(acc).head
        if kind == "live":
            baseline[acc] = head
        elif kind == "zero" or (kind == "resume" and head - k < 1):
            lsm[acc], baseline[acc] = 0, 0
        elif kind == "resume":
            lsm[acc] = baseline[acc] = head - k
            if sc["epoch"] != "same":
                baseline[acc], resync[acc] = head, head + 1
        else:
            lsm[acc] = -2 if kind == "stale" else head + 1 + k
            baseline[acc], resync[acc] = head, head + 1

    def visible(owner: str | None) -> bool:
        return sid == "obs1" or owner == sid

    cli = await h.connect(sid, last_seq_map=lsm, seq_epoch=epoch, codecs=(sc["codec"],))
    for op, acc, owner, k in sc["ops"]:
        if op == "commit":
            commit(acc, owner, k)
        elif op == "hb":
            h.advance(_hb_ms(h))
        else:
            for _ in range(k):
                await asyncio.sleep(0)
    for acc in (CREDIT, STOCK):
        await _done(cli, acc)
    await _hb(h, cli)

    received: dict[str, list[int]] = {CREDIT: [], STOCK: []}
    live: set[str] = set()

    def must_have(acc: str, upto: int, own_only: bool) -> None:
        expected = [
            s for s, o in history[acc] if baseline[acc] < s <= upto and visible(o) and (o == sid or not own_only)
        ]
        got = set(received[acc])
        assert all(s in got for s in expected), (sc, acc, upto, own_only)

    for f in cli.frames:
        if f.t in EVENT_T:
            assert f.acc is not None and f.seq is not None and f.env is not None
            assert visible(f.env.own) and f.seq > baseline[f.acc]
            assert not received[f.acc] or f.seq > received[f.acc][-1]
            received[f.acc].append(f.seq)
        elif f.t == "resync":
            assert f.acc is not None and resync.get(f.acc) == f.seq and f.acc not in live
        elif f.t == "replay_done":
            assert f.acc is not None and f.seq is not None and f.acc not in live
            assert (f.acc in resync) == any(g.t == "resync" and g.acc == f.acc for g in cli.frames)
            must_have(f.acc, f.seq, own_only=False)
            own = [s for s, o in history[f.acc] if o == sid and s <= f.seq]
            assert f.p == {"owner_head": own[-1] if own else 0}
            live.add(f.acc)
        elif f.t == "hb":
            heads = f.p["owner_heads"]
            assert set(heads) <= live
            for acc, hv in heads.items():
                must_have(acc, hv, own_only=True)
            if sid == "obs1":
                assert set(f.p["account_heads"]) == set(heads)
                for acc, hv in f.p["account_heads"].items():
                    must_have(acc, hv, own_only=False)
            else:
                assert "account_heads" not in f.p
    for acc in (CREDIT, STOCK):
        must_have(acc, h.svc.event_cursor(acc).head, own_only=False)
    cli.close()
    await _gone(h, sid)


# ============================================================================================ §16.1 close metrics


