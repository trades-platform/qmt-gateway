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


def _replay_tasks(h: NbHarness, sid: str) -> list[asyncio.Task[Any]]:
    s = h.hub.active[sid]
    return [t for t in s.tasks if t.get_name().startswith("nb-replay-") and not t.done()]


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


def _sev(seq: int, extra: int = 0, acc: str = STOCK) -> StoredEvent:
    body = _big(extra) if extra else SNAP
    return StoredEvent(
        account_id=acc,
        seq=seq,
        pseq=seq - 1,
        owner_strategy_id="alpha1",
        type="order_update",
        order_uid=None,
        trading_day="20261202",
        ts_us=1765000000000000 + seq,
        payload_json=msgspec.json.encode(body).decode("utf-8"),
    )


# ============================================================================================ §16.1 frames


async def test_nb_evt_07_same_event_identical_bytes_to_every_session(tmp_path: Path) -> None:
    """T-NB-EVT-07: one event reaches every session with byte-identical frames per codec (encoded once per codec by
    the shared cache); a later replay of the same events yields the same bytes (``ts_us`` = commit time)."""
    strategies = {sid: ({} if sid == "alpha1" else {"observe_all": True}) for sid in ("alpha1", "obs1", "obs2", "obs3")}
    async with NbHarness(tmp_path, strategies=strategies) as h:
        enc = h.hub.frame_encoder
        _emit(h, STOCK, 3)
        a = await h.connect("alpha1", accounts=[STOCK])
        j = await h.connect("obs1", accounts=[STOCK])
        m = await h.connect("obs2", accounts=[STOCK], codecs=("msgpack",))
        for c in (a, j, m):
            await _done(c, STOCK)
        misses0, hits0 = enc.misses, enc.hits
        live = _emit(h, STOCK, 5, owners=("alpha1", "alpha1", None))
        for c in (j, m):
            await _ev(c, STOCK, live[-1].seq)
        await _ev(a, STOCK, live[-2].seq)
        raw = {id(c): {f.seq: f.raw for f in c.frames if f.t in EVENT_T} for c in (a, j, m)}
        for ev in live:
            json_frame, mp_frame = EventFrameEncoder.encode(ev, "json"), EventFrameEncoder.encode(ev, "msgpack")
            assert raw[id(j)][ev.seq] == json_frame and raw[id(m)][ev.seq] == mp_frame
            assert msgspec.msgpack.decode(mp_frame) == msgspec.json.decode(json_frame)
            if ev.owner_strategy_id == "alpha1":
                assert raw[id(a)][ev.seq] == json_frame
            else:
                assert ev.seq not in raw[id(a)] and b'"own"' not in json_frame
        visible_to_a = sum(1 for ev in live if ev.owner_strategy_id == "alpha1")
        assert enc.misses - misses0 == 2 * len(live)  # one encode per (event, codec)
        assert enc.hits - hits0 == visible_to_a  # alpha1 reuses obs1's JSON frame
        assert h.metric("nb_events_sent_total") == 2 * len(live) + visible_to_a
        assert h.metric("nb_replay_events_total") == 0

        h.clock.advance(7.5)  # replay happens "later": frames still carry the commit time
        r = await h.connect("obs3", accounts=[STOCK], last_seq_map={STOCK: 0}, seq_epoch=h.svc.seq_epoch)
        await _done(r, STOCK)
        replayed = {f.seq: f.raw for f in r.frames if f.t in EVENT_T}
        assert sorted(replayed) == list(range(1, 9))
        assert h.metric("nb_replay_events_total") == 8
        for ev in live:
            assert replayed[ev.seq] == raw[id(j)][ev.seq]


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


async def test_nb_evt_09_frame_cache_byte_limit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """T-NB-EVT-09: the shared frame cache never holds more than ``frame_cache_max_bytes`` of frames: LRU eviction
    (hits refresh recency), one entry per codec, frames larger than the budget are returned but not cached; a
    replay larger than the budget stays within it on a real hub."""
    enc = EventFrameEncoder(4000)
    evs = [_sev(seq) for seq in range(1, 11)]
    size = len(EventFrameEncoder.encode(evs[0], "json"))
    assert 500 < size < 1000
    held: list[int] = []
    for i, ev in enumerate(evs):
        frame = enc.frame_for(ev, "json")
        assert enc.frame_for(ev, "json") is frame  # hit: same object
        if i == 2:
            enc.frame_for(evs[0], "json")  # refresh seq 1: seq 2 becomes the eldest
        assert enc.total_bytes <= 4000
        assert enc.total_bytes == sum(len(enc.frame_for(e, "json")) for e in evs if (STOCK, e.seq, "json") in enc)
        held.append(len(enc))
    assert max(held) == 4000 // size and enc.evictions > 0
    assert (STOCK, 10, "json") in enc and (STOCK, 2, "json") not in enc
    mp = enc.frame_for(evs[9], "msgpack")
    assert (STOCK, 10, "msgpack") in enc and (STOCK, 10, "json") in enc and mp != enc.frame_for(evs[9], "json")
    before, n_before = enc.total_bytes, len(enc)
    huge = _sev(11, 5000)
    frame = enc.frame_for(huge, "json")
    assert len(frame) > 4000 and frame == EventFrameEncoder.encode(huge, "json")
    assert (STOCK, 11, "json") not in enc and enc.total_bytes == before and len(enc) == n_before

    nb = dict(SMALL_REPLAY, frame_cache_max_bytes=KIB64)
    async with NbHarness(tmp_path, northbound=nb) as h:
        hub_enc = h.hub.frame_encoder
        assert hub_enc.max_bytes == KIB64
        _emit(h, STOCK, 400)
        peak: list[int] = []
        real = StrategyEventSink.deliver

        def probe(sink: StrategyEventSink, ev: StoredEvent) -> bool:
            ok = real(sink, ev)
            peak.append(hub_enc.total_bytes)
            return ok

        monkeypatch.setattr(StrategyEventSink, "deliver", probe)
        cli = await h.connect("alpha1", accounts=[STOCK], last_seq_map={STOCK: 0})
        await _done(cli, STOCK)
        assert _evs(cli, STOCK) == list(range(1, 401))
        assert len(peak) == 400 and max(peak) <= KIB64
        assert hub_enc.evictions > 0 and len(hub_enc) < 400 and hub_enc.total_bytes <= KIB64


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


async def test_nb_evt_12_default_cursor_is_live_only(tmp_path: Path) -> None:
    """T-NB-EVT-12: an account missing from ``last_seq_map`` (or ``-1``) gets ``replay_done{head, owner_head}`` at
    once, no history, no replay task, then only new events."""
    async with NbHarness(tmp_path) as h:
        _emit(h, STOCK, 40)
        _emit(h, STOCK, 10, owner="zz")
        for lsm in (MISSING, {STOCK: -1}):
            cli = await h.connect("alpha1", last_seq_map=lsm)
            d_stock, d_credit = await _done(cli, STOCK), await _done(cli, CREDIT)
            own = h.svc.owner_head(STOCK, "alpha1")
            assert own >= 40 and (d_stock.seq, d_stock.p) == (h.svc.event_cursor(STOCK).head, {"owner_head": own})
            assert (d_credit.seq, d_credit.p) == (0, {"owner_head": 0})
            assert _replay_tasks(h, "alpha1") == []
            new = _emit(h, STOCK, 2)
            await _ev(cli, STOCK, new[-1].seq)
            assert _stream(cli, STOCK) == [("replay_done", d_stock.seq)] + [("ev", e.seq) for e in new]
            cli.close()
            await _gone(h, "alpha1")


async def test_nb_evt_13_commit_in_hello_ack_turn_not_lost(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """T-NB-EVT-13: events committed in the very loop turn of ``hello_ack`` (right after every account was
    registered) are delivered: after ``replay_done`` for a live-only account, inside the replay (exactly once) for a
    replaying account."""
    async with NbHarness(tmp_path) as h:
        _emit(h, STOCK, 5)
        _emit(h, CREDIT, 10)
        committed: list[StoredEvent] = []
        real_attach = h.hub.events.attach_all

        def attach_then_commit(s: Any) -> None:
            real_attach(s)
            committed.extend(_emit(h, STOCK) + _emit(h, CREDIT))  # same synchronous segment as hello_ack

        monkeypatch.setattr(h.hub.events, "attach_all", attach_then_commit)
        cli = await h.connect("alpha1", last_seq_map={CREDIT: 0}, seq_epoch=h.svc.seq_epoch)
        await _done(cli, CREDIT)
        await _ev(cli, STOCK, 6)
        assert [c.seq for c in committed] == [6, 11]
        assert _stream(cli, STOCK) == [("replay_done", 5), ("ev", 6)]
        assert _stream(cli, CREDIT) == [("ev", s) for s in range(1, 12)] + [("replay_done", 11)]
        ack_i = next(i for i, f in enumerate(cli.frames) if f.t == "hello_ack")
        first_stock = next(i for i, f in enumerate(cli.frames) if f.acc == STOCK)
        assert first_stock > ack_i and cli.frames[first_stock].t == "replay_done"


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


async def test_nb_evt_15_first_connect_full_replay_without_resync(tmp_path: Path) -> None:
    """T-NB-EVT-15: a first connection (``seq_epoch`` omitted or empty, ``N=0``) replays every visible event from
    ``seq=1`` over several batches without any ``resync``."""
    async with NbHarness(tmp_path) as h:
        _emit(h, STOCK, 1200)
        _emit(h, CREDIT, 3)
        for epoch in (MISSING, ""):
            cli = await h.connect("alpha1", last_seq_map={STOCK: 0, CREDIT: 0}, seq_epoch=epoch)
            await _done(cli, STOCK)
            await _done(cli, CREDIT)
            assert _stream(cli, STOCK) == [("ev", s) for s in range(1, 1201)] + [("replay_done", 1200)]
            assert _stream(cli, CREDIT) == [("ev", s) for s in range(1, 4)] + [("replay_done", 3)]
            assert cli.received("resync") == []
            cli.close()
            await _gone(h, "alpha1")
        assert h.metric("nb_replay_events_total") == 2 * 1203 and h.metric("nb_gap_resync_total{kind=retention}") == 0


async def test_nb_evt_16_stale_epoch_cursor_minus_two(tmp_path: Path) -> None:
    """T-NB-EVT-16: ``N=-2`` always gets ``resync{head+1}`` (even with the current epoch or an empty account), then
    live only (``kind=stale_epoch``)."""
    async with NbHarness(tmp_path) as h:
        _emit(h, STOCK, 10)
        for epoch in (h.svc.seq_epoch, "", FOREIGN_EPOCH):
            cli = await h.connect("alpha1", last_seq_map={STOCK: -2, CREDIT: -2}, seq_epoch=epoch)
            await _done(cli, STOCK)
            await _done(cli, CREDIT)
            head = h.svc.event_cursor(STOCK).head
            assert _stream(cli, STOCK) == [("resync", head + 1), ("replay_done", head)]
            assert _stream(cli, CREDIT) == [("resync", 1), ("replay_done", 0)]
            new = _emit(h, STOCK)[0]
            await _ev(cli, STOCK, new.seq)
            cli.close()
            await _gone(h, "alpha1")
        assert h.metric("nb_gap_resync_total{kind=stale_epoch}") == 6
        assert h.metric("nb_gap_resync_total{kind=epoch}") == 0


async def test_nb_evt_17_cursor_ahead_of_head_resyncs(tmp_path: Path) -> None:
    """T-NB-EVT-17: a current-epoch cursor beyond the head (``5000`` vs ``4000``) gets ``resync{head+1}`` and never
    silently skips the following events (``kind=ahead``)."""
    async with NbHarness(tmp_path) as h:
        _emit(h, STOCK, 4000, per_uow=2000)
        cli = await h.connect("alpha1", accounts=[STOCK], last_seq_map={STOCK: 5000}, seq_epoch=h.svc.seq_epoch)
        await _done(cli, STOCK)
        assert _stream(cli, STOCK) == [("resync", 4001), ("replay_done", 4000)]
        new = _emit(h, STOCK, 3)
        await _ev(cli, STOCK, new[-1].seq)
        assert _evs(cli, STOCK) == [4001, 4002, 4003]
        assert h.metric("nb_gap_resync_total{kind=ahead}") == 1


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


async def test_nb_evt_33_old_epoch_account_and_new_earliest_account(tmp_path: Path) -> None:
    """T-NB-EVT-33: with a changed server epoch, one ``hello`` carrying an old-epoch cursor for A and ``N=0`` for B:
    A gets ``resync{head+1}``; B gets no ``resync`` and its 300 events from ``seq=1``."""
    async with NbHarness(tmp_path) as h:
        _emit(h, STOCK, 1300)
        _emit(h, CREDIT, 300)
        cli = await h.connect("alpha1", last_seq_map={STOCK: 1203, CREDIT: 0}, seq_epoch=FOREIGN_EPOCH)
        await _done(cli, STOCK)
        await _done(cli, CREDIT)
        assert _stream(cli, STOCK) == [("resync", 1301), ("replay_done", 1300)]
        assert _stream(cli, CREDIT) == [("ev", s) for s in range(1, 301)] + [("replay_done", 300)]
        assert h.metric("nb_gap_resync_total{kind=epoch}") == 1


async def test_nb_evt_34_zero_cursor_ignores_epoch(tmp_path: Path) -> None:
    """T-NB-EVT-34: ``N=0`` replays from the earliest event of the current epoch whatever ``seq_epoch`` says (empty,
    same, different): no ``resync`` while the lower bound is 1, ``resync{retention_low}`` first once it is above 1."""
    async with NbHarness(tmp_path) as h:
        _emit(h, STOCK, 20)
        h.clock.advance(86_400)
        _emit(h, STOCK, 5)

        async def run(expect_low: int | None) -> None:
            for epoch in ("", h.svc.seq_epoch, FOREIGN_EPOCH):
                cli = await h.connect("alpha1", accounts=[STOCK], last_seq_map={STOCK: 0}, seq_epoch=epoch)
                await _done(cli, STOCK)
                first = 1 if expect_low is None else expect_low
                head = h.svc.event_cursor(STOCK).head
                lead = [] if expect_low is None else [("resync", expect_low)]
                assert _stream(cli, STOCK) == lead + [("ev", s) for s in range(first, head + 1)] + [
                    ("replay_done", head)
                ]
                cli.close()
                await _gone(h, "alpha1")

        await run(None)
        assert h.metric("nb_gap_resync_total{kind=retention}") == 0
        assert await h.svc._app.bus.prune_before_trading_day(h.clock.trading_day()) == 20
        assert h.svc.event_cursor(STOCK).retention_low == 21
        await run(21)
        assert h.metric("nb_gap_resync_total{kind=retention}") == 3
        assert h.metric("nb_gap_resync_total{kind=epoch}") == 0


# ============================================================================================ §16.3 flow control


async def test_nb_evt_19_slow_reader_50k_replay_bounded_backlog(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-EVT-19: replaying 50,000 events to a slow reader keeps the session HI backlog within
    ``replay_hi_watermark_bytes + max(replay_batch_max_bytes, client max_frame_bytes)`` (in fact below watermark +
    batch budget) and delivers every event in order; each batch reads at most 500 rows."""
    pump = _Pump(monkeypatch)
    async with NbHarness(tmp_path, northbound=SMALL_REPLAY) as h:
        app = h.svc._app
        _emit(h, STOCK, 50_000, per_uow=5000)
        app.bus.ring[STOCK].clear()  # cold start: SQL path
        rows: list[int] = []
        real_read = app.repo.read_events_range

        def spy(*a: Any, **kw: Any) -> Any:
            got = real_read(*a, **kw)
            assert kw.get("limit") is not None and kw["limit"] <= 500
            rows.append(len(got))
            return got

        monkeypatch.setattr(app.repo, "read_events_range", spy)
        cli = await h.connect("alpha1", accounts=[STOCK], last_seq_map={STOCK: 0})
        cli.pause_reading()
        s = h.session_of("alpha1")
        assert s is not None and s.state is NbState.ACTIVE and _replay_tasks(h, "alpha1")
        wm = bs = KIB64
        # Kernel and transport buffers fill up, then the HI backlog reaches the watermark and the pump parks there:
        # while the reader stays paused the backlog never exceeds one batch above the watermark.
        await h.wait_until(lambda: s.peer.hi_backlog_bytes() >= wm, timeout=20)
        parked = pump.batches["alpha1"]
        for _ in range(30):
            await asyncio.sleep(0.001)
            assert s.peer.hi_backlog_bytes() < wm + bs
        assert pump.batches["alpha1"] - parked <= 3
        loop = asyncio.get_running_loop()
        seen = 0

        def slow(_f: Frame) -> None:
            nonlocal seen
            seen += 1
            if seen % 2500 == 0:
                cli.pause_reading()
                loop.call_later(0.004, cli.resume_reading)

        cli.on_frame_hook = slow
        cli.resume_reading()
        done = await _done(cli, STOCK, timeout=60)
        assert done.seq == 50_000 and done.p == {"owner_head": 50_000}
        assert _evs(cli, STOCK) == list(range(1, 50_001))
        bound = wm + max(bs, s.client_max_frame_bytes)
        assert pump.peak["alpha1"] <= bound
        assert pump.peak["alpha1"] < wm + bs  # every frame fits the batch budget: one batch above the watermark
        assert pump.peak["alpha1"] >= wm  # back-pressure really engaged
        assert max(rows) <= 500 and sum(rows) >= 50_000
        batches = pump.replay_batches("alpha1")
        assert all(sum(sz for _a, _s, sz in b) <= bs for b in batches) and len(batches) >= 50_000 * 500 // bs
        assert h.metric("nb_slow_consumer_total") == 0 and h.metric("nb_replay_events_total") == 50_000


async def test_nb_evt_35_batch_byte_budget_checked_before_send(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """T-NB-EVT-35: the per-batch byte budget is judged before sending: when bytes already sent in the batch plus
    the next frame exceed it, that frame opens the next batch; a single frame larger than the budget forms a batch
    of its own."""
    pump = _Pump(monkeypatch)
    async with NbHarness(tmp_path, northbound=SMALL_REPLAY) as h:
        extras = [20_000, 20_000, 20_000, 20_000, 70_000, 10_000, 5_000, 30_000, 30_000, 66_000, 0, 0, 40_000]
        evs = [_emit(h, STOCK, payload=_big(x) if x else SNAP)[0] for x in extras]
        sizes = {e.seq: len(EventFrameEncoder.encode(e, "json")) for e in evs}
        cli = await h.connect("alpha1", accounts=[STOCK], last_seq_map={STOCK: 0})
        await _done(cli, STOCK)
        assert _evs(cli, STOCK) == _seqs(evs)
        batches = [[seq for _a, seq, _sz in b] for b in pump.replay_batches("alpha1")]
        assert [s for b in batches for s in b] == _seqs(evs)
        budget = KIB64
        for i, b in enumerate(batches):
            total = sum(sizes[s] for s in b)
            assert total <= budget or len(b) == 1, b
            if i + 1 < len(batches):
                assert total + sizes[batches[i + 1][0]] > budget, (b, batches[i + 1])
        oversize = [e.seq for e in evs if sizes[e.seq] > budget]
        assert len(oversize) == 2 and all([s] in batches for s in oversize)
        assert batches[:3] == [[1, 2, 3], [4], [5]]


async def test_nb_evt_20_sparse_replay_keeps_other_sessions_served(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-EVT-20: an ``observe_all=false`` session replaying 50,000 events of which few are its own reads SQL with
    the owner filter pushed down (≤ 500 rows per batch, only visible rows materialised), yields to the loop between
    every two batches, and meanwhile another session's RPCs and heartbeats are served."""
    pump = _Pump(monkeypatch)
    async with NbHarness(tmp_path, strategies={"alpha1": {}, "beta1": {}}) as h:
        app = h.svc._app
        _emit(h, STOCK, 50_000, owners=("zz",) * 999 + ("alpha1",), per_uow=5000)
        app.bus.ring[STOCK].clear()
        rows: list[int] = []
        real_read = app.repo.read_events_range

        def spy(*a: Any, **kw: Any) -> Any:
            got = real_read(*a, **kw)
            assert kw["limit"] <= 500 and kw["owners"] == frozenset({"alpha1"}) and kw["exclude_null_owner"]
            rows.append(len(got))
            return got

        monkeypatch.setattr(app.repo, "read_events_range", spy)
        beta = await h.connect("beta1", accounts=[STOCK])
        await _done(beta, STOCK)
        turns = 0
        stop = False

        async def spin() -> None:
            nonlocal turns
            while not stop:
                turns += 1
                await asyncio.sleep(0)

        marks: list[int] = []
        hb_at: list[int] = []

        def on_batch(sink: StrategyEventSink, n: int) -> None:
            if sink.session.strategy_id != "alpha1":
                return
            marks.append(turns)
            if n == 40:
                h.advance(_hb_ms(h))
                hb_at.append(len(beta.received("hb")))

        pump.on_batch = on_batch
        pings_during: list[bool] = []

        async def pinger() -> None:
            for _ in range(40):
                f = await beta.rpc("sys.ping")
                assert f.e is None
                s = h.session_of("alpha1")
                pings_during.append(s is not None and bool(s.sink and s.sink.replaying))

        spinner = asyncio.get_running_loop().create_task(spin())
        ping_task = asyncio.get_running_loop().create_task(pinger())
        try:
            cli = await h.connect("alpha1", accounts=[STOCK], last_seq_map={STOCK: 0})
            done = await _done(cli, STOCK, timeout=30)
            await ping_task
        finally:
            stop = True
            await spinner
        assert done.seq == 50_000 and done.p == {"owner_head": 50_000}
        assert _evs(cli, STOCK) == list(range(1000, 50_001, 1000))
        assert len(marks) >= 100 and all(b > a for a, b in zip(marks, marks[1:], strict=False))
        assert max(rows) <= 500 and sum(rows) == 50
        assert (
            hb_at == [0] and len(beta.received("hb")) == 1 and beta.received("hb")[0].p == {"owner_heads": {STOCK: 0}}
        )
        # The replaying session got the same tick's hb without the replaying account, ahead of its replay_done.
        (hb_a,) = cli.received("hb")
        assert hb_a.p == {"owner_heads": {}} and cli.frames.index(hb_a) < cli.frames.index(done)
        assert sum(pings_during) >= 3, "RPCs of another session were not served during the replay"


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


async def test_nb_evt_22_single_round_robin_pump_for_many_accounts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-EVT-22: two replaying accounts share the session's single pump, which alternates one batch per account;
    the HI backlog stays within one batch above the watermark (no per-account stacking)."""
    pump = _Pump(monkeypatch)
    async with NbHarness(tmp_path, northbound=SMALL_REPLAY) as h:
        wm = bs = KIB64
        _emit(h, STOCK, 4000, payload=_big(2000))  # ~10 MB per account: more than any socket buffering
        _emit(h, CREDIT, 3000, payload=_big(2000))
        pump.hold(2)
        cli = await h.connect("alpha1", last_seq_map={STOCK: 0, CREDIT: 0})
        await asyncio.wait_for(pump.held.wait(), 5)
        assert len(_replay_tasks(h, "alpha1")) == 1
        s = h.session_of("alpha1")
        assert s is not None
        cli.pause_reading()
        pump.release()
        await h.wait_until(lambda: s.peer.hi_backlog_bytes() >= wm, timeout=20)
        assert len(_replay_tasks(h, "alpha1")) == 1
        cli.resume_reading()
        await _done(cli, STOCK, timeout=20)
        await _done(cli, CREDIT, timeout=20)
        assert _evs(cli, STOCK) == list(range(1, 4001)) and _evs(cli, CREDIT) == list(range(1, 3001))
        order = [b[0][0] for b in pump.replay_batches("alpha1")]
        assert all(len({a for a, _s, _z in b}) == 1 for b in pump.replay_batches("alpha1"))
        n_credit = order.count(CREDIT)
        assert order[: 2 * n_credit] == [CREDIT, STOCK] * n_credit  # strict alternation while both replay
        assert set(order[2 * n_credit :]) == {STOCK}
        assert pump.peak["alpha1"] >= wm and pump.peak["alpha1"] < wm + bs
        assert pump.peak["alpha1"] <= wm + max(bs, s.client_max_frame_bytes)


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


async def test_nb_evt_24_replaying_accounts_absent_from_hb_heads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-EVT-24: while an account is still replaying, neither ``owner_heads`` nor ``account_heads`` of the
    session's ``hb`` contains it; it appears once its ``replay_done`` was sent."""
    pump = _Pump(monkeypatch)
    async with NbHarness(tmp_path, strategies={"alpha1": {}, "obs1": {"observe_all": True}}) as h:
        _emit(h, STOCK, 1500, owners=("alpha1", "obs1"))
        _emit(h, CREDIT, 5, owner="obs1")
        pump.hold(1)
        obs = await h.connect("obs1", last_seq_map={STOCK: 0, CREDIT: -1})
        await asyncio.wait_for(pump.held.wait(), 5)
        await _done(obs, CREDIT)
        (hb,) = await _hb(h, obs)
        assert hb.p == {"owner_heads": {CREDIT: 5}, "account_heads": {CREDIT: 5}}
        assert obs.received("replay_done")[0].acc == CREDIT and len(obs.received("replay_done")) == 1
        pump.release()
        await _done(obs, STOCK)
        (hb,) = await _hb(h, obs)
        assert hb.p == {"owner_heads": {CREDIT: 5, STOCK: 1500}, "account_heads": {CREDIT: 5, STOCK: 1500}}
        obs.close()
        await _gone(h, "obs1")

        pump.hold(pump.batches.get("alpha1", 0) + 1)
        cli = await h.connect("alpha1", last_seq_map={STOCK: 0, CREDIT: -1})
        await asyncio.wait_for(pump.held.wait(), 5)
        (hb,) = await _hb(h, cli)
        assert hb.p == {"owner_heads": {CREDIT: 0}}
        pump.release()
        await _done(cli, STOCK)
        (hb,) = await _hb(h, cli)
        assert hb.p == {"owner_heads": {CREDIT: 0, STOCK: 1499}}


async def test_nb_evt_25_observer_hb_carries_account_heads(tmp_path: Path) -> None:
    """T-NB-EVT-25: an ``observe_all=true`` session's ``hb`` carries ``account_heads`` (account head) next to
    ``owner_heads`` (its own last seq, 0 when none) for every LIVE account, in its codec; a normal session's ``hb``
    has ``owner_heads`` only; both follow new commits. Client ``hb`` cursors feed ``nb_client_lag_events``."""
    async with NbHarness(tmp_path, strategies={"alpha1": {}, "obs1": {"observe_all": True}}) as h:
        _emit(h, STOCK, 7, owners=("alpha1", "zz"))
        _emit(h, CREDIT, 2, owner="obs1")
        obs = await h.connect("obs1", codecs=("msgpack",))
        cli = await h.connect("alpha1")
        for c in (obs, cli):
            await _done(c, STOCK)
            await _done(c, CREDIT)
        hb_o, hb_a = await _hb(h, obs, cli)
        assert hb_o.codec == "msgpack"
        assert hb_o.p == {"owner_heads": {CREDIT: 2, STOCK: 0}, "account_heads": {CREDIT: 2, STOCK: 7}}
        assert hb_a.p == {"owner_heads": {CREDIT: 0, STOCK: 7}}
        _emit(h, STOCK, 2, owner="obs1")
        _emit(h, CREDIT, 1, owner="alpha1")
        hb_o, hb_a = await _hb(h, obs, cli)
        assert hb_o.p == {"owner_heads": {CREDIT: 2, STOCK: 9}, "account_heads": {CREDIT: 3, STOCK: 9}}
        assert hb_a.p == {"owner_heads": {CREDIT: 3, STOCK: 7}}
        golden = msgspec.json.decode(_golden("hb_server")[0])["p"]
        assert set(hb_o.p) == set(golden)

        # The mirror direction: client hb cursors only feed the gauge nb_client_lag_events{strategy} (observer:
        # account head - cursor; otherwise own last seq - cursor; negative cursors and unreported accounts skipped).
        lag_o, lag_a = "nb_client_lag_events{strategy=obs1}", "nb_client_lag_events{strategy=alpha1}"
        obs.send_hb({STOCK: 5, CREDIT: 3})  # MessagePack session
        cli.send_hb({STOCK: 2, CREDIT: -1})
        await h.wait_until(lambda: lag_o in h.metrics() and lag_a in h.metrics())
        assert h.metric(lag_o) == (9 - 5) + (3 - 3) and h.metric(lag_a) == 7 - 2
        cli.send_env("hb", p={"last_seq_map": {STOCK: "x"}})  # malformed: ignored, not a protocol error
        cli.send_hb({STOCK: 7})
        await h.wait_until(lambda: h.metric(lag_a) == 0)
        assert h.session_of("alpha1") is not None and h.metric("nb_unknown_msg_total") == 0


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


async def test_nb_evt_32_event_too_large_not_counted_as_slow_consumer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-EVT-32: an ``event_too_large`` close counts only ``nb_event_too_large_total``: the bus's following
    ``on_detach("overflow")`` (live publish and replay) does not count ``nb_slow_consumer_total``; neither does a
    delivery to a session whose peer is already closing."""
    detaches: list[tuple[str, str]] = []
    real_on_detach = StrategyEventSink.on_detach

    def on_detach(sink: StrategyEventSink, reason: str) -> None:
        detaches.append((sink.session.strategy_id or "", reason))
        real_on_detach(sink, reason)

    monkeypatch.setattr(StrategyEventSink, "on_detach", on_detach)
    cap = MIN_CLIENT_MAX_FRAME_BYTES
    async with NbHarness(tmp_path, strategies={"alpha1": {}, "obs1": {"observe_all": True}}) as h:
        bus = h.svc._app.bus
        cli = await h.connect("alpha1", accounts=[STOCK], max_frame_bytes=cap)
        await _done(cli, STOCK)
        s = h.session_of("alpha1")
        assert s is not None
        sink = s.sink
        big = _emit(h, STOCK, payload=_big(cap))[0]
        assert s.state is NbState.CLOSED and sink not in bus.subs[STOCK]
        assert detaches == [("alpha1", "closed"), ("alpha1", "overflow")]
        assert h.metric("nb_event_too_large_total") == 1 and h.metric("nb_slow_consumer_total") == 0
        _emit(h, STOCK)  # nothing left to deliver to
        await cli.wait_closed()
        await _gone(h, "alpha1")

        detaches.clear()
        cli = await h.connect(
            "alpha1", accounts=[STOCK], max_frame_bytes=cap, last_seq_map={STOCK: 0}, seq_epoch=h.svc.seq_epoch
        )
        bye = await _wait_for(cli, lambda f: f.t == "bye")
        assert bye.p["data"] == {"acc": STOCK, "seq": big.seq}
        await _gone(h, "alpha1")
        assert detaches == [("alpha1", "closed"), ("alpha1", "overflow")]
        assert h.metric("nb_event_too_large_total") == 2 and h.metric("nb_slow_consumer_total") == 0

        # A peer already closing (state not yet CLOSED) is detached without a slow_consumer count.
        detaches.clear()
        obs = await h.connect("obs1", accounts=[STOCK])
        await _done(obs, STOCK)
        so = h.session_of("obs1")
        assert so is not None
        so.peer.close("peer_gone")
        assert so.state is NbState.ACTIVE and so.closed
        _emit(h, STOCK)
        assert so.sink not in bus.subs[STOCK] and detaches == [("obs1", "overflow")]
        await _gone(h, "obs1")
        assert h.metric("nb_slow_consumer_total") == 0 and h.metric("nb_event_too_large_total") == 2
