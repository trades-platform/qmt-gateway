"""Northbound performance smoke (tasks §22.3, design D13/D14/D17, doc §16.1): T-NB-PERF-01 .. T-NB-PERF-03.

Every scenario runs a real ``GatewayService`` + ``ScriptedAgent`` + started hub (``NbHarness``: FakeClock,
``run_ticker=False``, so no heartbeat/timer work interferes) and the raw protocol client
(``tests/helpers/nb_client.py``) on ONE asyncio event loop in one process over real loopback sockets. Each test prints
its metrics with the measurement boundary and the platform. The asserted limits are the doc §16.1 targets, set 3-5x
looser than the worst value measured on the reference box: a smoke test that catches regressions, not a benchmark.
"""

from __future__ import annotations

import asyncio
import itertools
import platform
import sys
import time
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.core.event_bus import StoredEvent
from qmt_gateway.northbound import fanout as fanout_mod
from qmt_gateway.northbound.session import NbSession
from qmt_gateway.protocol.codec import CODEC_JSON, CODEC_MSGPACK
from qmt_gateway.storage.db import UnitOfWork
from qmt_gateway.transport.tls import TlsClientSettings
from tests.helpers.nb_client import Frame, NbTestClient
from tests.helpers.nb_harness import STOCK, NbHarness
from tests.helpers.nb_rpc_kit import order_params
from tests.helpers.pki import PkiMaterial
from tests.unit.test_state_machine import _order

# The FakeClock never refills token buckets: make every lane's burst large enough for the whole run.
UNTHROTTLED: dict[str, Any] = {"session": {"rpc_burst": 1_000_000, "priority_burst": 1_000_000}}
EVENT_T = frozenset({"ack", "order_update", "trade"})
SEAM_BOUNDARY = "rpc_req envelope decoded (NbRpcDispatcher.on_request) -> rpc_resp queued (NbSession.send)"

# T-NB-PERF-01: loopback sys.ping round trip
PING_WARMUP = 200
PING_SAMPLES = 3000
PING_RTT_P99_LIMIT_S = 0.0003
PING_BOUNDARY = "client encodes rpc_req{sys.ping} -> client on_frame() decoded its rpc_resp (same loop)"

# T-NB-PERF-02: place_order gateway-internal overhead over mutual TLS
ORDER_WARMUP = 100
ORDER_SAMPLES = 1000
ORDER_P99_LIMIT_S = 0.0015
SLOW_ORDER_S = 0.002

# T-NB-PERF-03: replay throughput and quote fan-out
REPLAY_EVENTS = 50_000
REPLAY_MIN_EPS = 6_000.0
REPLAY_BOUNDARY = "client receives hello_ack -> client on_frame() decoded replay_done (all 50k events decoded)"
FANOUT_SESSIONS = 20
FANOUT_SYMBOLS = 300
FANOUT_COUNTED_ROUNDS = 3
FANOUT_TIMED_ROUNDS = 10
FANOUT_PER_UPDATE_LIMIT_S = 0.00014  # median of the per-round means
FANOUT_BOUNDARY = "QuoteHub.ingest_rows(300 rows) -> all sessions' LO frames queued, divided by 300 (synchronous)"

_TS = itertools.count(1765000000000)


# ============================================================================================ helpers


def _platform() -> str:
    cpu = platform.processor() or platform.machine()
    try:
        for line in Path("/proc/cpuinfo").read_text(encoding="utf-8").splitlines():
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass
    loop = type(asyncio.get_running_loop()).__name__
    return f"{cpu}; {platform.system()} {platform.release()}; CPython {platform.python_version()}; {loop}"


def _pct(xs: list[float], q: float) -> float:
    s = sorted(xs)
    return s[min(len(s) - 1, int(len(s) * q))]


def _ms(seconds: float) -> str:
    return f"{seconds * 1000:.3f} ms"


class _RpcTimer:
    """Samples of the dispatcher timing seam (``NbRpcDispatcher.timing_probe``); only while :attr:`on`."""

    def __init__(self) -> None:
        self.on = False
        self.decoded: dict[tuple[int, object], float] = {}
        self.internal: list[float] = []
        self.facade: list[float] = []

    def probe(self, s: NbSession, rid: object, phase: str) -> None:
        now = time.perf_counter()
        if phase == "decoded":
            self.decoded[(id(s), rid)] = now
            return
        t0 = self.decoded.pop((id(s), rid), None)
        if t0 is not None and self.on:
            self.internal.append(now - t0)

    def take(self) -> tuple[list[float], list[float]]:
        out = (self.internal, self.facade)
        self.internal, self.facade = [], []
        return out


# ============================================================================================ T-NB-PERF-01


async def _ping_rtts(cli: NbTestClient, n: int) -> list[float]:
    loop = asyncio.get_running_loop()
    out: list[float] = []
    for _ in range(n):
        t0 = loop.time()
        f = await cli.rpc("sys.ping")
        assert f.e is None and isinstance(f.p["server_us"], int), f.e
        out.append(f.rx_mono - t0)
    return out


@pytest.mark.perf
async def test_nb_perf_01_sys_ping_rtt_p99_unix_tcp(tmp_path: Path, tmp_path_factory: pytest.TempPathFactory) -> None:
    """T-NB-PERF-01: client-initiated ``sys.ping`` round trip on loopback ``unix`` and ``tcp`` (D17: a priority-lane
    method any client may call; the server-initiated probe of D12 only runs during a duplicate-session hand-off and
    is the same frame pair in the other direction). 3000 sequential pings per transport after a warm-up; p99 within
    the smoke limit. The server-side share (dispatcher seam) is printed alongside."""
    schemes = ("tcp",) if sys.platform == "win32" else ("unix", "tcp")
    listeners: list[dict[str, Any]] = [{"url": "tcp://127.0.0.1:0"}]
    if "unix" in schemes:
        listeners.append({"url": f"unix://{tmp_path_factory.mktemp('perf') / 'nb.sock'}"})
    strategies: dict[str, dict[str, Any]] = {f"ping{i}": {} for i in range(len(schemes))}
    results: dict[str, tuple[list[float], list[float]]] = {}
    timer = _RpcTimer()
    async with NbHarness(tmp_path, strategies=strategies, listeners=listeners, northbound=UNTHROTTLED) as h:
        h.hub.rpc.timing_probe = timer.probe
        try:
            for i, scheme in enumerate(schemes):
                listener = 0 if scheme == "tcp" else 1
                assert h.url(listener).startswith(f"{scheme}://")
                cli = await h.connect(f"ping{i}", listener=listener)
                await _ping_rtts(cli, PING_WARMUP)
                timer.on = True
                rtts = await _ping_rtts(cli, PING_SAMPLES)
                timer.on = False
                results[scheme] = (rtts, timer.take()[0])
                cli.close()
        finally:
            h.hub.rpc.timing_probe = None
    print(f"\nT-NB-PERF-01 platform: {_platform()}")
    for scheme, (rtts, server) in results.items():
        print(
            f"T-NB-PERF-01 {scheme}: sys.ping RTT p50={_ms(_pct(rtts, 0.5))} p99={_ms(_pct(rtts, 0.99))} "
            f"max={_ms(max(rtts))} (n={len(rtts)}; boundary: {PING_BOUNDARY}); "
            f"server share p99={_ms(_pct(server, 0.99))} (boundary: {SEAM_BOUNDARY})"
        )
    for scheme, (rtts, server) in results.items():
        assert len(rtts) == len(server) == PING_SAMPLES
        assert _pct(rtts, 0.99) < PING_RTT_P99_LIMIT_S, f"{scheme}: sys.ping RTT p99 {_ms(_pct(rtts, 0.99))}"


# ============================================================================================ T-NB-PERF-02


def _mtls(pki: PkiMaterial) -> TlsClientSettings:
    return TlsClientSettings(
        ca_file=str(pki.ca_cert), cert_file=str(pki.client_ok_cert), key_file=str(pki.client_ok_key)
    )


async def _place_orders(cli: NbTestClient, tag: str, n: int) -> None:
    for k in range(n):
        f = await cli.rpc("place_order", order_params(f"{tag}-{k:05d}"))
        assert f.e is None and f.p["duplicate"] is False and f.p["order"]["order_uid"] > 0, f.e


@pytest.mark.perf
async def test_nb_perf_02_tls_place_order_gateway_overhead_p99(
    tmp_path: Path, pki: PkiMaterial, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-PERF-02: ``place_order`` over mutual-TLS ``tls://`` (TLSv1.3). Gateway-internal overhead is measured by
    the dispatcher's timing seam from "``rpc_req`` envelope decoded" to "``rpc_resp`` queued": params decode, checks,
    task hand-off, OMS (validation, idempotency, risk, SQLite commit, Agent-link write) and result encode; the
    scripted Agent acknowledges every order concurrently. Two runs of 1000 sequential orders after a warm-up:
    (1) production pragmas — SQLite's WAL auto-checkpoint (``wal_autocheckpoint=1000`` pages, fsync) lands inside a
    few requests: reported, not asserted; (2) asserted run — auto-checkpoint suspended for the window (storage
    maintenance kept out of the boundary). The northbound-only share (seam minus the facade call) is printed too."""
    tls = {
        "cert_file": str(pki.server_a_cert),
        "key_file": str(pki.server_a_key),
        "client_auth": "required",
        "client_ca_file": str(pki.ca_cert),
    }
    listeners = [{"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": tls}]
    timer = _RpcTimer()
    async with NbHarness(tmp_path, listeners=listeners, northbound=UNTHROTTLED) as h:
        real_place = h.svc.place_order

        async def timed_place(ctx: Any, cmd: Any) -> Any:
            t0 = time.perf_counter()
            try:
                return await real_place(ctx, cmd)
            finally:
                if timer.on:
                    timer.facade.append(time.perf_counter() - t0)

        monkeypatch.setattr(h.svc, "place_order", timed_place)
        cli = await h.connect("alpha1", tls=_mtls(pki))
        s = h.session_of("alpha1")
        assert h.url().startswith("tls://") and h.hub.rpc.timing_probe is None
        assert s is not None and s.security.tls_version == "TLSv1.3" and s.security.client_cert_sha256 is not None
        db = h.svc._app.db
        h.hub.rpc.timing_probe = timer.probe
        try:
            await _place_orders(cli, "warm", ORDER_WARMUP)
            timer.on = True
            await _place_orders(cli, "prod", ORDER_SAMPLES)
            prod, _ = timer.take()
            db.conn.execute("PRAGMA wal_autocheckpoint = 0")
            try:
                await _place_orders(cli, "iso", ORDER_SAMPLES)
            finally:
                db.conn.execute("PRAGMA wal_autocheckpoint = 1000")
            internal, facade = timer.take()
        finally:
            h.hub.rpc.timing_probe = None
        agent = h.agent
        assert agent is not None
        total = ORDER_WARMUP + 2 * ORDER_SAMPLES
        await h.wait_until(lambda: sum(1 for _r, m, _p in agent.rpc_reqs if m == "place_order") == total)
    assert len(internal) == len(facade) == len(prod) == ORDER_SAMPLES
    nb_only = [a - b for a, b in zip(internal, facade, strict=True)]
    p99 = _pct(internal, 0.99)
    stalls = [x for x in prod if x > SLOW_ORDER_S]
    print(f"\nT-NB-PERF-02 platform: {_platform()}")
    print(
        f"T-NB-PERF-02 tls(mTLS, TLSv1.3): place_order gateway-internal p50={_ms(_pct(internal, 0.5))} "
        f"p99={_ms(p99)} max={_ms(max(internal))} (n={ORDER_SAMPLES}, WAL auto-checkpoint suspended; "
        f"boundary: {SEAM_BOUNDARY}); northbound-only p50={_ms(_pct(nb_only, 0.5))} p99={_ms(_pct(nb_only, 0.99))}, "
        f"facade p99={_ms(_pct(facade, 0.99))}"
    )
    print(
        f"T-NB-PERF-02 production pragmas (wal_autocheckpoint=1000): p50={_ms(_pct(prod, 0.5))} "
        f"p99={_ms(_pct(prod, 0.99))} max={_ms(max(prod))}; {len(stalls)}/{ORDER_SAMPLES} requests > "
        f"{_ms(SLOW_ORDER_S)} (checkpoint fsync stall p50={_ms(_pct(stalls, 0.5)) if stalls else 'n/a'})"
    )
    assert p99 < ORDER_P99_LIMIT_S, f"place_order gateway-internal p99 {_ms(p99)}"


# ============================================================================================ T-NB-PERF-03


def _emit(h: NbHarness, acc: str, n: int, owner: str, *, per_uow: int = 5000) -> list[StoredEvent]:
    """Commit ``n`` ``order_update`` events through the event bus, exactly as the OMS does."""
    app = h.svc._app
    snap = _order().snapshot()
    out: list[StoredEvent] = []
    while len(out) < n:
        with UnitOfWork(app.db) as uow:
            for _ in range(min(per_uow, n - len(out))):
                out.append(app.bus.emit(uow, acc, owner, "order_update", None, snap))
    return out


async def _replay_eps(h: NbHarness, sid: str, codec: str) -> float:
    """Full replay of ``STOCK`` to a fresh session using ``codec``; returns events/s (client-observed)."""
    cli = h.client()
    await cli.connect()
    done = asyncio.Event()
    marker: list[Frame] = []

    def hook(f: Frame) -> None:
        if f.t == "replay_done" and f.acc == STOCK:
            marker.append(f)
            done.set()

    cli.on_frame_hook = hook
    await cli.handshake(sid, h.secret(sid), accounts=[STOCK], last_seq_map={STOCK: 0}, codecs=(codec,))
    assert cli.codec == codec
    ack = next(f for f in cli.frames if f.t == "hello_ack")
    await asyncio.wait_for(done.wait(), 30.0)
    seqs = [f.seq for f in cli.frames if f.t in EVENT_T and f.acc == STOCK]
    assert seqs == list(range(1, REPLAY_EVENTS + 1))  # complete, no duplicate, in order
    assert marker[0].seq == REPLAY_EVENTS
    eps = len(seqs) / (marker[0].rx_mono - ack.rx_mono)
    cli.frames.clear()  # keep the heap (and later GC pauses) small
    cli.close()
    await cli.wait_closed()
    await h.wait_until(lambda: sid not in h.hub.active)
    return eps


def _row(sym: str, ts_ms: int) -> list[Any]:
    return [sym, ts_ms, 10.5, 10.4, 10.6, 10.3, 10.45, 100, 1050.0, [10.49] * 5, [1] * 5, [10.51] * 5, [1] * 5, 0]


def _push_round(h: NbHarness, syms: list[str]) -> tuple[int, float]:
    """One LVC update per symbol through ``QuoteHub.ingest_rows``; returns (exch_ts_ms, wall seconds)."""
    ts = next(_TS)
    rows = [_row(s, ts) for s in syms]
    t0 = time.perf_counter()
    h.svc._app.quotes.ingest_rows("htsc-01", rows, h.clock.now_us())
    return ts, time.perf_counter() - t0


def _latest(cli: NbTestClient) -> dict[str, Frame]:
    return {f.p["symbol"]: f for f in cli.frames if f.t == "quote"}


@pytest.mark.perf
async def test_nb_perf_03_replay_throughput_and_quote_fanout_encode_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-PERF-03: (a) a 50,000-event cold replay (in-memory ring cleared: SQL path, 500-row batches) through the
    hub's replay pump to a raw client, once per codec, arrives complete and in order above the throughput floor;
    (b) 20 sessions (10 JSON + 10 MessagePack) × 300 symbols: every quote update is encoded exactly once per codec
    (600 encodes per 300-symbol round, not 6000 — D14), sessions of one codec receive identical bytes, every session
    converges to each symbol's latest value, and the synchronous fan-out cost per update (mean over a 300-symbol
    round, median of 10 rounds) stays within the limit."""
    sids = [f"q{i:02d}" for i in range(FANOUT_SESSIONS)]
    strategies: dict[str, dict[str, Any]] = {"replay1": {}, **{sid: {} for sid in sids}}
    quotes = {"source_agents": ["htsc-01"], "prefill_on_subscribe": False}
    nb = {**UNTHROTTLED, "limits": {"local": {"max_connections_per_source": 64}}}
    async with NbHarness(tmp_path, strategies=strategies, northbound=nb, extra={"quotes": quotes}) as h:
        # ---- (a) replay throughput
        _emit(h, STOCK, REPLAY_EVENTS, "replay1")
        replay: dict[str, float] = {}
        for codec in (CODEC_JSON, CODEC_MSGPACK):
            h.svc._app.bus.ring[STOCK].clear()  # cold start: SQL path
            before = h.metric("nb_replay_events_total")
            replay[codec] = await _replay_eps(h, "replay1", codec)
            assert h.metric("nb_replay_events_total") - before == REPLAY_EVENTS

        # ---- (b) 20 sessions x 300 symbols quote fan-out
        syms = [f"{600000 + k:06d}.SH" for k in range(FANOUT_SYMBOLS)]
        codecs = [(CODEC_JSON,) if i % 2 == 0 else (CODEC_MSGPACK,) for i in range(FANOUT_SESSIONS)]
        clis = [await h.connect(sid, codecs=c) for sid, c in zip(sids, codecs, strict=True)]
        subs = await asyncio.gather(*(c.rpc("subscribe_quotes", {"symbols": syms}, timeout=10.0) for c in clis))
        assert all(f.e is None and len(f.p["subscribed"]) == FANOUT_SYMBOLS for f in subs)
        assert Counter(c.codec for c in clis) == {CODEC_JSON: 10, CODEC_MSGPACK: 10}
        assert all(len(h.hub.fanout.sessions_for(sym)) == FANOUT_SESSIONS for sym in syms)

        async def converged(ts: int) -> None:
            def ok() -> bool:
                for c in clis:
                    latest = _latest(c)
                    if len(latest) != FANOUT_SYMBOLS or any(f.p["exch_ts_ms"] != ts for f in latest.values()):
                        return False
                return True

            await h.wait_until(ok, timeout=20.0)

        encoded: Counter[tuple[str, str]] = Counter()
        real: Callable[..., bytes] = fanout_mod.encode_envelope

        def counting(**kw: Any) -> bytes:
            encoded[(kw["t"], kw["codec"])] += 1
            return real(**kw)

        monkeypatch.setattr(fanout_mod, "encode_envelope", counting)
        sent0 = h.metric("nb_quotes_sent_total")
        for _ in range(FANOUT_COUNTED_ROUNDS):
            ts, _dt = _push_round(h, syms)
            await converged(ts)
        updates = FANOUT_SYMBOLS * FANOUT_COUNTED_ROUNDS
        assert encoded == {("quote", CODEC_JSON): updates, ("quote", CODEC_MSGPACK): updates}, encoded
        assert h.metric("nb_quotes_sent_total") - sent0 == updates * FANOUT_SESSIONS
        for codec in (CODEC_JSON, CODEC_MSGPACK):  # one encode per codec: identical bytes for every session
            peers = [_latest(c) for c in clis if c.codec == codec]
            assert all(len({p[sym].raw for p in peers}) == 1 for sym in syms), codec
        monkeypatch.setattr(fanout_mod, "encode_envelope", real)

        per_update: list[float] = []
        for _ in range(FANOUT_TIMED_ROUNDS):
            ts, dt = _push_round(h, syms)
            per_update.append(dt / FANOUT_SYMBOLS)
            await converged(ts)

    print(f"\nT-NB-PERF-03 platform: {_platform()}")
    for codec, eps in replay.items():
        print(
            f"T-NB-PERF-03 replay {codec}: {REPLAY_EVENTS} events at {eps:,.0f} events/s "
            f"(cold SQL path, default replay budgets; boundary: {REPLAY_BOUNDARY})"
        )
    print(
        f"T-NB-PERF-03 fan-out {FANOUT_SESSIONS} sessions (10 json + 10 msgpack) x {FANOUT_SYMBOLS} symbols: "
        f"{sum(encoded.values())} encodes for {updates} updates = 1 per update per codec "
        f"({updates * FANOUT_SESSIONS} frames queued); per update median={_ms(_pct(per_update, 0.5))} "
        f"worst round={_ms(max(per_update))} (n={FANOUT_TIMED_ROUNDS} rounds; boundary: {FANOUT_BOUNDARY})"
    )
    for codec, eps in replay.items():
        assert eps > REPLAY_MIN_EPS, f"replay {codec}: {eps:,.0f} events/s"
    # The median of the per-round means: one GC pause inside a single round must not fail the smoke test.
    assert _pct(per_update, 0.5) < FANOUT_PER_UPDATE_LIMIT_S, f"fan-out per update {_ms(_pct(per_update, 0.5))}"
