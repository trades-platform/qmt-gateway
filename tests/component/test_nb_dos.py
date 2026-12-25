"""Northbound session limits and southbound protection (tasks §15.3, design D16).

T-NB-DOS-01 .. T-NB-DOS-13. FakeClock stands still unless a test advances it, so token buckets refill only when a
test says so; Agent requests are held/answered through ``AgentScript``. T-NB-DOS-13 is a real-time mixed-pressure
scenario (remote slow connections, heavy gate saturation, quote flood) bounded to a few seconds.
"""

from __future__ import annotations

import asyncio
import sys
import time
from pathlib import Path
from typing import Any

from qmt_gateway.constants import E_BUSY
from qmt_gateway.domain.models import QuoteSnapshot
from qmt_gateway.northbound.session import NbSession
from qmt_gateway.transport.tls import TlsClientSettings
from tests.helpers.nb_client import Frame, NbTestClient
from tests.helpers.nb_harness import CREDIT, STOCK, FakeNpipe, NbHarness
from tests.helpers.nb_rpc_kit import AgentScript, assert_error, place
from tests.helpers.pki import PkiMaterial

SID = "alpha1"
OTHER = "beta"
SYM = "600000.SH"
MD = {"symbols": [SYM], "period": "1d", "count": 10}
BUSY_RATE = {"reason": "rate"}
BUSY_INFLIGHT = {"reason": "inflight"}
BUSY_AGENT = {"reason": "agent_busy"}


def _busy(frames: list[Frame], reason: str) -> int:
    return sum(1 for f in frames if f.e is not None and f.e.get("data") == {"reason": reason})


async def _collect(cli: NbTestClient, ids: list[int], timeout: float = 5.0) -> list[Frame]:
    """Wait for the ``rpc_resp`` of every id (any order); returns them in ``ids`` order."""
    want = set(ids)

    def got() -> dict[int, Frame]:
        return {f.id: f for f in cli.received("rpc_resp") if f.id in want}  # type: ignore[misc]

    deadline = time.perf_counter() + timeout
    while len(got()) < len(want):
        if time.perf_counter() > deadline:
            raise AssertionError(f"{len(want) - len(got())} responses missing")
        await asyncio.sleep(0.005)
    by_id = got()
    return [by_id[i] for i in ids]


def _session(h: NbHarness, sid: str = SID) -> NbSession:
    s = h.session_of(sid)
    assert s is not None
    return s


async def _keepalive(h: NbHarness, cli: NbTestClient, s: NbSession) -> None:
    cli.send_hb()
    await h.wait_until(lambda: s.last_rx_mono == h.clock.mono())


# ============================================================================================ T-NB-DOS-01


async def test_nb_dos_01_flood_rejects_only_the_excess(tmp_path: Path) -> None:
    """T-NB-DOS-01: ``rpc_burst + 100`` ``get_account_status`` in one burst (no refill) → exactly the 100 requests
    beyond the tokens get ``E_BUSY{rate}``; the session stays open, a second session is unaffected and tokens refill
    at ``rpc_rate_per_s``."""
    async with NbHarness(tmp_path, strategies={SID: {}, OTHER: {}}) as h:
        cli = await h.connect(SID)
        other = await h.connect(OTHER)
        burst = h.cfg.northbound.session.rpc_burst  # type: ignore[union-attr]
        ids = [cli.send_rpc("get_account_status") for _ in range(burst + 100)]
        frames = await _collect(cli, ids)
        ok = [f for f in frames if f.e is None]
        assert len(ok) == burst and _busy(frames, "rate") == 100
        assert all(f.e is None for f in frames[:burst])
        for f in frames[burst:]:
            assert_error(f, E_BUSY, BUSY_RATE)
        assert (await other.rpc("get_account_status")).e is None
        s = _session(h)
        assert s.is_active and not cli.closed
        h.advance(1000)  # +rpc_rate_per_s tokens
        rate = int(h.cfg.northbound.session.rpc_rate_per_s)  # type: ignore[union-attr]
        ids = [cli.send_rpc("get_account_status") for _ in range(rate + 1)]
        frames = await _collect(cli, ids)
        assert sum(f.e is None for f in frames) == rate and _busy(frames, "rate") == 1
        assert h.metric("nb_flood_close_total{kind=busy_replies}") == 0


# ============================================================================================ T-NB-DOS-02


async def test_nb_dos_02_inflight_cap_keeps_reading_hb_and_cancel(tmp_path: Path) -> None:
    """T-NB-DOS-02: 64 slow ``get_market_data`` in flight → ``hb`` is still read (liveness refreshed),
    ``cancel_order`` is executed and answered, the 65th query gets ``E_BUSY{inflight}`` at once; the hub never pauses
    reading; all 64 queries complete once the Agent answers."""
    async with NbHarness(tmp_path) as h:
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        cli = await h.connect(SID)
        s = _session(h)
        pauses: list[int] = []
        orig_pause = s.peer.pause_reading

        def spy() -> None:
            pauses.append(1)
            orig_pause()

        s.peer.pause_reading = spy  # type: ignore[method-assign]
        uid = (await place(cli, "dos-02")).p["order"]["order_uid"]
        agent.hold("get_market_data")
        cap = h.cfg.northbound.session.max_inflight_rpcs  # type: ignore[union-attr]
        ids = [cli.send_rpc("get_market_data", MD) for _ in range(cap)]
        await h.wait_until(lambda: s.limits.inflight == cap)
        h.clock.advance(2.0)
        await _keepalive(h, cli, s)
        f = await cli.rpc("cancel_order", {"account_id": STOCK, "order_uid": uid})
        assert f.e is None and f.p["order"]["order_uid"] == uid
        assert_error(await cli.rpc("get_market_data", MD), E_BUSY, BUSY_INFLIGHT)
        assert (await cli.rpc("sys.ping")).e is None
        assert not pauses and s.is_active
        while agent.calls("get_market_data") < cap or agent.outstanding():
            agent.release("get_market_data")
            await asyncio.sleep(0.005)
        frames = await _collect(cli, ids)
        assert all(fr.e is None for fr in frames) and s.limits.inflight == 0


# ============================================================================================ T-NB-DOS-03


async def test_nb_dos_03_priority_lane_has_own_tokens_and_inflight(tmp_path: Path) -> None:
    """T-NB-DOS-03: ``sys.ping``/``cancel_order``/``cancel_all`` are neither limited by the normal bucket nor by the
    normal in-flight cap; they have their own ``priority_burst`` tokens and ``max_inflight_priority_rpcs`` — and an
    exhausted priority lane does not affect normal methods."""
    session = {
        "rpc_rate_per_s": 1,
        "rpc_burst": 20,
        "priority_rate_per_s": 1,
        "priority_burst": 6,
        "max_inflight_rpcs": 2,
        "max_inflight_priority_rpcs": 2,
    }
    async with NbHarness(tmp_path, northbound={"session": session, "hb_timeout_ms": 120000}) as h:
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        cli = await h.connect(SID)
        # normal tokens exhausted -> priority methods still served
        frames = await _collect(cli, [cli.send_rpc("get_account_status") for _ in range(21)])
        assert _busy(frames, "rate") == 1
        assert (await cli.rpc("sys.ping")).e is None
        assert (await cli.rpc("cancel_all", {})).e is None
        # normal in-flight full -> priority methods still served
        h.advance(5000)
        agent.hold("get_market_data")
        slow = [cli.send_rpc("get_market_data", MD) for _ in range(2)]
        s = _session(h)
        await h.wait_until(lambda: s.limits.inflight == 2)
        assert_error(await cli.rpc("get_order", {"order_uid": 1}), E_BUSY, BUSY_INFLIGHT)
        assert (await cli.rpc("sys.ping")).e is None
        # priority in-flight cap: two cancel_all calls held inside the facade
        gate = asyncio.Event()
        orig = h.svc.cancel_all

        async def slow_cancel_all(ctx: Any, **kw: Any) -> Any:
            await gate.wait()
            return await orig(ctx, **kw)

        h.svc.cancel_all = slow_cancel_all  # type: ignore[method-assign]
        held = [cli.send_rpc("cancel_all", {}) for _ in range(2)]
        await h.wait_until(lambda: s.limits.inflight_priority == 2)
        assert_error(await cli.rpc("sys.ping"), E_BUSY, BUSY_INFLIGHT)
        agent.release("get_market_data")
        await _collect(cli, slow)
        assert (await cli.rpc("get_account_status")).e is None  # normal lane unaffected by the priority cap
        gate.set()
        assert all(f.e is None for f in await _collect(cli, held))
        h.svc.cancel_all = orig  # type: ignore[method-assign]
        # priority tokens exhausted -> E_BUSY{rate} on the priority lane only
        h.advance(10_000)
        frames = await _collect(cli, [cli.send_rpc("sys.ping") for _ in range(7)])
        assert _busy(frames, "rate") == 1 and sum(f.e is None for f in frames) == 6
        assert_error(await cli.rpc("cancel_order", {"account_id": STOCK, "order_uid": 1}), E_BUSY, BUSY_RATE)
        assert (await cli.rpc("get_account_status")).e is None
        assert s.is_active


# ============================================================================================ T-NB-DOS-04


async def test_nb_dos_04_light_and_heavy_gate_limits(tmp_path: Path) -> None:
    """T-NB-DOS-04: at most ``heavy_concurrency`` heavy and ``light_concurrency`` light requests reach the Agent;
    a saturated heavy gate does not delay a cache-missing ``get_asset`` (light) and neither gate delays trading; waits
    are served FIFO as permits come back."""
    nb = {"agent_bound": {"light_concurrency": 2, "heavy_concurrency": 1}, "min_account_refresh_ms": 0}
    async with NbHarness(tmp_path, northbound=nb) as h:
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        gates = h.hub.rpc.gates
        cli = await h.connect(SID)
        agent.hold("get_market_data")
        heavy = [cli.send_rpc("get_market_data", {**MD, "count": i + 1}) for i in range(3)]
        await h.wait_until(lambda: agent.outstanding() == 1 and gates["heavy"].waiting == 2)
        n0 = agent.calls("query_account")
        h.clock.advance(0.002)  # the cached asset is now older than max_age_ms=0: a real miss
        f = await cli.rpc("get_asset", {"account_id": STOCK, "max_age_ms": 0}, timeout=1.0)
        assert f.e is None and agent.calls("query_account") == n0 + 1
        agent.hold("get_instrument_detail")
        light = [cli.send_rpc("get_instrument_detail", {"symbol": f"60000{i}.SH"}) for i in range(3)]
        await h.wait_until(lambda: agent.outstanding(frozenset({"get_instrument_detail"})) == 2)
        await h.settle(0.02)
        assert agent.calls("get_instrument_detail") == 2 and gates["light"].waiting == 1
        assert agent.calls("get_market_data") == 1
        assert (gates["light"].in_use, gates["heavy"].in_use) == (2, 1)
        # trading never waits for a gate
        f = await place(cli, "dos-04")
        assert f.e is None
        assert (await cli.rpc("cancel_order", {"account_id": STOCK, "order_uid": f.p["order"]["order_uid"]})).e is None
        # FIFO hand-over
        agent.release("get_instrument_detail", n=1)
        await h.wait_until(lambda: agent.calls("get_instrument_detail") == 3)
        assert agent.params("get_instrument_detail")[2]["symbol"] == "600002.SH"
        for count in (1, 2, 3):
            await h.wait_until(lambda: agent.outstanding(frozenset({"get_market_data"})) == 1)
            assert agent.held["get_market_data"][0][1]["count"] == count
            agent.release("get_market_data")
        agent.release("get_instrument_detail")
        frames = await _collect(cli, heavy + light)
        assert all(fr.e is None for fr in frames)
        assert gates["light"].peak == 2 and gates["heavy"].peak == 1
        assert (gates["light"].in_use, gates["heavy"].in_use) == (0, 0)


# ============================================================================================ T-NB-DOS-05


# ============================================================================================ T-NB-DOS-06


# ============================================================================================ T-NB-DOS-07


async def test_nb_dos_07_cache_hits_take_no_permit(tmp_path: Path) -> None:
    """T-NB-DOS-07: with the only ``light`` permit held by a stuck Agent request, cache hits still answer at once:
    fresh ``get_asset``/``get_positions``/``get_debts``, a cached ``get_etf_info`` and ``get_snapshot`` without
    fallback; a cache miss waits."""
    nb = {"agent_bound": {"light_concurrency": 1, "heavy_concurrency": 1}}
    async with NbHarness(tmp_path, northbound=nb) as h:
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        light = h.hub.rpc.gates["light"]
        cli = await h.connect(SID)
        warm = [
            ("get_asset", {"account_id": STOCK}),
            ("get_positions", {"account_id": STOCK}),
            ("get_debts", {"account_id": CREDIT}),
            ("get_debts", {"account_id": STOCK}),
            ("get_etf_info", {"symbol": "510300.SH"}),
        ]
        for m, p in warm:
            assert (await cli.rpc(m, p)).e is None
        peak = light.peak
        agent.hold("get_instrument_detail")
        stuck = cli.send_rpc("get_instrument_detail", {"symbol": SYM})
        # The permit is taken before the request reaches the Agent: count only once the Agent holds it.
        await h.wait_until(lambda: light.in_use == 1 and agent.outstanding() == 1)
        calls0 = len(agent.agent.rpc_reqs)
        for m, p in [*warm, ("get_snapshot", {"symbols": [SYM]})]:
            f = await cli.rpc(
                m, {**p, "max_age_ms": 0} if m.startswith("get_") and "account_id" in p else p, timeout=1.0
            )
            assert f.e is None, (m, f.e)
        assert len(agent.agent.rpc_reqs) == calls0 and light.in_use == 1 and light.waiting == 0
        assert light.peak == max(peak, 1)
        h.advance(1500)  # now the account cache is older than min_account_refresh_ms: a miss waits for the permit
        miss = cli.send_rpc("get_asset", {"account_id": STOCK, "max_age_ms": 0})
        await h.wait_until(lambda: light.waiting == 1)
        agent.release("get_instrument_detail")
        assert all(f.e is None for f in await _collect(cli, [stuck, miss]))


# ============================================================================================ T-NB-DOS-08


# ============================================================================================ T-NB-DOS-09


# ============================================================================================ T-NB-DOS-10


# ============================================================================================ T-NB-DOS-11


# ============================================================================================ T-NB-DOS-12

GATED_AGENT_METHODS = frozenset(
    {"get_market_data", "get_instrument_detail", "query_account", "subscribe_quote", "get_full_tick", "get_etf_info"}
)


# ============================================================================================ T-NB-DOS-13


def _quote(sym: str, n: int) -> QuoteSnapshot:
    return QuoteSnapshot(
        symbol=sym,
        level="LEVEL_1",
        exch_ts_ms=1_765_000_000_000 + n,
        recv_us=1_765_000_000_000_000 + n,
        last_e4=100_000 + n % 1000,
        bid_px_e4=[99_900],
        bid_vol=[100],
        ask_px_e4=[100_100],
        ask_vol=[100],
        stale=False,
    )


async def test_nb_dos_13_local_strategy_survives_mixed_pressure(tmp_path: Path, pki: PkiMaterial) -> None:
    """T-NB-DOS-13: with 32 slow connections filling the ``remote`` pool (TLS done, never a ``hello``), two sessions
    holding the ``heavy`` gate with queued queries and 20 sessions × 300 symbols under a continuous quote flood, a
    local ``unix`` strategy that loses its connection reconnects within 2 s and its ``cancel_order`` is answered within
    500 ms (real time; 300-row quote pushes every ~5 ms are injected at the hub's single ``QuoteSink``). ``unix://`` is
    POSIX-only: on Windows the local strategy uses npipe (fake NPFS)."""
    fake = FakeNpipe() if sys.platform == "win32" else None
    local_url = "npipe://./pipe/qgw-nb-dos13" if fake is not None else f"unix://{(tmp_path / 'nb.sock').as_posix()}"
    tls = {"cert_file": str(pki.server_a_cert), "key_file": str(pki.server_a_key)}
    listeners = [
        {"url": local_url},
        {"url": "tcp://127.0.0.1:0"},
        {"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": tls},
    ]
    strategies: dict[str, dict[str, Any]] = {f"q{i:02d}": {"max_quote_symbols": 300} for i in range(20)}
    strategies.update({SID: {}, "heavy1": {}, "heavy2": {}})
    nb = {
        "limits": {
            "local": {"max_total_connections": 128, "max_preauth_connections": 32, "max_connections_per_source": 64},
            "remote": {"max_preauth_connections": 32, "max_connections_per_source": 64, "max_preauth_per_listener": 32},
        },
        "auth_fail_ban": {"max_failures": 1000},
    }
    async with NbHarness(
        tmp_path,
        listeners=listeners,
        strategies=strategies,
        northbound=nb,
        server_factory=fake.server_factory if fake is not None else None,
    ) as h:
        ipc_url = h.url(0)
        local_tf = None if fake is None else (lambda c: fake.client(ipc_url, c))
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        agent.hold("get_market_data")
        client_tls = TlsClientSettings(ca_file=str(pki.ca_cert))
        slow = [h.client(2, tls=client_tls) for _ in range(32)]
        await asyncio.gather(*(c.connect(10.0) for c in slow))
        assert h.metrics()["nb_preauth_active{pool=remote}"] == 32
        extra = h.client(2, tls=client_tls)  # the remote pool is full
        try:
            await extra.connect(2.0)
            raise AssertionError("a 33rd pre-auth connection must be refused")
        except (ConnectionError, OSError, TimeoutError, asyncio.TimeoutError):
            pass
        heavy = [await h.connect(sid, listener=1) for sid in ("heavy1", "heavy2")]
        for c in heavy:
            for j in range(3):
                c.send_rpc("get_market_data", {**MD, "count": j + 1})
        await h.wait_until(lambda: h.hub.rpc.gates["heavy"].in_use == 2 and h.hub.rpc.gates["heavy"].waiting == 4)
        syms = [f"{600000 + k:06d}.SH" for k in range(300)]
        quote_clients = [await h.connect(f"q{i:02d}", listener=1) for i in range(20)]
        subs = await asyncio.gather(
            *(c.rpc("subscribe_quotes", {"symbols": syms}, timeout=10.0) for c in quote_clients)
        )
        assert all(f.e is None and len(f.p["subscribed"]) == 300 for f in subs)
        local = await h.connect(SID, listener=0, transport_factory=local_tf)
        uid = (await place(local, "dos-13")).p["order"]["order_uid"]
        stop = asyncio.Event()
        pushed = [0]

        async def flood() -> None:
            n = 0
            while not stop.is_set():
                for sym in syms:
                    h.hub.fanout.on_quote(_quote(sym, n))
                pushed[0] += len(syms)
                n += 1
                await asyncio.sleep(0.005)  # one 300-row Agent push every few ms (~10^5 quote rows/s offered)

        task = asyncio.ensure_future(flood())
        try:
            await asyncio.sleep(0.2)
            local.close()
            await h.wait_until(lambda: SID not in h.hub.active, timeout=2.0)
            t0 = time.perf_counter()
            local2 = await h.connect(SID, listener=0, transport_factory=local_tf, client_instance_id="inst-local-0002")
            reconnect_s = time.perf_counter() - t0
            t1 = time.perf_counter()
            f = await local2.rpc("cancel_order", {"account_id": STOCK, "order_uid": uid}, timeout=2.0)
            cancel_s = time.perf_counter() - t1
        finally:
            stop.set()
            await task
        assert reconnect_s < 2.0, reconnect_s
        assert f.e is None and f.p["order"]["order_uid"] == uid and cancel_s < 0.5, cancel_s
        assert pushed[0] >= 3000 and h.metric("nb_quotes_sent_total") > 0
        assert h.hub.rpc.gates["heavy"].in_use == 2 and all(not c.closed for c in slow)
        agent.release("get_market_data")
