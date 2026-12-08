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
from qmt_gateway.northbound.rpc import NB_METHODS
from qmt_gateway.northbound.session import NbSession, NbState
from qmt_gateway.transport.tls import TlsClientSettings
from tests.helpers.nb_client import Frame, NbTestClient
from tests.helpers.nb_harness import CREDIT, STOCK, FakeNpipe, NbHarness
from tests.helpers.nb_rpc_kit import AgentScript, assert_error, place
from tests.helpers.pki import PkiMaterial
from tests.helpers.scripted_agent import ScriptedAgent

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


async def test_nb_dos_05_gate_wait_timeout_answers_agent_busy(tmp_path: Path) -> None:
    """T-NB-DOS-05: a request waiting for a permit longer than its method's Agent timeout gets
    ``E_BUSY{reason:"agent_busy"}`` and never reaches the Agent (heavy: ``get_market_data`` 30 s; light:
    ``get_instrument_detail`` 5 s); just before the deadline it is still waiting."""
    nb = {"agent_bound": {"light_concurrency": 1, "heavy_concurrency": 1}, "hb_timeout_ms": 120000}
    async with NbHarness(tmp_path, northbound=nb) as h:
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        rpc = h.hub.rpc
        cli = await h.connect(SID)
        s = _session(h)
        for method, params, cls in (
            ("get_market_data", MD, "heavy"),
            ("get_instrument_detail", {"symbol": SYM}, "light"),
        ):
            agent.hold("get_instrument_detail" if cls == "light" else "get_market_data")
            first = cli.send_rpc(method, params)
            await h.wait_until(lambda: rpc.gates[cls].in_use == 1)
            second = cli.send_rpc(method, params)
            await h.wait_until(lambda: rpc.gates[cls].waiting == 1)
            timeout_ms = rpc.gate_timeout_s(NB_METHODS[method]) * 1000
            assert timeout_ms == {"heavy": 30000, "light": 5000}[cls]
            h.advance(timeout_ms - 1)
            await h.settle(0.02)
            assert rpc.gates[cls].waiting == 1 and not [f for f in cli.received("rpc_resp") if f.id == second]
            h.advance(1)
            (busy,) = await _collect(cli, [second])
            assert_error(busy, E_BUSY, BUSY_AGENT)
            assert agent.calls(method) == 1
            agent.release(method)
            (ok,) = await _collect(cli, [first])
            assert ok.e is None and rpc.gates[cls].in_use == 0
            await _keepalive(h, cli, s)
        assert h.metric("nb_rpc_total{method=get_market_data,code=E_BUSY}") == 1


# ============================================================================================ T-NB-DOS-06


async def test_nb_dos_06_forced_refresh_is_rate_limited(tmp_path: Path) -> None:
    """T-NB-DOS-06: ``get_positions{max_age_ms:0}`` every 10 ms for 3 s while each Agent query takes 50 ms → the Agent
    sees at most one position query per ``min_account_refresh_ms`` (1000 ms); concurrent misses coalesce; same for
    ``get_asset``/``get_debts``."""
    async with NbHarness(tmp_path) as h:
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        cli = await h.connect(SID)
        s = _session(h)
        for method, account, agent_method in (
            ("get_positions", STOCK, "query_positions"),
            ("get_asset", STOCK, "query_account"),
            ("get_debts", CREDIT, "query_account"),
        ):
            h.advance(1500)  # older than min_account_refresh_ms
            await _keepalive(h, cli, s)
            agent.hold(agent_method)
            n0 = agent.calls(agent_method)
            ids: list[int] = []
            held_at: float | None = None
            for step in range(300):
                ids.append(cli.send_rpc(method, {"account_id": account, "max_age_ms": 0}))
                await h.settle(0.001)
                if agent.outstanding() and held_at is None:
                    held_at = h.clock.mono()
                if held_at is not None and h.clock.mono() - held_at >= 0.05:
                    agent.release(agent_method)
                    held_at = None
                h.clock.advance(0.010)
                if step % 50 == 49:
                    await _keepalive(h, cli, s)
            while agent.outstanding() or len(_answered(cli, ids)) < len(ids):
                agent.release(agent_method)
                await asyncio.sleep(0.005)
            frames = await _collect(cli, ids)
            assert all(f.e is None for f in frames), [f.e for f in frames if f.e][:3]
            queries = agent.calls(agent_method) - n0
            assert 1 <= queries <= 4, (method, queries)
            agent.reply(agent_method, _canned(agent_method))


def _canned(method: str) -> Any:
    from tests.helpers.nb_rpc_kit import DEFAULT_REPLIES

    return DEFAULT_REPLIES[method]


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


async def test_nb_dos_08_quote_quota_counts_inflight_reservations(tmp_path: Path) -> None:
    """T-NB-DOS-08: ``max_quote_symbols`` counts subscribed ∪ in-flight reservations: while a 2-symbol subscribe is
    still waiting for the Agent, another 2 new symbols exceed a quota of 3 (``E_FORBIDDEN{reason:"max_quote_symbols"}``,
    no Agent call), a third fits; after completion the quota stays exact and frees up on unsubscribe."""
    async with NbHarness(tmp_path, strategies={SID: {"max_quote_symbols": 3}}) as h:
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        cli = await h.connect(SID)
        agent.hold("subscribe_quote")
        first = cli.send_rpc("subscribe_quotes", {"symbols": ["600000.SH", "600001.SH"]})
        await h.wait_until(lambda: agent.outstanding() == 1)
        n0 = agent.calls("subscribe_quote")
        over = await cli.rpc("subscribe_quotes", {"symbols": ["600002.SH", "600003.SH"]})
        assert_error(over, "E_FORBIDDEN", {"reason": "max_quote_symbols"})
        again = cli.send_rpc("subscribe_quotes", {"symbols": ["600000.sh"]})  # already reserved: no new unit
        third = cli.send_rpc("subscribe_quotes", {"symbols": ["600002.SH"]})  # 2 reserved + 1 = quota
        await h.settle(0.02)
        assert agent.calls("subscribe_quote") == n0 and not _answered(cli, [again, third])
        while agent.outstanding() or len(_answered(cli, [first, again, third])) < 3:
            agent.release("subscribe_quote")
            await asyncio.sleep(0.005)
        f1, f2, f3 = await _collect(cli, [first, again, third])
        assert f1.e is None and sorted(f1.p["subscribed"]) == ["600000.SH", "600001.SH"]
        assert f2.e is None and f2.p["subscribed"] == ["600000.SH"]
        assert f3.e is None and f3.p["subscribed"] == ["600002.SH"]
        agent.reply("subscribe_quote", {"aseq_at": 0})
        assert_error(
            await cli.rpc("subscribe_quotes", {"symbols": ["600003.SH"]}),
            "E_FORBIDDEN",
            {"reason": "max_quote_symbols"},
        )
        assert (await cli.rpc("unsubscribe_quotes", {"symbols": ["600001.SH"]})).e is None
        assert (await cli.rpc("subscribe_quotes", {"symbols": ["600003.SH"]})).e is None


def _answered(cli: NbTestClient, ids: list[int]) -> list[Frame]:
    return [f for f in cli.received("rpc_resp") if f.id in ids]


# ============================================================================================ T-NB-DOS-09


async def test_nb_dos_09_other_sessions_unaffected(tmp_path: Path) -> None:
    """T-NB-DOS-09: one session flooding (tokens exhausted, in-flight full, finally closed for ``busy_replies``)
    never delays or limits another session's requests, events or heartbeats."""
    session = {"rpc_rate_per_s": 5, "rpc_burst": 30, "max_inflight_rpcs": 4}
    async with NbHarness(tmp_path, strategies={SID: {}, OTHER: {}}, northbound={"session": session}) as h:
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        noisy = await h.connect(SID)
        calm = await h.connect(OTHER)
        agent.hold("get_market_data")
        slow = [noisy.send_rpc("get_market_data", MD) for _ in range(4)]
        await h.wait_until(lambda: _session(h).limits.inflight == 4)
        flood = [noisy.send_rpc("get_account_status") for _ in range(26)]
        await _collect(noisy, flood)
        for i in range(10):
            f = await calm.rpc("get_account_status" if i % 2 else "sys.ping")
            assert f.e is None
        f = await place(calm, "calm-1")
        assert f.e is None and any(fr.t == "ack" for fr in calm.frames)
        more = [noisy.send_rpc("get_account_status") for _ in range(40)]
        await noisy.wait_closed()
        assert h.metric("nb_flood_close_total{kind=busy_replies}") == 1 and SID not in h.hub.active
        del more, slow
        h.advance(1000)
        await calm.recv_until("hb")
        assert (await calm.rpc("get_account_status")).e is None and OTHER in h.hub.active
        agent.release("get_market_data")


# ============================================================================================ T-NB-DOS-10


async def test_nb_dos_10_unknown_message_flood_closes(tmp_path: Path) -> None:
    """T-NB-DOS-10: 1000 frames of an unknown ``t`` within one second → the non-RPC bucket (100/s, burst 200) runs
    dry and the session is closed as ``flood`` (no ``bye``), counted once; a sustained 100/s stays open."""
    async with NbHarness(tmp_path, strategies={SID: {}, OTHER: {}}) as h:
        ok = await h.connect(OTHER)
        s_ok = _session(h, OTHER)
        for _ in range(3):
            for _ in range(100):
                ok.send_env("zz_custom", p={})
            await h.wait_until(lambda: h.metric("nb_unknown_msg_total") % 100 == 0 and s_ok.last_rx_mono > 0)
            await h.settle(0.02)
            h.advance(1000)
        assert s_ok.is_active and not ok.closed
        base = h.metric("nb_unknown_msg_total")
        cli = await h.connect(SID)
        s = _session(h)
        for _ in range(1000):
            cli.send_env("zz_custom", p={})
        await cli.wait_closed()
        assert s.state is NbState.CLOSED and s.close_reason == "flood" and not cli.received("bye")
        assert h.metric("nb_flood_close_total{kind=misc_frames}") == 1
        assert h.metric("nb_unknown_msg_total") - base == 201
        assert s_ok.is_active


# ============================================================================================ T-NB-DOS-11


async def test_nb_dos_11_busy_reply_flood_closes_reading_client(tmp_path: Path) -> None:
    """T-NB-DOS-11: a client that keeps flooding while reading every answer is closed as ``flood`` once the
    ``E_BUSY`` replies within one second exceed ``rpc_burst``; up to that point every request was answered."""
    session = {"rpc_rate_per_s": 10, "rpc_burst": 20}
    async with NbHarness(tmp_path, northbound={"session": session}) as h:
        cli = await h.connect(SID)
        s = _session(h)
        answered = await _collect(cli, [cli.send_rpc("get_account_status") for _ in range(20)])
        assert all(f.e is None for f in answered)
        busy = await _collect(cli, [cli.send_rpc("get_account_status") for _ in range(20)])
        assert _busy(busy, "rate") == 20 and s.is_active
        h.advance(1000)  # +10 tokens, +20 busy replies
        frames = await _collect(cli, [cli.send_rpc("get_account_status") for _ in range(30)])
        assert sum(f.e is None for f in frames) == 10 and _busy(frames, "rate") == 20
        cli.send_rpc("get_account_status")
        await cli.wait_closed()
        assert s.close_reason == "flood" and not cli.received("bye")
        assert h.metric("nb_flood_close_total{kind=busy_replies}") == 1


# ============================================================================================ T-NB-DOS-12

GATED_AGENT_METHODS = frozenset(
    {"get_market_data", "get_instrument_detail", "query_account", "subscribe_quote", "get_full_tick", "get_etf_info"}
)


async def test_nb_dos_12_permit_held_until_agent_request_ends(tmp_path: Path) -> None:
    """T-NB-DOS-12: a client-side timeout or even a closed session does not free the ``heavy`` permit while the
    Agent request runs (released when the Agent answers); under mixed load from three sessions the northbound
    requests outstanding on the Agent link never exceed ``light + heavy + 1`` (prefill) and trading still flows."""
    nb = {"agent_bound": {"light_concurrency": 2, "heavy_concurrency": 1}, "min_account_refresh_ms": 0}
    strategies = {SID: {}, OTHER: {}, "gamma": {}}
    async with NbHarness(tmp_path, strategies=strategies, northbound=nb) as h:
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        gates, rpc = h.hub.rpc.gates, h.hub.rpc
        cli = await h.connect(SID)
        agent.hold("get_market_data")
        try:
            await cli.rpc("get_market_data", MD, timeout=0.05)
            raise AssertionError("the held request must not complete")
        except TimeoutError:
            pass
        assert gates["heavy"].in_use == 1 and rpc.southbound_inflight == 1
        cli.close()
        await h.wait_until(lambda: SID not in h.hub.active)
        await h.settle(0.02)
        assert gates["heavy"].in_use == 1 and rpc.southbound_inflight == 1 and agent.outstanding() == 1
        agent.release("get_market_data")
        await h.wait_until(lambda: gates["heavy"].in_use == 0 and rpc.southbound_inflight == 0)
        # The quote source really prefills (get_full_tick capability): many concurrent subscribes still never put
        # more than one prefill get_full_tick in flight on top of the light/heavy gates.
        link = h.svc._app.agents.current_link("htsc-01")
        assert link is not None
        link.caps = [*link.caps, "get_full_tick"]
        # mixed load: everything the Agent receives is held, then answered in rounds
        for m in GATED_AGENT_METHODS:
            agent.hold(m)
        agent.watch(GATED_AGENT_METHODS)
        tick_peak = [0]
        hold_tick = agent.agent.handlers["get_full_tick"]

        def _tick(a: ScriptedAgent, rid: int, p: dict[str, Any]) -> None:
            hold_tick(a, rid, p)
            tick_peak[0] = max(tick_peak[0], agent.outstanding(frozenset({"get_full_tick"})))

        agent.agent.handlers["get_full_tick"] = _tick
        clients = [await h.connect(sid, client_instance_id=f"inst-dos12-{i:03d}") for i, sid in enumerate(strategies)]
        ids: dict[NbTestClient, list[int]] = {c: [] for c in clients}
        for i, c in enumerate(clients):
            for j in range(4):
                ids[c].append(c.send_rpc("get_market_data", {**MD, "count": j + 1}))
                ids[c].append(c.send_rpc("get_instrument_detail", {"symbol": f"60{i}00{j}.SH"}))
                ids[c].append(c.send_rpc("get_asset", {"account_id": STOCK, "max_age_ms": 0}))
                ids[c].append(c.send_rpc("get_etf_info", {"symbol": f"51{i}00{j}.SH"}))
                ids[c].append(c.send_rpc("subscribe_quotes", {"symbols": [f"00{i}{j}01.SZ", f"00{i}{j}02.SZ"]}))
        await h.settle(0.05)
        bound = 2 + 1 + 1
        f = await place(clients[0], "dos-12")
        assert f.e is None
        cancel = {"account_id": STOCK, "order_uid": f.p["order"]["order_uid"]}
        assert (await clients[0].rpc("cancel_order", cancel)).e is None
        rounds = 0
        others = sorted(GATED_AGENT_METHODS - {"get_full_tick"})
        while any(len(_answered(c, v)) < len(v) for c, v in ids.items()):
            assert agent.max_outstanding <= bound, agent.max_outstanding
            for m in others:
                agent.release(m, n=1)
            await asyncio.sleep(0.01)
            rounds += 1
            assert rounds < 500
        # every subscribe returned while the first prefill is still held: the others only queued behind it
        assert tick_peak[0] == 1 and agent.outstanding(frozenset({"get_full_tick"})) == 1
        # One more subscribe answered while that prefill is in flight: its symbol must wait for a second batch, however
        # the earlier subscribes were batched (all of them may have made it into the first get_full_tick).
        late = clients[0].send_rpc("subscribe_quotes", {"symbols": ["300750.SZ"]})
        ids[clients[0]].append(late)
        while not _answered(clients[0], [late]):
            assert agent.max_outstanding <= bound, agent.max_outstanding
            agent.release("subscribe_quote", n=1)
            await asyncio.sleep(0.01)
            rounds += 1
            assert rounds < 500
        assert agent.calls("get_full_tick") == 1 and agent.outstanding(frozenset({"get_full_tick"})) == 1
        agent.release("get_full_tick", n=1)
        await h.wait_until(lambda: agent.calls("get_full_tick") >= 2)
        while agent.outstanding():
            assert agent.max_outstanding <= bound and tick_peak[0] <= 1, (agent.max_outstanding, tick_peak[0])
            for m in sorted(GATED_AGENT_METHODS):
                agent.release(m, n=1)
            await asyncio.sleep(0.01)
            rounds += 1
            assert rounds < 500
        assert agent.max_outstanding <= bound
        assert agent.max_outstanding >= 3  # the gates were really saturated
        assert agent.calls("get_full_tick") >= 2 and tick_peak[0] == 1  # prefill really ran, one at a time
        for c, v in ids.items():
            assert all(fr.e is None for fr in await _collect(c, v)), c

        # A gated call whose hub task is cancelled before its first step (stop right after the permit was taken)
        # still returns the permit: it is bound to the task's done callback, not to a coroutine ``finally``.
        sess = h.hub.active[SID]
        heavy = gates["heavy"]
        ran: list[int] = []

        async def fn() -> dict[str, Any]:
            ran.append(1)
            return {}

        outer = asyncio.ensure_future(rpc.call_southbound(sess, NB_METHODS["get_market_data"], fn))
        await asyncio.sleep(0)  # the permit is taken and the hub task created, but it has not run yet
        assert heavy.in_use == 1 and rpc.southbound_inflight == 1 and ran == []
        assert len(rpc.cancel_background()) == 1
        try:
            await outer
            raise AssertionError("the cancelled call must not complete")
        except asyncio.CancelledError:
            pass
        assert ran == [] and heavy.in_use == 0 and rpc.southbound_inflight == 0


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
