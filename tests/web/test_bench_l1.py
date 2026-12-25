"""BenchManager l1_subscribe_300 lifecycle: validation, quote-source guard, setup/measure/teardown metrics.

GatewayService is replaced by a service-level stub (no QMT backend); constituents are fixture inputs.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest

pytestmark = [pytest.mark.web]
pytest.importorskip("fastapi")

from qmt_gateway.clock import FakeClock  # noqa: E402
from qmt_gateway.config import QuotesConfig  # noqa: E402
from qmt_gateway.core.alerts import AlertSink  # noqa: E402
from qmt_gateway.core.quotes import (  # noqa: E402
    QuoteHub,
    ReleaseResult,
    SnapshotEntry,
    SubscribeResult,
    decode_quote_row_v1,
)
from qmt_gateway.domain.models import QuoteSnapshot  # noqa: E402
from qmt_gateway.errors import GatewayError  # noqa: E402
from qmt_gateway.web.bench import (  # noqa: E402
    L1_SECTOR_RPC_TIMEOUT_S,
    L1_SUB_TARGET,
    BenchManager,
    select_sector_symbols,
    validate_l1_params,
)
from qmt_gateway.web.views import BenchStartReq, BenchView  # noqa: E402
from tests.web.conftest import wait_until  # noqa: E402
from qmt_gateway.web.bench import compute_stats  # noqa: E402

_HB = SimpleNamespace(
    aseq_head=1,
    retx_len=0,
    retx_overflow=False,
    disp_q=0,
    disp_busy_ms=0,
    gil_lag_p99_ms=0.5,
    last_cb_us=1,
    mode="resident",
    degraded=False,
)
_BASE_TS_MS = 1_764_639_000_000


def _snap(sym: str, ts_ms: int) -> QuoteSnapshot:
    row: list[Any] = [sym, ts_ms, 10.5, 10.4, 10.6, 10.3, 10.45, 100, 1050.0, [10.49], [1], [10.5], [1], 0]
    snap = decode_quote_row_v1(row, 1)
    assert snap is not None
    return snap


class _L1Svc:
    """GatewayService stand-in recording the calls BenchManager makes for l1_subscribe_300."""

    def __init__(self, sector_symbols: list[Any], *, preexisting: frozenset[str] = frozenset()) -> None:
        self.sector_symbols = sector_symbols
        self.preexisting = preexisting
        self.source: str | None = "a1"
        self.calls: list[tuple[Any, ...]] = []
        self.sinks: list[tuple[Any, bool]] = []
        self.lvc: dict[str, QuoteSnapshot] = {}
        self.now = 1_000_000
        self.push_ts_ms = _BASE_TS_MS
        self.full_tick_block: asyncio.Event | None = None
        self.subscribe_error: GatewayError | None = None
        self.release_delay_s = 0.0
        self.release_deferred = False
        self.on_full_tick: Any = None
        self.caps: frozenset[str] = frozenset({"get_full_tick"})
        self.failed: dict[str, str] = {}

    def now_us(self) -> int:
        self.now += 100
        return self.now

    def agents_status(self) -> list[Any]:
        aids = ("a1", "a2", "a3")
        return [SimpleNamespace(agent_id=a, last_hb=_HB, last_hb_us=10**15) for a in aids]

    def accounts_overview(self, _ctx: Any) -> list[Any]:
        return []

    def agent_caps(self, _ctx: Any, agent_id: str | None = None) -> list[str]:
        assert agent_id == "a1"
        return sorted(self.caps)

    def quote_source_status(self) -> Any:
        return SimpleNamespace(active_agent_id=self.source, source_agents=["a1", "a2"], sub_mode="per_symbol")

    def _push(self, snap: QuoteSnapshot) -> None:
        for sink, _push_only in list(self.sinks):
            sink.on_quote(snap)

    async def diag_rpc(self, _ctx: Any, method: str, **kw: Any) -> Any:
        await asyncio.sleep(0)  # behave like a real RPC: yield to the loop
        self.calls.append(("diag", method, kw.get("agent_id"), kw.get("params"), kw.get("timeout_s")))
        if method == "get_sector_stocks":
            return SimpleNamespace(payload={"sector": kw["params"]["sector"], "symbols": list(self.sector_symbols)})
        if method == "get_full_tick":
            if self.on_full_tick is not None:
                self.on_full_tick()
            if self.full_tick_block is not None:
                await self.full_tick_block.wait()
            # Each round: one advancing push, one unchanged re-push, one push for a foreign symbol
            self.push_ts_ms += 3000
            self._push(_snap("600000.SH", self.push_ts_ms))
            self._push(_snap("000001.SZ", _BASE_TS_MS))
            self._push(_snap("999999.SH", self.push_ts_ms))
            return SimpleNamespace(payload={"f": 1, "rows": [], "missing": []})
        raise AssertionError(f"unexpected diag_rpc {method}")

    def attach_quote_sink(self, _ctx: Any, sink: Any, *, push_only: bool = False) -> None:
        self.sinks.append((sink, push_only))

    def detach_quote_sink(self, sink: Any) -> None:
        self.calls.append(("detach",))
        self.sinks = [(s, p) for s, p in self.sinks if s is not sink]

    async def subscribe_quotes(self, ctx: Any, symbols: list[str], *, prefill: bool = True) -> SubscribeResult:
        self.calls.append(("subscribe", ctx.caller_id, list(symbols), prefill))
        if self.subscribe_error is not None:
            raise self.subscribe_error
        # A pre-arm push must never be counted
        self._push(_snap("600000.SH", _BASE_TS_MS + 1))
        return SubscribeResult(
            subscribed=list(symbols),
            source_agent_id=self.source,
            newly_subscribed=[s for s in symbols if s not in self.preexisting],
            failed={s: c for s, c in self.failed.items() if s in symbols},
        )

    async def fetch_ticks(self, ctx: Any, symbols: list[str]) -> dict[str, QuoteSnapshot]:
        self.calls.append(("fetch_ticks", ctx.caller_id, list(symbols)))
        for s in symbols:
            self.lvc[s] = _snap(s, _BASE_TS_MS)
        return dict(self.lvc)

    async def get_snapshot(self, _ctx: Any, symbols: list[str], fallback: bool = False) -> dict[str, SnapshotEntry]:
        assert fallback is False
        return {s: SnapshotEntry(quote=self.lvc.get(s), age_ms=0, stale=s not in self.lvc) for s in symbols}

    async def release_quotes_now(self, ctx: Any, symbols: list[str]) -> ReleaseResult:
        self.calls.append(("release_now", ctx.caller_id, list(symbols)))
        if self.release_delay_s:
            await asyncio.sleep(self.release_delay_s)
        if self.release_deferred:
            return ReleaseResult(released=[], deferred=list(symbols), retained=[])
        return ReleaseResult(released=list(symbols), deferred=[], retained=[])

    async def unsubscribe_quotes(self, ctx: Any, symbols: list[str]) -> list[str]:
        self.calls.append(("unsubscribe", ctx.caller_id, list(symbols)))
        return list(symbols)

    def of(self, kind: str) -> list[tuple[Any, ...]]:
        return [c for c in self.calls if c[0] == kind]


_SECTOR = ["600000.SH", " 600000.sh", "000001.SZ", "830799.BJ", "IF2412.IF", 600519, "000002.SZ", "600519.SH"]


def _req(**kw: Any) -> BenchStartReq:
    base: dict[str, Any] = {"target": L1_SUB_TARGET, "agent_id": "a1", "warmup": 0, "rounds": 20, "interval_ms": 0}
    base.update(kw)
    return BenchStartReq(**base)


async def _wait_done(mgr: BenchManager, bench_id: str) -> BenchView:
    await wait_until(lambda: mgr.get_view(bench_id).state != "RUNNING", timeout=10.0)
    return mgr.get_view(bench_id)


def test_l1_param_helpers() -> None:
    assert validate_l1_params(None, None) == ("沪深300", 300)
    assert validate_l1_params("  上证50 ", 500) == ("上证50", 500)
    for sector, count in (("", 300), ("   ", 300), ("a\x01b", 300), ("a\x85b", 300), ("x" * 129, 300),
                          ("沪深300", 0), ("沪深300", 501), ("沪深300", True)):
        with pytest.raises(GatewayError) as ei:
            validate_l1_params(sector, count)
        assert ei.value.code == "E_INVALID_PARAM"

    syms, total, valid = select_sector_symbols(_SECTOR, 3)
    assert syms == ["600000.SH", "000001.SZ", "000002.SZ"]
    assert (total, valid) == (len(_SECTOR), 4)
    assert select_sector_symbols(["\uff16\uff10\uff10\uff10\uff10\uff10.SH"], 10) == ([], 1, 0)  # full-width digits
    assert select_sector_symbols(None, 10) == ([], 0, 0)


async def test_l1_start_validation_and_quote_source_guard() -> None:
    svc = _L1Svc(_SECTOR)
    mgr = BenchManager(svc, is_agent_order_looping=lambda _aid: False)  # type: ignore[arg-type]

    svc.caps = frozenset()
    with pytest.raises(GatewayError) as ei_caps:
        mgr.start_bench(_req())
    assert ei_caps.value.code == "E_QMT_API_UNAVAILABLE"  # refused before any subscription
    svc.caps = frozenset({"get_full_tick"})

    cases: list[tuple[dict[str, Any], str | None, str]] = [
        ({"sector": "a\nb"}, "a1", "E_INVALID_PARAM"),
        ({"symbol_count": 501}, "a1", "E_INVALID_PARAM"),
        ({"agent_id": "a3"}, "a1", "E_INVALID_PARAM"),  # not a configured quote source
        ({}, None, "E_QUOTE_SOURCE_UNAVAILABLE"),
        ({}, "a2", "E_INVALID_PARAM"),  # QuoteHub would subscribe on a2 while HB is watched on a1
    ]
    for kw, source, code in cases:
        svc.source = source
        with pytest.raises(GatewayError) as ei:
            mgr.start_bench(_req(**kw))
        assert ei.value.code == code, kw
    assert ei.value.data["quote_source_agent_id"] == "a2"
    assert svc.calls == [] and not mgr.has_any_running()

    svc.source = "a1"
    view = mgr.start_bench(_req())
    assert (view.sector, view.symbol_count, view.symbol) == ("沪深300", 300, None)
    assert view.l1 is not None and view.l1.sub_mode == "per_symbol"
    await mgr.abort(view.bench_id)


async def test_l1_full_run_metrics_and_release() -> None:
    svc = _L1Svc(_SECTOR, preexisting=frozenset({"000001.SZ"}))
    mgr = BenchManager(svc, is_agent_order_looping=lambda _aid: False)  # type: ignore[arg-type]
    view = mgr.start_bench(_req(sector="沪深300", symbol_count=3, warmup=2, rounds=20))
    phases: list[str] = []

    async def _consume() -> None:
        async for name, payload in mgr.stream_events(view.bench_id):
            phases.append(payload.phase if name == "progress" else name)

    consumer = asyncio.create_task(_consume())
    v = await _wait_done(mgr, view.bench_id)
    await asyncio.wait_for(consumer, timeout=2.0)

    assert v.state == "DONE", v.errors
    assert v.error_count == 0 and len(v.samples_us) == 20 and v.stats is not None and v.stats.n == 20
    assert {"SETUP", "MEASURE", "TEARDOWN"} <= set(phases) and phases[-1] == "end"
    l1 = v.l1
    assert l1 is not None
    assert (l1.sector_total, l1.valid_count, l1.subscribed_count, l1.newly_subscribed_count) == (8, 4, 3, 2)
    assert l1.quote_source_agent_id == "a1"
    for t_us in (l1.sector_resolve_us, l1.subscribe_us, l1.prefill_us, l1.unsubscribe_us):
        assert t_us is not None and t_us >= 1
    assert (l1.lvc_covered_count, l1.lvc_fresh_count) == (3, 3)
    # Only MEASURE-window pushes of the bench symbols count; unchanged re-pushes are rows but not updates
    assert (l1.push_rows, l1.push_updates, l1.push_symbols) == (40, 20, 1)
    assert l1.push_window_us == v.wall_us and l1.push_per_s > 0
    assert l1.released_count == 2 and l1.deferred_count == 0
    assert l1.prefill_error is None and l1.teardown_error is None

    symbols = ["600000.SH", "000001.SZ", "000002.SZ"]
    sector_call = svc.of("diag")[0]
    assert sector_call[1:] == ("get_sector_stocks", "a1", {"sector": "沪深300"}, L1_SECTOR_RPC_TIMEOUT_S)
    rounds = [c for c in svc.of("diag") if c[1] == "get_full_tick"]
    assert len(rounds) == 22 and all(c[2] == "a1" and c[3] == {"symbols": symbols} for c in rounds)
    [(_, caller_id, sub_syms, prefill)] = svc.of("subscribe")
    assert sub_syms == symbols and caller_id.startswith("web:workbench:bench-")
    assert prefill is False  # the timed fetch_ticks is the only prefill
    assert svc.of("release_now") == [("release_now", caller_id, ["600000.SH", "000002.SZ"])]
    assert svc.of("unsubscribe") == [("unsubscribe", caller_id, ["000001.SZ"])]
    assert svc.sinks == [] and len(svc.of("detach")) == 1


async def test_l1_abort_mid_measure_releases_once() -> None:
    svc = _L1Svc(_SECTOR)
    svc.full_tick_block = asyncio.Event()
    svc.release_delay_s = 0.05
    mgr = BenchManager(svc, is_agent_order_looping=lambda _aid: False)  # type: ignore[arg-type]
    view = mgr.start_bench(_req(symbol_count=2))
    run = mgr._runs[view.bench_id]
    await wait_until(lambda: run.phase == "MEASURE" and len(svc.of("diag")) >= 2, timeout=5.0)

    v1, v2 = await asyncio.gather(mgr.abort(view.bench_id), mgr.abort(view.bench_id))
    assert v1.state == v2.state == "ABORTED"
    assert svc.of("release_now") == [("release_now", svc.of("subscribe")[0][1], ["600000.SH", "000001.SZ"])]
    l1 = mgr.get_view(view.bench_id).l1
    assert l1 is not None and l1.unsubscribe_us is not None and l1.released_count == 2
    assert l1.push_window_us is not None and svc.sinks == []


async def test_l1_setup_failures_fail_fast_and_clean_up() -> None:
    # No valid A-share constituent -> FAILED before any subscription
    svc = _L1Svc(["830799.BJ", "IF2412.IF", "", None])
    mgr = BenchManager(svc, is_agent_order_looping=lambda _aid: False)  # type: ignore[arg-type]
    v = await _wait_done(mgr, mgr.start_bench(_req()).bench_id)
    assert v.state == "FAILED" and v.errors[0].code == "E_QMT_DATA_NOT_READY"
    assert v.l1 is not None and (v.l1.sector_total, v.l1.valid_count, v.l1.subscribed_count) == (4, 0, 0)
    assert svc.of("subscribe") == [] and svc.of("release_now") == [] and v.samples_us == []

    # Subscribe RPC failure -> every requested symbol is released immediately (exclusivity unknown)
    svc = _L1Svc(_SECTOR)
    svc.subscribe_error = GatewayError("E_TIMEOUT", "rpc subscribe_quote timed out")
    mgr = BenchManager(svc, is_agent_order_looping=lambda _aid: False)  # type: ignore[arg-type]
    v = await _wait_done(mgr, mgr.start_bench(_req(symbol_count=3)).bench_id)
    assert v.state == "FAILED" and v.errors[0].code == "E_TIMEOUT"
    assert [c[2] for c in svc.of("release_now")] == [["600000.SH", "000001.SZ", "000002.SZ"]]
    assert svc.of("unsubscribe") == [] and v.l1 is not None and v.l1.subscribed_count == 0

    # Quote source fails over mid-run -> single fatal round error, subscriptions still released
    svc = _L1Svc(_SECTOR)
    mgr = BenchManager(svc, is_agent_order_looping=lambda _aid: False)  # type: ignore[arg-type]

    def _failover() -> None:
        svc.source = "a2"

    svc.on_full_tick = _failover
    v = await _wait_done(mgr, mgr.start_bench(_req(symbol_count=3)).bench_id)
    assert v.state == "FAILED" and v.error_count == 1
    assert v.errors[0].code == "E_QUOTE_SOURCE_UNAVAILABLE" and len(v.samples_us) == 1
    assert len(svc.of("release_now")) == 1 and svc.sinks == []


async def test_l1_cancel_during_teardown_never_finalizes_before_release() -> None:
    """Review P0-1: repeated cancels / abort / stop while releasing must wait for the release before `end`."""
    svc = _L1Svc(_SECTOR)
    svc.release_delay_s = 0.2
    mgr = BenchManager(svc, is_agent_order_looping=lambda _aid: False)  # type: ignore[arg-type]
    view = mgr.start_bench(_req(symbol_count=2))
    run = mgr._runs[view.bench_id]
    ends: list[BenchView] = []

    async def _consume() -> None:
        async for name, payload in mgr.stream_events(view.bench_id):
            if name == "end":
                ends.append(payload)

    consumer = asyncio.create_task(_consume())
    await wait_until(lambda: len(svc.of("release_now")) == 1, timeout=5.0)
    assert run.phase == "TEARDOWN"
    assert run.task is not None
    run.task.cancel()  # e.g. abort()'s gather being cancelled, or shutdown
    await asyncio.sleep(0.05)
    run.task.cancel()
    await asyncio.sleep(0.05)
    assert mgr.has_any_running() and run.state == "RUNNING" and not ends  # mutex held, no stale `end`

    v = await mgr.abort(view.bench_id)
    await asyncio.wait_for(consumer, timeout=2.0)
    assert v.state == "ABORTED"
    assert v.l1 is not None and v.l1.unsubscribe_us is not None and v.l1.released_count == 2
    assert len(ends) == 1 and ends[0].l1 is not None and ends[0].l1.unsubscribe_us is not None

    # stop() during the release also returns only after it completed
    view2 = mgr.start_bench(_req(symbol_count=2))
    await wait_until(lambda: len(svc.of("release_now")) == 2, timeout=5.0)
    await mgr.stop()
    v2 = mgr.get_view(view2.bench_id)
    assert v2.state == "ABORTED" and v2.l1 is not None and v2.l1.unsubscribe_us is not None
    assert v2.l1.released_count == 2


async def test_l1_rejected_subscriptions_caps_recheck_and_deferred_release() -> None:
    # Partial QMT rejection: held count excludes rejected symbols, run continues
    svc = _L1Svc(_SECTOR)
    svc.failed = {"000001.SZ": "E_QMT_PERMISSION"}
    mgr = BenchManager(svc, is_agent_order_looping=lambda _aid: False)  # type: ignore[arg-type]
    v = await _wait_done(mgr, mgr.start_bench(_req(symbol_count=3)).bench_id)
    assert v.state == "DONE" and v.l1 is not None
    assert (v.l1.requested_count, v.l1.subscribed_count, v.l1.subscribe_failed_count) == (3, 2, 1)

    # Every subscription rejected: FAILED with the QMT code, nothing held, all released
    svc = _L1Svc(_SECTOR)
    svc.failed = {s: "E_QMT_PERMISSION" for s in ("600000.SH", "000001.SZ", "000002.SZ")}
    mgr = BenchManager(svc, is_agent_order_looping=lambda _aid: False)  # type: ignore[arg-type]
    v = await _wait_done(mgr, mgr.start_bench(_req(symbol_count=3)).bench_id)
    assert v.state == "FAILED" and v.errors[0].code == "E_QMT_PERMISSION"
    assert v.l1 is not None and (v.l1.requested_count, v.l1.subscribed_count, v.l1.subscribe_failed_count) == (3, 0, 3)
    assert len(svc.of("release_now")) == 1

    # get_full_tick capability gone between start and setup: fail before subscribing
    svc = _L1Svc(_SECTOR)
    mgr = BenchManager(svc, is_agent_order_looping=lambda _aid: False)  # type: ignore[arg-type]
    bench_id = mgr.start_bench(_req()).bench_id
    svc.caps = frozenset()
    v = await _wait_done(mgr, bench_id)
    assert v.state == "FAILED" and v.errors[0].code == "E_QMT_API_UNAVAILABLE"
    assert svc.of("subscribe") == [] and svc.of("release_now") == []

    # No ready quote source at teardown: the deferred upstream release is reported, not hidden
    svc = _L1Svc(_SECTOR)
    svc.release_deferred = True
    mgr = BenchManager(svc, is_agent_order_looping=lambda _aid: False)  # type: ignore[arg-type]
    v = await _wait_done(mgr, mgr.start_bench(_req(symbol_count=2)).bench_id)
    assert v.l1 is not None and (v.l1.released_count, v.l1.deferred_count) == (0, 2)
    assert v.l1.teardown_error is not None and v.l1.teardown_error.code == "E_QUOTE_SOURCE_UNAVAILABLE"


class _HubSvc(_L1Svc):
    """_L1Svc whose quote methods run on a real QuoteHub (default prefill_on_subscribe=True) over a stub RPC."""

    def __init__(self, sector_symbols: list[Any]) -> None:
        super().__init__(sector_symbols)
        self.hub_rpcs: list[tuple[str, list[str]]] = []
        clock = FakeClock(now_us=_BASE_TS_MS * 1000)
        self.hub = QuoteHub(QuotesConfig(source_agents=["a1", "a2"]), AlertSink(clock=clock), clock=clock)
        assert self.hub.config.prefill_on_subscribe is True

        async def _rpc(_aid: str, method: str, params: dict[str, Any]) -> dict[str, Any]:
            await asyncio.sleep(0)
            self.hub_rpcs.append((method, list(params["symbols"])))
            if method == "get_full_tick":
                rows = [[s, _BASE_TS_MS, 10.5, 10.4, 10.6, 10.3, 10.45, 1, 1.0, [], [], [], [], 0]
                        for s in params["symbols"]]
                return {"f": 1, "rows": rows, "missing": [], "aseq_at": 1}
            return {"subscribed": {}, "already": [], "unsubscribed": [], "aseq_at": 1}

        self.hub.bind_agent_bridge(
            rpc_caller=_rpc,
            is_agent_ready=lambda aid: aid == "a1",
            agent_subs_getter=lambda aid: (set(), False),
            agent_caps_getter=lambda aid: frozenset({"get_full_tick"}),
        )

    def quote_source_status(self) -> Any:
        return SimpleNamespace(active_agent_id=self.hub.peek_source_agent(), source_agents=["a1", "a2"],
                               sub_mode=self.hub.config.sub_mode)

    def attach_quote_sink(self, _ctx: Any, sink: Any, *, push_only: bool = False) -> None:
        self.hub.add_sink(sink, push_only=push_only)

    def detach_quote_sink(self, sink: Any) -> None:
        self.hub.remove_sink(sink)

    async def subscribe_quotes(self, ctx: Any, symbols: list[str], *, prefill: bool = True) -> SubscribeResult:
        return await self.hub.subscribe(ctx, symbols, prefill=prefill)

    async def fetch_ticks(self, _ctx: Any, symbols: list[str]) -> dict[str, QuoteSnapshot]:
        return await self.hub.fetch_ticks(symbols)

    async def get_snapshot(self, _ctx: Any, symbols: list[str], fallback: bool = False) -> dict[str, SnapshotEntry]:
        return await self.hub.get_snapshot(symbols, fallback=fallback)

    async def release_quotes_now(self, ctx: Any, symbols: list[str]) -> ReleaseResult:
        return await self.hub.release_now(ctx, symbols)

    async def unsubscribe_quotes(self, ctx: Any, symbols: list[str]) -> list[str]:
        return await self.hub.unsubscribe(ctx, symbols)


async def test_l1_on_real_quotehub_single_prefill_and_clean_release() -> None:
    """Review P1-3: with prefill_on_subscribe=True the setup issues exactly one (timed) get_full_tick prefill."""
    svc = _HubSvc(_SECTOR)
    holder = SimpleNamespace(caller_id="internal:holder")
    await svc.hub.subscribe(holder, ["000001.SZ"], prefill=False)  # held by another caller throughout
    svc.hub_rpcs.clear()
    mgr = BenchManager(svc, is_agent_order_looping=lambda _aid: False)  # type: ignore[arg-type]
    try:
        v = await _wait_done(mgr, mgr.start_bench(_req(symbol_count=3)).bench_id)
        await asyncio.sleep(0.02)  # any background prefill task would have run by now
        assert v.state == "DONE", v.errors
        hub_methods = [m for m, _ in svc.hub_rpcs]
        assert hub_methods.count("get_full_tick") == 1
        assert svc.hub_rpcs[0] == ("subscribe_quote", ["600000.SH", "000002.SZ"])
        assert ("unsubscribe_quote", ["600000.SH", "000002.SZ"]) in svc.hub_rpcs
        assert v.l1 is not None and (v.l1.lvc_covered_count, v.l1.released_count) == (3, 2)
        # Shared symbol keeps its other holder; nothing exclusive is left lingering or owned
        assert svc.hub._sub_owners == {"000001.SZ": {"internal:holder"}}
        assert svc.hub._linger_deadlines == {} and svc.hub._pending_unsub == {} and svc.hub._push_sinks == set()
    finally:
        await svc.hub.shutdown()


# --- Merged from tests/web/test_bench_stats.py ---

def test_bench_stats_nearest_rank_and_zero_wall_guard() -> None:
    st = compute_stats(list(range(1, 101)), 1_000_000)
    assert st is not None
    assert st.n == 100
    assert st.min_us == 1
    assert st.max_us == 100
    assert st.avg_us == 50.5
    assert st.p50_us == 50
    assert st.p90_us == 90
    assert st.p95_us == 95
    assert st.p99_us == 99
    assert st.ops_per_s == 100.0
    assert st.stddev_us > 0

    st_zero_wall = compute_stats([5], 0)
    assert st_zero_wall is not None
    assert st_zero_wall.n == 1
    assert st_zero_wall.min_us == 5
    assert st_zero_wall.max_us == 5
    assert st_zero_wall.p50_us == 5
    assert st_zero_wall.p99_us == 5
    assert st_zero_wall.stddev_us == 0.0
    assert st_zero_wall.ops_per_s == 1_000_000.0

    assert compute_stats([], 0) is None
    assert compute_stats([], 1_000_000) is None
