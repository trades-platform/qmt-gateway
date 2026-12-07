"""Serial latency benchmark engine with nearest-rank statistics, HB comparison, and SSE streaming (§6.4)."""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import AsyncIterator, Callable, Iterable
from dataclasses import dataclass, field
import logging
import math
import re
import time
from typing import Any, Literal
import uuid

from qmt_gateway.constants import (
    E_BUSY,
    E_INTERNAL,
    E_INVALID_PARAM,
    E_NOT_FOUND,
    E_QMT_API_UNAVAILABLE,
    E_QMT_DATA_NOT_READY,
    E_QUOTE_SOURCE_UNAVAILABLE,
)
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.domain.models import QuoteSnapshot
from qmt_gateway.domain.symbols import normalize_symbol
from qmt_gateway.errors import GatewayError
from qmt_gateway.service import AgentStatus, GatewayService
from qmt_gateway.web.probes import (
    kline_rpc_params,
    make_temp_quote_caller,
    unsubscribe_quote_quietly,
    wait_fresh_quote,
)
from qmt_gateway.web.views import (
    WORKBENCH_CALLER,
    ApiError,
    BenchErrorItem,
    BenchProgress,
    BenchStartReq,
    BenchStats,
    BenchView,
    HbPeak,
    HbView,
    L1SubMetrics,
    hb_to_view,
)

log = logging.getLogger("qmt_gateway.web.bench")

L1_SUB_TARGET: str = "l1_subscribe_300"
VALID_BENCH_TARGETS: frozenset[str] = frozenset(
    {
        "sys.ping",
        "get_instrument_detail",
        "get_market_data",
        "query_account",
        "query_positions",
        "query_orders",
        "query_trades",
        "lvc_snapshot",
        L1_SUB_TARGET,
    }
)
_ACCOUNT_TARGETS: frozenset[str] = frozenset({"query_account", "query_positions", "query_orders", "query_trades"})
_SYMBOL_TARGETS: frozenset[str] = frozenset({"get_instrument_detail", "get_market_data", "lvc_snapshot"})
VALID_ROUNDS: frozenset[int] = frozenset({20, 50, 100, 200, 500})
MAX_CONSECUTIVE_ERRORS: int = 5
MAX_STORED_ERRORS: int = 20
MAX_RETAINED_BENCHES: int = 10
HB_POLL_INTERVAL_S: float = 0.25
HB_AFTER_WAIT_S: float = 3.0

L1_DEFAULT_SECTOR: str = "沪深300"
L1_DEFAULT_SYMBOL_COUNT: int = 300
L1_MAX_SYMBOL_COUNT: int = 500  # one subscribe_quote / get_full_tick RPC carries <= 500 symbols
L1_MAX_SECTOR_LEN: int = 128
L1_SETUP_STEPS: int = 3  # resolve sector -> batch subscribe -> LVC prefill
L1_SECTOR_RPC_TIMEOUT_S: float = 15.0  # Agent resolves constituent names on a cold cache (N host calls)
_A_SHARE_RE = re.compile(r"^[0-9]{6}\.(?:SH|SZ)\Z")  # ASCII only: \d would admit full-width digits


def compute_stats(samples_us: list[int], wall_us: int) -> BenchStats | None:
    """Compute nearest-rank latency statistics and throughput from µs samples (§6.4)."""
    n = len(samples_us)
    if n == 0:
        return None
    s = sorted(samples_us)
    total = sum(s)
    avg = total / n
    var = sum((x - avg) ** 2 for x in s) / n
    safe_wall = max(1, int(wall_us))

    def _pct(q: float) -> int:
        idx = max(0, min(n - 1, math.ceil(q * n) - 1))
        return int(s[idx])

    return BenchStats(
        n=n,
        min_us=int(s[0]),
        avg_us=round(avg, 1),
        p50_us=_pct(0.50),
        p90_us=_pct(0.90),
        p95_us=_pct(0.95),
        p99_us=_pct(0.99),
        max_us=int(s[-1]),
        stddev_us=round(math.sqrt(var), 1),
        ops_per_s=round(n / (safe_wall / 1_000_000.0), 2),
    )


def validate_l1_params(sector: str | None, symbol_count: int | None) -> tuple[str, int]:
    """Validate/default the l1_subscribe_300 sector name and subscription cap (raises E_INVALID_PARAM)."""
    sec = L1_DEFAULT_SECTOR if sector is None else sector.strip()
    if not sec or len(sec) > L1_MAX_SECTOR_LEN or any(ord(ch) < 32 or 127 <= ord(ch) <= 159 for ch in sec):
        raise GatewayError(
            E_INVALID_PARAM, f"sector must be 1..{L1_MAX_SECTOR_LEN} chars without control characters"
        )
    cnt = L1_DEFAULT_SYMBOL_COUNT if symbol_count is None else symbol_count
    if isinstance(cnt, bool) or not isinstance(cnt, int) or not (1 <= cnt <= L1_MAX_SYMBOL_COUNT):
        raise GatewayError(E_INVALID_PARAM, f"symbol_count must be an integer in 1..{L1_MAX_SYMBOL_COUNT}")
    return sec, cnt


def select_sector_symbols(raw: Any, limit: int) -> tuple[list[str], int, int]:
    """Keep unique SH/SZ A-share codes from QMT sector constituents in order, capped at ``limit``.

    Returns ``(symbols, raw_total, valid_count)`` where ``valid_count`` is measured before the cap.
    """
    items: list[Any] = raw if isinstance(raw, list) else []
    seen: set[str] = set()
    valid: list[str] = []
    for item in items:
        if not isinstance(item, str):
            continue
        sym = item.strip().upper()
        if sym in seen or not _A_SHARE_RE.match(sym):
            continue
        seen.add(sym)
        valid.append(sym)
    return valid[:limit], len(items), len(valid)


class _PushCounter:
    """Push-only QuoteSink counting Agent-pushed L1 rows for the benchmark symbols inside an armed window."""

    def __init__(self, symbols: Iterable[str]) -> None:
        self._symbols: set[str] = set(symbols)
        self._armed: bool = False
        self._last_ts_ms: dict[str, int] = {}
        self.rows: int = 0
        self.updates: int = 0
        self.updated_symbols: set[str] = set()

    @property
    def armed(self) -> bool:
        return self._armed

    def arm(self, baseline_ts_ms: dict[str, int]) -> None:
        """Start counting; a push is an update only if it advances the LVC exchange timestamp at arm time."""
        self._last_ts_ms = dict(baseline_ts_ms)
        self.rows = 0
        self.updates = 0
        self.updated_symbols.clear()
        self._armed = True

    def disarm(self) -> None:
        self._armed = False

    def on_quote(self, snapshot: QuoteSnapshot) -> None:
        if not self._armed or snapshot.symbol not in self._symbols:
            return
        self.rows += 1
        if snapshot.exch_ts_ms > self._last_ts_ms.get(snapshot.symbol, 0):
            self._last_ts_ms[snapshot.symbol] = snapshot.exch_ts_ms
            self.updates += 1
            self.updated_symbols.add(snapshot.symbol)

    def drop(self, symbols: Iterable[str]) -> int:
        self._symbols.difference_update(symbols)
        return 0

    def close(self) -> None:
        self._armed = False


@dataclass(slots=True)
class _L1State:
    caller: CallerContext
    sub_mode: str
    counter: _PushCounter | None = None
    symbols: list[str] = field(default_factory=list)
    newly: frozenset[str] = frozenset()
    rejected: frozenset[str] = frozenset()  # QMT-rejected subscriptions (never held upstream)
    registered: bool = False  # owners may exist in QuoteHub: teardown must release
    subscribe_completed: bool = False
    quote_source_agent_id: str | None = None
    sector_total: int = 0
    valid_count: int = 0
    sector_resolve_us: int | None = None
    subscribe_us: int | None = None
    prefill_us: int | None = None
    lvc_covered_count: int = 0
    lvc_fresh_count: int = 0
    push_rows: int = 0
    push_updates: int = 0
    push_symbols: int = 0
    push_per_s: float = 0.0
    push_window_us: int | None = None
    unsubscribe_us: int | None = None
    released_count: int = 0
    deferred_count: int = 0
    prefill_error: ApiError | None = None
    teardown_error: ApiError | None = None

    def release_plan(self) -> tuple[list[str], list[str]]:
        """(exclusive, shared): exclusive symbols skip linger; unknown exclusivity releases everything now."""
        if not self.subscribe_completed:
            return list(self.symbols), []
        exclusive = [s for s in self.symbols if s in self.newly]
        shared = [s for s in self.symbols if s not in self.newly]
        return exclusive, shared

    def view(self) -> L1SubMetrics:
        return L1SubMetrics(
            quote_source_agent_id=self.quote_source_agent_id,
            sub_mode=self.sub_mode,
            sector_total=self.sector_total,
            valid_count=self.valid_count,
            requested_count=len(self.symbols),
            subscribed_count=len(self.symbols) - len(self.rejected) if self.subscribe_completed else 0,
            newly_subscribed_count=len(self.newly),
            subscribe_failed_count=len(self.rejected),
            sector_resolve_us=self.sector_resolve_us,
            subscribe_us=self.subscribe_us,
            prefill_us=self.prefill_us,
            lvc_covered_count=self.lvc_covered_count,
            lvc_fresh_count=self.lvc_fresh_count,
            push_rows=self.push_rows,
            push_updates=self.push_updates,
            push_symbols=self.push_symbols,
            push_per_s=self.push_per_s,
            push_window_us=self.push_window_us,
            unsubscribe_us=self.unsubscribe_us,
            released_count=self.released_count,
            deferred_count=self.deferred_count,
            prefill_error=self.prefill_error,
            teardown_error=self.teardown_error,
        )


class _BenchFatalError(GatewayError):
    """Round error that invalidates the whole benchmark (fails immediately, no consecutive-error budget)."""


def _elapsed_us(t0_ns: int) -> int:
    return max(1, (time.perf_counter_ns() - t0_ns) // 1_000)


@dataclass(slots=True)
class _BenchRun:
    bench_id: str
    state: Literal["RUNNING", "DONE", "FAILED", "ABORTED"]
    target: str
    agent_id: str
    account_id: str | None
    symbol: str | None
    warmup: int
    rounds: int
    interval_ms: int
    started_us: int
    ended_us: int | None = None
    wall_us: int | None = None
    samples_us: list[int] = field(default_factory=list)
    errors: list[BenchErrorItem] = field(default_factory=list)
    error_count: int = 0
    stats: BenchStats | None = None
    hb_before: HbView | None = None
    hb_after: HbView | None = None
    hb_after_fresh: bool = False
    hb_peak: HbPeak | None = None
    phase: Literal["SETUP", "WARMUP", "MEASURE", "TEARDOWN"] = "WARMUP"
    done: int = 0
    total: int = 0
    published_n: int = 0
    last_flush_mono: float = 0.0
    sector: str | None = None
    symbol_count: int | None = None
    l1: _L1State | None = None
    cancel_requested: bool = False
    task: asyncio.Task[None] | None = None
    hb_task: asyncio.Task[None] | None = None
    teardown_task: asyncio.Task[None] | None = None
    subscribers: set[asyncio.Queue[tuple[str, Any]]] = field(default_factory=set)

    def view(self) -> BenchView:
        return BenchView(
            bench_id=self.bench_id,
            state=self.state,
            target=self.target,
            agent_id=self.agent_id,
            account_id=self.account_id,
            symbol=self.symbol,
            warmup=self.warmup,
            rounds=self.rounds,
            interval_ms=self.interval_ms,
            started_us=self.started_us,
            ended_us=self.ended_us,
            wall_us=self.wall_us,
            samples_us=list(self.samples_us),
            errors=list(self.errors),
            error_count=self.error_count,
            stats=self.stats,
            hb_before=self.hb_before,
            hb_after=self.hb_after,
            hb_after_fresh=self.hb_after_fresh,
            hb_peak=self.hb_peak,
            sector=self.sector,
            symbol_count=self.symbol_count,
            l1=self.l1.view() if self.l1 is not None else None,
        )

    def flush_measure_progress(self, *, force: bool = False) -> None:
        if self.phase != "MEASURE":
            return
        delta = self.samples_us[self.published_n :]
        if not delta and not force:
            return
        self.published_n = len(self.samples_us)
        self.last_flush_mono = time.perf_counter()
        self.publish(
            "progress",
            BenchProgress(
                bench_id=self.bench_id,
                phase="MEASURE",
                done=self.done,
                total=self.rounds,
                reset=False,
                new_samples_us=delta,
                error_count=self.error_count,
            ),
        )

    def snapshot_progress(self) -> BenchProgress:
        return BenchProgress(
            bench_id=self.bench_id,
            phase=self.phase,
            done=self.done,
            total=self.total,
            reset=True,
            new_samples_us=(
                list(self.samples_us[: self.published_n]) if self.phase in ("MEASURE", "TEARDOWN") else []
            ),
            error_count=self.error_count,
        )

    def publish_phase(self, phase: Literal["SETUP", "TEARDOWN"], done: int, total: int) -> None:
        self.phase = phase
        self.done = done
        self.total = total
        self.publish(
            "progress",
            BenchProgress(
                bench_id=self.bench_id,
                phase=phase,
                done=done,
                total=total,
                reset=False,
                new_samples_us=[],
                error_count=self.error_count,
            ),
        )

    def record_error(self, i: int, code: str, msg: str) -> None:
        self.error_count += 1
        if len(self.errors) < MAX_STORED_ERRORS:
            self.errors.append(BenchErrorItem(i=i, code=code, msg=msg))

    def publish(self, event: str, payload: Any) -> None:
        for q in list(self.subscribers):
            try:
                q.put_nowait((event, payload))
            except asyncio.QueueFull:
                pass


class BenchManager:
    """Manages globally serialized latency benchmarks (1 RUNNING globally, 10 retained)."""

    def __init__(
        self,
        svc: GatewayService,
        *,
        is_agent_order_looping: Callable[[str], bool],
    ) -> None:
        self._svc = svc
        self._is_agent_order_looping = is_agent_order_looping
        self._runs: OrderedDict[str, _BenchRun] = OrderedDict()

    def is_agent_running(self, agent_id: str) -> bool:
        return any(r.agent_id == agent_id and r.state == "RUNNING" for r in self._runs.values())

    def has_any_running(self) -> bool:
        return any(r.state == "RUNNING" for r in self._runs.values())

    def get_view(self, bench_id: str) -> BenchView:
        run = self._runs.get(bench_id)
        if run is None:
            raise GatewayError(E_NOT_FOUND, f"benchmark {bench_id!r} not found")
        return run.view()

    async def stop(self) -> None:
        tasks: list[asyncio.Task[None]] = []
        for run in list(self._runs.values()):
            if run.task is not None and not run.task.done():
                if not run.cancel_requested:
                    run.cancel_requested = True
                    run.task.cancel()
                tasks.append(run.task)
            if run.hb_task is not None and not run.hb_task.done():
                run.hb_task.cancel()
                tasks.append(run.hb_task)
            if run.teardown_task is not None and not run.teardown_task.done():
                tasks.append(run.teardown_task)  # never cancelled: quote release must complete
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        for run in list(self._runs.values()):
            if run.state == "RUNNING":
                await self._finalize_aborted(run, measure_wall_t0_ns=None)

    def _agent_status(self, agent_id: str) -> AgentStatus | None:
        for st in self._svc.agents_status():
            if st.agent_id == agent_id:
                return st
        return None

    def _require_quote_source(self, agent_id: str) -> str:
        """The selected Agent must be the active QuoteHub source, else HB load and subscriptions diverge."""
        qs = self._svc.quote_source_status()
        if agent_id not in qs.source_agents:
            raise GatewayError(
                E_INVALID_PARAM,
                f"agent {agent_id!r} is not a configured quote source (quotes.source_agents={qs.source_agents})",
                data={"quote_source_agent_id": qs.active_agent_id, "source_agents": list(qs.source_agents)},
            )
        if qs.active_agent_id is None:
            raise GatewayError(E_QUOTE_SOURCE_UNAVAILABLE, "no ready quote source agent available")
        if qs.active_agent_id != agent_id:
            raise GatewayError(
                E_INVALID_PARAM,
                f"QuoteHub subscribes on active quote source {qs.active_agent_id!r}, not {agent_id!r}; "
                f"run the L1 subscribe benchmark on {qs.active_agent_id!r}",
                data={"quote_source_agent_id": qs.active_agent_id, "source_agents": list(qs.source_agents)},
            )
        return qs.sub_mode

    def _require_full_tick(self, agent_id: str) -> None:
        """Prefill and every measured round are batch get_full_tick calls; refuse before subscribing anything."""
        if "get_full_tick" not in self._svc.agent_caps(WORKBENCH_CALLER, agent_id):
            raise GatewayError(
                E_QMT_API_UNAVAILABLE,
                f"agent {agent_id!r} does not expose get_full_tick (required by the L1 subscribe benchmark)",
            )

    def start_bench(self, req: BenchStartReq) -> BenchView:
        # Synchronous validation and atomic reservation BEFORE any await (P1-3)
        if req.target not in VALID_BENCH_TARGETS:
            raise GatewayError(E_INVALID_PARAM, f"invalid bench target: {req.target!r}")
        if not req.agent_id:
            raise GatewayError(E_INVALID_PARAM, "agent_id is required")
        st = self._agent_status(req.agent_id)
        if st is None:
            raise GatewayError(E_NOT_FOUND, f"unknown agent_id: {req.agent_id}")
        if req.rounds not in VALID_ROUNDS:
            raise GatewayError(E_INVALID_PARAM, f"rounds must be one of {sorted(VALID_ROUNDS)}")
        if not (0 <= req.warmup <= 50):
            raise GatewayError(E_INVALID_PARAM, "warmup must be in 0..50")
        if not (0 <= req.interval_ms <= 1000):
            raise GatewayError(E_INVALID_PARAM, "interval_ms must be in 0..1000")

        acct_id: str | None = req.account_id
        if req.target in _ACCOUNT_TARGETS:
            if not acct_id:
                raise GatewayError(E_INVALID_PARAM, f"target {req.target!r} requires account_id")
            by_id = {a.account_id: a for a in self._svc.accounts_overview(WORKBENCH_CALLER)}
            acct = by_id.get(acct_id)
            if acct is None or acct.agent_id != req.agent_id:
                raise GatewayError(E_INVALID_PARAM, f"account_id {acct_id!r} does not belong to agent {req.agent_id!r}")
        elif acct_id is not None:
            by_id = {a.account_id: a for a in self._svc.accounts_overview(WORKBENCH_CALLER)}
            acct = by_id.get(acct_id)
            if acct is None or acct.agent_id != req.agent_id:
                raise GatewayError(E_INVALID_PARAM, f"account_id {acct_id!r} does not belong to agent {req.agent_id!r}")

        canon_sym: str | None = None
        if req.target in _SYMBOL_TARGETS:
            if not req.symbol:
                raise GatewayError(E_INVALID_PARAM, f"target {req.target!r} requires symbol")
            canon_sym, _, _ = normalize_symbol(req.symbol)
        elif req.symbol:
            canon_sym, _, _ = normalize_symbol(req.symbol)

        sector: str | None = None
        symbol_count: int | None = None
        sub_mode = ""
        if req.target == L1_SUB_TARGET:
            sector, symbol_count = validate_l1_params(req.sector, req.symbol_count)
            sub_mode = self._require_quote_source(req.agent_id)
            self._require_full_tick(req.agent_id)
            canon_sym = None

        if self.has_any_running():
            raise GatewayError(E_BUSY, "another benchmark is already running")
        if self._is_agent_order_looping(req.agent_id):
            raise GatewayError(E_BUSY, f"order loop is currently running on agent {req.agent_id}")

        bench_id = uuid.uuid4().hex[:12]
        hb_before = hb_to_view(st.last_hb, st.last_hb_us)
        initial_phase: Literal["SETUP", "WARMUP", "MEASURE"] = "WARMUP" if req.warmup > 0 else "MEASURE"
        initial_total = req.warmup if req.warmup > 0 else req.rounds
        l1: _L1State | None = None
        if req.target == L1_SUB_TARGET:
            initial_phase = "SETUP"
            initial_total = L1_SETUP_STEPS
            l1 = _L1State(caller=make_temp_quote_caller(f"bench-{bench_id}"), sub_mode=sub_mode)
        run = _BenchRun(
            bench_id=bench_id,
            state="RUNNING",
            target=req.target,
            agent_id=req.agent_id,
            account_id=acct_id,
            symbol=canon_sym,
            warmup=req.warmup,
            rounds=req.rounds,
            interval_ms=req.interval_ms,
            started_us=self._svc.now_us(),
            hb_before=hb_before,
            phase=initial_phase,
            done=0,
            total=initial_total,
            sector=sector,
            symbol_count=symbol_count,
            l1=l1,
        )
        self._store_run(run)
        loop = asyncio.get_running_loop()
        run.hb_task = loop.create_task(self._watch_hb(run), name=f"wb-bench-hb-{bench_id}")
        run.task = loop.create_task(self._execute(run), name=f"wb-bench-{bench_id}")
        return run.view()

    def _store_run(self, run: _BenchRun) -> None:
        self._runs[run.bench_id] = run
        while len(self._runs) > MAX_RETAINED_BENCHES:
            evict_id = next((bid for bid, r in self._runs.items() if r.state != "RUNNING"), None)
            if evict_id is None:
                break
            self._runs.pop(evict_id, None)

    async def abort(self, bench_id: str) -> BenchView:
        run = self._runs.get(bench_id)
        if run is None:
            raise GatewayError(E_NOT_FOUND, f"benchmark {bench_id!r} not found")
        if run.state != "RUNNING":
            return run.view()
        if run.task is not None and not run.task.done():
            if not run.cancel_requested:
                # A second cancel would interrupt the in-flight quote release of l1_subscribe_300.
                run.cancel_requested = True
                run.task.cancel()
            await asyncio.gather(run.task, return_exceptions=True)
        # If task was cancelled before entering _execute's try block, finalize ABORTED here
        if run.state == "RUNNING":
            await self._finalize_aborted(run, measure_wall_t0_ns=None)
        return run.view()

    async def _finalize_aborted(self, run: _BenchRun, *, measure_wall_t0_ns: int | None) -> None:
        if run.state != "RUNNING":
            return
        if measure_wall_t0_ns is not None and run.wall_us is None:
            run.wall_us = max(1, (time.perf_counter_ns() - measure_wall_t0_ns) // 1_000)
        run.stats = compute_stats(run.samples_us, run.wall_us or 0)
        run.ended_us = self._svc.now_us()
        await self._stop_hb_watcher(run)
        st = self._agent_status(run.agent_id)
        run.hb_after = hb_to_view(st.last_hb, st.last_hb_us) if st is not None else None
        run.hb_after_fresh = False
        run.state = "ABORTED"
        run.publish("end", run.view())

    async def stream_events(self, bench_id: str) -> AsyncIterator[tuple[str, Any]]:
        run = self._runs.get(bench_id)
        if run is None:
            raise GatewayError(E_NOT_FOUND, f"benchmark {bench_id!r} not found")
        if run.state != "RUNNING":
            yield ("end", run.view())
            return

        # Flush any buffered measure samples to existing subscribers before taking snapshot & registering new subscriber
        # so the new subscriber receives samples[:published_n] once and subsequent deltas never duplicate.
        run.flush_measure_progress(force=False)
        snap = run.snapshot_progress()
        q: asyncio.Queue[tuple[str, Any]] = asyncio.Queue(maxsize=256)
        run.subscribers.add(q)
        try:
            yield ("progress", snap)
            if run.state != "RUNNING":
                yield ("end", run.view())
                return
            while True:
                ev_name, payload = await q.get()
                yield (ev_name, payload)
                if ev_name == "end":
                    return
        finally:
            run.subscribers.discard(q)

    async def _watch_hb(self, run: _BenchRun) -> None:
        last_seen_us: int | None = run.hb_before.received_us if run.hb_before is not None else None
        max_gil = 0.0
        max_busy = 0
        max_q = 0
        saw_any = False

        def _poll_once() -> None:
            nonlocal last_seen_us, max_gil, max_busy, max_q, saw_any
            st = self._agent_status(run.agent_id)
            if st is None or st.last_hb is None or st.last_hb_us is None:
                return
            if last_seen_us is None or st.last_hb_us > last_seen_us:
                last_seen_us = st.last_hb_us
                gil = float(st.last_hb.gil_lag_p99_ms)
                busy = int(st.last_hb.disp_busy_ms)
                q = int(st.last_hb.disp_q)
                if not saw_any:
                    saw_any = True
                    max_gil = gil
                    max_busy = busy
                    max_q = q
                else:
                    max_gil = max(max_gil, gil)
                    max_busy = max(max_busy, busy)
                    max_q = max(max_q, q)
                run.hb_peak = HbPeak(gil_lag_p99_ms=max_gil, disp_busy_ms=max_busy, disp_q=max_q)

        try:
            while run.state == "RUNNING":
                await asyncio.sleep(HB_POLL_INTERVAL_S)
                _poll_once()
        except asyncio.CancelledError:
            if run.state == "RUNNING":
                _poll_once()

    async def _stop_hb_watcher(self, run: _BenchRun) -> None:
        if run.hb_task is not None and not run.hb_task.done():
            run.hb_task.cancel()
            await asyncio.gather(run.hb_task, return_exceptions=True)
        run.hb_task = None

    async def _invoke_target(self, run: _BenchRun) -> None:
        if run.target == "sys.ping":
            await self._svc.diag_rpc(WORKBENCH_CALLER, "sys.ping", agent_id=run.agent_id)
        elif run.target == "get_instrument_detail":
            assert run.symbol is not None
            await self._svc.diag_rpc(
                WORKBENCH_CALLER,
                "get_instrument_detail",
                agent_id=run.agent_id,
                params={"symbol": run.symbol},
            )
        elif run.target == "query_account":
            assert run.account_id is not None
            await self._svc.diag_rpc(
                WORKBENCH_CALLER,
                "query_account",
                agent_id=run.agent_id,
                account_id=run.account_id,
                params={"include_debts": False},
            )
        elif run.target == "query_orders":
            assert run.account_id is not None
            await self._svc.diag_rpc(
                WORKBENCH_CALLER,
                "query_orders",
                agent_id=run.agent_id,
                account_id=run.account_id,
                params={},
            )
        elif run.target == "query_positions":
            assert run.account_id is not None
            await self._svc.diag_rpc(
                WORKBENCH_CALLER, "query_positions", agent_id=run.agent_id, account_id=run.account_id, params={}
            )
        elif run.target == "query_trades":
            assert run.account_id is not None
            await self._svc.diag_rpc(
                WORKBENCH_CALLER, "query_trades", agent_id=run.agent_id, account_id=run.account_id, params={}
            )
        elif run.target == "get_market_data":
            assert run.symbol is not None
            await self._svc.diag_rpc(
                WORKBENCH_CALLER, "get_market_data", agent_id=run.agent_id, params=kline_rpc_params(run.symbol)
            )
        elif run.target == "lvc_snapshot":
            assert run.symbol is not None
            await self._svc.get_snapshot(WORKBENCH_CALLER, [run.symbol])
        elif run.target == L1_SUB_TARGET:
            assert run.l1 is not None
            src = self._svc.quote_source_status().active_agent_id
            if src != run.agent_id:
                raise _BenchFatalError(
                    E_QUOTE_SOURCE_UNAVAILABLE,
                    f"quote source moved from {run.agent_id!r} to {src!r} during the benchmark",
                )
            # Read-only end-to-end batch read through the Agent pump; never writes the LVC (keeps push counts pure).
            await self._svc.diag_rpc(
                WORKBENCH_CALLER,
                "get_full_tick",
                agent_id=run.agent_id,
                params={"symbols": list(run.l1.symbols)},
            )

    async def _execute(self, run: _BenchRun) -> None:
        measure_wall_t0_ns: int | None = None
        failed = False
        quote_caller = make_temp_quote_caller(f"bench-{run.bench_id}") if run.target == "lvc_snapshot" else None
        quote_subscribed = False

        try:
            try:
                # Pre-subscribe and wait for fresh quote for lvc_snapshot (<=4500ms)
                if run.target == "lvc_snapshot":
                    assert run.symbol is not None
                    assert quote_caller is not None
                    quote_subscribed = True
                    try:
                        await wait_fresh_quote(
                            self._svc,
                            run.symbol,
                            caller=quote_caller,
                            auto_unsubscribe=False,
                        )
                    except GatewayError as exc:
                        run.record_error(0, E_QUOTE_SOURCE_UNAVAILABLE, exc.msg)
                        failed = True

                # l1_subscribe_300: resolve sector -> batch subscribe -> LVC prefill (never waits for a live tick)
                if not failed and run.l1 is not None:
                    failed = not await self._l1_setup(run)

                # Warmup phase
                if not failed and run.warmup > 0:
                    run.phase = "WARMUP"
                    run.done = 0
                    run.total = run.warmup
                    consec_err = 0
                    last_flush = time.perf_counter()
                    since_flush = 0
                    for i in range(run.warmup):
                        try:
                            await self._invoke_target(run)
                            consec_err = 0
                        except GatewayError as exc:
                            consec_err += 1
                            run.record_error(i, exc.code, exc.msg)
                            if isinstance(exc, _BenchFatalError) or consec_err >= MAX_CONSECUTIVE_ERRORS:
                                failed = True
                                break
                        run.done = i + 1
                        since_flush += 1
                        now_m = time.perf_counter()
                        if since_flush >= 10 or (now_m - last_flush) >= 0.1 or run.done == run.warmup:
                            run.publish(
                                "progress",
                                BenchProgress(
                                    bench_id=run.bench_id,
                                    phase="WARMUP",
                                    done=run.done,
                                    total=run.warmup,
                                    reset=False,
                                    new_samples_us=[],
                                    error_count=run.error_count,
                                ),
                            )
                            since_flush = 0
                            last_flush = now_m
                        if run.interval_ms > 0 and (i + 1) < run.warmup:
                            await asyncio.sleep(run.interval_ms / 1000.0)

                # Measure phase
                if not failed:
                    run.phase = "MEASURE"
                    run.done = 0
                    run.total = run.rounds
                    run.published_n = 0
                    run.last_flush_mono = time.perf_counter()
                    consec_err = 0
                    if run.l1 is not None:
                        await self._l1_arm_push(run)
                    measure_wall_t0_ns = time.perf_counter_ns()
                    for i in range(run.rounds):
                        t0 = time.perf_counter_ns()
                        try:
                            await self._invoke_target(run)
                            run.samples_us.append(_elapsed_us(t0))
                            consec_err = 0
                        except GatewayError as exc:
                            consec_err += 1
                            run.record_error(i, exc.code, exc.msg)
                            if isinstance(exc, _BenchFatalError) or consec_err >= MAX_CONSECUTIVE_ERRORS:
                                failed = True
                                break
                        run.done = i + 1
                        now_m = time.perf_counter()
                        unflushed = len(run.samples_us) - run.published_n
                        if unflushed >= 10 or (now_m - run.last_flush_mono) >= 0.1 or run.done == run.rounds:
                            run.flush_measure_progress(force=True)
                        if run.interval_ms > 0 and (i + 1) < run.rounds:
                            await asyncio.sleep(run.interval_ms / 1000.0)

                    run.flush_measure_progress(force=False)
                    run.wall_us = _elapsed_us(measure_wall_t0_ns)
                    measure_wall_t0_ns = None
            finally:
                # l1_subscribe_300 always releases its subscriptions before the run is finalized (DONE/FAILED/ABORTED)
                if run.l1 is not None:
                    if measure_wall_t0_ns is not None and run.wall_us is None:
                        run.wall_us = _elapsed_us(measure_wall_t0_ns)
                    self._l1_close_push(run)
                    await self._l1_teardown_shielded(run)

            run.stats = compute_stats(run.samples_us, run.wall_us or 0)
            run.ended_us = self._svc.now_us()
            await self._stop_hb_watcher(run)

            if not failed:
                await self._capture_hb_after(run, wait_fresh=True)
                run.state = "DONE"
            else:
                await self._capture_hb_after(run, wait_fresh=False)
                run.state = "FAILED"
            run.publish("end", run.view())

        except asyncio.CancelledError:
            await self._finalize_aborted(run, measure_wall_t0_ns=measure_wall_t0_ns)
        except Exception:
            log.exception("unexpected error in benchmark %s", run.bench_id)
            run.record_error(run.done, E_INTERNAL, "internal benchmark error")
            if measure_wall_t0_ns is not None and run.wall_us is None:
                run.wall_us = _elapsed_us(measure_wall_t0_ns)
            run.stats = compute_stats(run.samples_us, run.wall_us or 0)
            run.ended_us = self._svc.now_us()
            await self._stop_hb_watcher(run)
            st = self._agent_status(run.agent_id)
            run.hb_after = hb_to_view(st.last_hb, st.last_hb_us) if st is not None else None
            run.hb_after_fresh = False
            run.state = "FAILED"
            run.publish("end", run.view())
        finally:
            if quote_subscribed and quote_caller is not None and run.symbol is not None:
                await unsubscribe_quote_quietly(self._svc, run.symbol, caller=quote_caller)

    # ---- l1_subscribe_300 ----

    async def _l1_setup(self, run: _BenchRun) -> bool:
        l1 = run.l1
        assert l1 is not None and run.sector is not None and run.symbol_count is not None
        svc = self._svc

        # 1) Constituents from real QMT get_sector_stocks on the selected Agent (validated == quote source)
        run.publish_phase("SETUP", 0, L1_SETUP_STEPS)
        t0 = time.perf_counter_ns()
        try:
            res = await svc.diag_rpc(
                WORKBENCH_CALLER,
                "get_sector_stocks",
                agent_id=run.agent_id,
                params={"sector": run.sector},
                timeout_s=L1_SECTOR_RPC_TIMEOUT_S,
            )
        except GatewayError as exc:
            run.record_error(0, exc.code, f"get_sector_stocks({run.sector!r}) failed: {exc.msg}")
            return False
        l1.sector_resolve_us = _elapsed_us(t0)
        symbols, l1.sector_total, l1.valid_count = select_sector_symbols(
            res.payload.get("symbols"), run.symbol_count
        )
        if not symbols:
            run.record_error(
                0,
                E_QMT_DATA_NOT_READY,
                f"sector {run.sector!r} has no SH/SZ A-share constituents ({l1.sector_total} raw entries)",
            )
            return False
        l1.symbols = symbols
        l1.counter = _PushCounter(symbols)
        run.publish_phase("SETUP", 1, L1_SETUP_STEPS)

        # 2) One batch subscribe through QuoteHub (ref-counted under a per-run caller)
        src = svc.quote_source_status().active_agent_id
        if src != run.agent_id:
            run.record_error(0, E_QUOTE_SOURCE_UNAVAILABLE, f"active quote source is {src!r}, not {run.agent_id!r}")
            return False
        try:
            self._require_full_tick(run.agent_id)
        except GatewayError as exc:
            run.record_error(0, exc.code, exc.msg)
            return False
        svc.attach_quote_sink(l1.caller, l1.counter, push_only=True)
        l1.registered = True
        t0 = time.perf_counter_ns()
        try:
            # prefill=False: step 3 is the only (timed) get_full_tick prefill; no concurrent background duplicate
            sub = await svc.subscribe_quotes(l1.caller, symbols, prefill=False)
        except GatewayError as exc:
            l1.subscribe_us = _elapsed_us(t0)
            run.record_error(0, exc.code, f"subscribe_quote x{len(symbols)} failed: {exc.msg}")
            return False
        l1.subscribe_us = _elapsed_us(t0)
        l1.subscribe_completed = True
        l1.newly = frozenset(sub.newly_subscribed)
        l1.rejected = frozenset(sub.failed) & frozenset(symbols)
        l1.quote_source_agent_id = sub.source_agent_id
        if sub.source_agent_id != run.agent_id:
            run.record_error(
                0,
                E_QUOTE_SOURCE_UNAVAILABLE,
                f"subscriptions landed on quote source {sub.source_agent_id!r}, not {run.agent_id!r}",
            )
            return False
        if len(l1.rejected) == len(symbols):
            code = sub.failed[symbols[0]]
            run.record_error(0, code, f"QMT rejected all {len(symbols)} subscriptions")
            return False
        run.publish_phase("SETUP", 2, L1_SETUP_STEPS)

        # 3) LVC prefill via get_full_tick; off-hours brings no incremental tick, so never wait for one
        t0 = time.perf_counter_ns()
        try:
            await svc.fetch_ticks(l1.caller, symbols)
        except GatewayError as exc:
            l1.prefill_error = ApiError(code=exc.code, msg=exc.msg)
        l1.prefill_us = _elapsed_us(t0)
        snaps = await svc.get_snapshot(l1.caller, symbols)
        l1.lvc_covered_count = sum(1 for e in snaps.values() if e.quote is not None)
        l1.lvc_fresh_count = sum(1 for e in snaps.values() if e.quote is not None and not e.stale)
        run.publish_phase("SETUP", 3, L1_SETUP_STEPS)
        return True

    async def _l1_arm_push(self, run: _BenchRun) -> None:
        l1 = run.l1
        assert l1 is not None and l1.counter is not None
        snaps = await self._svc.get_snapshot(l1.caller, l1.symbols)
        l1.counter.arm({s: e.quote.exch_ts_ms for s, e in snaps.items() if e.quote is not None})

    def _l1_close_push(self, run: _BenchRun) -> None:
        l1 = run.l1
        if l1 is None or l1.counter is None or not l1.counter.armed:
            return
        l1.counter.disarm()
        window_us = run.wall_us
        l1.push_rows = l1.counter.rows
        l1.push_updates = l1.counter.updates
        l1.push_symbols = len(l1.counter.updated_symbols)
        l1.push_window_us = window_us
        l1.push_per_s = round(l1.push_updates / (window_us / 1_000_000.0), 2) if window_us else 0.0

    async def _l1_teardown_shielded(self, run: _BenchRun) -> None:
        """Run the quote release to completion even if this task is cancelled (again) meanwhile.

        Cancels arriving while releasing are absorbed and re-raised only after the release has recorded its metrics,
        so the run never finalizes (``end`` / mutex release) ahead of the upstream unsubscribe.
        """
        task = asyncio.get_running_loop().create_task(self._l1_teardown(run), name=f"wb-bench-release-{run.bench_id}")
        run.teardown_task = task
        cancelled = False
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                if task.cancelled():
                    raise
                cancelled = True
        task.result()
        if cancelled:
            raise asyncio.CancelledError()

    async def _l1_teardown(self, run: _BenchRun) -> None:
        l1 = run.l1
        assert l1 is not None
        run.publish_phase("TEARDOWN", 0, 1)
        if l1.counter is not None:
            self._svc.detach_quote_sink(l1.counter)
            l1.counter.close()
        if l1.registered:
            exclusive, shared = l1.release_plan()
            errors: list[ApiError] = []
            t0 = time.perf_counter_ns()
            if exclusive:
                try:
                    rel = await self._svc.release_quotes_now(l1.caller, exclusive)
                    l1.released_count = len(rel.released)
                    l1.deferred_count = len(rel.deferred)
                    if rel.deferred:
                        errors.append(
                            ApiError(
                                code=E_QUOTE_SOURCE_UNAVAILABLE,
                                msg=f"{len(rel.deferred)} unowned symbols not released upstream (no ready quote "
                                "source); kept lingering until a source recovers",
                            )
                        )
                except GatewayError as exc:
                    errors.append(ApiError(code=exc.code, msg=f"{exc.msg} (unowned symbols are retried by the ticker)"))
                except Exception:
                    log.exception("benchmark %s: releasing %d quote subscriptions failed", run.bench_id, len(exclusive))
                    errors.append(ApiError(code=E_INTERNAL, msg="quote release failed"))
            if shared:
                try:
                    await self._svc.unsubscribe_quotes(l1.caller, shared)
                except GatewayError as exc:
                    errors.append(ApiError(code=exc.code, msg=exc.msg))
                except Exception:
                    log.exception("benchmark %s: unsubscribing %d shared quotes failed", run.bench_id, len(shared))
                    errors.append(ApiError(code=E_INTERNAL, msg="quote unsubscribe failed"))
            l1.unsubscribe_us = _elapsed_us(t0)
            l1.teardown_error = errors[0] if errors else None
        run.publish_phase("TEARDOWN", 1, 1)

    async def _capture_hb_after(self, run: _BenchRun, *, wait_fresh: bool) -> None:
        ended_us = run.ended_us or self._svc.now_us()
        if wait_fresh:
            deadline = time.perf_counter() + HB_AFTER_WAIT_S
            while True:
                st = self._agent_status(run.agent_id)
                if st is not None and st.last_hb is not None and st.last_hb_us is not None and st.last_hb_us > ended_us:
                    run.hb_after = hb_to_view(st.last_hb, st.last_hb_us)
                    run.hb_after_fresh = True
                    return
                rem = deadline - time.perf_counter()
                if rem <= 0:
                    break
                await asyncio.sleep(min(0.05, rem))
        st = self._agent_status(run.agent_id)
        run.hb_after = hb_to_view(st.last_hb, st.last_hb_us) if st is not None else None
        run.hb_after_fresh = False
