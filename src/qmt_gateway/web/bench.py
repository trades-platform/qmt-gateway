"""Serial latency benchmark engine with nearest-rank statistics, HB comparison, and SSE streaming (§6.4)."""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
import logging
import math
import time
from typing import Any, Literal
import uuid

from qmt_gateway.constants import (
    E_BUSY,
    E_INTERNAL,
    E_INVALID_PARAM,
    E_NOT_FOUND,
    E_QUOTE_SOURCE_UNAVAILABLE,
)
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
    BenchErrorItem,
    BenchProgress,
    BenchStartReq,
    BenchStats,
    BenchView,
    HbPeak,
    HbView,
    hb_to_view,
)

log = logging.getLogger("qmt_gateway.web.bench")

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
    phase: Literal["WARMUP", "MEASURE"] = "WARMUP"
    done: int = 0
    total: int = 0
    published_n: int = 0
    last_flush_mono: float = 0.0
    task: asyncio.Task[None] | None = None
    hb_task: asyncio.Task[None] | None = None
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
            new_samples_us=list(self.samples_us[: self.published_n]) if self.phase == "MEASURE" else [],
            error_count=self.error_count,
        )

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
                run.task.cancel()
                tasks.append(run.task)
            if run.hb_task is not None and not run.hb_task.done():
                run.hb_task.cancel()
                tasks.append(run.hb_task)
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

        if self.has_any_running():
            raise GatewayError(E_BUSY, "another benchmark is already running")
        if self._is_agent_order_looping(req.agent_id):
            raise GatewayError(E_BUSY, f"order loop is currently running on agent {req.agent_id}")

        bench_id = uuid.uuid4().hex[:12]
        hb_before = hb_to_view(st.last_hb, st.last_hb_us)
        initial_phase: Literal["WARMUP", "MEASURE"] = "WARMUP" if req.warmup > 0 else "MEASURE"
        initial_total = req.warmup if req.warmup > 0 else req.rounds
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

    async def _execute(self, run: _BenchRun) -> None:
        measure_wall_t0_ns: int | None = None
        failed = False
        quote_caller = make_temp_quote_caller(f"bench-{run.bench_id}") if run.target == "lvc_snapshot" else None
        quote_subscribed = False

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
                    run.error_count += 1
                    run.errors.append(
                        BenchErrorItem(i=0, code=E_QUOTE_SOURCE_UNAVAILABLE, msg=exc.msg)
                    )
                    failed = True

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
                        run.error_count += 1
                        if len(run.errors) < MAX_STORED_ERRORS:
                            run.errors.append(BenchErrorItem(i=i, code=exc.code, msg=exc.msg))
                        if consec_err >= MAX_CONSECUTIVE_ERRORS:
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
                measure_wall_t0_ns = time.perf_counter_ns()
                for i in range(run.rounds):
                    t0 = time.perf_counter_ns()
                    try:
                        await self._invoke_target(run)
                        dt_us = max(1, (time.perf_counter_ns() - t0) // 1_000)
                        run.samples_us.append(dt_us)
                        consec_err = 0
                    except GatewayError as exc:
                        consec_err += 1
                        run.error_count += 1
                        if len(run.errors) < MAX_STORED_ERRORS:
                            run.errors.append(BenchErrorItem(i=i, code=exc.code, msg=exc.msg))
                        if consec_err >= MAX_CONSECUTIVE_ERRORS:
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
                run.wall_us = max(1, (time.perf_counter_ns() - measure_wall_t0_ns) // 1_000)
                measure_wall_t0_ns = None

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
            run.error_count += 1
            if len(run.errors) < MAX_STORED_ERRORS:
                run.errors.append(BenchErrorItem(i=run.done, code=E_INTERNAL, msg="internal benchmark error"))
            if measure_wall_t0_ns is not None and run.wall_us is None:
                run.wall_us = max(1, (time.perf_counter_ns() - measure_wall_t0_ns) // 1_000)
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
