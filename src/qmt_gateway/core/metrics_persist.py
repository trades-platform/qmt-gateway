"""Event-loop side of the metrics database: one worker thread and the order in which it does things.

The next job is chosen when the previous one has finished: pending batches first, then the recovery of today's
earlier totals, then one small clean-up transaction, then history queries. Trouble with the database is logged and
shown in ``store``; it never raises an alert, and it cannot reach live metrics or trading.
"""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date
from functools import partial
import json
import logging
import sqlite3
from typing import TYPE_CHECKING, Any, Final, Literal

from qmt_gateway.clock import Clock
from qmt_gateway.constants import E_BUSY, E_INTERNAL, E_TIMEOUT
from qmt_gateway.core.metrics_history import HistoryQuery, HistoryView, run_history, unavailable
from qmt_gateway.errors import GatewayError
from qmt_gateway.storage.metrics_store import (
    KIND_COUNTER,
    KIND_GAUGE,
    KIND_HISTOGRAM,
    AppendResult,
    BatchRows,
    DayTotals,
    MetricsStore,
    StoreRefused,
)
from qmt_gateway.telemetry import COUNT_SLOT, GaugeWriter, Registry

if TYPE_CHECKING:
    from qmt_gateway.core.metrics_hub import Batch

log = logging.getLogger("qmt_gateway.core.metrics_persist")

MAX_PENDING: Final = 2
MAX_ATTEMPTS: Final = 3
RETRY_S: Final = 0.1
MAX_FAILED_IN_A_ROW: Final = 5
BACKOFF_S: Final = 600.0
MAX_READS: Final = 9  # one running, eight waiting
READ_TIMEOUT_S: Final = 15.0
CLEANUP_LIMIT_S: Final = 3.0
STOP_TIMEOUT_S: Final = 1.0
WARN_PERIOD_S: Final = 600.0

State = Literal["opening", "ok", "paused_low_disk", "paused_disk_full", "backoff", "disabled"]
_STATE_CODE: Final = {"disabled": 0, "opening": 0, "ok": 1, "paused_low_disk": 2, "backoff": 3, "paused_disk_full": 4}
_OPEN_STATES: Final = ("ok", "paused_low_disk", "paused_disk_full")


@dataclass(frozen=True, slots=True)
class DaySpan:
    day: date
    start_us: int
    end_us: int


@dataclass(frozen=True, slots=True)
class _FileInfo:
    live_bytes: int
    oldest_us: int | None
    needs_capacity: bool


class MetricsPersistence:
    def __init__(
        self,
        store: MetricsStore | None,
        registry: Registry,
        *,
        clock: Clock,
        retention_cutoff: Callable[[], tuple[date, int]],
        on_recovered: Callable[[date, DayTotals | None], None],
        reason: str | None = None,
    ) -> None:
        """``store`` None keeps it disabled for ``reason``. ``retention_cutoff`` returns today and the time before
        which batches have expired."""
        self._store = store
        self._registry = registry
        self._clock = clock
        self._retention_cutoff = retention_cutoff
        self._on_recovered = on_recovered
        self.state: State = "opening" if store is not None else "disabled"
        self.reason: str | None = "opening" if store is not None else reason
        self.boot_id: int | None = None
        self.last_ok_us: int | None = None
        self.counts = {"ok": 0, "failed": 0, "dropped": 0, "skipped": 0}
        self._file: _FileInfo | None = None

        self._executor: ThreadPoolExecutor | None = None
        self._job: str | None = None
        self._head: Batch | None = None  # being written, or waiting for another attempt
        self._attempts = 0
        self._retry_mono = 0.0
        self._queue: deque[Batch] = deque()
        self._reads: deque[tuple[HistoryQuery, asyncio.Future[HistoryView]]] = deque()
        self._recover: DaySpan | None = None
        self._cleaned_day: date | None = None
        self._expired_before_us: int | None = None
        self._over_capacity = False
        self._failed_in_a_row = 0
        self._reopen_mono = 0.0
        self._warned_mono = -WARN_PERIOD_S
        self._labels: dict[Any, str] = {}  # worker thread only

        self._batches = registry.counter("metrics_store_batches_total", ("result",), {"result": tuple(self.counts)})
        registry.add_collector(self._collect)

    # ---- called on the event loop

    def start(self, today: DaySpan) -> None:
        """Open the database in the background and then read what earlier processes recorded ``today``."""
        if self._store is None or self._executor is not None:
            return
        self._recover = today
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="qgw-metrics")
        self._pump()

    def submit(self, batch: Batch) -> None:
        """Queue a batch; only appends, since it may run inside a record call. The next tick starts the write."""
        if self._store is None or self.state == "disabled":
            return
        if len(self._queue) >= MAX_PENDING:
            self._queue.popleft()
            self._count("dropped")
        self._queue.append(batch)

    def tick(self) -> None:
        self._pump()

    @property
    def pending(self) -> int:
        return len(self._queue) + (self._head is not None)

    @property
    def live_bytes(self) -> int | None:
        return self._file.live_bytes if self._file is not None else None

    @property
    def oldest_us(self) -> int | None:
        return self._file.oldest_us if self._file is not None else None

    async def history(self, q: HistoryQuery) -> HistoryView:
        if self._executor is None or self.state in ("disabled", "backoff"):
            return unavailable(q)
        if len(self._reads) + (self._job == "read") >= MAX_READS:
            raise GatewayError(E_BUSY, "too many metrics history queries")
        fut: asyncio.Future[HistoryView] = asyncio.get_running_loop().create_future()
        entry = (q, fut)
        self._reads.append(entry)
        self._pump()
        try:
            return await asyncio.wait_for(fut, READ_TIMEOUT_S)
        except TimeoutError:
            raise GatewayError(E_TIMEOUT, "metrics history query took too long") from None
        finally:
            if entry in self._reads:
                self._reads.remove(entry)

    async def stop(self) -> None:
        """Write what is pending and close the file, waiting at most a second. Never raises."""
        executor, self._executor = self._executor, None
        store = self._store
        if executor is None or store is None:
            return
        if self._job == "read":
            store.interrupt()
        self._end_reads()
        pending = [b for b in (self._head, *self._queue) if b is not None]
        self._head = None
        self._queue.clear()
        for batch in pending:
            executor.submit(self._write, store, batch)
        # Queued behind the running job, so the file and its lock are released even when nobody waits any more.
        closed = executor.submit(store.close)
        executor.shutdown(wait=False)
        _done, late = await asyncio.wait({asyncio.wrap_future(closed)}, timeout=STOP_TIMEOUT_S)
        if late:
            log.warning("metrics database is still busy; it closes in the background")
        self.state, self.reason = "disabled", "stopped"

    # ---- scheduling

    def _pump(self) -> None:
        store = self._store
        if self._executor is None or store is None or self._job is not None or self.state == "disabled":
            return
        now = self._clock.mono()
        if self.state == "opening" or (self.state == "backoff" and now >= self._reopen_mono):
            self._run("open", partial(self._open, store))
            return
        if self.state == "backoff":
            return
        if self._head is None and self._queue:
            self._head, self._attempts = self._queue.popleft(), 0
        if self._head is not None and (self._attempts == 0 or now >= self._retry_mono):
            self._run("write", partial(self._write, store, self._head))
        elif self._recover is not None:
            self._run("recover", partial(store.day_totals, self._recover.start_us, self._recover.end_us))
        elif self.state == "ok" and (self._over_capacity or self._expired_before_us is not None):
            self._run("clean", partial(self._clean, store, self._over_capacity, self._expired_before_us))
        elif self._reads:
            q, fut = self._reads.popleft()
            self._run("read", partial(run_history, store, q), fut)

    def _run(self, job: str, fn: Callable[[], Any], waiter: asyncio.Future[HistoryView] | None = None) -> None:
        assert self._executor is not None
        self._job = job
        task = asyncio.get_running_loop().run_in_executor(self._executor, fn)
        task.add_done_callback(partial(self._finished, job, waiter))

    def _finished(
        self, job: str, waiter: asyncio.Future[HistoryView] | None, task: asyncio.Future[Any]
    ) -> None:
        self._job = None
        if task.cancelled():
            return
        exc = task.exception()
        result = task.result() if exc is None else None
        if waiter is not None:
            self._answer(waiter, result, exc)
        if self._executor is None:  # stopped meanwhile
            return
        if job == "open":
            self._opened(result, exc)
        elif job == "write":
            self._written(result, exc)
        elif job == "recover":
            self._recovered(result, exc)
        elif job == "clean":
            self._cleaned(result, exc)
        self._pump()

    def _answer(self, waiter: asyncio.Future[HistoryView], result: Any, exc: BaseException | None) -> None:
        if exc is not None and not isinstance(exc, GatewayError):
            log.error("metrics history query failed: %r", exc)
            exc = GatewayError(E_INTERNAL, "metrics history query failed")
        if waiter.done():
            return
        if exc is not None:
            waiter.set_exception(exc)
        else:
            waiter.set_result(result)

    def _opened(self, info: _FileInfo | None, exc: BaseException | None) -> None:
        store = self._store
        assert store is not None
        if isinstance(exc, StoreRefused):
            log.warning("metrics history is off (%s): %s is left untouched", exc.reason, store.path)
            self.state, self.reason = "disabled", exc.reason
            self._queue.clear()
            self._end_reads()
            self._give_up_recovery()
            executor, self._executor = self._executor, None
            if executor is not None:
                executor.shutdown(wait=False)
        elif exc is not None:
            self._back_off(exc)
        else:
            self._file = info
            self.boot_id = store.boot_id
            self.state, self.reason = store.state, None
            self._failed_in_a_row = 0

    def _written(self, result: tuple[AppendResult, _FileInfo | None] | None, exc: BaseException | None) -> None:
        res, info = result if result is not None else (AppendResult("failed", "ok", repr(exc)), None)
        if info is not None:
            self._file = info
        if res.outcome == "failed":
            self._attempts += 1
            self._retry_mono = self._clock.mono() + RETRY_S
            self._warn("writing a metrics batch failed: %s", res.error)
            if self._attempts < MAX_ATTEMPTS:
                return
        self._head = None
        self._count(res.outcome)
        if res.outcome == "failed":
            self._failed_in_a_row += 1
            if self._failed_in_a_row >= MAX_FAILED_IN_A_ROW:
                self._back_off(None)
            return
        self._failed_in_a_row = 0
        self.state = res.state
        if res.outcome == "skipped":
            self._warn("metrics history is paused (%s)", res.state)
            return
        self.last_ok_us = self._clock.now_us()
        self._over_capacity = info is not None and info.needs_capacity
        today, cutoff_us = self._retention_cutoff()
        if today != self._cleaned_day:  # once a day, after the first batch written on it
            self._cleaned_day = today
            self._expired_before_us = cutoff_us

    def _recovered(self, totals: DayTotals | None, exc: BaseException | None) -> None:
        if exc is not None:
            self._warn("reading today's earlier metrics failed: %r", exc)
        span, self._recover = self._recover, None
        if span is not None:
            self._on_recovered(span.day, totals)

    def _give_up_recovery(self) -> None:
        span, self._recover = self._recover, None
        if span is not None:
            self._on_recovered(span.day, None)

    def _cleaned(self, more: bool | None, exc: BaseException | None) -> None:
        if more:
            return
        if exc is not None:
            self._warn("cleaning up the metrics history failed: %r", exc)
        # Capacity is judged again after the next write; an unfinished retention run continues tomorrow.
        if self._over_capacity:
            self._over_capacity = False
        else:
            self._expired_before_us = None

    def _back_off(self, exc: BaseException | None) -> None:
        store = self._store
        assert store is not None
        self._warn("metrics history is suspended for %.0f s (%r)", BACKOFF_S, exc)
        self.state, self.reason = "backoff", None
        self._reopen_mono = self._clock.mono() + BACKOFF_S
        self._end_reads()
        if exc is None:  # a failed open has closed everything already
            self._run("suspend", store.disconnect)

    def _end_reads(self) -> None:
        for q, fut in self._reads:
            if not fut.done():
                fut.set_result(unavailable(q))
        self._reads.clear()

    def _count(self, result: str) -> None:
        self.counts[result] += 1
        self._batches.inc(result)

    def _warn(self, msg: str, *args: object) -> None:
        now = self._clock.mono()
        if now - self._warned_mono >= WARN_PERIOD_S:
            self._warned_mono = now
            log.warning(msg, *args)

    def _collect(self, out: GaugeWriter) -> None:
        out.set("metrics_store", _STATE_CODE[self.state], field="state")
        out.set("metrics_store", self.pending, field="pending")
        if self.last_ok_us is not None:
            out.set("metrics_store", max(0, self._clock.now_us() - self.last_ok_us) // 1_000_000, field="last_ok_age_s")
        if self._file is not None:
            out.set("metrics_store", self._file.live_bytes, field="live_bytes")

    # ---- on the worker thread

    @staticmethod
    def _info(store: MetricsStore) -> _FileInfo:
        bounds = store.bounds()
        return _FileInfo(store.live_bytes(), bounds[0] if bounds is not None else None, store.needs_capacity())

    def _open(self, store: MetricsStore) -> _FileInfo:
        store.open()
        return self._info(store)

    def _write(self, store: MetricsStore, batch: Batch) -> tuple[AppendResult, _FileInfo | None]:
        res = store.append(self._encode(batch))
        return res, self._info(store) if res.outcome == "ok" else None

    @staticmethod
    def _clean(store: MetricsStore, capacity: bool, expired_before_us: int | None) -> bool:
        """One transaction; returns whether there is more to do."""
        if not store.has_space():
            return False
        if capacity:
            return store.prune_oldest(None) > 0 and not store.below_target()
        assert expired_before_us is not None
        if store.prune_oldest(expired_before_us) > 0:
            return True
        try:
            with store.time_limit(CLEANUP_LIMIT_S):
                store.prune_leftovers(expired_before_us)
        except sqlite3.Error as exc:
            if exc.sqlite_errorcode != sqlite3.SQLITE_INTERRUPT:
                raise
        return False

    def _encode(self, batch: Batch) -> BatchRows:
        values: list[tuple[str, int, str, int, int]] = []

        def text(key: Any, labels: Callable[[], dict[str, str]]) -> str:
            known = self._labels.get(key)
            if known is None:
                known = json.dumps(labels(), ensure_ascii=False, sort_keys=True, separators=(",", ":"))
                self._labels[key] = known
            return known

        for key, n in batch.counters:
            values.append((key[0], KIND_COUNTER, text(key, partial(self._registry.labels_of, key)), 0, n))
        for key, cell in batch.histograms:
            labels = text(key, partial(self._registry.labels_of, key))
            values.extend((key[0], KIND_HISTOGRAM, labels, i, v) for i, v in enumerate(cell[:COUNT_SLOT]) if v)
        for gauge, last, peak in batch.gauges:
            labels = text(gauge, partial(dict, gauge[1]))
            values.append((gauge[0], KIND_GAUGE, labels, 0, last))
            values.append((gauge[0], KIND_GAUGE, labels, 1, peak))
        return BatchRows(batch.seq, batch.start_us, batch.end_us, batch.flags, values)
