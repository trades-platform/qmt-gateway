"""Event-loop side of the gateway metrics: snapshot ring, live windows, day accumulator, and minute batches.

``tick`` runs on the 100 ms ticker. Every 10 s it samples the gauges and stores a snapshot of the cumulative values;
short windows are the difference between the current values and an old snapshot.

Values are also cut at each wall-clock minute so that an event is attributed to the minute, and the day, in which it
happened. Shortly before a boundary the hub installs ``Registry.guard``: the first record after the boundary then cuts
before it is applied. Only when the loop was blocked across the boundary, so that no tick could install the guard, may
events of the new minute end up in the old batch. That batch is flagged ``LATE_CUT``.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta
import hashlib
import hmac
import json
import logging
import re
from typing import Final, Literal, cast, get_args

import msgspec

from qmt_gateway.clock import Clock
from qmt_gateway.config import MetricsConfig
from qmt_gateway.constants import E_INVALID_PARAM, E_NOT_FOUND
from qmt_gateway.core.alerts import AlertRecord, AlertSink
from qmt_gateway.core.metrics_history import MAX_RANGE_S, STEPS_S, HistoryQuery, HistoryView, align, invalid
from qmt_gateway.core.metrics_persist import DaySpan, MetricsPersistence
from qmt_gateway.core.metrics_summary import build_summary
from qmt_gateway.core.order_watch import AttentionView
from qmt_gateway.domain.accounts import AccountRef
from qmt_gateway.errors import GatewayError
from qmt_gateway.storage.metrics_store import KIND_COUNTER, KIND_GAUGE, KIND_HISTOGRAM, DayTotals
from qmt_gateway.telemetry import (
    COUNT_SLOT,
    HISTOGRAM_SLOTS,
    N_BUCKETS,
    SUM_SLOT,
    GaugeKey,
    Registry,
    SeriesKey,
    Totals,
    bucket_bound,
    percentile,
)

log = logging.getLogger("qmt_gateway.core.metrics_hub")
summary_log = logging.getLogger("qmt_gateway.metrics")

Window = Literal["1m", "5m", "15m", "day"]
OriginFilter = Literal["real", "diag", "all"]

_MINUTE_US: Final = 60_000_000
_SNAPSHOT_INTERVAL_US: Final = 10_000_000
_MAX_SNAPSHOTS: Final = 91  # 90 intervals cover the longest short window
_ARM_BEFORE_US: Final = 300_000
_CLOCK_STEP_US: Final = 2_000_000
_WINDOW_US: Final[Mapping[str, int]] = {"1m": _MINUTE_US, "5m": 5 * _MINUTE_US, "15m": 15 * _MINUTE_US}
_ALERT_CODE_RE: Final = re.compile(r"[A-Z][A-Z0-9_]{2,47}")
_MAX_ALERT_CODES: Final = 200
_VIEW_CACHE_US: Final = 1_000_000
_ZERO_HISTOGRAM: Final = (0,) * HISTOGRAM_SLOTS

# Batch flags. Any of the last three means the interval cannot be trusted to match its events exactly.
EDGE: Final = 1  # first batch after start or last before stop, shorter than a minute
LATE_CUT: Final = 2
MULTI_MINUTE: Final = 4
CLOCK_STEP: Final = 8


@dataclass(frozen=True, slots=True)
class Batch:
    """Changes within ``[start_us, end_us)``. ``seq`` is never reused, so a missing one is a lost batch."""

    seq: int
    start_us: int
    end_us: int
    flags: int
    counters: tuple[tuple[SeriesKey, int], ...]
    histograms: tuple[tuple[SeriesKey, tuple[int, ...]], ...]
    gauges: tuple[tuple[GaugeKey, int, int], ...]  # (key, last, max)


@dataclass(frozen=True, slots=True)
class _Snapshot:
    mono_us: int
    totals: Totals
    gauges: Mapping[GaugeKey, int]


class CounterView(msgspec.Struct, frozen=True):
    name: str
    labels: dict[str, str]
    total: int
    delta: int


class GaugeView(msgspec.Struct, frozen=True):
    name: str
    labels: dict[str, str]
    value: int
    max: int | None


class HistogramView(msgspec.Struct, frozen=True):
    name: str
    labels: dict[str, str]
    n: int
    sum_us: int
    p50: int | None
    p95: int | None
    p99: int | None
    max_le: int
    over: bool  # samples above the largest finite bound: a value equal to that bound means "more than"
    buckets: list[int]


class WindowView(msgspec.Struct, frozen=True):
    """Activity within one window. Counters and histograms without activity are omitted."""

    window: Window
    window_ms: int
    covered_ms: int
    uncovered_ms: int
    partial: bool
    partial_reasons: list[str]
    counters: list[CounterView]
    gauges: list[GaugeView]
    histograms: list[HistogramView]


class StoreView(msgspec.Struct, frozen=True):
    """State of the metrics database; ``reason`` tells why it is ``disabled``."""

    state: str
    reason: str | None
    last_ok_us: int | None
    pending: int
    dropped_batches: int
    failed_batches: int
    skipped_batches: int
    oldest_us: int | None
    live_bytes: int | None
    max_bytes: int
    retention_days: int


class AttentionOnlyView(msgspec.Struct, frozen=True):
    server_us: int
    started_us: int
    boot_id: int | None
    attention: AttentionView
    store: StoreView
    schema: int = 1


class MetricsView(msgspec.Struct, frozen=True):
    server_us: int
    started_us: int
    boot_id: int | None  # assigned by the metrics database
    window: Window
    window_ms: int
    covered_ms: int
    uncovered_ms: int
    partial: bool
    partial_reasons: list[str]
    origin: OriginFilter
    shared_names: list[str]  # without an origin: not filtered, and not to be read as real calls
    accounts: dict[str, str]  # account key -> alias
    counters: list[CounterView]
    gauges: list[GaugeView]
    histograms: list[HistogramView]
    dropped_series: int  # writes that ended in an overflow series since start
    attention: AttentionView
    store: StoreView
    schema: int = 1


def _keeps(labels: Mapping[str, str], origin: OriginFilter) -> bool:
    value = labels.get("origin")
    return value is None or origin == "all" or (value == "diag") is (origin == "diag")


def safe_account_keys(accounts: Iterable[AccountRef], secret: str) -> dict[str, str]:
    """Label value of each account alias.

    An alias may be, or contain, the broker's account number, which must never reach a label. Such aliases are
    replaced by a keyed hash; ``secret`` (the database uuid) keeps it from being reversed by trying numbers.
    """
    accts = list(accounts)
    numbers = {a.broker_account_id for a in accts if a.broker_account_id}
    out: dict[str, str] = {}
    for acct in accts:
        alias = acct.account_id
        if "a" <= alias[:1] <= "z" and not any(number in alias for number in numbers):
            out[alias] = alias
        else:
            digest = hmac.new(secret.encode(), alias.encode(), hashlib.sha256).hexdigest()
            out[alias] = f"acct-{digest[:10]}"
    return out


def _delta(now: tuple[int, ...], base: tuple[int, ...]) -> tuple[int, ...]:
    return tuple(a - b for a, b in zip(now, base))


def _counter_deltas(now: Totals, base: Totals) -> list[tuple[SeriesKey, int]]:
    return [(k, d) for k, v in now.counters.items() if (d := v - base.counters.get(k, 0)) > 0]


def _histogram_deltas(now: Totals, base: Totals) -> list[tuple[SeriesKey, tuple[int, ...]]]:
    out = []
    for key, cell in now.histograms.items():
        old = base.histograms.get(key, _ZERO_HISTOGRAM)
        if cell[COUNT_SLOT] > old[COUNT_SLOT]:
            out.append((key, _delta(cell, old)))
    return out


class MetricsHub:
    """Owns the metric registry of one gateway and everything derived from it."""

    def __init__(
        self,
        config: MetricsConfig,
        *,
        clock: Clock,
        on_batch: Callable[[Batch], None] | None = None,
        agents: Iterable[str] = (),
    ) -> None:
        """``on_batch`` receives every minute batch until ``attach_store`` takes its place."""
        self.registry = Registry(enabled=config.enabled)
        self.account_keys: dict[str, str] = {}  # account alias -> label value; set once the database is open
        self.attention_source: Callable[[], AttentionView] | None = None
        self._config = config
        self._agents = tuple(agents)
        self._view_cache: dict[tuple[Window, OriginFilter], tuple[int, WindowView]] = {}
        self._clock = clock
        self._on_batch = on_batch
        now_us = clock.now_us()
        mono_us = self._mono_us()
        self.started_us = now_us
        totals = self.registry.totals()

        self._ring: deque[_Snapshot] = deque([_Snapshot(mono_us, totals, {})], maxlen=_MAX_SNAPSHOTS)
        self._next_snapshot_us = mono_us

        self._seq = 0
        self._batch_start_us = now_us
        self._batch_base = totals
        self._batch_gauges: dict[GaugeKey, tuple[int, int]] = {}
        self._boundary_us = now_us - now_us % _MINUTE_US + _MINUTE_US
        # Both clocks as of the last cut; their later disagreement reveals a wall-clock step.
        self._cut_wall_us = now_us
        self._cut_mono_us = mono_us

        self._summary_from: tuple[int, Totals] = (now_us, totals)
        self._summary_to: tuple[int, Totals] | None = None

        self._day = self._local_date(now_us)
        self._day_base = totals
        self._day_from_us = now_us
        self._day_late_cut = False
        # Recorded today by earlier processes; known once the database has been read, and empty for later days.
        self._store: MetricsPersistence | None = None
        self._earlier: DayTotals | None = None
        self._earlier_values: list[tuple[str, int, dict[str, str], int, int]] = []
        self._recovering = False

    # ---- database

    def attach_store(self, store: MetricsPersistence) -> None:
        self._store = store
        self._on_batch = store.submit

    def start(self) -> None:
        """Open the database in the background (needs the running event loop)."""
        if self._store is None or self._store.state == "disabled" or not self.registry.enabled:
            return
        self._recovering = True
        self._store.start(DaySpan(self._day, self._day_start_us(self._day), self._day_start_us(self._day, 1)))

    async def stop(self) -> None:
        """Hand over the unfinished minute and close the database."""
        if self._store is None:
            return
        now_us = self._clock.now_us()
        if self.registry.enabled:
            self._cut_if_due(now_us)
            self.registry.guard = None
            if now_us > self._batch_start_us:
                self._close_batch(now_us, EDGE if now_us - self._batch_start_us < _MINUTE_US else 0)
        await self._store.stop()

    def on_recovered(self, day: date, totals: DayTotals | None) -> None:
        if day != self._day or not self._recovering:
            return  # midnight has passed meanwhile: these are yesterday's numbers
        self._recovering = False
        self._earlier = totals
        if totals is not None:
            self._earlier_values = [
                (name, kind, json.loads(labels), slot, value) for name, kind, labels, slot, value in totals.values
            ]
            self._view_cache.clear()

    def retention_cutoff(self) -> tuple[date, int]:
        """Today, and the local midnight before which batches have expired."""
        today = self._local_date(self._clock.now_us())
        return today, self._day_start_us(today, -self._config.store.retention_days)

    def watch_alerts(self, alerts: AlertSink) -> None:
        """Count every alert. Codes also come from Agents, so only a bounded number of plausible ones gets a label."""
        codes: set[str] = set()
        counter = self.registry.counter(
            "alert_total",
            ("code", "level"),
            {"code": codes, "level": ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")},
        )

        def count(rec: AlertRecord) -> None:
            if len(codes) < _MAX_ALERT_CODES and _ALERT_CODE_RE.fullmatch(rec.code):
                codes.add(rec.code)
            counter.inc(rec.code, rec.level.upper())

        alerts.add_hook(count)

    # ---- ticker

    def tick(self) -> None:
        if not self.registry.enabled:
            return
        now_us = self._clock.now_us()
        self._cut_if_due(now_us)
        if self.registry.guard is None and self._boundary_us - now_us < _ARM_BEFORE_US:
            self.registry.guard = self._guard
        mono_us = self._mono_us()
        if mono_us >= self._next_snapshot_us:
            # Not on a fixed grid: intervals of at least 10 s keep the full ring at least 15 minutes long.
            self._next_snapshot_us = mono_us + _SNAPSHOT_INTERVAL_US
            self._take_snapshot(mono_us)
        if self._summary_to is not None:
            self._log_summary(self._summary_to)
        if self._store is not None:
            self._store.tick()

    def _log_summary(self, end: tuple[int, Totals]) -> None:
        self._summary_to = None
        (start_us, base), (end_us, totals) = self._summary_from, end
        period_s = self._config.summary_log_s
        # Up to a minute means one line per minute cut, also after the first, shorter minute.
        if period_s == 0 or (period_s > 60 and end_us - start_us < period_s * 1_000_000):
            return
        self._summary_from = end
        try:
            line = build_summary(
                self.registry,
                _counter_deltas(totals, base),
                _histogram_deltas(totals, base),
                self._ring[-1].gauges,
                seconds=max(1, round((end_us - start_us) / 1_000_000)),
                agents=self._agents,
                store=self._store_view().state,
            )
        except Exception:
            self.registry.drop("exception")
            log.exception("metrics summary failed")
            return
        summary_log.info("METRICS %s", line)

    def _take_snapshot(self, mono_us: int) -> None:
        gauges = self.registry.collect()
        for key, value in gauges.items():
            seen = self._batch_gauges.get(key)
            self._batch_gauges[key] = (value, value if seen is None else max(seen[1], value))
        self._ring.append(_Snapshot(mono_us, self.registry.totals(), gauges))

    # ---- minute boundaries

    def _guard(self) -> None:
        now_us = self._clock.now_us()
        if now_us >= self._boundary_us:
            self._cut(now_us)

    def _cut_if_due(self, now_us: int) -> None:
        # The second condition is a wall clock set back; small corrections are left to the regular cut.
        if now_us >= self._boundary_us or self._boundary_us - now_us > _MINUTE_US + _CLOCK_STEP_US:
            self._cut(now_us)

    def _cut(self, now_us: int) -> None:
        # An armed guard has seen no record since the boundary, so cutting at the boundary is exact however late.
        exact = self.registry.guard is not None
        self.registry.guard = None
        mono_us = self._mono_us()
        elapsed_us = mono_us - self._cut_mono_us
        flags = CLOCK_STEP if abs(now_us - self._cut_wall_us - elapsed_us) > _CLOCK_STEP_US else 0
        minute_us = now_us - now_us % _MINUTE_US
        boundary_us = self._boundary_us
        self._boundary_us = minute_us + _MINUTE_US
        self._cut_wall_us = now_us
        self._cut_mono_us = mono_us

        if now_us < boundary_us:
            # Set back: the interval is rebuilt from the monotonic clock and may overlap earlier batches.
            self._batch_start_us = min(self._batch_start_us, now_us - max(1, elapsed_us))
            self._close_batch(now_us, flags)
        elif exact:
            self._close_batch(boundary_us, flags)
            if minute_us > boundary_us:
                # Whole minutes went by without a record. Close them too, or the next event would be
                # attributed to the minute (or the day) in which the stall began.
                self._close_batch(minute_us, flags)
        else:
            self._close_batch(now_us, flags | LATE_CUT)

    def _close_batch(self, end_us: int, flags: int) -> None:
        start_us = self._batch_start_us
        base = self._batch_base
        gauges = self._batch_gauges
        totals = self.registry.totals()
        self._seq += 1
        self._batch_start_us = end_us
        self._batch_base = totals
        self._batch_gauges = {}
        if end_us // _MINUTE_US - start_us // _MINUTE_US > 1:
            flags |= MULTI_MINUTE
        if self._seq == 1 and end_us - start_us < _MINUTE_US:
            flags |= EDGE
        self._roll_day(end_us, totals, late=bool(flags & LATE_CUT))
        # Written by the next tick: this may run inside a record call, in the middle of placing an order.
        self._summary_to = (end_us, totals)
        if self._on_batch is None:
            return
        batch = Batch(
            seq=self._seq,
            start_us=start_us,
            end_us=end_us,
            flags=flags,
            counters=tuple(_counter_deltas(totals, base)),
            histograms=tuple(_histogram_deltas(totals, base)),
            gauges=tuple((key, last, peak) for key, (last, peak) in gauges.items()),
        )
        try:
            self._on_batch(batch)
        except Exception:
            log.exception("metrics batch %d could not be handed over", batch.seq)

    def _roll_day(self, start_us: int, totals: Totals, *, late: bool) -> None:
        """Start a new day when the batch beginning at ``start_us`` belongs to another local date."""
        day = self._local_date(start_us)
        if day == self._day:
            return
        # After a step back to an earlier date, only the time from now on is known to belong to it.
        self._day_from_us = self._day_start_us(day) if day > self._day else start_us
        self._day = day
        self._day_base = totals
        self._day_late_cut = late
        self._earlier, self._earlier_values, self._recovering = None, [], False

    # ---- windows

    def window_view(self, window: Window = "5m") -> WindowView:
        """Current values of one window, over all origins and sorted by name and label values.

        ``1m``/``5m``/``15m`` only know this process. ``day`` includes earlier processes of the same trading database.
        """
        now_us = self._clock.now_us()
        if self.registry.enabled:
            self._cut_if_due(now_us)
        now = self.registry.totals()
        latest = self._ring[-1].gauges
        peaks: dict[GaugeKey, int] | None = None
        reasons: list[str] = []
        counters: dict[SeriesKey, int]
        histograms: dict[SeriesKey, tuple[int, ...]]
        if window == "day":
            base = self._day_base
            window_us = max(0, now_us - self._day_start_us(self._day))
            earlier = self._earlier
            covered_us = max(0, now_us - self._day_from_us) + (earlier.covered_us if earlier is not None else 0)
            covered_us = min(window_us, covered_us)
            if self._recovering:
                reasons.append("recovering")
            elif self._store is None or self._store.state == "disabled":
                reasons.append("no_store")
            if covered_us < window_us:
                reasons.append("downtime")
            if earlier is not None and earlier.lost_batches:
                reasons.append("lost_batches")
            if earlier is not None and earlier.inexact:
                reasons.append("incomplete_batches")
            if self._day_late_cut:
                reasons.append("late_cut")
            if earlier is not None and earlier.other_epoch:
                reasons.append("epoch_changed")
        else:
            window_us = _WINDOW_US[window]
            oldest_us = self._mono_us() - window_us
            snap = next((s for s in reversed(self._ring) if s.mono_us <= oldest_us), self._ring[0])
            base = snap.totals
            covered_us = min(window_us, window_us + oldest_us - snap.mono_us)
            if covered_us < window_us:
                reasons.append("warming_up")
            peaks = {}
            for s in self._ring:
                if s.mono_us >= oldest_us:
                    for key, value in s.gauges.items():
                        peaks[key] = max(value, peaks.get(key, value))
        counters = dict(_counter_deltas(now, base))
        histograms = dict(_histogram_deltas(now, base))
        if window == "day":
            self._add_earlier(counters, histograms)
        window_ms = window_us // 1000
        covered_ms = covered_us // 1000
        return WindowView(
            window=window,
            window_ms=window_ms,
            covered_ms=covered_ms,
            uncovered_ms=window_ms - covered_ms,
            partial=bool(reasons),
            partial_reasons=reasons,
            counters=[
                CounterView(key[0], self.registry.labels_of(key), now.counters.get(key, 0), delta)
                for key, delta in sorted(counters.items())
            ],
            gauges=[
                GaugeView(name, dict(labels), value, None if peaks is None else peaks.get((name, labels), value))
                for (name, labels), value in sorted(latest.items())
            ],
            histograms=[self._histogram_view(key, cell) for key, cell in sorted(histograms.items())],
        )

    def _add_earlier(self, counters: dict[SeriesKey, int], histograms: dict[SeriesKey, tuple[int, ...]]) -> None:
        cells: dict[SeriesKey, list[int]] = {}
        for name, kind, labels, slot, value in self._earlier_values:
            known = self.registry.describe(name)
            if known is None or known[0] is not (kind == KIND_HISTOGRAM) or set(known[1]) != set(labels):
                continue  # not recorded by this version
            key = (name, tuple(labels[label] for label in known[1]))
            if kind == KIND_COUNTER:
                counters[key] = counters.get(key, 0) + value
                continue
            cell = cells.setdefault(key, list(histograms.get(key, _ZERO_HISTOGRAM)))
            cell[slot] += value
            if slot < N_BUCKETS:
                cell[COUNT_SLOT] += value
        histograms.update((key, tuple(cell)) for key, cell in cells.items())

    async def metrics_history(
        self,
        *,
        name: str,
        from_s: int,
        to_s: int,
        step: str = "5m",
        epoch: str | None = None,
        origin: str = "real",
        filters: Mapping[str, str] | None = None,
        group_by: Iterable[str] | None = None,
    ) -> HistoryView:
        """Body of ``GET /api/v1/metrics/history``."""
        if not self.registry.enabled or self._store is None:
            raise GatewayError(E_NOT_FOUND, "metrics are disabled")
        step_s = STEPS_S.get(step)
        if step_s is None:
            raise invalid("step", "invalid step")
        if origin not in get_args(OriginFilter):
            raise invalid("origin", "invalid origin")
        if not 0 <= from_s < to_s <= 1 << 40:
            raise invalid("from", "from must be before to")
        if to_s - from_s > MAX_RANGE_S:
            raise invalid("from", "the range is longer than 90 days")
        known: tuple[int, tuple[str, ...]] | None = None
        if (metric := self.registry.describe(name)) is not None:
            known = (KIND_HISTOGRAM if metric[0] else KIND_COUNTER), metric[1]
        elif (gauge := next((labels for n, labels in self._ring[-1].gauges if n == name), None)) is not None:
            known = KIND_GAUGE, tuple(label for label, _value in gauge)
        offset = datetime.fromtimestamp(self._clock.now_us() // 1_000_000, tz=self._clock.tz).utcoffset()
        tz_offset_s = int(offset.total_seconds()) if offset is not None else 0
        lo, hi = align(from_s, to_s, step_s, tz_offset_s)
        return await self._store.history(
            HistoryQuery(
                name=name,
                from_s=lo,
                to_s=hi,
                step_s=step_s,
                tz_offset_s=tz_offset_s,
                epoch=epoch,
                origin=origin,
                filters=dict(filters or {}),
                group_by=None if group_by is None else tuple(dict.fromkeys(group_by)),
                known=known,
            )
        )

    def metrics_view(
        self, window: str = "5m", origin: str = "real", only: str | None = None
    ) -> MetricsView | AttentionOnlyView:
        """Body of ``GET /api/v1/metrics``. Windows are reused for 1 s; ``attention`` is always current."""
        if not self.registry.enabled:
            raise GatewayError(E_NOT_FOUND, "metrics are disabled")
        for name, value, allowed in (
            ("window", window, get_args(Window)),
            ("origin", origin, get_args(OriginFilter)),
            ("only", only, (None, "attention")),
        ):
            if value not in allowed:
                raise GatewayError(E_INVALID_PARAM, f"invalid {name}", data={"field": name})
        server_us = self._clock.now_us()
        if only is not None:
            return AttentionOnlyView(server_us, self.started_us, self._boot_id, self._attention(), self._store_view())
        flt = cast(OriginFilter, origin)
        view = self._cached_window(cast(Window, window), flt)
        shared = self.registry.shared_names() | {g.name for g in view.gauges if "origin" not in g.labels}
        return MetricsView(
            server_us=server_us,
            started_us=self.started_us,
            boot_id=self._boot_id,
            window=view.window,
            window_ms=view.window_ms,
            covered_ms=view.covered_ms,
            uncovered_ms=view.uncovered_ms,
            partial=view.partial,
            partial_reasons=view.partial_reasons,
            origin=flt,
            shared_names=sorted(shared),
            accounts={key: alias for alias, key in self.account_keys.items()},
            counters=view.counters,
            gauges=view.gauges,
            histograms=view.histograms,
            dropped_series=self.registry.totals().counters[(self.registry.dropped.name, ("series_cap",))],
            attention=self._attention(),
            store=self._store_view(),
        )

    def _cached_window(self, window: Window, origin: OriginFilter) -> WindowView:
        mono_us = self._mono_us()
        cached = self._view_cache.get((window, origin))
        if cached is not None and 0 <= mono_us - cached[0] < _VIEW_CACHE_US:
            return cached[1]
        full = self.window_view(window)
        view = msgspec.structs.replace(
            full,
            counters=[c for c in full.counters if _keeps(c.labels, origin)],
            gauges=[g for g in full.gauges if _keeps(g.labels, origin)],
            histograms=[h for h in full.histograms if _keeps(h.labels, origin)],
        )
        self._view_cache[(window, origin)] = (mono_us, view)
        return view

    def _attention(self) -> AttentionView:
        if self.attention_source is None:
            raise RuntimeError("no attention source")
        return self.attention_source()

    @property
    def _boot_id(self) -> int | None:
        return self._store.boot_id if self._store is not None else None

    def _store_view(self) -> StoreView:
        cfg, store = self._config.store, self._store
        if store is None:
            return StoreView("disabled", None, None, 0, 0, 0, 0, None, None, cfg.max_bytes, cfg.retention_days)
        return StoreView(
            state="disabled" if store.state == "opening" else store.state,
            reason=store.reason,
            last_ok_us=store.last_ok_us,
            pending=store.pending,
            dropped_batches=store.counts["dropped"],
            failed_batches=store.counts["failed"],
            skipped_batches=store.counts["skipped"],
            oldest_us=store.oldest_us,
            live_bytes=store.live_bytes,
            max_bytes=cfg.max_bytes,
            retention_days=cfg.retention_days,
        )

    def _histogram_view(self, key: SeriesKey, cell: tuple[int, ...]) -> HistogramView:
        buckets = list(cell[:N_BUCKETS])
        return HistogramView(
            name=key[0],
            labels=self.registry.labels_of(key),
            n=cell[COUNT_SLOT],
            sum_us=cell[SUM_SLOT],
            p50=percentile(buckets, 50),
            p95=percentile(buckets, 95),
            p99=percentile(buckets, 99),
            max_le=bucket_bound(max(i for i, count in enumerate(buckets) if count)),
            over=buckets[-1] > 0,
            buckets=buckets,
        )

    # ---- time helpers

    def _mono_us(self) -> int:
        return round(self._clock.mono() * 1_000_000)

    def _local_date(self, us: int) -> date:
        return datetime.fromtimestamp(us // 1_000_000, tz=self._clock.tz).date()

    def _day_start_us(self, day: date, offset_days: int = 0) -> int:
        day += timedelta(days=offset_days)
        midnight = datetime(day.year, day.month, day.day, tzinfo=self._clock.tz)
        return int(midnight.timestamp()) * 1_000_000
