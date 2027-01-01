"""In-process metric primitives: counters, fixed-bucket histograms, and the origin of the current call.

Standard library only, and no imports from this package, so every layer may use it. Everything here runs on the event
loop thread: there are no locks. Recording never raises into the caller; internal failures are counted in
``metrics_dropped_total`` instead. The module never reads a clock, callers pass measured durations.
"""

from __future__ import annotations

from bisect import bisect_left
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from contextvars import Context, ContextVar, Token, copy_context
from dataclasses import dataclass
from typing import Final, TypeVar

ORIGINS: Final = ("strategy", "web", "internal", "diag")
OTHER: Final = "_other"
# Marks a call made for diag and other work at once. Not an origin: such calls are counted in a metric of their own.
MIXED_ORIGIN: Final = "mixed"
# Inclusive upper bounds; an 18th bucket takes everything above the last one.
BUCKETS_US: Final = (
    100, 250, 500, 1_000, 2_000, 5_000, 10_000, 25_000, 50_000, 100_000,
    250_000, 500_000, 1_000_000, 2_000_000, 5_000_000, 10_000_000, 30_000_000,
)  # fmt: skip
N_BUCKETS: Final = len(BUCKETS_US) + 1
# A histogram series is its buckets followed by the sum (µs) and the number of samples.
SUM_SLOT: Final = N_BUCKETS
COUNT_SLOT: Final = N_BUCKETS + 1
HISTOGRAM_SLOTS: Final = N_BUCKETS + 2

DROP_REASONS: Final = ("series_cap", "negative", "unattributed", "exception")
MAX_COUNTER_SERIES: Final = 2000
MAX_HISTOGRAM_SERIES: Final = 300
# Fewer samples than this make the percentile meaningless.
MIN_SAMPLES: Final[Mapping[int, int]] = {50: 5, 95: 20, 99: 100}

SeriesKey = tuple[str, tuple[str, ...]]  # (metric name, label values in declaration order)
GaugeKey = tuple[str, tuple[tuple[str, str], ...]]  # (metric name, sorted (label, value) pairs)

_origin: ContextVar[str] = ContextVar("qgw_metrics_origin", default="internal")


def current_origin() -> str:
    return _origin.get()


def set_origin(value: str) -> Token[str]:
    return _origin.set(value)


def reset_origin(token: Token[str]) -> None:
    _origin.reset(token)


def internal_context() -> Context:
    """Copy of the current context with the origin reset, for background tasks that outlive their trigger."""
    ctx = copy_context()
    ctx.run(_origin.set, "internal")
    return ctx


def merge_origins(origins: Iterable[str]) -> str:
    """Origin of one call serving several requests; real traffic of different origins becomes ``internal``."""
    distinct = set(origins)
    if len(distinct) == 1:
        return distinct.pop()
    if "diag" in distinct or MIXED_ORIGIN in distinct:
        return MIXED_ORIGIN
    return "internal"


def bucket_bound(index: int) -> int:
    """Upper bound of a bucket; the overflow bucket reports the largest finite bound."""
    return BUCKETS_US[min(index, len(BUCKETS_US) - 1)]


def percentile(buckets: Sequence[int], pct: int, *, min_samples: int | None = None) -> int | None:
    """Upper bound of the bucket holding the ``pct`` rank, or None with too few samples (see ``MIN_SAMPLES``)."""
    n = sum(buckets)
    if n < max(1, MIN_SAMPLES.get(pct, 1) if min_samples is None else min_samples):
        return None
    rank = max(1, (n * pct + 99) // 100)
    seen = 0
    for i, count in enumerate(buckets):
        seen += count
        if seen >= rank:
            return bucket_bound(i)
    return None


@dataclass(frozen=True, slots=True)
class Totals:
    """Cumulative values since process start."""

    counters: Mapping[SeriesKey, int]
    histograms: Mapping[SeriesKey, tuple[int, ...]]


class GaugeWriter:
    """Collects the gauge values of one sampling round. A value that is not set is not reported, 0 is a value."""

    def __init__(self, on_bad_value: Callable[[], None]) -> None:
        self.values: dict[GaugeKey, int] = {}
        self._on_bad_value = on_bad_value

    def set(self, name: str, value: int, /, **labels: str) -> None:
        if not isinstance(value, int):
            self._on_bad_value()
            return
        self.values[(name, tuple(sorted(labels.items())))] = int(value)


class _Metric:
    """Series lookup shared by counters and histograms."""

    _width: int

    def __init__(
        self,
        registry: Registry,
        name: str,
        labels: tuple[str, ...],
        allowed: Mapping[str, Collection[str]],
        store: dict[SeriesKey, list[int]],
        max_series: int,
    ) -> None:
        self.name = name
        self.labels = labels
        self._registry = registry
        self._allowed = allowed
        self._series: dict[tuple[str, ...], list[int]] = {}
        self._store = store
        self._max_series = max_series

    def _resolve(self, values: tuple[str, ...]) -> list[int]:
        """Cell for label values that have no series of their own yet.

        Values mapped to ``_other`` are looked up again each time, so a label value that becomes allowed later
        gets its own series.
        """
        if len(values) != len(self.labels):
            raise ValueError(f"{self.name}: expected {len(self.labels)} label values")
        key: list[str] = []
        for label, value in zip(self.labels, values):
            if label == "origin":
                if value not in ORIGINS:
                    self._registry.drop("exception")
                    value = "internal"
            elif value not in self._allowed[label]:
                value = OTHER
            key.append(value)
        norm = tuple(key)
        cell = self._series.get(norm)
        if cell is not None:
            return cell
        if len(self._store) >= self._max_series:
            # Never merge origins: probe traffic must stay out of the real series even on overflow.
            overflow = tuple(v if label == "origin" else OTHER for label, v in zip(self.labels, norm))
            if overflow != norm:
                self._registry.drop("series_cap")
                norm = overflow
                cell = self._series.get(norm)
                if cell is not None:
                    return cell
        cell = [0] * self._width
        self._series[norm] = cell
        self._store[(self.name, norm)] = cell
        return cell


class Counter(_Metric):
    _width = 1

    def inc(self, *label_values: str, n: int = 1) -> None:
        reg = self._registry
        if not reg.enabled:
            return
        try:
            if reg.guard is not None:
                reg.run_guard()
            if n < 0:
                reg.drop("negative")
                return
            cell = self._series.get(label_values)
            if cell is None:
                cell = self._resolve(label_values)
            cell[0] += n
        except Exception:
            reg.drop("exception")


class Histogram(_Metric):
    _width = HISTOGRAM_SLOTS

    def observe(self, us: int, *label_values: str) -> None:
        reg = self._registry
        if not reg.enabled:
            return
        try:
            if reg.guard is not None:
                reg.run_guard()
            if us < 0:
                reg.drop("negative")
                return
            bucket = bisect_left(BUCKETS_US, us)
            cell = self._series.get(label_values)
            if cell is None:
                cell = self._resolve(label_values)
            cell[bucket] += 1
            cell[SUM_SLOT] += us
            cell[COUNT_SLOT] += 1
        except Exception:
            reg.drop("exception")


_M = TypeVar("_M", bound=_Metric)


class Registry:
    """Owns every metric of one gateway instance.

    Registering a name again with the same kind and labels returns the existing metric: a component that is rebuilt
    within the process continues its series.
    """

    def __init__(
        self,
        *,
        enabled: bool = True,
        max_counter_series: int = MAX_COUNTER_SERIES,
        max_histogram_series: int = MAX_HISTOGRAM_SERIES,
    ) -> None:
        self.enabled = enabled
        # When set, runs before a record is applied so its owner can close the previous minute first.
        self.guard: Callable[[], None] | None = None
        self._max_counter_series = max_counter_series
        self._max_histogram_series = max_histogram_series
        self._metrics: dict[str, _Metric] = {}
        self._counters: dict[SeriesKey, list[int]] = {}
        self._histograms: dict[SeriesKey, list[int]] = {}
        self._collectors: list[Callable[[GaugeWriter], None]] = []
        self.dropped = self.counter("metrics_dropped_total", ("reason",), {"reason": DROP_REASONS})
        # Created up front: counting a failure must not depend on a lookup that may itself fail.
        self._drop_cells = {reason: self.dropped._resolve((reason,)) for reason in DROP_REASONS}

    def counter(self, name: str, labels: tuple[str, ...], allowed: Mapping[str, Collection[str]]) -> Counter:
        """Register a counter.

        ``allowed`` lists the accepted values of every label but ``origin``. The collections are consulted whenever
        a new label combination appears, so an owner may update a mutable one after a configuration change.
        """
        return self._register(Counter, name, labels, allowed, self._counters, self._max_counter_series)

    def histogram(self, name: str, labels: tuple[str, ...], allowed: Mapping[str, Collection[str]]) -> Histogram:
        """Register a histogram of durations in microseconds; see ``counter`` for ``allowed``."""
        return self._register(Histogram, name, labels, allowed, self._histograms, self._max_histogram_series)

    def _register(
        self,
        kind: type[_M],
        name: str,
        labels: tuple[str, ...],
        allowed: Mapping[str, Collection[str]],
        store: dict[SeriesKey, list[int]],
        max_series: int,
    ) -> _M:
        missing = [label for label in labels if label != "origin" and label not in allowed]
        if missing:
            raise ValueError(f"metric {name}: no allowed values for labels {missing}")
        known = self._metrics.get(name)
        if known is None:
            metric = kind(self, name, labels, allowed, store, max_series)
            self._metrics[name] = metric
            return metric
        if not isinstance(known, kind) or known.labels != labels:
            raise ValueError(f"metric {name} is already registered with another kind or other labels")
        known._allowed = allowed
        return known

    def add_collector(self, fn: Callable[[GaugeWriter], None]) -> None:
        """Register a function that reports gauges; it is called once per sampling round (10 s)."""
        self._collectors.append(fn)

    def remove_collector(self, fn: Callable[[GaugeWriter], None]) -> None:
        if fn in self._collectors:
            self._collectors.remove(fn)

    def drop(self, reason: str) -> None:
        self._drop_cells[reason][0] += 1

    def run_guard(self) -> None:
        """Run the guard; a failing guard must not lose the record that triggered it."""
        try:
            if self.guard is not None:
                self.guard()
        except Exception:
            self.drop("exception")

    def collect(self) -> dict[GaugeKey, int]:
        writer = GaugeWriter(lambda: self.drop("exception"))
        if self.enabled:
            for fn in self._collectors:
                try:
                    fn(writer)
                except Exception:
                    self.drop("exception")
        return writer.values

    def totals(self) -> Totals:
        return Totals(
            counters={key: cell[0] for key, cell in self._counters.items()},
            histograms={key: tuple(cell) for key, cell in self._histograms.items()},
        )

    def shared_names(self) -> set[str]:
        """Counters and histograms without an origin: real traffic and probes cannot be told apart in them."""
        return {name for name, metric in self._metrics.items() if "origin" not in metric.labels}

    def describe(self, name: str) -> tuple[bool, tuple[str, ...]] | None:
        """(is a histogram, label names) of a registered counter or histogram."""
        metric = self._metrics.get(name)
        return None if metric is None else (isinstance(metric, Histogram), metric.labels)

    def labels_of(self, key: SeriesKey) -> dict[str, str]:
        return dict(zip(self._metrics[key[0]].labels, key[1]))
