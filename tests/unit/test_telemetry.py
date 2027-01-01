"""Metric primitives: percentiles, series limits, and the promise that recording never disturbs its caller."""

from __future__ import annotations

from typing import Any, cast

import pytest

from qmt_gateway.telemetry import BUCKETS_US, N_BUCKETS, GaugeWriter, Registry, percentile


def _counters(reg: Registry, name: str) -> dict[tuple[str, ...], int]:
    return {values: n for (metric, values), n in reg.totals().counters.items() if metric == name and n}


def test_percentile_is_the_bucket_bound_and_needs_enough_samples() -> None:
    reg = Registry()
    hist = reg.histogram("lat", (), {})
    for us in [100] * 94 + [101] * 5:  # a value equal to a bound belongs to that bucket
        hist.observe(us)
    buckets = reg.totals().histograms[("lat", ())][:N_BUCKETS]
    assert (percentile(buckets, 50), percentile(buckets, 95), percentile(buckets, 99)) == (100, 250, None)
    hist.observe(BUCKETS_US[-1] + 1)
    buckets = reg.totals().histograms[("lat", ())][:N_BUCKETS]
    assert percentile(buckets, 99) == 250
    assert percentile([0] * (N_BUCKETS - 1) + [5], 50) == BUCKETS_US[-1]
    assert percentile([4] + [0] * (N_BUCKETS - 1), 50) is None
    assert percentile([0] * N_BUCKETS, 50) is None


def test_unknown_labels_and_series_overflow_never_merge_origins() -> None:
    reg = Registry(max_counter_series=6)  # four of them are the drop reasons
    methods = {"a", "b", "c"}
    calls = reg.counter("calls", ("method", "origin"), {"method": methods})
    calls.inc("nope", "strategy")
    calls.inc("a", "strategy")
    for _ in range(2):
        calls.inc("b", "strategy")
        calls.inc("c", "diag")
    assert _counters(reg, "calls") == {("_other", "strategy"): 3, ("a", "strategy"): 1, ("_other", "diag"): 2}
    assert _counters(reg, "metrics_dropped_total") == {("series_cap",): 4}

    # A value allowed later gets its own series, also after it was seen as unknown.
    reg = Registry()
    agents = {"x"}
    calls = reg.counter("calls", ("agent", "origin"), {"agent": agents})
    calls.inc("y", "web")
    agents.add("y")
    calls.inc("y", "web")
    calls.inc("x", "bogus")
    assert _counters(reg, "calls") == {("_other", "web"): 1, ("y", "web"): 1, ("x", "internal"): 1}
    assert _counters(reg, "metrics_dropped_total") == {("exception",): 1}


def test_a_rebuilt_component_continues_its_series() -> None:
    reg = Registry()
    reg.counter("calls", ("agent",), {"agent": {"x"}}).inc("x")
    again = reg.counter("calls", ("agent",), {"agent": {"x", "y"}})
    again.inc("x")
    again.inc("y")
    assert _counters(reg, "calls") == {("x",): 2, ("y",): 1}
    with pytest.raises(ValueError, match="already registered"):
        reg.counter("calls", ("method",), {"method": {"a"}})
    with pytest.raises(ValueError, match="already registered"):
        reg.histogram("calls", ("agent",), {"agent": {"x"}})


def test_recording_and_collecting_never_raise() -> None:
    reg = Registry()
    calls = reg.counter("calls", ("method",), {"method": {"a"}})
    hist = reg.histogram("lat", ("method",), {"method": {"a"}})

    def broken_guard() -> None:
        raise RuntimeError("guard")

    reg.guard = broken_guard
    calls.inc("a")
    reg.guard = None
    assert _counters(reg, "calls") == {("a",): 1}, "the record survives a failing guard"

    calls.inc()
    calls.inc(cast(Any, ["unhashable"]))
    hist.observe(cast(Any, None), "a")
    hist.observe(-1, "a")
    assert ("lat", ("a",)) not in reg.totals().histograms

    def broken_collector(_w: GaugeWriter) -> None:
        raise RuntimeError("collector")

    def collector(w: GaugeWriter) -> None:
        w.set("depth", cast(Any, None), queue="bad")
        w.set("depth", 0, queue="ok")

    reg.add_collector(broken_collector)
    reg.add_collector(collector)
    assert reg.collect() == {("depth", (("queue", "ok"),)): 0}
    assert _counters(reg, "metrics_dropped_total") == {("exception",): 6, ("negative",): 1}
