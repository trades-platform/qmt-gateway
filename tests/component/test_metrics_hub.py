"""Metric windows and minute cuts: an event belongs to the minute and the day in which it happened."""

from __future__ import annotations

import asyncio
from datetime import datetime
from pathlib import Path

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import MetricsConfig, load_config_text
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.metrics_hub import CLOCK_STEP, EDGE, LATE_CUT, MULTI_MINUTE, Batch, MetricsHub
from qmt_gateway.service import GatewayService
from qmt_gateway.telemetry import Counter, GaugeWriter
from tests.helpers.metrics_kit import counts

MINUTE_US = 60_000_000


def _hub(clock: FakeClock) -> tuple[MetricsHub, Counter, list[Batch]]:
    batches: list[Batch] = []
    hub = MetricsHub(MetricsConfig(), clock=clock, on_batch=batches.append)
    return hub, hub.registry.counter("events", (), {}), batches


def _at(clock: FakeClock, day: int, hour: int, minute: int, second: float = 0.0) -> None:
    whole = int(second)
    clock.set_dt(datetime(2026, 12, day, hour, minute, whole, round((second - whole) * 1e6), tzinfo=clock.tz))


def _run(clock: FakeClock, hub: MetricsHub, seconds: float) -> None:
    for _ in range(round(seconds * 10)):
        clock.advance_ms(100)
        hub.tick()


def _events(batch: Batch) -> int:
    return sum(n for _key, n in batch.counters)


def _day_events(hub: MetricsHub) -> int:
    return sum(c.delta for c in hub.window_view("day").counters)


def test_first_record_after_midnight_opens_the_new_batch_and_the_new_day() -> None:
    clock = FakeClock()
    _at(clock, 2, 23, 59, 30)
    hub, events, batches = _hub(clock)
    events.inc(n=5)
    _run(clock, hub, 29.9)
    assert batches == [] and _day_events(hub) == 5
    clock.advance_ms(150)  # 50 ms into the new day, before any tick
    events.inc()
    assert _day_events(hub) == 1
    _run(clock, hub, 60)

    midnight = batches[0].end_us
    assert midnight % MINUTE_US == 0
    assert [(b.seq, b.start_us, b.end_us, b.flags, _events(b)) for b in batches] == [
        (1, midnight - 30_000_000, midnight, EDGE, 5),
        (2, midnight, midnight + MINUTE_US, 0, 1),
    ]
    view = hub.window_view("day")
    assert view.uncovered_ms == 0 and view.partial_reasons == ["no_store"]
    assert [(c.total, c.delta) for c in view.counters] == [(6, 1)], "the running total is not reset"


def test_stall_across_midnight_is_exact_when_armed_and_flagged_when_not() -> None:
    for armed in (True, False):
        clock = FakeClock()
        _at(clock, 2, 23, 58, 0)
        hub, events, batches = _hub(clock)
        events.inc(n=5)
        _run(clock, hub, 59.9 if armed else 59.5)
        clock.advance(150)  # blocked until 00:01:29 or later
        events.inc()
        hub.tick()
        _run(clock, hub, 60)
        view = hub.window_view("day")
        if armed:
            # The stalled minutes form a batch of their own, so the late event is not put into yesterday.
            assert [(b.flags, _events(b)) for b in batches] == [(0, 5), (MULTI_MINUTE, 0), (0, 1)]
            assert _day_events(hub) == 1 and view.partial_reasons == ["no_store"]
        else:
            assert [(b.flags, _events(b)) for b in batches] == [(LATE_CUT | MULTI_MINUTE, 6), (0, 0)]
            assert _day_events(hub) == 0 and view.partial_reasons == ["no_store", "late_cut"]
        assert [b.start_us for b in batches[1:]] == [b.end_us for b in batches[:-1]]


def test_wall_clock_steps_are_flagged_and_keep_intervals_valid() -> None:
    for step_s in (-3600, 3600):
        clock = FakeClock()
        hub, events, batches = _hub(clock)
        _run(clock, hub, 70)
        events.inc()
        clock.set_now_us(clock.now_us() + step_s * 1_000_000)
        _run(clock, hub, 120)
        assert [b.flags & CLOCK_STEP for b in batches][:3] == [0, CLOCK_STEP, 0], step_s
        assert all(b.end_us > b.start_us for b in batches), step_s
        assert sum(map(_events, batches)) == 1, step_s


def test_windows_cover_their_length_and_report_gauges_and_percentiles() -> None:
    clock = FakeClock()
    hub, events, _batches = _hub(clock)
    lat = hub.registry.histogram("lat", ("origin",), {})
    depth = {"v": 9}
    hub.registry.add_collector(lambda w: w.set("depth", depth["v"]))

    hub.tick()
    events.inc()
    _run(clock, hub, 30)
    view = hub.window_view("1m")
    assert (view.covered_ms, view.uncovered_ms, view.partial_reasons) == (30_000, 30_000, ["warming_up"])

    _run(clock, hub, 1000)
    for _ in range(10):  # at any point between two snapshots
        _run(clock, hub, 1)
        assert not hub.window_view("15m").partial
    depth["v"] = 0
    for us in [1_000] * 19 + [60_000_000]:
        lat.observe(us, "strategy")
    _run(clock, hub, 15)
    for window, peak in (("1m", 9), ("5m", 9), ("15m", 9)):
        view = hub.window_view(window)  # type: ignore[arg-type]
        assert not view.partial and view.uncovered_ms == 0, window
        assert view.counters == [], "the event is older than every window"
        assert [(g.value, g.max) for g in view.gauges] == [(0, peak)], window
        (h,) = view.histograms
        assert (h.labels, h.n, h.p50, h.p95, h.p99) == ({"origin": "strategy"}, 20, 1_000, 1_000, None)
        assert (h.max_le, h.over, h.buckets[-1]) == (30_000_000, True, 1)
    _run(clock, hub, 75)
    view = hub.window_view("1m")
    assert view.histograms == [] and [(g.value, g.max) for g in view.gauges] == [(0, 0)]


def test_alert_codes_sent_by_agents_cannot_exhaust_the_series() -> None:
    clock = FakeClock()
    hub = MetricsHub(MetricsConfig(), clock=clock)
    alerts = AlertSink(clock)
    hub.watch_alerts(alerts)
    alerts.emit("order 8880001 failed", level="ERROR")
    for i in range(300):
        alerts.emit(f"CODE_{i}", level="ERROR")
    seen = counts(hub.registry, "alert_total")
    assert len(seen) == 201 and seen[("_other", "ERROR")] == 101 and seen[("CODE_0", "ERROR")] == 1


async def test_gateway_ticker_drives_the_hub_and_disabled_metrics_record_nothing(tmp_path: Path) -> None:
    for enabled in (True, False):
        cfg = load_config_text(
            f'node_id: "1"\ndatabase: {{path: "{(tmp_path / f"{enabled}.db").as_posix()}"}}\n'
            'agent_listen: {endpoints: ["tcp://127.0.0.1:0"]}\n'
            f"metrics: {{enabled: {str(enabled).lower()}}}\n"
        )
        svc = await GatewayService.start(cfg)
        try:
            sampled = asyncio.Event()

            def collect(w: GaugeWriter) -> None:
                w.set("depth", 1)
                sampled.set()

            svc.telemetry.registry.add_collector(collect)
            svc.telemetry.registry.counter("events", (), {}).inc()
            if enabled:
                await asyncio.wait_for(sampled.wait(), 5)
            else:
                await asyncio.sleep(0.3)
            view = svc.telemetry.window_view("5m")
            names = {v.name for v in (*view.gauges, *view.counters)}
            assert sampled.is_set() is enabled
            assert names >= {"depth", "events"} if enabled else not names
        finally:
            await svc.stop(grace_s=0.1)
