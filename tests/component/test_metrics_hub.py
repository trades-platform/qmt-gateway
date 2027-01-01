"""Metric windows and minute cuts: an event belongs to the minute and the day in which it happened."""

from __future__ import annotations

import asyncio
from datetime import datetime
import json
from pathlib import Path
import re
import sqlite3
import threading
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import MetricsConfig, load_config_text
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.metrics_history import HistoryView, run_history
from qmt_gateway.core.metrics_hub import CLOCK_STEP, EDGE, LATE_CUT, MULTI_MINUTE, Batch, MetricsHub
from qmt_gateway.core.metrics_persist import MetricsPersistence
from qmt_gateway.errors import GatewayError
from qmt_gateway.service import GatewayService
from qmt_gateway.storage.metrics_store import MetricsStore, StoreSettings, default_path
from qmt_gateway.telemetry import BUCKETS_US, Counter, GaugeWriter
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


def _summaries(caplog: pytest.LogCaptureFixture) -> list[dict[str, Any]]:
    lines = [r.getMessage() for r in caplog.records if r.name == "qmt_gateway.metrics"]
    assert all(line.startswith("METRICS {") and "\n" not in line for line in lines)
    return [json.loads(line.removeprefix("METRICS ")) for line in lines]


def test_summary_line_counts_real_calls_and_is_not_written_by_the_recording_call(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level("INFO", logger="qmt_gateway.metrics")
    clock = FakeClock()
    hub = MetricsHub(MetricsConfig(), clock=clock, agents=["a1", "a2"])
    agent = {"agent": {"a1"}, "method": {"place_order"}}
    rpc = hub.registry.counter(
        "agent_rpc_total", ("agent", "method", "origin", "outcome"), {**agent, "outcome": {"ok", "timeout", "busy"}}
    )
    lat = hub.registry.histogram("agent_rpc_latency_us", ("agent", "method", "origin"), agent)
    nb = hub.registry.counter("nb_rpc_total", ("origin", "code"), {"code": {"OK", "E_BUSY"}})
    hub.registry.add_collector(lambda w: w.set("orders_unresolved", 4, origin="strategy", kind="unknown"))
    hub.registry.add_collector(lambda w: w.set("orders_unresolved", 9, origin="diag", kind="unknown"))
    _run(clock, hub, 30)
    for origin, n in (("strategy", 3), ("web", 2), ("diag", 50)):
        for _ in range(n):
            rpc.inc("a1", "place_order", origin, "ok")
            lat.observe(4_000, "a1", "place_order", origin)
            nb.inc(origin, "OK")
    rpc.inc("a1", "place_order", "strategy", "timeout")
    rpc.inc("a1", "place_order", "strategy", "busy")
    nb.inc("strategy", "E_BUSY")
    _run(clock, hub, 29.9)
    clock.advance_ms(150)
    nb.inc("strategy", "OK")  # cuts the minute
    assert _summaries(caplog) == []
    hub.tick()
    (line,) = _summaries(caplog)
    assert line["w"] == 60
    assert line["rpc"]["a1"] == {
        "n": 7, "ok": 5, "negative": 0, "partial": 0, "timeout": 1, "err": 1, "p50": 5_000, "p95": None,
    }  # fmt: skip
    assert line["rpc"]["a2"]["n"] == 0
    assert line["nb"] == {"n": 6, "busy": 1, "closed": 0, "unsent": 0}
    assert (line["ord"]["unknown"], line["ord"]["no_evidence"], line["store"]) == (4, None, "disabled")
    _run(clock, hub, 60)
    assert [x["nb"]["n"] for x in _summaries(caplog)] == [6, 1]


def test_summary_period_and_switch(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level("INFO", logger="qmt_gateway.metrics")
    for period_s, widths in ((0, []), (120, [120, 120])):
        caplog.clear()
        clock = FakeClock()
        hub = MetricsHub(MetricsConfig(summary_log_s=period_s), clock=clock)
        _run(clock, hub, 290)
        assert [x["w"] for x in _summaries(caplog)] == widths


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
            if not enabled:
                with pytest.raises(GatewayError, match="E_NOT_FOUND"):
                    svc.metrics_view()
            view = svc.telemetry.window_view("5m")
            names = {v.name for v in (*view.gauges, *view.counters)}
            assert sampled.is_set() is enabled
            assert names >= {"depth", "events"} if enabled else not names
        finally:
            await svc.stop(grace_s=0.1)


# ---- history in the metrics database


class _Gateway:
    """What ``GatewayApp`` does with the hub and its database, on a clock of its own."""

    def __init__(self, root: Path, clock: FakeClock, *, db_uuid: str = "uuid-1") -> None:
        self.clock = clock
        self.hub = MetricsHub(MetricsConfig(), clock=clock)
        self.calls = self.hub.registry.counter("calls", ("origin",), {})
        self.lat = self.hub.registry.histogram("lat", ("origin",), {})
        main = root / "gw.db"
        main.touch()
        self.store = MetricsStore(
            StoreSettings(
                path=default_path(main), main_path=main, backup_dir=None, reserved_name=re.compile("never"),
                db_uuid=db_uuid, started_us=self.hub.started_us, tz_offset_min=480, buckets_us=BUCKETS_US,
                max_bytes=64 << 20, min_free_bytes=0, resume_free_bytes=0,
            )
        )  # fmt: skip
        self.persist = MetricsPersistence(
            self.store, self.hub.registry, clock=clock,
            retention_cutoff=self.hub.retention_cutoff, on_recovered=self.hub.on_recovered,
        )  # fmt: skip
        self.hub.attach_store(self.persist)

    async def idle(self) -> None:
        """Until the worker thread has nothing left to do."""
        for _ in range(2000):
            self.hub.tick()
            if self.persist._job is None and not self.persist.pending:
                return
            await asyncio.sleep(0.002)
        raise AssertionError("the metrics worker never became idle")

    def day(self) -> dict[str, int]:
        return {c.labels["origin"]: c.delta for c in self.hub.window_view("day").counters if c.name == "calls"}

    async def history(self, lo_s: int, hi_s: int, **kw: Any) -> HistoryView:
        return await self.hub.metrics_history(name="calls", from_s=lo_s, to_s=hi_s, step="1m", **kw)


async def test_history_knows_a_gauge_without_labels_before_its_first_minute_is_stored(tmp_path: Path) -> None:
    clock = FakeClock()
    _at(clock, 2, 10, 0)
    gw = _Gateway(tmp_path, clock)
    gw.hub.registry.add_collector(lambda w: w.set("depth", 7))
    gw.hub.start()
    await gw.idle()
    start_s = clock.now_us() // 1_000_000
    _run(clock, gw.hub, 20)
    await gw.idle()
    view = await gw.hub.metrics_history(name="depth", from_s=start_s, to_s=start_s + 120, step="1m")
    assert (view.kind, view.series) == ("gauge", [])
    await gw.hub.stop()


async def test_day_continues_over_restarts_but_not_over_a_restored_database(tmp_path: Path) -> None:
    clock = FakeClock()
    _at(clock, 2, 10, 0)
    first = _Gateway(tmp_path, clock)
    first.hub.start()
    assert first.hub.window_view("day").partial_reasons == ["recovering", "downtime"]
    await first.idle()
    first.calls.inc("strategy", n=5)
    for us in [900] * 20:
        first.lat.observe(us, "strategy")
    _run(clock, first.hub, 90)
    first.calls.inc("strategy", n=2)
    await first.hub.stop()  # the unfinished minute is kept as well

    clock.advance(600)
    second = _Gateway(tmp_path, clock)
    second.hub.start()
    await second.idle()
    second.calls.inc("strategy")
    second.calls.inc("web")
    second.lat.observe(900, "strategy")
    assert second.day() == {"strategy": 8, "web": 1}
    view = second.hub.window_view("day")
    (lat,) = view.histograms[-1:]
    assert (lat.name, lat.n, lat.sum_us, lat.p95) == ("lat", 21, 21 * 900, 1_000)
    assert view.partial_reasons == ["downtime"] and view.covered_ms == 90_000
    short = second.hub.window_view("5m")
    assert {c.labels["origin"]: c.delta for c in short.counters if c.name == "calls"} == {"strategy": 1, "web": 1}
    assert (second.persist.boot_id, second.persist.state) == (2, "ok")
    await second.hub.stop()

    clock.advance(60)
    restored = _Gateway(tmp_path, clock, db_uuid="uuid-2")
    restored.hub.start()
    await restored.idle()
    restored.calls.inc("strategy")
    assert restored.day() == {"strategy": 1}
    assert restored.hub.window_view("day").partial_reasons == ["downtime", "epoch_changed"]
    await restored.hub.stop()


async def test_totals_of_yesterday_arriving_after_midnight_are_dropped(tmp_path: Path) -> None:
    clock = FakeClock()
    _at(clock, 2, 23, 50)
    first = _Gateway(tmp_path, clock)
    first.hub.start()
    await first.idle()
    first.calls.inc("strategy", n=5)
    clock.advance(1)
    await first.hub.stop()

    _at(clock, 2, 23, 59, 59.9)
    second = _Gateway(tmp_path, clock)
    second.hub.tick()
    release = threading.Event()
    read = second.store.day_totals
    second.store.day_totals = lambda *a: (release.wait(5), read(*a))[1]  # type: ignore[method-assign]
    second.hub.start()
    while second.persist._job != "recover":
        await asyncio.sleep(0.002)
    clock.advance(1)
    second.calls.inc("strategy")
    release.set()
    await second.idle()
    assert second.day() == {"strategy": 1}
    assert second.hub.window_view("day").partial_reasons == []
    await second.hub.stop()


async def test_a_failing_database_loses_batches_but_neither_memory_nor_live_values(tmp_path: Path) -> None:
    clock = FakeClock()
    gw = _Gateway(tmp_path, clock)
    gw.hub.start()
    await gw.idle()
    attempts = []
    write = gw.store._write

    def broken(batch: Any) -> None:
        attempts.append(batch.seq)
        raise sqlite3.OperationalError("disk I/O error")

    gw.store._write = broken  # type: ignore[method-assign]
    for _ in range(5):
        gw.calls.inc("strategy")
        _run(clock, gw.hub, 60)
        while gw.persist.pending or gw.persist._job is not None:
            clock.advance_ms(20)
            gw.hub.tick()
            await asyncio.sleep(0.002)
    assert attempts == [seq for seq in range(1, 6) for _ in range(3)]
    assert gw.persist.state == "backoff" and gw.persist.counts["failed"] == 5
    lo = gw.hub.started_us // 1_000_000
    assert (await gw.history(lo, lo + 60)).available is False

    gw.store._write = write  # type: ignore[method-assign]
    _run(clock, gw.hub, 300)
    assert gw.persist.pending == 2 and gw.persist.counts["dropped"] >= 2, "only the newest two batches wait"
    assert sum(c.delta for c in gw.hub.window_view("day").counters if c.name == "calls") == 5
    clock.advance(400)
    await gw.idle()
    assert gw.persist.state == "ok" and gw.persist.counts["ok"] >= 2
    view = await gw.history(lo, clock.now_us() // 1_000_000)
    assert view.available and "lost_batch" not in {g.reason for g in view.gaps[1:-1]}
    await gw.hub.stop()


async def test_queries_wait_in_line_and_writes_go_first(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    clock = FakeClock()
    gw = _Gateway(tmp_path, clock)
    gw.hub.start()
    await gw.idle()
    order: list[str] = []
    release = threading.Event()

    def slow(store: MetricsStore, q: Any) -> HistoryView:
        order.append("read")
        release.wait(5)
        return run_history(store, q)

    monkeypatch.setattr("qmt_gateway.core.metrics_persist.run_history", slow)
    write = gw.store._write
    gw.store._write = lambda b: (order.append("write"), write(b))[1]  # type: ignore[method-assign]
    lo = clock.now_us() // 1_000_000
    asks = [asyncio.create_task(gw.history(lo, lo + 60)) for _ in range(9)]
    await asyncio.sleep(0.05)
    with pytest.raises(GatewayError, match="E_BUSY"):
        await gw.history(lo, lo + 60)
    _run(clock, gw.hub, 61)
    release.set()
    views = await asyncio.gather(*asks)
    assert all(v.available for v in views) and order == ["read", "write"] + ["read"] * 8
    await gw.hub.stop()


async def test_gateway_keeps_its_metrics_beside_the_database_and_out_of_the_way(tmp_path: Path) -> None:
    def cfg(extra: str = "") -> Any:
        return load_config_text(
            f'node_id: "1"\ndatabase: {{path: "{(tmp_path / "main.sqlite").as_posix()}"}}\n'
            'agent_listen: {endpoints: ["tcp://127.0.0.1:0"]}\n'
            f"metrics: {{store: {{min_free_bytes: 0, resume_free_bytes: 0{extra}}}}}\n"
        )

    async def state(svc: GatewayService, want: str) -> None:
        for _ in range(500):
            if svc.metrics_view().store.state == want:
                return
            await asyncio.sleep(0.01)
        raise AssertionError(svc.metrics_view().store)

    for n in (1, 2):
        svc = await GatewayService.start(cfg())
        await state(svc, "ok")
        svc.telemetry.registry.counter("calls", ("origin",), {}).inc("web", n=n)
        assert (await svc.stop(grace_s=0.1)).ok
    assert (tmp_path / "main.sqlite.metrics.db").is_file()

    # A foreign file in its place: no history, everything else as usual.
    (tmp_path / "other.db").write_bytes(b"x" * 200)
    svc = await GatewayService.start(cfg(f', path: "{(tmp_path / "other.db").as_posix()}"'))
    for _ in range(500):
        if svc.metrics_view().store.reason != "opening":
            break
        await asyncio.sleep(0.01)
    store = svc.metrics_view().store
    assert (store.state, store.reason, svc.health().ok) == ("disabled", "corrupt", True)
    assert svc.telemetry.window_view("day").partial_reasons[0] == "no_store"
    assert (await svc.stop(grace_s=0.1)).ok
    assert (tmp_path / "other.db").read_bytes() == b"x" * 200
