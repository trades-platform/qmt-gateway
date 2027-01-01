"""Shapes stored metric batches into the body of ``GET /api/v1/metrics/history``.

``run_history`` runs on the store's worker thread. One query covers one generation of the trading database: numbers of
different generations are never added up. Percentiles are always taken from merged buckets, never averaged.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import sqlite3
from typing import Any, Final

import msgspec

from qmt_gateway.constants import E_INVALID_PARAM, E_NOT_FOUND, E_PAYLOAD_TOO_LARGE, E_TIMEOUT
from qmt_gateway.errors import GatewayError
from qmt_gateway.storage.metrics_store import (
    INEXACT_FLAGS,
    KIND_COUNTER,
    KIND_GAUGE,
    KIND_HISTOGRAM,
    BatchInfo,
    MetricsStore,
    union_length,
)
from qmt_gateway.telemetry import N_BUCKETS, SUM_SLOT, bucket_bound, percentile

STEPS_S: Final[Mapping[str, int]] = {"1m": 60, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "1d": 86_400}
KIND_NAMES: Final[Mapping[int, str]] = {KIND_COUNTER: "counter", KIND_HISTOGRAM: "histogram", KIND_GAUGE: "gauge"}
MAX_RANGE_S: Final = 90 * 86_400
MAX_POINTS: Final = 1500
MAX_CELLS_OUT: Final = 20_000
MAX_CELLS_SCANNED: Final = 4_000_000
MAX_GAPS: Final = 500
MIN_GAP_US: Final = 1_000_000
QUERY_LIMIT_S: Final = 3.0


class EpochView(msgspec.Struct, frozen=True):
    epoch: str
    first_us: int
    last_us: int
    current: bool


class RestartView(msgspec.Struct, frozen=True):
    ts_us: int
    boot: int
    prev_boot: int | None
    epoch: str
    epoch_changed: bool
    covered_ms: int


class GapView(msgspec.Struct, frozen=True):
    from_us: int
    to_us: int
    reason: str


class HistoryView(msgspec.Struct, frozen=True):
    available: bool
    name: str
    kind: str | None
    step_ms: int
    from_s: int = msgspec.field(name="from")
    to_s: int = msgspec.field(name="to")
    group_by: list[str] = []
    epoch: str | None = None
    epochs: list[EpochView] = []
    t: list[int] = []
    covered_ms: list[int] = []
    quality: list[str] = []
    restarts: list[RestartView] = []
    gaps: list[GapView] = []
    gaps_truncated: bool = False
    series: list[dict[str, Any]] = []
    oldest_us: int | None = None
    newest_us: int | None = None
    schema: int = 1


@dataclass(frozen=True, slots=True)
class HistoryQuery:
    name: str
    from_s: int  # aligned to the step
    to_s: int
    step_s: int
    tz_offset_s: int
    epoch: str | None
    origin: str  # real | diag | all
    filters: Mapping[str, str]
    group_by: tuple[str, ...] | None
    known: tuple[int, tuple[str, ...]] | None  # kind and labels, if the metric exists in this process


def invalid(field: str, msg: str) -> GatewayError:
    return GatewayError(E_INVALID_PARAM, msg, data={"field": field})


def align(from_s: int, to_s: int, step_s: int, tz_offset_s: int) -> tuple[int, int]:
    """Widen the range to whole steps, counted from local midnight."""
    lo = (from_s + tz_offset_s) // step_s * step_s - tz_offset_s
    hi = -(-(to_s + tz_offset_s) // step_s) * step_s - tz_offset_s
    return lo, hi


def unavailable(q: HistoryQuery) -> HistoryView:
    kind = KIND_NAMES[q.known[0]] if q.known is not None else None
    return HistoryView(False, q.name, kind, q.step_s * 1000, q.from_s, q.to_s, group_by=list(q.group_by or ()))


def run_history(store: MetricsStore, q: HistoryQuery) -> HistoryView:
    try:
        with store.time_limit(QUERY_LIMIT_S):
            return _run(store, q)
    except sqlite3.Error as exc:
        if exc.sqlite_errorcode == sqlite3.SQLITE_INTERRUPT:
            raise GatewayError(E_TIMEOUT, "metrics history query took too long") from None
        raise


def _run(store: MetricsStore, q: HistoryQuery) -> HistoryView:
    stored = store.series_of(q.name)
    if q.known is not None:
        kind, label_names = q.known
    elif stored:
        kind, label_names = stored[0][1], tuple(sorted({k for _sid, _kind, labels in stored for k in labels}))
    else:
        raise GatewayError(E_NOT_FOUND, f"unknown metric: {q.name}")
    for field, names in (("l", tuple(q.filters)), ("group_by", q.group_by or ())):
        unknown = [n for n in names if n not in label_names]
        if unknown:
            raise invalid(field, f"{q.name} has no label {unknown[0]!r}")
    group_by = label_names if q.group_by is None else q.group_by
    if kind == KIND_GAUGE and set(group_by) != set(label_names):
        raise invalid("group_by", "gauges cannot be merged")

    spans = store.epoch_spans()
    from_us, to_us = q.from_s * 1_000_000, q.to_s * 1_000_000
    batches = store.batches(from_us, to_us)
    in_range = {b.epoch for b in batches}
    epoch = _pick_epoch(store, q.epoch, in_range, spans)

    groups: dict[tuple[str, ...], list[int]] = {}
    for sid, sid_kind, labels in stored:
        if sid_kind == kind and _wanted(labels, q):
            groups.setdefault(tuple(labels.get(n, "") for n in group_by), []).append(sid)
    keys = sorted(groups)
    points = (q.to_s - q.from_s) // q.step_s
    if points > MAX_POINTS or points * len(keys) > MAX_CELLS_OUT:
        raise GatewayError(
            E_PAYLOAD_TOO_LARGE,
            "too many points",
            data={"reason": "output", "points": points, "series": len(keys), "limit": MAX_CELLS_OUT},
        )
    mine = [b for b in batches if b.epoch == epoch]
    cells = sum(len(sids) for sids in groups.values()) * len(mine)
    if cells > MAX_CELLS_SCANNED:
        raise GatewayError(
            E_PAYLOAD_TOO_LARGE,
            "too much data to read",
            data={"reason": "scan", "cells": cells, "limit": MAX_CELLS_SCANNED},
        )

    covered, quality = _coverage(batches, epoch, q.from_s, q.step_s, points)
    rows: list[tuple[int, int, int, int]] = []
    if keys and mine:
        rows = store.aggregate(
            kind,
            [(sid, i) for i, key in enumerate(keys) for sid in groups[key]],
            epoch=epoch,
            from_min=q.from_s // 60,
            to_min=q.to_s // 60,
            step_min=q.step_s // 60,
            tz_min=q.tz_offset_s // 60,
        )
    first_step = (q.from_s + q.tz_offset_s) // q.step_s
    cells_by_group: dict[int, dict[int, dict[int, int]]] = {}
    for g, grp, slot, value in rows:
        cells_by_group.setdefault(grp, {}).setdefault(g - first_step, {})[slot] = value
    has_data = [x not in ("gap", "other_epoch") for x in quality]
    series = [
        {"labels": dict(zip(group_by, keys[grp])), **_series(kind, by_step, has_data)}
        for grp, by_step in sorted(cells_by_group.items())
    ]

    bounds = store.bounds()
    gaps = _gaps(store, batches, epoch, from_us, to_us, bounds)
    return HistoryView(
        available=True,
        name=q.name,
        kind=KIND_NAMES[kind],
        step_ms=q.step_s * 1000,
        from_s=q.from_s,
        to_s=q.to_s,
        group_by=list(group_by),
        epoch=epoch,
        epochs=[
            EpochView(e, *spans[e], current=e == store.epoch) for e in sorted(in_range, key=lambda e: spans[e][0])
        ],
        t=[q.from_s + i * q.step_s for i in range(points)],
        covered_ms=[us // 1000 for us in covered],
        quality=quality,
        restarts=_restarts(store, batches, from_us, to_us),
        gaps=gaps[:MAX_GAPS],
        gaps_truncated=len(gaps) > MAX_GAPS,
        series=series,
        oldest_us=bounds[0] if bounds is not None else None,
        newest_us=bounds[1] if bounds is not None else None,
    )


def _pick_epoch(
    store: MetricsStore, asked: str | None, in_range: set[str], spans: Mapping[str, tuple[int, int]]
) -> str:
    if asked is not None:
        if asked not in spans and asked not in {b.epoch for b in store.boots()}:
            raise GatewayError(E_NOT_FOUND, f"unknown epoch: {asked}")
        return asked
    if store.epoch in in_range or not in_range:
        return store.epoch
    return max(in_range, key=lambda e: spans[e][1])


def _wanted(labels: Mapping[str, str], q: HistoryQuery) -> bool:
    origin = labels.get("origin")
    if origin is not None and q.origin != "all" and (origin == "diag") is not (q.origin == "diag"):
        return False
    return all(labels.get(k) == v for k, v in q.filters.items())


def _coverage(
    batches: Sequence[BatchInfo], epoch: str, from_s: int, step_s: int, points: int
) -> tuple[list[int], list[str]]:
    from_us, step_us = from_s * 1_000_000, step_s * 1_000_000
    covered = [0] * points
    mine, other, inexact = [False] * points, [False] * points, [False] * points

    def steps(start_us: int, end_us: int) -> range:
        first = max(0, (start_us - from_us) // step_us)
        return range(first, min(points, (end_us - 1 - from_us) // step_us + 1))

    reached = from_us
    previous: dict[int, BatchInfo] = {}
    for b in batches:  # by start
        if b.epoch != epoch:
            for i in steps(b.start_us, b.end_us):
                other[i] = True
            continue
        lo = max(b.start_us, reached)
        for i in steps(b.start_us, b.end_us):
            mine[i] = True
            inexact[i] |= bool(b.flags & INEXACT_FLAGS)
            step_start = from_us + i * step_us
            covered[i] += max(0, min(b.end_us, step_start + step_us) - max(lo, step_start))
        reached = max(reached, b.end_us)
        prev = previous.get(b.boot_id)
        if prev is not None and b.seq > prev.seq + 1:
            lost_from, lost_to = sorted((prev.end_us, b.start_us))
            for i in steps(lost_from, max(lost_to, lost_from + 1)):
                inexact[i] = True
        previous[b.boot_id] = b

    quality = []
    for i in range(points):
        if not mine[i]:
            quality.append("other_epoch" if other[i] else "gap")
        else:
            quality.append("partial" if covered[i] < step_us or inexact[i] or other[i] else "ok")
    return covered, quality


def _series(kind: int, by_step: Mapping[int, Mapping[int, int]], has_data: Sequence[bool]) -> dict[str, Any]:
    empty: Mapping[int, int] = {}
    cells = [by_step.get(i, empty) if ok else None for i, ok in enumerate(has_data)]
    if kind == KIND_COUNTER:
        deltas = [None if c is None else c.get(0, 0) for c in cells]
        return {"delta": deltas, "total": {"delta": sum(d for d in deltas if d is not None)}}
    if kind == KIND_GAUGE:
        peaks = [None if c is None else c.get(1) for c in cells]
        last = [None if c is None else c.get(0) for c in cells]
        return {"last": last, "max": peaks, "total": {"max": max((p for p in peaks if p is not None), default=None)}}
    points = [None if c is None else _histogram(c) for c in cells]
    merged: dict[int, int] = {}
    for c in cells:
        for slot, value in (c or empty).items():
            merged[slot] = merged.get(slot, 0) + value
    fields = ("n", "sum_us", "p50", "p95", "p99", "max_le")
    out: dict[str, Any] = {f: [None if p is None else p[f] for p in points] for f in fields}
    out["total"] = _histogram(merged)
    return out


def _histogram(slots: Mapping[int, int]) -> dict[str, Any]:
    buckets = [slots.get(i, 0) for i in range(N_BUCKETS)]
    top = max((i for i, count in enumerate(buckets) if count), default=None)
    return {
        "n": sum(buckets),
        "sum_us": slots.get(SUM_SLOT, 0),
        "p50": percentile(buckets, 50),
        "p95": percentile(buckets, 95),
        "p99": percentile(buckets, 99),
        "max_le": None if top is None else bucket_bound(top),
        "over": buckets[-1] > 0,
    }


def _restarts(store: MetricsStore, batches: Sequence[BatchInfo], from_us: int, to_us: int) -> list[RestartView]:
    intervals: dict[int, list[tuple[int, int]]] = {}
    for b in batches:
        intervals.setdefault(b.boot_id, []).append((b.start_us, b.end_us))
    out = []
    prev = None
    for boot in store.boots():
        if from_us <= boot.started_us < to_us:
            out.append(
                RestartView(
                    ts_us=boot.started_us,
                    boot=boot.boot_id,
                    prev_boot=prev.boot_id if prev is not None else None,
                    epoch=boot.epoch,
                    epoch_changed=prev is not None and prev.epoch != boot.epoch,
                    covered_ms=union_length(intervals.get(boot.boot_id, ()), from_us, to_us) // 1000,
                )
            )
        prev = boot
    return out


def _gaps(
    store: MetricsStore,
    batches: Sequence[BatchInfo],
    epoch: str,
    from_us: int,
    to_us: int,
    bounds: tuple[int, int, int] | None,
) -> list[GapView]:
    """Every stretch of the range without a batch of ``epoch``, split where the reason changes."""
    before, after = store.neighbours(epoch, from_us, to_us)
    others: list[tuple[int, int]] = []
    for b in batches:
        if b.epoch == epoch:
            continue
        if others and b.start_us <= others[-1][1]:
            others[-1] = (others[-1][0], max(others[-1][1], b.end_us))
        else:
            others.append((b.start_us, b.end_us))
    out: list[GapView] = []

    def add(start: int, end: int, reason: str) -> None:
        if end - start >= MIN_GAP_US:
            out.append(GapView(start, end, reason))

    def split(start: int, end: int, left: BatchInfo | None, right: BatchInfo | None) -> None:
        if bounds is None or start >= bounds[2]:
            add(start, end, "not_yet_committed")
            return
        if start < bounds[0]:
            cut = min(end, bounds[0])
            add(start, cut, "before_retention")
            start = cut
        tail = max(start, min(end, bounds[2]))
        lost = left is not None and right is not None and left.boot_id == right.boot_id and right.seq > left.seq + 1
        reason = "lost_batch" if lost else "downtime"
        pos = start
        for lo, hi in others:
            lo, hi = max(lo, pos), min(hi, tail)
            if hi > lo:
                add(pos, lo, reason)
                add(lo, hi, "other_epoch")
                pos = hi
        add(pos, tail, reason)
        add(tail, end, "not_yet_committed")

    pos, left = from_us, before
    for b in batches:
        if b.epoch != epoch:
            continue
        if b.start_us > pos:
            split(pos, b.start_us, left, b)
        if left is None or b.end_us >= pos:
            pos, left = max(pos, b.end_us), b
    if pos < to_us:
        split(pos, to_us, left, after)
    return out
