"""The metrics database: it never touches a file that is not its own, never outgrows its limit, and adds nothing up
that does not belong together."""

from __future__ import annotations

from collections.abc import Callable, Iterator
import contextlib
import datetime
import json
import os
from pathlib import Path
import sqlite3
from typing import Any

import pytest

from qmt_gateway.core.backup import BACKUP_FILENAME_RE
from qmt_gateway.core.metrics_history import HistoryQuery, HistoryView, align, run_history
from qmt_gateway.errors import GatewayError
from qmt_gateway.storage.metrics_store import (
    KIND_COUNTER,
    KIND_GAUGE,
    KIND_HISTOGRAM,
    PAGE_SIZE,
    BatchRows,
    MetricsStore,
    StoreRefused,
    StoreSettings,
    default_path,
)
from qmt_gateway.telemetry import BUCKETS_US, percentile

CST = datetime.timezone(datetime.timedelta(hours=8))
DAY = datetime.datetime(2026, 12, 2, tzinfo=CST)
MIN = 60_000_000
GB = 1 << 30


def _us(hour: float = 0, minute: float = 0, day: int = 0) -> int:
    return int((DAY + datetime.timedelta(days=day, hours=hour, minutes=minute)).timestamp() * 1_000_000)


def _store(tmp_path: Path, *, disk_free: Callable[[Path], int] | None = None, **over: Any) -> MetricsStore:
    main = tmp_path / "gw.db"
    main.touch()
    cfg: dict[str, Any] = {
        "path": default_path(main),
        "main_path": main,
        "backup_dir": tmp_path / "backups",
        "reserved_name": BACKUP_FILENAME_RE,
        "db_uuid": "uuid-1",
        "started_us": _us(9),
        "tz_offset_min": 480,
        "buckets_us": BUCKETS_US,
        "max_bytes": 64 << 20,
        "min_free_bytes": 2 * GB,
        "resume_free_bytes": 3 * GB,
    }
    return MetricsStore(StoreSettings(**{**cfg, **over}), disk_free=disk_free or (lambda _p: 100 * GB))


@contextlib.contextmanager
def _open(tmp_path: Path, **over: Any) -> Iterator[MetricsStore]:
    store = _store(tmp_path, **over)
    store.open()
    try:
        yield store
    finally:
        store.close()


def _labels(**labels: str) -> str:
    return json.dumps(labels, sort_keys=True, separators=(",", ":"))


def _calls(n: int, **labels: str) -> tuple[str, int, str, int, int]:
    return ("calls", KIND_COUNTER, _labels(**(labels or {"origin": "strategy"})), 0, n)


def _add(store: MetricsStore, seq: int, start_us: int, *values: Any, end_us: int | None = None, flags: int = 0) -> None:
    res = store.append(BatchRows(seq, start_us, end_us if end_us is not None else start_us + MIN, flags, values))
    assert res.outcome == "ok", res


def _ask(store: MetricsStore, name: str, lo_us: int, hi_us: int, step_s: int = 60, **over: Any) -> HistoryView:
    kinds = {"calls": KIND_COUNTER, "lat": KIND_HISTOGRAM, "depth": KIND_GAUGE}
    labels = {"calls": ("origin",), "lat": ("agent", "origin"), "depth": ("queue",)}
    lo, hi = align(lo_us // 1_000_000, hi_us // 1_000_000, step_s, 8 * 3600)
    q: dict[str, Any] = {
        "name": name, "from_s": lo, "to_s": hi, "step_s": step_s, "tz_offset_s": 8 * 3600, "epoch": None,
        "origin": "real", "filters": {}, "group_by": None, "known": (kinds[name], labels[name]),
    }  # fmt: skip
    return run_history(store, HistoryQuery(**{**q, **over}))


# ---- the file


def test_a_file_that_is_not_ours_is_left_untouched(tmp_path: Path) -> None:
    def other_database(p: Path) -> None:
        with contextlib.closing(sqlite3.connect(p)) as c:
            c.execute("PRAGMA journal_mode = WAL")
            c.execute("CREATE TABLE orders(x)")

    def garbage(p: Path) -> None:
        p.write_bytes(b"not a database" * 50)

    def ours(**over: Any) -> Callable[[Path], None]:
        def make(p: Path) -> None:
            with _open(p.parent, path=p, **over):
                pass

        return make

    def newer_version(p: Path) -> None:
        ours()(p)
        with contextlib.closing(sqlite3.connect(p)) as c, c:
            c.execute("UPDATE meta SET v = '2' WHERE k = 'schema_version'")

    def damaged(p: Path) -> None:
        ours()(p)
        p.write_bytes(p.read_bytes()[:100] + b"\xff" * (p.stat().st_size - 100))

    def hard_link(p: Path) -> None:
        main = p.parent / "gw.db"
        main.write_bytes(b"trading data")
        os.link(main, p)

    for i, (make, over, reason) in enumerate(
        (
            (other_database, {}, "foreign_file"),
            (garbage, {}, "corrupt"),
            (damaged, {}, "corrupt"),
            (newer_version, {}, "schema_version"),
            (ours(main_path=Path("/elsewhere/gw.db")), {}, "foreign_owner"),
            (hard_link, {}, "same_as_main"),
            (lambda _p: None, {"path": "gw.db-wal"}, "same_as_main"),
            (lambda _p: None, {"path": "backups/m.db"}, "in_backup_dir"),
            (ours(), {"max_bytes": 4 * PAGE_SIZE}, "over_cap"),
        )
    ):
        root = tmp_path / str(i)
        (root / "backups").mkdir(parents=True)
        path = root / over.pop("path", "gw.db.metrics.db")
        make(path)
        before = {p.name: p.read_bytes() for p in root.rglob("*") if p.is_file() and p.suffix != ".lock"}
        store = _store(root, path=path, **over)
        with pytest.raises(StoreRefused) as exc:
            store.open()
        assert exc.value.reason == reason, (i, reason)
        after = {p.name: p.read_bytes() for p in root.rglob("*") if p.is_file() and p.suffix != ".lock"}
        assert after == {"gw.db": b"", **before}, reason


def test_only_one_process_uses_the_file_and_a_passing_error_is_not_damage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _open(tmp_path):
        with pytest.raises(StoreRefused, match="locked"):
            _store(tmp_path).open()

    def busy(_self: MetricsStore) -> None:
        exc = sqlite3.OperationalError("disk I/O error")
        exc.sqlite_errorcode = sqlite3.SQLITE_IOERR
        raise exc

    store = _store(tmp_path)
    with monkeypatch.context() as m:
        m.setattr(MetricsStore, "_check_meta", busy)
        with pytest.raises(sqlite3.OperationalError):
            store.open()
    store.open()
    store.close()


def test_a_full_file_gives_up_its_oldest_batches_but_a_full_disk_costs_nothing(tmp_path: Path) -> None:
    free = [100 * GB]
    rows = [_calls(1, origin=f"o{i}") for i in range(3000)]  # several pages, so a failed write shrinks the file again
    with _open(tmp_path, max_bytes=2 << 20, disk_free=lambda _p: free[0]) as store:
        seq = 0
        while (oldest := store.batches(0, _us(day=9))[0].seq if seq else 1) == 1:
            seq += 1
            assert seq < 500, "the limit was never reached"
            _add(store, seq, _us(9, seq), *rows)
        assert oldest > 1 and store.batches(0, _us(day=9))[-1].seq == seq
        assert store.path.stat().st_size <= 2 << 20

        kept = len(store.batches(0, _us(day=9)))
        for free_gb, outcome, state in (
            (1, "skipped", "paused_low_disk"),
            (2.5, "skipped", "paused_low_disk"),  # not yet well above the limit
            (4, "ok", "ok"),
        ):
            free[0] = int(free_gb * GB)
            seq += 1
            res = store.append(BatchRows(seq, _us(9, seq), _us(9, seq + 1), 0, []))
            assert (res.outcome, res.state) == (outcome, state), free_gb
        assert len(store.batches(0, _us(day=9))) == kept + 1


def test_physical_lack_of_space_is_told_apart_from_the_limit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    free = [100 * GB]

    def full(_self: MetricsStore, _batch: BatchRows) -> None:
        exc = sqlite3.OperationalError("database or disk is full")
        exc.sqlite_errorcode = sqlite3.SQLITE_FULL
        free[0] = after_gb * GB
        raise exc

    for after_gb, state in ((1, "paused_low_disk"), (100, "paused_disk_full")):
        root = tmp_path / state
        root.mkdir()
        free[0] = 100 * GB
        with _open(root, disk_free=lambda _p: free[0]) as store:
            _add(store, 1, _us(9), _calls(1))
            with monkeypatch.context() as m:
                m.setattr(MetricsStore, "_write", full)
                res = store.append(BatchRows(2, _us(9, 1), _us(9, 2), 0, [_calls(1)]))
            assert (res.outcome, res.state) == ("skipped", state)
            assert [b.seq for b in store.batches(0, _us(day=9))] == [1], "nothing is deleted"


def test_retention_removes_batches_series_and_forgotten_starts(tmp_path: Path) -> None:
    with _open(tmp_path, started_us=_us(day=-40)) as store:
        for i in range(70):
            _add(store, i + 1, _us(9, i, day=-40), ("old", KIND_COUNTER, "{}", 0, 1))
    with _open(tmp_path, started_us=_us(day=-20)):
        pass  # a start within the retention stays visible even without batches
    with _open(tmp_path, started_us=_us(9)) as store:
        _add(store, 1, _us(9), _calls(1))
        cutoff = _us(day=-30)
        assert [store.prune_oldest(cutoff) for _ in range(3)] == [60, 10, 0]
        store.prune_leftovers(cutoff)
        assert [b.boot_id for b in store.boots()] == [2, 3]
        assert store.series_of("old") == [] and len(store.series_of("calls")) == 1
        _add(store, 2, _us(9, 1), ("old", KIND_COUNTER, "{}", 0, 5))  # the forgotten series comes back
        assert len(store.series_of("old")) == 1


# ---- the numbers


def test_replayed_and_parallel_batches_keep_their_own_numbers(tmp_path: Path) -> None:
    with _open(tmp_path) as store:
        for _ in range(2):  # the same batch again, as after an unclear commit
            _add(store, 1, _us(9), _calls(5), ("depth", KIND_GAUGE, _labels(queue="q"), 0, 0), end_us=_us(9, 0.5))
    with _open(tmp_path, started_us=_us(9, 0.75)) as store:  # restarted within the same minute
        _add(store, 1, _us(9, 0.75), _calls(7), end_us=_us(9, 1))
        _add(store, 2, _us(9, 1))  # an idle minute
        view = _ask(store, "calls", _us(9), _us(9, 4))
        assert view.series[0]["delta"] == [12, 0, None, None] and view.series[0]["total"] == {"delta": 12}
        assert view.quality == ["partial", "ok", "gap", "gap"]
        assert view.covered_ms == [45_000, 60_000, 0, 0]
        assert [(g.from_us, g.to_us, g.reason) for g in view.gaps] == [
            (_us(9, 0.5), _us(9, 0.75), "downtime"),
            (_us(9, 2), _us(9, 4), "not_yet_committed"),
        ]
        assert [(r.boot, r.prev_boot, r.covered_ms) for r in view.restarts] == [(1, None, 30_000), (2, 1, 75_000)]
        depth = _ask(store, "depth", _us(9), _us(9, 2)).series[0]
        assert depth["last"] == [0, None], "a sampled 0 is a value, no sample is not"


def test_generations_of_the_trading_database_are_never_added_up(tmp_path: Path) -> None:
    with _open(tmp_path) as store:
        old = store.epoch
        _add(store, 1, _us(9), _calls(5), end_us=_us(9, 0.5))
        _add(store, 2, _us(9, 0.5), _calls(1), end_us=_us(9, 1))
        _add(store, 3, _us(9, 1), _calls(3), end_us=_us(9, 1.5))
    with _open(tmp_path, db_uuid="uuid-2", started_us=_us(9, 1.5)) as store:
        _add(store, 1, _us(9, 1.5), _calls(70), end_us=_us(9, 2))  # in the same minute as the last of the old ones
        new = _ask(store, "calls", _us(9), _us(9, 2))
        assert (new.epoch, new.series[0]["delta"]) == (store.epoch, [None, 70])
        assert (new.quality, new.covered_ms) == (["other_epoch", "partial"], [0, 30_000])
        assert [(g.to_us, g.reason) for g in new.gaps] == [(_us(9, 1.5), "other_epoch")]
        assert [(e.epoch, e.current) for e in new.epochs] == [(old, False), (store.epoch, True)]
        assert new.restarts[-1].epoch_changed is True
        assert _ask(store, "calls", _us(9), _us(9, 2), epoch=old).series[0]["delta"] == [6, 3]
        with pytest.raises(GatewayError, match="E_NOT_FOUND"):
            _ask(store, "calls", _us(9), _us(9, 2), epoch="0" * 16)

        totals = store.day_totals(_us(), _us(day=1))
        assert (list(totals.values), totals.covered_us, totals.other_epoch) == ([], 0, True)


def test_coverage_follows_the_cuts_and_flags_reach_both_sides(tmp_path: Path) -> None:
    ms = 1000
    cuts = [_us(9), _us(9, 1) + 30 * ms, _us(9, 2) + 90 * ms, _us(9, 3) + 30 * ms, _us(9, 4)]
    with _open(tmp_path) as store:
        for i, (lo, hi) in enumerate(zip(cuts, cuts[1:])):
            _add(store, i + 1, lo, _calls(1), end_us=hi)
        view = _ask(store, "calls", _us(9), _us(9, 4))
        assert view.covered_ms == [60_000] * 4 and view.quality == ["ok"] * 4 and view.gaps == []

        _add(store, 5, _us(23, 59), _calls(1), end_us=_us(24, 0.01), flags=2)  # a late cut across midnight
        _add(store, 6, _us(24, 0.01), _calls(1), end_us=_us(24, 1))
        _add(store, 8, _us(24, 2), _calls(1))  # 7 was lost
        days = _ask(store, "calls", _us(23, 58), _us(24, 3), step_s=60)
        assert days.quality == ["gap", "partial", "partial", "gap", "ok"]
        assert [(g.to_us, g.reason) for g in days.gaps] == [(_us(23, 59), "downtime"), (_us(24, 2), "lost_batch")]
    with _open(tmp_path, started_us=_us(24, 5)) as store:
        for day in (0, 1):
            t = store.day_totals(_us(day=day), _us(day=day + 1))
            assert t.inexact is True, day
        assert (t.lost_batches, t.covered_us) == (1, 2 * MIN)
        assert sum(v for *_x, v in t.values) == 2, "the late batch counts for the day it began in"


def test_merging_and_longer_steps_equal_merging_by_hand(tmp_path: Path) -> None:
    hands: dict[str, list[int]] = {}
    with _open(tmp_path) as store:
        for m in range(120):
            values = []
            for a, agent in enumerate(("a", "b")):
                for origin in ("strategy", "diag"):
                    slot, n = (m * 7 + a * 5) % 18, m % 4 + 1
                    values.append(("lat", KIND_HISTOGRAM, _labels(agent=agent, origin=origin), slot, n))
                    values.append(("lat", KIND_HISTOGRAM, _labels(agent=agent, origin=origin), 18, n * 100))
                    if origin == "strategy":
                        for key in (f"{agent}{m // 30}", f"*{m // 30}", "*"):
                            hands.setdefault(key, [0] * 18)[slot] += n
            _add(store, m + 1, _us(9, m), *values)
        split = _ask(store, "lat", _us(9), _us(11), step_s=1800)
        assert [s["labels"] for s in split.series] == [{"agent": x, "origin": "strategy"} for x in ("a", "b")]
        for s in split.series:
            assert s["n"] == [sum(hands[f"{s['labels']['agent']}{i}"]) for i in range(4)]
            assert s["p95"] == [percentile(hands[f"{s['labels']['agent']}{i}"], 95) for i in range(4)]
        (one,) = _ask(store, "lat", _us(9), _us(11), step_s=1800, group_by=()).series
        assert one["p99"] == [percentile(hands[f"*{i}"], 99) for i in range(4)]
        assert (one["labels"], one["total"]["p95"]) == ({}, percentile(hands["*"], 95))
        assert one["total"]["n"] == sum(hands["*"]) and one["total"]["sum_us"] == 100 * sum(hands["*"])
        only_b = _ask(store, "lat", _us(9), _us(11), step_s=1800, filters={"agent": "b"}, origin="all")
        assert [s["labels"]["origin"] for s in only_b.series] == ["diag", "strategy"]
        day = _ask(store, "lat", _us(9), _us(11), step_s=86_400, group_by=())
        assert day.t == [_us() // 1_000_000], "days start at local midnight"


def test_limits_apply_to_the_output_and_to_the_scan_separately(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _open(tmp_path) as store:
        many = [("lat", KIND_HISTOGRAM, _labels(agent=f"a{i}", origin="web"), 3, 1) for i in range(70)]
        for m in range(3):
            _add(store, m + 1, _us(9, m), *many)
        week = (_us(day=-6), _us(day=1), 1800)
        with pytest.raises(GatewayError) as exc:
            _ask(store, "lat", *week)
        assert (exc.value.code, exc.value.data["reason"]) == ("E_PAYLOAD_TOO_LARGE", "output")
        (merged,) = _ask(store, "lat", *week, group_by=()).series
        assert merged["total"]["n"] == 210
        monkeypatch.setattr("qmt_gateway.core.metrics_history.MAX_CELLS_SCANNED", 209)
        with pytest.raises(GatewayError) as exc:
            _ask(store, "lat", *week, group_by=())
        assert exc.value.data == {"reason": "scan", "cells": 210, "limit": 209}
        for bad in ({"group_by": ("nope",)}, {"filters": {"nope": "x"}}):
            with pytest.raises(GatewayError, match="E_INVALID_PARAM"):
                _ask(store, "lat", _us(9), _us(10), **bad)
        with pytest.raises(GatewayError, match="E_INVALID_PARAM"):
            _ask(store, "depth", _us(9), _us(10), group_by=())
        with pytest.raises(GatewayError, match="E_NOT_FOUND"):
            _ask(store, "calls", _us(9), _us(10), known=None)
        monkeypatch.setattr("qmt_gateway.core.metrics_history.QUERY_LIMIT_S", -1.0)
        monkeypatch.setattr("qmt_gateway.core.metrics_history.MAX_CELLS_SCANNED", 10**9)
        store._db.execute("CREATE TEMP VIEW slow AS WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n "
                          "WHERE i < 1000000) SELECT COUNT(*) AS c FROM n")
        monkeypatch.setattr(MetricsStore, "bounds", lambda s: s._db.execute("SELECT c FROM slow").fetchone())
        with pytest.raises(GatewayError, match="E_TIMEOUT"):
            _ask(store, "lat", _us(9), _us(10))
