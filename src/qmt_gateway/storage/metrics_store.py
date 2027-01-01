"""SQLite file with the history of the gateway's own metrics, kept strictly apart from the trading database.

Synchronous; every call after construction belongs to one worker thread (``interrupt`` excepted). Nothing here can
reach the trading database: it has its own file, connection and lock, and it never renames, recreates or deletes a
file. When the file is not recognisably ours the store refuses to open and the gateway simply runs without history.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
import contextlib
from dataclasses import dataclass
import errno
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import shutil
import sqlite3
import time
from typing import Final, Literal

from qmt_gateway.storage.db import DatabaseInUseError, DbLifecycleLock, acquire_db_lifecycle_lock, canonical_db_path
from qmt_gateway.storage.fs_perms import tighten_file_permissions

log = logging.getLogger("qmt_gateway.storage.metrics")

APPLICATION_ID: Final = 0x51474D31  # "QGM1"
SCHEMA_VERSION: Final = "1"
PAGE_SIZE: Final = 4096
PRUNE_BATCHES: Final = 60
MINUTE_US: Final = 60_000_000
# Batch flags that make an interval untrustworthy: late_cut, multi_minute, clock_step.
INEXACT_FLAGS: Final = 2 | 4 | 8
KIND_COUNTER, KIND_HISTOGRAM, KIND_GAUGE = 0, 1, 2
# A failed transaction is rolled back, so the file is a little below its limit when SQLite reports it as full.
_CAP_HEADROOM_PAGES: Final = 256

_SCHEMA: Final = (
    "CREATE TABLE meta(k TEXT PRIMARY KEY, v TEXT NOT NULL) WITHOUT ROWID",
    "CREATE TABLE boot(boot_id INTEGER PRIMARY KEY AUTOINCREMENT, started_us INTEGER NOT NULL, epoch TEXT NOT NULL, "
    "tz_offset_min INTEGER NOT NULL)",
    "CREATE TABLE series(sid INTEGER PRIMARY KEY, name TEXT NOT NULL, kind INTEGER NOT NULL CHECK(kind IN (0, 1, 2)), "
    "labels TEXT NOT NULL, UNIQUE(name, labels))",
    "CREATE TABLE batch(batch_id INTEGER PRIMARY KEY, boot_id INTEGER NOT NULL REFERENCES boot(boot_id), "
    "seq INTEGER NOT NULL, ts_min INTEGER NOT NULL, start_us INTEGER NOT NULL, "
    "end_us INTEGER NOT NULL CHECK(end_us > start_us), flags INTEGER NOT NULL, UNIQUE(boot_id, seq))",
    "CREATE INDEX batch_ts ON batch(ts_min)",
    "CREATE TABLE sample(batch_id INTEGER NOT NULL, sid INTEGER NOT NULL, slot INTEGER NOT NULL, v INTEGER NOT NULL, "
    "PRIMARY KEY(batch_id, sid, slot)) WITHOUT ROWID",
)

SpaceState = Literal["ok", "paused_low_disk", "paused_disk_full"]


class StoreRefused(Exception):
    """The store stays closed for this process; ``reason`` is the code shown to the operator."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True, slots=True)
class StoreSettings:
    path: Path
    main_path: Path | None  # None = in-memory trading database
    backup_dir: Path | None
    reserved_name: re.Pattern[str]  # file names of backups
    db_uuid: str
    started_us: int
    tz_offset_min: int
    buckets_us: tuple[int, ...]
    max_bytes: int
    min_free_bytes: int
    resume_free_bytes: int


@dataclass(frozen=True, slots=True)
class BatchRows:
    seq: int
    start_us: int
    end_us: int
    flags: int
    values: Sequence[tuple[str, int, str, int, int]]  # (name, kind, canonical labels JSON, slot, value)


@dataclass(frozen=True, slots=True)
class AppendResult:
    outcome: Literal["ok", "skipped", "failed"]
    state: SpaceState
    error: str | None = None


@dataclass(frozen=True, slots=True)
class BatchInfo:
    boot_id: int
    epoch: str
    seq: int
    ts_min: int
    start_us: int
    end_us: int
    flags: int


@dataclass(frozen=True, slots=True)
class BootInfo:
    boot_id: int
    started_us: int
    epoch: str


@dataclass(frozen=True, slots=True)
class DayTotals:
    """What earlier processes recorded today against the same trading database."""

    values: Sequence[tuple[str, int, str, int, int]]  # as in BatchRows, counters and histograms only
    covered_us: int
    lost_batches: int
    inexact: bool
    other_epoch: bool


def default_path(main_path: Path) -> Path:
    return main_path.with_name(main_path.name + ".metrics.db")


def epoch_of(db_uuid: str) -> str:
    """Generation of the trading database; restoring a backup starts a new one."""
    return hashlib.sha256(db_uuid.encode()).hexdigest()[:16]


def _owner_of(main_path: Path | None) -> str:
    return hashlib.sha256(f"qgw-metrics-owner:{main_path or ':memory:'}".encode()).hexdigest()[:32]


def union_length(intervals: Sequence[tuple[int, int]], lo: int, hi: int) -> int:
    """Length of the union of ``intervals`` (sorted by start) within ``[lo, hi)``."""
    total, reached = 0, lo
    for start, end in intervals:
        start, end = max(start, reached), min(end, hi)
        if end > start:
            total += end - start
            reached = end
    return total


def _same_file(a: Path, b: Path) -> bool:
    if canonical_db_path(a) == canonical_db_path(b):
        return True
    try:
        return os.path.samefile(a, b)
    except OSError:  # one of them does not exist
        return False


class MetricsStore:
    def __init__(self, settings: StoreSettings, *, disk_free: Callable[[Path], int] | None = None) -> None:
        self._cfg = settings
        self._disk_free = disk_free or (lambda p: shutil.disk_usage(p).free)
        self.path = canonical_db_path(settings.path)
        self.epoch = epoch_of(settings.db_uuid)
        self.boot_id: int | None = None
        self.state: SpaceState = "ok"
        self.limit_pages = 0
        self._lock: DbLifecycleLock | None = None
        self._conn: sqlite3.Connection | None = None
        self._sids: dict[tuple[str, str], int] = {}

    # ---- opening

    def open(self) -> None:
        """Verify and open the file, or raise ``StoreRefused``. Other errors are temporary: try again later."""
        try:
            if self._lock is None:
                self._check_location()
                try:
                    self._lock = acquire_db_lifecycle_lock(self.path)
                except DatabaseInUseError:
                    raise StoreRefused("locked") from None
            self._check_header()
            self._connect()
        except BaseException:
            self.close()
            raise

    def _check_location(self) -> None:
        cfg = self._cfg
        if cfg.main_path is not None:
            main = str(cfg.main_path)
            if any(_same_file(self.path, Path(main + suffix)) for suffix in ("", "-wal", "-shm", "-journal", ".lock")):
                raise StoreRefused("same_as_main")
        in_backups = cfg.backup_dir is not None and self.path.is_relative_to(canonical_db_path(cfg.backup_dir))
        if in_backups or cfg.reserved_name.fullmatch(self.path.name):
            raise StoreRefused("in_backup_dir")

    def _check_header(self) -> None:
        """Look at the raw header first: opening a foreign database with SQLite may already change it."""
        try:
            with self.path.open("rb") as f:
                head = f.read(100)
        except FileNotFoundError:
            return
        if not head:
            return
        if len(head) < 100 or not head.startswith(b"SQLite format 3\0"):
            raise StoreRefused("corrupt")
        if int.from_bytes(head[68:72], "big") != APPLICATION_ID:
            raise StoreRefused("foreign_file")

    def _connect(self) -> None:
        cfg = self._cfg
        conn = self._conn = sqlite3.connect(str(self.path), isolation_level=None, timeout=0.1)
        try:
            conn.execute("PRAGMA query_only = ON")
            is_new = self._pragma("page_count") == 0
            if not is_new:
                self._check_meta()
        except sqlite3.DatabaseError as exc:
            # A busy or unreadable disk says nothing about the file and must not disable the store for good.
            if exc.sqlite_errorcode & 0xFF in (
                sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_IOERR, sqlite3.SQLITE_CANTOPEN,
                sqlite3.SQLITE_FULL, sqlite3.SQLITE_NOMEM, sqlite3.SQLITE_PERM, sqlite3.SQLITE_READONLY,
            ):  # fmt: skip
                raise
            raise StoreRefused("corrupt") from exc
        if not is_new:
            self._apply_cap()  # before anything is written
        conn.execute("PRAGMA query_only = OFF")
        if is_new:
            conn.execute(f"PRAGMA page_size = {PAGE_SIZE}")
        conn.execute("PRAGMA journal_mode = PERSIST")
        conn.execute("PRAGMA journal_size_limit = 8388608")
        conn.execute("PRAGMA synchronous = FULL")
        conn.execute("PRAGMA busy_timeout = 100")
        conn.execute("PRAGMA temp_store = MEMORY")
        if is_new:
            with self._transaction():
                conn.execute(f"PRAGMA application_id = {APPLICATION_ID}")
                for ddl in _SCHEMA:
                    conn.execute(ddl)
                conn.executemany(
                    "INSERT INTO meta(k, v) VALUES(?, ?)",
                    (
                        ("schema_version", SCHEMA_VERSION),
                        ("owner", _owner_of(cfg.main_path)),
                        ("buckets_us", json.dumps(cfg.buckets_us)),
                        ("created_us", str(cfg.started_us)),
                    ),
                )
            tighten_file_permissions(self.path)
            self._apply_cap()
        self._register_boot()
        rows = conn.execute("SELECT sid, name, labels FROM series")
        self._sids = {(str(name), str(labels)): int(sid) for sid, name, labels in rows}

    def _check_meta(self) -> None:
        meta = dict(self._db.execute("SELECT k, v FROM meta"))
        # Counts of other buckets cannot be added to ours: a different layout is a different format.
        if meta.get("schema_version") != SCHEMA_VERSION or meta.get("buckets_us") != json.dumps(self._cfg.buckets_us):
            raise StoreRefused("schema_version")
        if meta.get("owner") != _owner_of(self._cfg.main_path):
            raise StoreRefused("foreign_owner")

    def _apply_cap(self) -> None:
        """Hard limit of the file size. It is not saved in the file and cannot go below the current size."""
        self.limit_pages = self._cfg.max_bytes // self._pragma("page_size")
        if self._pragma("page_count") > self.limit_pages:
            raise StoreRefused("over_cap")
        row = self._db.execute(f"PRAGMA max_page_count = {self.limit_pages}").fetchone()
        if int(row[0]) != self.limit_pages:
            raise StoreRefused("cap_not_enforced")

    def _register_boot(self) -> None:
        cfg = self._cfg
        if self.boot_id is not None:  # reopened after failures: usually the same file
            row = self._db.execute(
                "SELECT 1 FROM boot WHERE boot_id = ? AND started_us = ? AND epoch = ?",
                (self.boot_id, cfg.started_us, self.epoch),
            ).fetchone()
            if row is not None:
                return
        with self._transaction():
            cur = self._db.execute(
                "INSERT INTO boot(started_us, epoch, tz_offset_min) VALUES(?, ?, ?)",
                (cfg.started_us, self.epoch, cfg.tz_offset_min),
            )
        self.boot_id = cur.lastrowid

    def disconnect(self) -> None:
        """Close the connection but keep the lock, so that nobody takes the file while writing is suspended."""
        conn, self._conn = self._conn, None
        self._sids = {}
        if conn is not None:
            conn.close()

    def close(self) -> None:
        try:
            self.disconnect()
        finally:
            lock, self._lock = self._lock, None
            if lock is not None:
                lock.release()

    # ---- helpers

    @property
    def _db(self) -> sqlite3.Connection:
        if self._conn is None:
            raise sqlite3.ProgrammingError("metrics store is closed")
        return self._conn

    def _pragma(self, name: str) -> int:
        return int(self._db.execute(f"PRAGMA {name}").fetchone()[0])

    @contextlib.contextmanager
    def _transaction(self) -> Iterator[None]:
        conn = self._db
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield
            conn.execute("COMMIT")
        except BaseException:
            if conn.in_transaction:  # SQLite has already rolled back when the file is full
                conn.execute("ROLLBACK")
            raise

    def interrupt(self) -> None:
        """Abort the running query. The only method that may be called from another thread."""
        conn = self._conn
        if conn is not None:
            conn.interrupt()

    @contextlib.contextmanager
    def time_limit(self, seconds: float) -> Iterator[None]:
        """Queries inside fail with ``SQLITE_INTERRUPT`` once the time is used up."""
        conn, deadline = self._db, time.monotonic() + seconds
        conn.set_progress_handler(lambda: int(time.monotonic() > deadline), 10_000)
        try:
            yield
        finally:
            conn.set_progress_handler(None, 0)

    # ---- writing

    def append(self, batch: BatchRows) -> AppendResult:
        """Store one batch. A lack of space pauses the store and never deletes anything."""
        try:
            if not self.has_space():
                return AppendResult("skipped", self.state)
            try:
                self._write(batch)
            except (sqlite3.Error, OSError) as exc:
                if self._free() < self._cfg.min_free_bytes:
                    self.state = "paused_low_disk"
                    return AppendResult("skipped", self.state, repr(exc))
                full = isinstance(exc, sqlite3.Error) and _code(exc) == sqlite3.SQLITE_FULL
                if full and self._at_cap():
                    self.prune_to_capacity()
                    self._write(batch)
                elif full or (isinstance(exc, OSError) and exc.errno == errno.ENOSPC):
                    self.state = "paused_disk_full"
                    return AppendResult("skipped", self.state, repr(exc))
                else:
                    raise
        except (sqlite3.Error, OSError) as exc:
            return AppendResult("failed", self.state, repr(exc))
        return AppendResult("ok", self.state)

    def _write(self, batch: BatchRows) -> None:
        conn = self._db
        fresh: dict[tuple[str, str], int] = {}
        with self._transaction():
            cur = conn.execute(
                "INSERT INTO batch(boot_id, seq, ts_min, start_us, end_us, flags) VALUES(?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(boot_id, seq) DO NOTHING",
                (self.boot_id, batch.seq, batch.start_us // MINUTE_US, batch.start_us, batch.end_us, batch.flags),
            )
            if cur.rowcount > 0:  # else a repeated write of a batch that was committed after all
                batch_id = cur.lastrowid
                rows = []
                for name, kind, labels, slot, value in batch.values:
                    key = (name, labels)
                    sid = self._sids.get(key) or fresh.get(key)
                    if sid is None:
                        conn.execute(
                            "INSERT OR IGNORE INTO series(name, kind, labels) VALUES(?, ?, ?)", (name, kind, labels)
                        )
                        row = conn.execute("SELECT sid FROM series WHERE name = ? AND labels = ?", key).fetchone()
                        sid = fresh[key] = int(row[0])
                    rows.append((batch_id, sid, slot, value))
                conn.executemany("INSERT INTO sample(batch_id, sid, slot, v) VALUES(?, ?, ?, ?)", rows)
        self._sids.update(fresh)

    def _free(self) -> int:
        return self._disk_free(self.path.parent)

    def has_space(self) -> bool:
        """Whether writing is allowed now; once paused, only well above the limit again."""
        free = self._free()
        if self.state != "ok":
            if free <= self._cfg.resume_free_bytes:
                return False
            self.state = "ok"
        elif free < self._cfg.min_free_bytes:
            self.state = "paused_low_disk"
            return False
        return True

    # ---- capacity and retention

    def _live_pages(self) -> int:
        return self._pragma("page_count") - self._pragma("freelist_count")

    def live_bytes(self) -> int:
        return self._live_pages() * self._pragma("page_size")

    def _at_cap(self) -> bool:
        return self._pragma("page_count") >= self.limit_pages - min(_CAP_HEADROOM_PAGES, self.limit_pages // 10)

    def needs_capacity(self) -> bool:
        return self._live_pages() * 10 >= self.limit_pages * 9

    def prune_to_capacity(self) -> None:
        """Delete the oldest batches until the data fills less than 80% of the limit; the file keeps its size."""
        while self.prune_oldest(None) and self._live_pages() * 10 >= self.limit_pages * 8:
            pass

    def below_target(self) -> bool:
        return self._live_pages() * 10 < self.limit_pages * 8

    def prune_oldest(self, before_us: int | None) -> int:
        """Delete up to 60 of the oldest batches (that ended by ``before_us``) in one transaction."""
        conn = self._db
        where = ""
        args: tuple[int, ...] = ()
        if before_us is not None:
            where, args = "WHERE end_us <= ? AND ts_min < ? ", (before_us, before_us // MINUTE_US)
        ids = conn.execute(f"SELECT batch_id FROM batch {where}ORDER BY ts_min LIMIT {PRUNE_BATCHES}", args).fetchall()
        if ids:
            with self._transaction():
                conn.executemany("DELETE FROM sample WHERE batch_id = ?", ids)
                conn.executemany("DELETE FROM batch WHERE batch_id = ?", ids)
        return len(ids)

    def prune_leftovers(self, before_us: int) -> None:
        """Forget series without samples and starts without batches, both older than the retention."""
        conn = self._db
        used = {int(r[0]) for r in conn.execute("SELECT DISTINCT sid FROM sample")}
        unused = [(sid,) for (sid,) in conn.execute("SELECT sid FROM series") if sid not in used]
        with self._transaction():
            conn.executemany("DELETE FROM series WHERE sid = ?", unused)
            conn.execute(
                "DELETE FROM boot WHERE started_us < ? AND boot_id <> ? "
                "AND NOT EXISTS (SELECT 1 FROM batch WHERE batch.boot_id = boot.boot_id)",
                (before_us, self.boot_id),
            )
        gone = {sid for (sid,) in unused}
        self._sids = {key: sid for key, sid in self._sids.items() if sid not in gone}

    # ---- reading

    def day_totals(self, day_start_us: int, day_end_us: int) -> DayTotals:
        """Same trading database, earlier processes only. Values belong to the day their batch started in."""
        conn = self._db
        values = conn.execute(
            "SELECT se.name, se.kind, se.labels, t.slot, t.v FROM ("
            "SELECT s.sid AS sid, s.slot AS slot, SUM(s.v) AS v FROM batch b JOIN boot bo ON bo.boot_id = b.boot_id "
            "JOIN sample s ON s.batch_id = b.batch_id "
            "WHERE b.ts_min >= ? AND b.ts_min < ? AND bo.epoch = ? AND b.boot_id <> ? GROUP BY s.sid, s.slot"
            ") t JOIN series se ON se.sid = t.sid WHERE se.kind IN (0, 1)",
            (day_start_us // MINUTE_US, day_end_us // MINUTE_US, self.epoch, self.boot_id),
        ).fetchall()
        batches = self.batches(day_start_us, day_end_us)
        earlier = [b for b in batches if b.epoch == self.epoch and b.boot_id != self.boot_id]
        seqs: dict[int, list[int]] = {}
        for b in earlier:
            seqs.setdefault(b.boot_id, []).append(b.seq)
        return DayTotals(
            values=values,
            covered_us=union_length(
                [(b.start_us, b.end_us) for b in earlier], day_start_us, min(day_end_us, self._cfg.started_us)
            ),
            lost_batches=sum(max(s) - min(s) + 1 - len(s) for s in seqs.values()),
            inexact=any(b.flags & INEXACT_FLAGS for b in earlier),
            other_epoch=any(b.epoch != self.epoch for b in batches),
        )

    def series_of(self, name: str) -> list[tuple[int, int, dict[str, str]]]:
        rows = self._db.execute("SELECT sid, kind, labels FROM series WHERE name = ?", (name,))
        return [(int(sid), int(kind), json.loads(labels)) for sid, kind, labels in rows]

    def boots(self) -> list[BootInfo]:
        return [BootInfo(*r) for r in self._db.execute("SELECT boot_id, started_us, epoch FROM boot ORDER BY boot_id")]

    def epoch_spans(self) -> dict[str, tuple[int, int]]:
        """(first start, last end) of every generation that has batches."""
        rows = self._db.execute(
            "SELECT bo.epoch, MIN(b.start_us), MAX(b.end_us) FROM batch b JOIN boot bo ON bo.boot_id = b.boot_id "
            "GROUP BY bo.epoch"
        )
        return {str(e): (int(lo), int(hi)) for e, lo, hi in rows}

    def bounds(self) -> tuple[int, int, int] | None:
        """(oldest start, newest start, newest end) over all batches."""
        row = self._db.execute("SELECT MIN(start_us), MAX(start_us), MAX(end_us) FROM batch").fetchone()
        return None if row[0] is None else (int(row[0]), int(row[1]), int(row[2]))

    _BATCH_SQL: Final = (
        "SELECT b.boot_id, bo.epoch, b.seq, b.ts_min, b.start_us, b.end_us, b.flags "
        "FROM batch b JOIN boot bo ON bo.boot_id = b.boot_id "
    )

    def batches(self, from_us: int, to_us: int) -> list[BatchInfo]:
        """Batches overlapping ``[from_us, to_us)``, by start."""
        rows = self._db.execute(
            self._BATCH_SQL + "WHERE b.start_us < ? AND b.end_us > ? ORDER BY b.start_us, b.batch_id", (to_us, from_us)
        )
        return [BatchInfo(*r) for r in rows]

    def neighbours(self, epoch: str, from_us: int, to_us: int) -> tuple[BatchInfo | None, BatchInfo | None]:
        """The last batch of ``epoch`` that ended by ``from_us`` and the first that started at or after ``to_us``."""
        before = self._db.execute(
            self._BATCH_SQL + "WHERE bo.epoch = ? AND b.end_us <= ? ORDER BY b.end_us DESC LIMIT 1", (epoch, from_us)
        ).fetchone()
        after = self._db.execute(
            self._BATCH_SQL + "WHERE bo.epoch = ? AND b.start_us >= ? ORDER BY b.start_us LIMIT 1", (epoch, to_us)
        ).fetchone()
        return (BatchInfo(*before) if before else None, BatchInfo(*after) if after else None)

    def aggregate(
        self,
        kind: int,
        groups: Sequence[tuple[int, int]],
        *,
        epoch: str,
        from_min: int,
        to_min: int,
        step_min: int,
        tz_min: int,
    ) -> list[tuple[int, int, int, int]]:
        """(step number, group, slot, value) for ``groups`` = (sid, group) pairs, of one generation only.

        Step numbers count from the (time-zone shifted) epoch. Counters and histogram slots are added up; of a gauge,
        slot 0 is its last value in the step and slot 1 its maximum.
        """
        conn = self._db
        conn.execute("CREATE TEMP TABLE IF NOT EXISTS wanted(sid INTEGER PRIMARY KEY, grp INTEGER NOT NULL)")
        conn.execute("DELETE FROM temp.wanted")
        conn.executemany("INSERT INTO temp.wanted(sid, grp) VALUES(?, ?)", groups)
        # CROSS JOIN fixes the order: batches of the range first, then a key lookup per wanted series.
        source = (
            "FROM batch b CROSS JOIN temp.wanted w CROSS JOIN sample s ON s.batch_id = b.batch_id AND s.sid = w.sid "
            "WHERE b.ts_min >= :lo AND b.ts_min < :hi AND b.boot_id IN (SELECT boot_id FROM boot WHERE epoch = :epoch) "
        )
        args = {"lo": from_min, "hi": to_min, "epoch": epoch, "tz": tz_min, "step": step_min}
        step = "(b.ts_min + :tz) / :step"
        if kind != KIND_GAUGE:
            sql = f"SELECT {step} AS g, w.grp, s.slot, SUM(s.v) {source} GROUP BY g, w.grp, s.slot"
            return conn.execute(sql, args).fetchall()
        peak = f"SELECT {step} AS g, w.grp, 1, MAX(s.v) {source} AND s.slot = 1 GROUP BY g, w.grp"
        # With MAX(), SQLite takes the other columns from the row that holds the maximum.
        last = f"SELECT {step} AS g, w.grp, 0, s.v, MAX(b.start_us) {source} AND s.slot = 0 GROUP BY g, w.grp"
        return [*conn.execute(peak, args).fetchall(), *(r[:4] for r in conn.execute(last, args))]


def _code(exc: sqlite3.Error) -> int:
    return int(getattr(exc, "sqlite_errorcode", 0) or 0) & 0xFF
