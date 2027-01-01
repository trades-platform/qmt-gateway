"""SQLite WAL Database wrapper, two-phase UnitOfWork (§7.1) and database lifecycle lock (§7.11)."""

from __future__ import annotations

import logging
import os
import sqlite3
import sys
import time
from collections.abc import Callable, Hashable
from pathlib import Path
from types import TracebackType
from typing import Any, Literal

from qmt_gateway.errors import ConfigError
from qmt_gateway.storage.fs_perms import check_dir_permissions, tighten_db_files
from qmt_gateway.telemetry import Histogram

if sys.platform == "win32":
    import msvcrt

    def _lock_fd(fd: int) -> None:
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)

    def _unlock_fd(fd: int) -> None:
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)

    def _is_lock_busy(err: OSError) -> bool:
        return True

else:
    import fcntl

    def _lock_fd(fd: int) -> None:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def _unlock_fd(fd: int) -> None:
        fcntl.flock(fd, fcntl.LOCK_UN)

    def _is_lock_busy(err: OSError) -> bool:
        return isinstance(err, BlockingIOError)


log = logging.getLogger("qmt_gateway.storage")


class DatabaseInUseError(ConfigError):
    """Another Gateway (or tools/rotate_seq_epoch.py) holds the database lifecycle lock."""


class DbLifecycleLock:
    """Exclusive non-blocking ``<db>.lock`` held from before the database is opened until after it is closed."""

    def __init__(self, lock_path: Path | None, fd: int | None) -> None:
        self.lock_path = lock_path
        self._fd = fd

    @property
    def held(self) -> bool:
        return self._fd is not None

    def release(self) -> None:
        """Idempotent; the lock file itself is kept (unlinking it would race with a concurrent acquirer)."""
        fd = self._fd
        if fd is None:
            return
        self._fd = None
        try:
            _unlock_fd(fd)
        except OSError:
            pass
        finally:
            os.close(fd)


def canonical_db_path(path: str | Path) -> Path:
    """Real filesystem identity of a database path: one lock (and one SQLite open) per database file.

    A final symbolic link is resolved (``realpath``); a not-yet-existing file keeps its name under the real parent,
    so every alias spelling of the same database contends on the same ``<real_db_path>.lock``.
    """
    raw = os.fspath(path)
    if os.path.lexists(raw):
        return Path(os.path.realpath(raw))
    parent, name = os.path.split(raw)
    return Path(os.path.realpath(parent or ".")) / name


def db_lock_path(path: str | Path) -> Path:
    p = canonical_db_path(path)
    return p.with_name(p.name + ".lock")


def acquire_db_lifecycle_lock(path: str | Path) -> DbLifecycleLock:
    """Take the lifecycle lock of the database at ``path`` or raise :class:`DatabaseInUseError`.

    The lock file sits next to the canonical (symlink-resolved) database path, see :func:`canonical_db_path`.
    POSIX uses ``flock`` (per open file description, so a second acquirer in the same process also fails);
    Windows locks the first byte with ``msvcrt.locking``. ``:memory:`` databases need no lock.
    """
    if str(path) == ":memory:":
        return DbLifecycleLock(None, None)
    lock_path = db_lock_path(path)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    flags = os.O_RDWR | os.O_CREAT
    if sys.platform == "win32":
        flags |= os.O_BINARY
    fd = os.open(lock_path, flags, 0o600)
    try:
        _lock_fd(fd)
    except OSError as err:
        os.close(fd)
        if _is_lock_busy(err):
            raise DatabaseInUseError(
                f"database is in use by another gateway or tool: {Path(path)} (lock file {lock_path} is held)"
            ) from None
        raise
    return DbLifecycleLock(lock_path, fd)


def enable_and_verify_recursive_triggers(conn: sqlite3.Connection) -> None:
    """Enable ``PRAGMA recursive_triggers = ON`` on a writable connection and read it back to verify (§3.3).

    Without ``recursive_triggers = ON``, ``INSERT OR REPLACE`` silently deletes conflicting rows without firing
    ``BEFORE DELETE`` append-only triggers.
    """
    conn.execute("PRAGMA recursive_triggers = ON")
    row = conn.execute("PRAGMA recursive_triggers").fetchone()
    enabled = int(row[0]) if row is not None else 0
    if enabled != 1:
        raise RuntimeError(f"SQLite recursive_triggers must be ON (1), got {enabled!r}")


class Database:
    """Single-writer SQLite WAL database with safe-mode handling."""

    def __init__(
        self,
        path: str | Path,
        *,
        on_safe_mode: Callable[[str], None] | None = None,
        on_index_rebuild: Callable[[], None] | None = None,
        lifecycle_lock: DbLifecycleLock | None = None,
        synchronous: str = "NORMAL",
        commit_histogram: Histogram | None = None,
    ) -> None:
        if synchronous not in ("NORMAL", "FULL"):
            raise ValueError(f"invalid SQLite synchronous mode: {synchronous!r}")
        self.path = Path(path)
        self._synchronous = synchronous
        # Acquired by the owner before constructing the Database; released by close() after the connection closes.
        self.lifecycle_lock = lifecycle_lock
        self.in_tx: bool = False
        self.safe_mode: bool = False
        self.safe_mode_reason: str | None = None
        self.log = log
        self._on_safe_mode = on_safe_mode
        self._on_index_rebuild = on_index_rebuild
        self.commit_durations_us: list[int] = []
        self._commit_histogram = commit_histogram
        self._inject_commit_error: Exception | None = None

        if str(path) != ":memory:":
            self.path.parent.mkdir(parents=True, exist_ok=True)
            dir_warn = check_dir_permissions(self.path.parent)
            if dir_warn is not None:
                self.log.warning("%s", dir_warn)
        self.conn = sqlite3.connect(
            str(self.path),
            isolation_level=None,
            check_same_thread=True,
        )
        self.conn.row_factory = sqlite3.Row
        try:
            self._apply_pragmas()
        except BaseException:
            self.conn.close()
            raise
        if str(path) != ":memory:":
            tighten_db_files(self.path, strict=False)

    def _apply_pragmas(self) -> None:
        if str(self.path) != ":memory:":
            row = self.conn.execute("PRAGMA journal_mode = WAL").fetchone()
            mode = str(row[0]).lower() if row is not None else ""
            if mode != "wal":
                raise RuntimeError(f"SQLite journal_mode must be 'wal', got {mode!r}")
        self.conn.execute(f"PRAGMA synchronous = {self._synchronous}")
        self.conn.execute("PRAGMA busy_timeout = 5000")
        self.conn.execute("PRAGMA foreign_keys = ON")
        enable_and_verify_recursive_triggers(self.conn)
        self.conn.execute("PRAGMA temp_store = MEMORY")
        self.conn.execute("PRAGMA cache_size = -65536")
        self.conn.execute("PRAGMA mmap_size = 268435456")
        self.conn.execute("PRAGMA wal_autocheckpoint = 1000")
        self.conn.execute("PRAGMA journal_size_limit = 67108864")

    def set_synchronous(self, mode: Literal["NORMAL", "FULL"]) -> None:
        """Upgrade/set SQLite ``PRAGMA synchronous`` (``FULL`` while managed strategies or shared accounts exist)."""
        if mode not in ("NORMAL", "FULL"):
            raise ValueError(f"invalid SQLite synchronous mode: {mode!r}")
        if self._synchronous == mode:
            return
        self._synchronous = mode
        self.conn.execute(f"PRAGMA synchronous = {mode}")

    def open_readonly(self) -> sqlite3.Connection:
        """Open a separate read-only connection suitable for asyncio.to_thread queries."""
        uri = f"{self.path.resolve().as_uri()}?mode=ro"
        ro = sqlite3.connect(uri, uri=True, isolation_level=None, check_same_thread=False)
        ro.row_factory = sqlite3.Row
        ro.execute("PRAGMA query_only = ON")
        ro.execute("PRAGMA busy_timeout = 5000")
        return ro

    def enter_safe_mode(self, reason: str = "sqlite_error") -> None:
        if not self.safe_mode:
            self.safe_mode = True
            self.safe_mode_reason = reason
            self.log.critical("Database entering SAFE_MODE: %s", reason)
            if self._on_safe_mode is not None:
                try:
                    self._on_safe_mode(reason)
                except Exception:
                    self.log.exception("on_safe_mode callback failed")

    def schedule_index_rebuild(self) -> None:
        if self._on_index_rebuild is not None:
            try:
                self._on_index_rebuild()
            except Exception:
                self.log.exception("on_index_rebuild callback failed")

    def checkpoint(self, mode: str = "PASSIVE") -> tuple[int, int, int]:
        if mode not in ("PASSIVE", "TRUNCATE", "RESTART", "FULL"):
            raise ValueError(f"invalid checkpoint mode: {mode}")
        row = self.conn.execute(f"PRAGMA wal_checkpoint({mode})").fetchone()
        if mode == "TRUNCATE":
            self.conn.execute("PRAGMA optimize")
        if row is None:
            return (0, 0, 0)
        return (int(row[0]), int(row[1]), int(row[2]))

    def pragma_snapshot(self) -> dict[str, Any]:
        return {
            "journal_mode": str(self.conn.execute("PRAGMA journal_mode").fetchone()[0]).lower(),
            "synchronous": int(self.conn.execute("PRAGMA synchronous").fetchone()[0]),
            "busy_timeout": int(self.conn.execute("PRAGMA busy_timeout").fetchone()[0]),
            "foreign_keys": int(self.conn.execute("PRAGMA foreign_keys").fetchone()[0]),
            "recursive_triggers": int(self.conn.execute("PRAGMA recursive_triggers").fetchone()[0]),
            "user_version": int(self.conn.execute("PRAGMA user_version").fetchone()[0]),
        }

    def close(self) -> None:
        try:
            self.conn.close()
        finally:
            if self.lifecycle_lock is not None:
                self.lifecycle_lock.release()


def read_yaml_strategies_digest(db_path: str | Path) -> str | None:
    """Read ``meta.yaml_strategies_digest`` read-only without mutating the database (R§9.10).

    Returns ``None`` for ``:memory:``, non-existent DB files, or databases without a ``meta`` table / key.
    """
    from qmt_gateway.errors import ConfigError

    if str(db_path) == ":memory:":
        return None
    resolved = canonical_db_path(db_path)
    if not resolved.exists():
        return None
    conn: sqlite3.Connection | None = None
    try:
        uri = f"{resolved.as_uri()}?mode=ro"
        conn = sqlite3.connect(uri, uri=True, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only = ON")
        conn.execute("PRAGMA busy_timeout = 5000")
        tbl = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='meta'").fetchone()
        if tbl is None:
            return None
        row = conn.execute("SELECT value FROM meta WHERE key = 'yaml_strategies_digest'").fetchone()
        return str(row["value"]) if row is not None else None
    except sqlite3.Error:
        raise ConfigError("gateway database metadata cannot be read (sqlite error)") from None
    finally:
        if conn is not None:
            conn.close()


class UnitOfWork:
    """Synchronous SQLite transaction with ordered two-phase commit hooks (§7.1).

    Invariants:
    - No await inside a UnitOfWork (INV-2).
    - before_commit hooks run inside the transaction right before COMMIT (one per key, last registration wins).
    - after_commit_state hooks execute strictly before after_commit_io hooks (INV-3).
    - Rollback executes on_rollback hooks in reverse order.
    """

    def __init__(self, db: Database) -> None:
        self.db = db
        self._pre: dict[Hashable, Callable[[], None]] = {}
        self._state: list[Callable[[], None]] = []
        self._io: list[Callable[[], None]] = []
        self._undo: list[Callable[[], None]] = []
        # UoW-scoped working set overlay for multi-step mutations within one transaction (P0-1)
        self.working: dict[int, Any] = {}
        self.working_first_old: dict[int, Any] = {}
        self.working_by_broker: dict[tuple[str, str, str, str], int] = {}
        self.working_by_tag: dict[str, int] = {}

    def __enter__(self) -> UnitOfWork:
        if self.db.in_tx:
            raise RuntimeError("nested UnitOfWork is forbidden")
        self.db.in_tx = True
        self._pre = {}
        self._state = []
        self._io = []
        self._undo = []
        self.working = {}
        self.working_first_old = {}
        self.working_by_broker = {}
        self.working_by_tag = {}
        try:
            self.db.conn.execute("BEGIN IMMEDIATE")
        except Exception:
            self.db.in_tx = False
            raise
        return self

    def execute(self, sql: str, params: tuple[Any, ...] | list[Any] = ()) -> sqlite3.Cursor:
        return self.db.conn.execute(sql, params)

    def before_commit(self, key: Hashable, fn: Callable[[], Any]) -> None:
        """Register (or replace) the in-transaction hook for ``key``; a failing hook rolls the UoW back."""
        self._pre[key] = fn

    def after_commit_state(self, fn: Callable[[], Any]) -> None:
        self._state.append(fn)

    def after_commit_io(self, fn: Callable[[], Any]) -> None:
        self._io.append(fn)

    def on_rollback(self, fn: Callable[[], Any]) -> None:
        self._undo.append(fn)

    def _rollback(self) -> None:
        try:
            if self.db.conn.in_transaction:
                self.db.conn.execute("ROLLBACK")
        except sqlite3.Error:
            self.db.log.exception("SQLite ROLLBACK failed")
        for fn in reversed(self._undo):
            try:
                fn()
            except Exception:
                self.db.log.exception("on_rollback hook failed")

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> Literal[False]:
        if exc_type is None and self._pre:
            try:
                for pre in self._pre.values():
                    pre()
            except BaseException:
                self.db.in_tx = False
                self._rollback()
                raise
        self.db.in_tx = False
        if exc_type is not None:
            self._rollback()
            return False

        t0 = time.perf_counter_ns()
        try:
            if self.db._inject_commit_error is not None:
                err = self.db._inject_commit_error
                self.db._inject_commit_error = None
                raise err
            self.db.conn.execute("COMMIT")
        except sqlite3.Error as err:
            self._rollback()
            self.db.enter_safe_mode(f"commit_failed: {err}")
            raise

        dur_us = (time.perf_counter_ns() - t0) // 1_000
        self.db.commit_durations_us.append(dur_us)
        if len(self.db.commit_durations_us) > 4096:
            del self.db.commit_durations_us[:2048]
        if self.db._commit_histogram is not None:
            self.db._commit_histogram.observe(dur_us)

        for fn in self._state:
            try:
                fn()
            except Exception as err:
                self.db.log.critical("after_commit_state failed: %s", err, exc_info=True)
                self.db.enter_safe_mode(f"after_commit_state_failed: {err}")
                self.db.schedule_index_rebuild()
                break

        for fn in self._io:
            try:
                fn()
            except Exception:
                self.db.log.exception("after_commit_io failed")

        return False
