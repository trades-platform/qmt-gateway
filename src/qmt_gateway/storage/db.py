"""SQLite WAL Database wrapper and two-phase UnitOfWork (§7.1)."""

from __future__ import annotations

import logging
import os
import sqlite3
import time
from collections.abc import Callable
from pathlib import Path
from types import TracebackType
from typing import Any, Literal

log = logging.getLogger("qmt_gateway.storage")


class Database:
    """Single-writer SQLite WAL database with safe-mode handling."""

    def __init__(
        self,
        path: str | Path,
        *,
        on_safe_mode: Callable[[str], None] | None = None,
        on_index_rebuild: Callable[[], None] | None = None,
    ) -> None:
        self.path = Path(path)
        self.in_tx: bool = False
        self.safe_mode: bool = False
        self.safe_mode_reason: str | None = None
        self.log = log
        self._on_safe_mode = on_safe_mode
        self._on_index_rebuild = on_index_rebuild
        self.commit_durations_us: list[int] = []
        self._inject_commit_error: Exception | None = None

        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(
            str(self.path),
            isolation_level=None,
            check_same_thread=True,
        )
        self.conn.row_factory = sqlite3.Row
        self._apply_pragmas()
        if os.name == "posix" and self.path.exists():
            try:
                os.chmod(self.path, 0o600)
            except OSError:
                pass

    def _apply_pragmas(self) -> None:
        row = self.conn.execute("PRAGMA journal_mode = WAL").fetchone()
        mode = str(row[0]).lower() if row is not None else ""
        if mode != "wal":
            raise RuntimeError(f"SQLite journal_mode must be 'wal', got {mode!r}")
        self.conn.execute("PRAGMA synchronous = NORMAL")
        self.conn.execute("PRAGMA busy_timeout = 5000")
        self.conn.execute("PRAGMA foreign_keys = ON")
        self.conn.execute("PRAGMA temp_store = MEMORY")
        self.conn.execute("PRAGMA cache_size = -65536")
        self.conn.execute("PRAGMA mmap_size = 268435456")
        self.conn.execute("PRAGMA wal_autocheckpoint = 1000")
        self.conn.execute("PRAGMA journal_size_limit = 67108864")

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
            "user_version": int(self.conn.execute("PRAGMA user_version").fetchone()[0]),
        }

    def close(self) -> None:
        self.conn.close()


class UnitOfWork:
    """Synchronous SQLite transaction with ordered two-phase commit hooks (§7.1).

    Invariants:
    - No await inside a UnitOfWork (INV-2).
    - after_commit_state hooks execute strictly before after_commit_io hooks (INV-3).
    - Rollback executes on_rollback hooks in reverse order.
    """

    def __init__(self, db: Database) -> None:
        self.db = db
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
