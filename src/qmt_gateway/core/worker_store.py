"""Storage of the background workers: services, parameter revisions, tasks, processes and runs.

Writes use a transaction of their own instead of the one trading uses, whose failed commit puts the gateway into
``SAFE_MODE``: losing a run record must never stop trading. Audit entries are written in the same transaction as the
change they describe. Constraints such as "one run at a time" are enforced by the unique indexes in
``worker_schema.sql`` and surface as ``sqlite3.IntegrityError``.
"""

from __future__ import annotations

import json
import logging
import sqlite3
from collections.abc import Collection, Iterator, Mapping
from contextlib import contextmanager
from typing import Any, ClassVar, Literal, TypeVar

import msgspec

from qmt_gateway.constants import E_CONFLICT, E_NOT_FOUND, E_SAFE_MODE
from qmt_gateway.errors import GatewayError
from qmt_gateway.storage.db import Database
from qmt_gateway.storage.migrate import worker_schema_problem

log = logging.getLogger("qmt_gateway.core.worker_store")

RunSource = Literal["TIMES", "EVERY", "EVENT", "MANUAL"]
RunState = Literal[
    "QUEUED", "RUNNING", "CANCELLING", "SUCCEEDED", "FAILED", "TIMED_OUT", "CANCELLED", "INTERRUPTED", "SKIPPED"
]


class _Row(msgspec.Struct, frozen=True, kw_only=True):
    """Field names are column names."""

    TABLE: ClassVar[str]


class WorkerRow(_Row, frozen=True, kw_only=True):
    TABLE = "workers"
    worker_id: str
    worker_id_norm: str
    current_rev: int
    created_us: int
    updated_us: int
    display_name: str | None = None
    state: Literal["ACTIVE", "ARCHIVED"] = "ACTIVE"
    desired: Literal["running", "stopped"] = "stopped"
    effective_rev: int | None = None
    sched_paused: bool = False


class WorkerRevRow(_Row, frozen=True, kw_only=True):
    TABLE = "worker_revs"
    worker_id: str
    rev: int
    config_json: str
    actor: str
    created_us: int
    note: str | None = None


class WorkerTaskRow(_Row, frozen=True, kw_only=True):
    TABLE = "worker_tasks"
    worker_id: str
    task: str
    config_json: str
    actor: str
    updated_us: int
    enabled: bool = False
    version: int = 1
    cursors_json: str = "[]"


class WorkerProcRow(_Row, frozen=True, kw_only=True):
    TABLE = "worker_procs"
    proc_id: str
    worker_id: str
    rev: int
    start_reason: Literal["user", "boot", "recover"]
    actor: str
    started_us: int
    pid: int | None = None
    ready_us: int | None = None
    exited_us: int | None = None
    exit_code: int | None = None
    exit_reason: str | None = None


class WorkerRunRow(_Row, frozen=True, kw_only=True):
    TABLE = "worker_runs"
    run_id: str
    worker_id: str
    task: str
    task_version: int
    source: RunSource
    state: RunState
    not_before_us: int
    deadline_us: int
    queued_us: int
    actor: str
    seq: int | None = None  # assigned by the database
    proc_id: str | None = None
    slot_us: int | None = None
    attempt: int = 1
    catch_up: bool = False
    reason: str | None = None
    skip_count: int = 0
    last_slot_us: int | None = None
    started_us: int | None = None
    finished_us: int | None = None
    result_json: str | None = None  # of an ``EVENT`` run also what it is told: ``{"failed_accounts": [...]}``
    request_id: str | None = None


_R = TypeVar("_R", bound=_Row)


class WorkerTx:
    """Write operations inside one open transaction, see :meth:`WorkerStore.tx`."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def insert(self, row: _Row) -> None:
        values = msgspec.structs.asdict(row)
        self._conn.execute(
            f"INSERT INTO {row.TABLE}({', '.join(values)}) VALUES({', '.join('?' * len(values))})",
            tuple(values.values()),
        )

    def _update(self, cls: type[_Row], where: str, args: tuple[Any, ...], changes: Mapping[str, Any]) -> bool:
        if unknown := changes.keys() - set(cls.__struct_fields__):
            raise ValueError(f"unknown {cls.TABLE} columns: {sorted(unknown)}")
        cur = self._conn.execute(
            f"UPDATE {cls.TABLE} SET {', '.join(f'{c} = ?' for c in changes)} WHERE {where}",
            (*changes.values(), *args),
        )
        return cur.rowcount == 1

    def update_worker(self, worker_id: str, **changes: Any) -> None:
        if not self._update(WorkerRow, "worker_id = ?", (worker_id,), changes):
            raise GatewayError(E_NOT_FOUND, f"worker {worker_id!r} not found")

    def save_rev(
        self, worker_id: str, *, base_rev: int, config_json: str, actor: str, now_us: int, note: str | None = None
    ) -> int:
        """Append a parameter revision; rejects it when ``base_rev`` is no longer the current one."""
        rev = base_rev + 1
        if not self._update(
            WorkerRow,
            "worker_id = ? AND current_rev = ?",
            (worker_id, base_rev),
            {"current_rev": rev, "updated_us": now_us},
        ):
            raise _stale(f"worker {worker_id!r} was changed since revision {base_rev}", "workers")
        self.insert(
            WorkerRevRow(
                worker_id=worker_id, rev=rev, config_json=config_json, actor=actor, note=note, created_us=now_us
            )
        )
        return rev

    def update_task(self, worker_id: str, task: str, *, base_version: int, **changes: Any) -> int:
        """Change a task; rejects it when ``base_version`` is no longer the current one."""
        version = base_version + 1
        if not self._update(
            WorkerTaskRow,
            "worker_id = ? AND task = ? AND version = ?",
            (worker_id, task, base_version),
            {**changes, "version": version},
        ):
            raise _stale(f"task {task!r} was changed since version {base_version}", "worker_tasks")
        return version

    def set_cursors(self, worker_id: str, task: str, cursors: Collection[int]) -> None:
        """Record how far each rule was handled. Not a user change, so the version stays."""
        self._update(
            WorkerTaskRow, "worker_id = ? AND task = ?", (worker_id, task), {"cursors_json": json.dumps(list(cursors))}
        )

    def set_task_config(self, worker_id: str, task: str, config_json: str) -> None:
        """Refresh what the service code declares about a task. Not a user change, so the version stays."""
        self._update(WorkerTaskRow, "worker_id = ? AND task = ?", (worker_id, task), {"config_json": config_json})

    def update_proc(self, proc_id: str, **changes: Any) -> bool:
        """Change a process record; one that already ended is left alone."""
        return self._update(WorkerProcRow, "proc_id = ? AND exited_us IS NULL", (proc_id,), changes)

    def update_run(self, run_id: str, *, expect: Collection[RunState], **changes: Any) -> bool:
        """Change a run that is in one of the ``expect`` states; False if a late message lost the race."""
        marks = ", ".join("?" * len(expect))
        return self._update(WorkerRunRow, f"run_id = ? AND state IN ({marks})", (run_id, *expect), changes)

    def prune_runs(self, worker_id: str, task: str, *, keep: int, older_than_us: int, limit: int) -> int:
        """Delete up to ``limit`` ended runs beyond the newest ``keep`` or from before ``older_than_us``.

        The last success and the last failure always stay.
        """
        mine = "worker_id = :w AND task = :t"
        cur = self._conn.execute(
            f"DELETE FROM worker_runs WHERE seq IN (SELECT seq FROM worker_runs WHERE {mine} "
            "AND state NOT IN ('QUEUED','RUNNING','CANCELLING') "
            f"AND (seq <= (SELECT seq FROM worker_runs WHERE {mine} ORDER BY seq DESC LIMIT 1 OFFSET :keep) "
            "  OR COALESCE(last_slot_us, finished_us, queued_us) < :before) "
            f"AND seq NOT IN (SELECT COALESCE(MAX(seq), 0) FROM worker_runs WHERE {mine} AND state = 'SUCCEEDED') "
            f"AND seq NOT IN (SELECT COALESCE(MAX(seq), 0) FROM worker_runs WHERE {mine} "
            "  AND state IN ('FAILED','TIMED_OUT')) ORDER BY seq LIMIT :n)",
            {"w": worker_id, "t": task, "keep": keep, "before": older_than_us, "n": limit},
        )
        return cur.rowcount

    def audit(
        self, *, now_us: int, actor: str, action: str, target: str, detail: Mapping[str, Any] | None = None
    ) -> None:
        text = msgspec.json.encode(dict(detail)).decode("utf-8") if detail is not None else None
        self._conn.execute(
            "INSERT INTO audit_log(ts_us, actor, action, target, detail_json) VALUES(?,?,?,?,?)",
            (now_us, actor, action, target, text),
        )


class WorkerStore:
    """Reads and transactions on the gateway's main connection; ``problem`` says why the tables cannot be used."""

    def __init__(self, db: Database) -> None:
        self._db = db
        self._inject_commit_error: Exception | None = None  # for tests; Database has its own for trading writes
        self.problem = worker_schema_problem(db.conn)
        if self.problem is not None:
            log.error("background workers are unavailable: %s", self.problem)

    @property
    def available(self) -> bool:
        return self.problem is None

    @property
    def safe_mode(self) -> bool:
        return self._db.safe_mode

    def _require_available(self) -> None:
        if self.problem is not None:
            raise GatewayError(
                E_CONFLICT, f"background workers are unavailable: {self.problem}", data={"reason": "store_unavailable"}
            )

    @contextmanager
    def tx(self) -> Iterator[WorkerTx]:
        """All writes in the block are committed together or not at all; a failure is raised and changes no mode."""
        self._require_available()
        if self._db.safe_mode:
            raise GatewayError(E_SAFE_MODE, "gateway is in SAFE_MODE", data={"reason": "safe_mode"})
        if self._db.in_tx:
            raise RuntimeError("worker store transaction inside another transaction")
        conn = self._db.conn
        self._db.in_tx = True
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield WorkerTx(conn)
            if self._inject_commit_error is not None:
                err, self._inject_commit_error = self._inject_commit_error, None
                raise err
            conn.execute("COMMIT")
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            self._db.in_tx = False

    # ------------------------------------------------------------------ Reads

    def _select(self, cls: type[_R], tail: str, args: tuple[Any, ...] = ()) -> list[_R]:
        self._require_available()
        rows = self._db.conn.execute(f"SELECT {', '.join(cls.__struct_fields__)} FROM {cls.TABLE} {tail}", args)
        return [msgspec.convert(dict(r), cls, strict=False) for r in rows]

    def workers(self) -> list[WorkerRow]:
        return self._select(WorkerRow, "ORDER BY worker_id")

    def rev(self, worker_id: str, rev: int) -> WorkerRevRow | None:
        return next(iter(self._select(WorkerRevRow, "WHERE worker_id = ? AND rev = ?", (worker_id, rev))), None)

    def tasks(self, worker_id: str) -> list[WorkerTaskRow]:
        return self._select(WorkerTaskRow, "WHERE worker_id = ? ORDER BY task", (worker_id,))

    def open_procs(self) -> list[WorkerProcRow]:
        """Processes without an end; after a restart these are leftovers of the previous gateway."""
        return self._select(WorkerProcRow, "WHERE exited_us IS NULL ORDER BY worker_id")

    def open_runs(self) -> list[WorkerRunRow]:
        return self._select(WorkerRunRow, "WHERE state IN ('QUEUED','RUNNING','CANCELLING') ORDER BY seq")

    def run(self, run_id: str) -> WorkerRunRow | None:
        return next(iter(self._select(WorkerRunRow, "WHERE run_id = ?", (run_id,))), None)

    def run_by_request(self, request_id: str) -> WorkerRunRow | None:
        return next(iter(self._select(WorkerRunRow, "WHERE request_id = ?", (request_id,))), None)

    def runs(
        self,
        worker_id: str,
        *,
        task: str | None = None,
        states: Collection[RunState] = (),
        from_us: int | None = None,
        to_us: int | None = None,
        before_seq: int | None = None,
        limit: int = 50,
    ) -> list[WorkerRunRow]:
        """Newest first. ``[from_us, to_us)`` applies to the planned time, or to when a manual run was requested.

        Continue with the last ``seq`` as ``before_seq``, which is stable while new runs are added.
        """
        where: list[str] = ["worker_id = ?"]
        args: list[Any] = [worker_id]
        for cond, value in (
            ("task = ?", task),
            ("COALESCE(slot_us, queued_us) >= ?", from_us),
            ("COALESCE(slot_us, queued_us) < ?", to_us),
            ("seq < ?", before_seq),
        ):
            if value is not None:
                where.append(cond)
                args.append(value)
        if states:
            where.append(f"state IN ({', '.join('?' * len(states))})")
            args.extend(states)
        return self._select(WorkerRunRow, f"WHERE {' AND '.join(where)} ORDER BY seq DESC LIMIT ?", (*args, limit))

    def procs(self, worker_id: str, *, before_us: int | None = None, limit: int = 50) -> list[WorkerProcRow]:
        """Process history, newest first; continue with the last ``started_us`` as ``before_us``."""
        return self._select(
            WorkerProcRow,
            "WHERE worker_id = ? AND started_us < ? ORDER BY started_us DESC, proc_id LIMIT ?",
            (worker_id, before_us if before_us is not None else 1 << 62, limit),
        )

    def slot_recorded(self, worker_id: str, task: str, slot_us: int, *, event: bool = False) -> bool:
        """Whether a fixed or periodic time, or else the event of that day, already has a record."""
        self._require_available()
        sources = "'EVENT'" if event else "'TIMES','EVERY'"
        row = self._db.conn.execute(
            "SELECT 1 FROM worker_runs WHERE worker_id = ? AND task = ? AND slot_us = ? "
            f"AND source IN ({sources}) LIMIT 1",
            (worker_id, task, slot_us),
        ).fetchone()
        return row is not None


def _stale(msg: str, resource: str) -> GatewayError:
    return GatewayError(E_CONFLICT, msg, data={"reason": "stale_rev", "resource": resource})
