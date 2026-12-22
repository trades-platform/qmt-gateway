"""Cancel-job transactional insert API (B2 minimal surface; full executor in B5, §5.2)."""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from typing import Literal

from qmt_gateway.storage.db import UnitOfWork

CancelJobKind = Literal["STOP", "PAUSE", "TAKEOVER", "DISCONNECT"]
CancelJobScope = Literal["GLOBAL", "ACCOUNT", "STRATEGY"]
CancelJobState = Literal["OPEN", "WAITING_BROKER", "DONE"]


@dataclass(frozen=True, slots=True)
class CancelJobRow:
    job_id: int
    kind: CancelJobKind
    scope: CancelJobScope
    scope_id: str
    max_order_uid: int
    state: CancelJobState
    actor: str
    reason: str | None
    created_us: int
    updated_us: int


def enqueue_cancel_job(
    uow: UnitOfWork,
    *,
    kind: CancelJobKind,
    scope: CancelJobScope,
    scope_id: str,
    actor: str,
    now_us: int,
    reason: str | None = None,
    max_order_uid: int | None = None,
) -> int:
    """Idempotently insert or reopen a cancel job inside caller's existing ``UnitOfWork`` (no nested UoW).

    If a non-``DONE`` job with the same ``(kind, scope, scope_id)`` already exists, raises
    ``max_order_uid = max(existing, target)`` and sets ``state = 'OPEN'`` (§5.2).
    """
    eff_scope_id = "*" if scope == "GLOBAL" else scope_id
    if max_order_uid is None:
        row = uow.execute("SELECT COALESCE(MAX(order_uid), 0) FROM orders").fetchone()
        target_uid = int(row[0]) if row is not None else 0
    else:
        target_uid = max(0, int(max_order_uid))

    existing = uow.execute(
        "SELECT job_id, max_order_uid FROM cancel_jobs "
        "WHERE kind = ? AND scope = ? AND scope_id = ? AND state <> 'DONE'",
        (kind, scope, eff_scope_id),
    ).fetchone()
    if existing is not None:
        job_id = int(existing[0])
        new_max = max(int(existing[1]), target_uid)
        uow.execute(
            "UPDATE cancel_jobs SET max_order_uid = ?, state = 'OPEN', "
            "reason = COALESCE(?, reason), updated_us = ? WHERE job_id = ?",
            (new_max, reason, now_us, job_id),
        )
        return job_id

    cur = uow.execute(
        "INSERT INTO cancel_jobs("
        "kind, scope, scope_id, max_order_uid, state, actor, reason, created_us, updated_us) "
        "VALUES(?, ?, ?, ?, 'OPEN', ?, ?, ?, ?)",
        (kind, scope, eff_scope_id, target_uid, actor, reason, now_us, now_us),
    )
    assert cur.lastrowid is not None
    return int(cur.lastrowid)


def list_live_cancel_jobs(conn: sqlite3.Connection) -> list[CancelJobRow]:
    rows = conn.execute(
        "SELECT job_id, kind, scope, scope_id, max_order_uid, state, actor, reason, created_us, updated_us "
        "FROM cancel_jobs WHERE state <> 'DONE' ORDER BY job_id ASC"
    ).fetchall()
    return [
        CancelJobRow(
            job_id=int(r[0]),
            kind=str(r[1]),  # type: ignore[arg-type]
            scope=str(r[2]),  # type: ignore[arg-type]
            scope_id=str(r[3]),
            max_order_uid=int(r[4]),
            state=str(r[5]),  # type: ignore[arg-type]
            actor=str(r[6]),
            reason=str(r[7]) if r[7] is not None else None,
            created_us=int(r[8]),
            updated_us=int(r[9]),
        )
        for r in rows
    ]
