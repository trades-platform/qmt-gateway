"""Shared SQLite event seq-epoch rotation (D13, doc/strategy-runtime.md §5.3).

Used both by offline ``tools/rotate_seq_epoch.py`` and by ``core/backup.py`` when sealing locked backups.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Callable
from dataclasses import dataclass

from qmt_gateway.storage.repos import (
    EV_LOW_PREFIX,
    SEQ_HEAD_PREFIX,
    SeqGuardViolation,
    check_seq_guard,
    count_events_in,
    read_meta_prefixed,
    rewrite_seq_guard,
)


@dataclass(frozen=True, slots=True)
class AccountRotation:
    account_id: str
    head: int
    suffix_start: int
    old_ev_low: int | None
    new_ev_low: int
    no_longer_replayable: int


class SeqEpochVerifyError(RuntimeError):
    """Raised when G1–G3 seq-guard re-verification fails after rotation."""

    def __init__(self, violations: list[SeqGuardViolation]) -> None:
        self.violations = list(violations)
        summary = "; ".join(f"{v.check}({v.account_id}): {v.detail}" for v in self.violations)
        super().__init__(f"seq_epoch re-verification failed: {summary}")


def _suffix_start(conn: sqlite3.Connection, account_id: str, head: int) -> int:
    """Smallest ``s`` with ``COUNT(seq in [s, head]) == head - s + 1`` (``head + 1`` when there are no events)."""
    if head <= 0:
        return head + 1
    expected = head
    cur = conn.execute("SELECT seq FROM account_events WHERE account_id = ? ORDER BY seq DESC", (account_id,))
    while True:
        rows = cur.fetchmany(4096)
        if not rows:
            return expected + 1
        for r in rows:
            if int(r[0]) != expected:
                return expected + 1
            expected -= 1


def plan_seq_epoch_rotation(conn: sqlite3.Connection) -> list[AccountRotation]:
    heads = {
        str(r[0]): int(r[1])
        for r in conn.execute("SELECT account_id, MAX(seq) FROM account_events GROUP BY account_id")
    }
    ev_lows = read_meta_prefixed(conn, EV_LOW_PREFIX)
    seq_heads = read_meta_prefixed(conn, SEQ_HEAD_PREFIX)
    out: list[AccountRotation] = []
    for acc in sorted(set(heads) | set(ev_lows) | set(seq_heads)):
        head = heads.get(acc, 0)
        s = _suffix_start(conn, acc, head)
        raw = ev_lows.get(acc)
        old: int | None
        try:
            old = int(raw) if raw is not None else None
        except ValueError:
            old = None
        low_l = old if old is not None else s
        new_low = max(s, min(low_l, head + 1))
        lost = count_events_in(conn, acc, low_l, new_low - 1)
        out.append(AccountRotation(acc, head, s, old, new_low, lost))
    return out


def rotate_seq_epoch_in_tx(
    conn: sqlite3.Connection,
    *,
    before_verify: Callable[[sqlite3.Connection], None] | None = None,
) -> list[AccountRotation]:
    """Rotate seq epoch inside an already-open ``BEGIN IMMEDIATE`` transaction.

    Updates ``ev_low:*``, rewrites ``seq_head:*`` + ``nb_seq_guard``, removes ``meta.db_uuid``,
    and re-verifies G1–G3. Raises :class:`SeqEpochVerifyError` on any violation (caller rolls back).
    """
    plan = plan_seq_epoch_rotation(conn)
    for p in plan:
        conn.execute(
            "INSERT INTO meta(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (EV_LOW_PREFIX + p.account_id, str(p.new_ev_low)),
        )
    rewrite_seq_guard(conn)
    conn.execute("DELETE FROM meta WHERE key = 'db_uuid'")
    if before_verify is not None:
        before_verify(conn)
    violations = check_seq_guard(conn)
    if violations:
        raise SeqEpochVerifyError(violations)
    return plan
