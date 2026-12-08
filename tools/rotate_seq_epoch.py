#!/usr/bin/env python3
"""Offline event seq-epoch rotation for a stopped Gateway database (design D13, doc §15.5).

Run after restoring a database backup, or when startup fails with
``event sequence guard mismatch: run tools/rotate_seq_epoch.py`` (e.g. after a downgrade-then-upgrade):

    uv run python tools/rotate_seq_epoch.py /var/lib/qgw/gateway.db

The tool takes the same lifecycle lock as ``GatewayApp`` (``<real_db_path>.lock`` next to the symlink-resolved
database file, so an alias path contends on the same lock) and fails while a Gateway runs or is
starting. Inside one ``BEGIN IMMEDIATE`` transaction, for every account it computes ``head`` (``MAX(seq)``, 0
without events) and ``s`` (start of the longest contiguous ``seq`` suffix ending at ``head``; ``head + 1`` without
events), sets ``ev_low' = max(s, min(L, head + 1))`` (``L`` = previous ``ev_low``, ``s`` when missing), re-points
``seq_head:*`` at the current heads (deleting keys of accounts without events), writes ``nb_seq_guard`` and
deletes ``meta.db_uuid`` so the next start generates a new seq epoch. No event row is deleted. G1–G3 are
re-verified before COMMIT; any violation rolls everything back.

Exit codes: 0 rotated; 2 usage / database file missing or not a Gateway database; 3 database in use;
4 re-verification failed (rolled back, database unchanged).
"""

from __future__ import annotations

import argparse
import sqlite3
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TextIO

from qmt_gateway.storage.db import DatabaseInUseError, acquire_db_lifecycle_lock, canonical_db_path
from qmt_gateway.storage.repos import (
    EV_LOW_PREFIX,
    SEQ_HEAD_PREFIX,
    check_seq_guard,
    count_events_in,
    read_meta_prefixed,
    rewrite_seq_guard,
)

EXIT_OK = 0
EXIT_USAGE = 2
EXIT_IN_USE = 3
EXIT_VERIFY_FAILED = 4


@dataclass(frozen=True, slots=True)
class AccountRotation:
    account_id: str
    head: int
    suffix_start: int
    old_ev_low: int | None
    new_ev_low: int
    no_longer_replayable: int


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


def _plan(conn: sqlite3.Connection) -> list[AccountRotation]:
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


def rotate(
    db_path: str | Path,
    *,
    out: TextIO | None = None,
    err: TextIO | None = None,
    before_verify: Callable[[sqlite3.Connection], None] | None = None,
) -> int:
    """Rotate the seq epoch of the database at ``db_path``; returns the process exit code.

    ``before_verify`` (test seam) runs inside the transaction right before the G1–G3 re-verification."""
    out = out if out is not None else sys.stdout
    err = err if err is not None else sys.stderr
    path = Path(db_path)
    if not path.is_file():
        print(f"error: database file not found: {path}", file=err)
        return EXIT_USAGE
    try:
        lock = acquire_db_lifecycle_lock(path)
    except DatabaseInUseError as exc:
        print(f"error: {exc}; stop the Gateway before rotating the seq epoch", file=err)
        return EXIT_IN_USE
    try:
        conn = sqlite3.connect(str(canonical_db_path(path)), isolation_level=None)
        try:
            conn.execute("PRAGMA busy_timeout = 5000")
            tables = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
            if not {"meta", "account_events"} <= tables:
                print(f"error: not a qmt-gateway database: {path}", file=err)
                return EXIT_USAGE
            conn.execute("BEGIN IMMEDIATE")
            try:
                plan = _plan(conn)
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
                    conn.execute("ROLLBACK")
                    for v in violations:
                        print(f"error: re-verification {v.check} failed for {v.account_id}: {v.detail}", file=err)
                    print("error: rotation rolled back; the database is unchanged", file=err)
                    return EXIT_VERIFY_FAILED
                conn.execute("COMMIT")
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
        finally:
            conn.close()
    finally:
        lock.release()

    print(f"rotated seq epoch of {path}", file=out)
    for p in plan:
        old = "-" if p.old_ev_low is None else str(p.old_ev_low)
        print(
            f"  {p.account_id}: head={p.head} ev_low {old} -> {p.new_ev_low} "
            f"no_longer_replayable={p.no_longer_replayable}",
            file=out,
        )
    print(
        "meta.db_uuid removed: the next Gateway start generates a new seq epoch (clients get an epoch resync)", file=out
    )
    return EXIT_OK


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Rotate the event seq epoch of a stopped qmt-gateway database (after backup restore or "
        "an event sequence guard mismatch)."
    )
    parser.add_argument("db", help="path of the Gateway SQLite database (database.path)")
    args = parser.parse_args(argv)
    return rotate(args.db)


if __name__ == "__main__":
    raise SystemExit(main())
