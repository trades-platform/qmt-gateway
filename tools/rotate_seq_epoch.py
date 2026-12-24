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
from pathlib import Path
from typing import TextIO

from qmt_gateway.storage.db import (
    DatabaseInUseError,
    acquire_db_lifecycle_lock,
    canonical_db_path,
    enable_and_verify_recursive_triggers,
)
from qmt_gateway.storage.seq_epoch import (
    AccountRotation,
    SeqEpochVerifyError,
    rotate_seq_epoch_in_tx,
)

EXIT_OK = 0
EXIT_USAGE = 2
EXIT_IN_USE = 3
EXIT_VERIFY_FAILED = 4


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
    plan: list[AccountRotation] = []
    try:
        conn = sqlite3.connect(str(canonical_db_path(path)), isolation_level=None)
        try:
            conn.execute("PRAGMA busy_timeout = 5000")
            conn.execute("PRAGMA foreign_keys = ON")
            enable_and_verify_recursive_triggers(conn)
            tables = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
            if not {"meta", "account_events"} <= tables:
                print(f"error: not a qmt-gateway database: {path}", file=err)
                return EXIT_USAGE
            conn.execute("BEGIN IMMEDIATE")
            try:
                plan = rotate_seq_epoch_in_tx(conn, before_verify=before_verify)
                conn.execute("COMMIT")
            except SeqEpochVerifyError as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                for v in exc.violations:
                    print(f"error: re-verification {v.check} failed for {v.account_id}: {v.detail}", file=err)
                print("error: rotation rolled back; the database is unchanged", file=err)
                return EXIT_VERIFY_FAILED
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
