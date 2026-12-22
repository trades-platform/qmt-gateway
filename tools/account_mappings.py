#!/usr/bin/env python3
"""Offline CLI to inspect, export, or revoke gateway.db account_mappings overlay rows (Issue #40 §2.7).

Usage:
    uv run python tools/account_mappings.py /var/lib/qgw/gateway.db list
    uv run python tools/account_mappings.py /var/lib/qgw/gateway.db export
    uv run python tools/account_mappings.py /var/lib/qgw/gateway.db revoke <account_id> --operator NAME --reason TEXT

Acquires the same database lifecycle lock as GatewayApp (<real_db_path>.lock) for write operations and exits
with code 3 while a Gateway process is running.
Exit codes: 0 ok; 2 usage / missing DB / not found; 3 database in use.
"""

from __future__ import annotations

import argparse
import json
import re
import sqlite3
import sys
import time
from collections.abc import Sequence
from pathlib import Path
from typing import TextIO

from qmt_gateway.storage.db import (
    DatabaseInUseError,
    acquire_db_lifecycle_lock,
    canonical_db_path,
    enable_and_verify_recursive_triggers,
)

EXIT_OK = 0
EXIT_USAGE = 2
EXIT_IN_USE = 3

_OPERATOR_RE = re.compile(r"^[A-Za-z0-9_.@-]{1,32}$")
_MAX_REASON_LEN = 200


def _mask(baid: str) -> str:
    tail = baid[-4:] if len(baid) >= 4 else baid
    return f"****{tail}"


def _open_ro(db_path: Path) -> sqlite3.Connection:
    resolved = canonical_db_path(db_path)
    conn = sqlite3.connect(f"{resolved.as_uri()}?mode=ro", uri=True, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only = ON")
    conn.execute("PRAGMA busy_timeout = 5000")
    return conn


def _has_mappings_table(conn: sqlite3.Connection) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='account_mappings'"
    ).fetchone()
    return row is not None


def cmd_list(db_path: Path, *, out: TextIO, err: TextIO) -> int:
    if not db_path.is_file():
        err.write(f"database file not found: {db_path}\n")
        return EXIT_USAGE
    try:
        conn = _open_ro(db_path)
    except sqlite3.Error as exc:
        err.write(f"cannot open database: {exc}\n")
        return EXIT_USAGE
    try:
        if not _has_mappings_table(conn):
            out.write("(no account_mappings table; schema user_version < 2)\n")
            return EXIT_OK
        rows = conn.execute(
            "SELECT mapping_id, account_id, agent_id, broker_account_id, account_type, "
            "direct_repay_symbol, state, version, updated_by "
            "FROM account_mappings ORDER BY account_id ASC, mapping_id DESC"
        ).fetchall()
        if not rows:
            out.write("(no account_mappings rows)\n")
            return EXIT_OK
        for r in rows:
            out.write(
                f"id={r['mapping_id']} account_id={r['account_id']} agent_id={r['agent_id']} "
                f"broker={_mask(str(r['broker_account_id']))} type={r['account_type']} "
                f"state={r['state']} v={r['version']} by={r['updated_by']}\n"
            )
        return EXIT_OK
    finally:
        conn.close()


def cmd_export(db_path: Path, *, out: TextIO, err: TextIO) -> int:
    if not db_path.is_file():
        err.write(f"database file not found: {db_path}\n")
        return EXIT_USAGE
    try:
        conn = _open_ro(db_path)
    except sqlite3.Error as exc:
        err.write(f"cannot open database: {exc}\n")
        return EXIT_USAGE
    try:
        if not _has_mappings_table(conn):
            out.write("accounts: {}\n")
            return EXIT_OK
        rows = conn.execute(
            "SELECT account_id, agent_id, broker_account_id, account_type, direct_repay_symbol "
            "FROM account_mappings WHERE state = 'ACTIVE' ORDER BY account_id ASC"
        ).fetchall()
        if not rows:
            out.write("accounts: {}\n")
            return EXIT_OK
        out.write("accounts:\n")
        for r in rows:
            extra = (
                f', direct_repay_symbol: "{r["direct_repay_symbol"]}"'
                if r["account_type"] == "CREDIT" and r["direct_repay_symbol"]
                else ""
            )
            out.write(
                f'  {r["account_id"]}: {{agent_id: {r["agent_id"]}, '
                f'broker_account_id: "{r["broker_account_id"]}", '
                f'account_type: {r["account_type"]}{extra}}}\n'
            )
        return EXIT_OK
    finally:
        conn.close()


def cmd_revoke(
    db_path: Path,
    *,
    account_id: str,
    operator: str,
    reason: str,
    out: TextIO,
    err: TextIO,
) -> int:
    op = operator.strip()
    if not _OPERATOR_RE.fullmatch(op):
        err.write("invalid --operator (must match ^[A-Za-z0-9_.@-]{1,32}$)\n")
        return EXIT_USAGE
    rsn = reason.strip()
    if not rsn or len(rsn) > _MAX_REASON_LEN or any(ord(c) < 0x20 or ord(c) == 0x7F for c in rsn):
        err.write(f"invalid --reason (must be non-empty printable text <= {_MAX_REASON_LEN} chars)\n")
        return EXIT_USAGE
    if not db_path.is_file():
        err.write(f"database file not found: {db_path}\n")
        return EXIT_USAGE

    resolved = canonical_db_path(db_path)
    try:
        lock = acquire_db_lifecycle_lock(resolved)
    except DatabaseInUseError as exc:
        err.write(f"{exc}\n")
        return EXIT_IN_USE

    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(str(resolved), isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        enable_and_verify_recursive_triggers(conn)
        conn.execute("PRAGMA busy_timeout = 5000")
        if not _has_mappings_table(conn):
            err.write("database has no account_mappings table (schema user_version < 2)\n")
            return EXIT_USAGE

        now_us = time.time_ns() // 1000
        actor = f"cli:{op}"
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute(
                "SELECT * FROM account_mappings WHERE account_id = ? AND state = 'ACTIVE'",
                (account_id,),
            ).fetchone()
            if row is None:
                conn.execute("ROLLBACK")
                err.write(f"no ACTIVE overlay mapping found for account_id={account_id}\n")
                return EXIT_USAGE

            mapping_id = int(row["mapping_id"])
            conn.execute(
                "UPDATE account_mappings SET state = 'REVOKED', version = version + 1, "
                "updated_us = ?, updated_by = ? WHERE mapping_id = ?",
                (now_us, actor, mapping_id),
            )
            discovery_id = row["discovery_id"]
            if discovery_id is not None:
                conn.execute(
                    "UPDATE discovered_accounts SET status = 'PENDING', version = version + 1, "
                    "decided_us = ?, decided_by = ?, decision_note = ? WHERE discovery_id = ?",
                    (now_us, actor, f"revoked via cli: {rsn}"[:_MAX_REASON_LEN], int(discovery_id)),
                )
            detail = {
                "mapping": {
                    "mapping_id": mapping_id,
                    "account_id": str(row["account_id"]),
                    "agent_id": str(row["agent_id"]),
                    "broker_account_id": str(row["broker_account_id"]),
                    "account_type": str(row["account_type"]),
                    "direct_repay_symbol": str(row["direct_repay_symbol"]),
                    "discovery_id": int(discovery_id) if discovery_id is not None else None,
                },
                "reason": rsn,
                "source": "cli",
            }
            conn.execute(
                "INSERT INTO audit_log(ts_us, actor, action, target, detail_json) VALUES(?, ?, ?, ?, ?)",
                (
                    now_us,
                    actor,
                    "ACCOUNT_MAPPING_REVOKE",
                    account_id,
                    json.dumps(detail, ensure_ascii=False, separators=(",", ":")),
                ),
            )
            conn.execute("COMMIT")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        out.write(f"revoked ACTIVE overlay mapping account_id={account_id} (mapping_id={mapping_id}, actor={actor})\n")
        return EXIT_OK
    except sqlite3.Error as exc:
        err.write(f"sqlite error: {exc}\n")
        return EXIT_USAGE
    finally:
        if conn is not None:
            conn.close()
        lock.release()


def main(
    argv: Sequence[str] | None = None,
    *,
    out: TextIO | None = None,
    err: TextIO | None = None,
) -> int:
    stdout = sys.stdout if out is None else out
    stderr = sys.stderr if err is None else err

    parser = argparse.ArgumentParser(
        prog="account_mappings",
        description="Inspect, export, or revoke gateway.db account_mappings overlay rows (offline CLI).",
    )
    parser.add_argument("db", help="Path to gateway.db")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("list", help="List account_mappings rows")
    sub.add_parser("export", help="Export ACTIVE overlay rows as gateway.yaml accounts snippet")
    p_rev = sub.add_parser("revoke", help="Revoke an ACTIVE overlay mapping row (stopped Gateway only)")
    p_rev.add_argument("account_id", help="Logical account_id to revoke")
    p_rev.add_argument("--operator", required=True, help="Operator identifier (^[A-Za-z0-9_.@-]{1,32}$)")
    p_rev.add_argument("--reason", required=True, help="Audit reason for revocation")

    args = parser.parse_args(argv)
    db_path = Path(args.db)
    if args.command == "list":
        return cmd_list(db_path, out=stdout, err=stderr)
    if args.command == "export":
        return cmd_export(db_path, out=stdout, err=stderr)
    if args.command == "revoke":
        return cmd_revoke(
            db_path,
            account_id=args.account_id,
            operator=args.operator,
            reason=args.reason,
            out=stdout,
            err=stderr,
        )
    return EXIT_USAGE


if __name__ == "__main__":
    raise SystemExit(main())
