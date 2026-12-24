#!/usr/bin/env python3
"""Minimal offline restore status, backup verification, and v2 rollback unlock CLI (B1, §5.3).

Usage:
    uv run python tools/restore_admin.py status <gateway.db>
    uv run python tools/restore_admin.py verify <backup.db>
    uv run python tools/restore_admin.py release-v2 <gateway.db> --confirm RESTORE-OK
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from dataclasses import asdict
from typing import TextIO

from qmt_gateway.core.backup import (
    RESTORE_CONFIRM_PHRASE,
    BackupError,
    inspect_restore_status,
    release_restore_lock,
    verify_backup,
)
from qmt_gateway.storage.db import DatabaseInUseError

EXIT_OK = 0
EXIT_ERROR = 2
EXIT_IN_USE = 3


def run_cli(
    argv: Sequence[str] | None = None,
    *,
    out: TextIO | None = None,
    err: TextIO | None = None,
) -> int:
    out = out if out is not None else sys.stdout
    err = err if err is not None else sys.stderr

    parser = argparse.ArgumentParser(
        prog="restore_admin",
        description="Inspect restore lock status, verify locked backups, or release a stopped DB restore lock.",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_status = sub.add_parser("status", help="Inspect restore lock and GLOBAL pause status of a gateway.db")
    p_status.add_argument("db", help="Path to gateway SQLite database")

    p_verify = sub.add_parser("verify", help="Verify integrity, restore lock, and zero leaked K in a backup file")
    p_verify.add_argument("backup", help="Path to backup SQLite file")

    p_release = sub.add_parser("release-v2", help="Release restore lock on a stopped database (v2 rollback / offline)")
    p_release.add_argument("db", help="Path to stopped gateway SQLite database")
    p_release.add_argument(
        "--confirm",
        required=True,
        help=f"Confirmation phrase (must be {RESTORE_CONFIRM_PHRASE!r})",
    )
    p_release.add_argument("--actor", default="cli:restore_admin", help="Audit actor identity")
    p_release.add_argument(
        "--force-open-orders",
        action="store_true",
        help="Allow releasing restore lock even if non-terminal orders exist",
    )

    args = parser.parse_args(argv)
    try:
        if args.cmd == "status":
            st = inspect_restore_status(args.db)
            data = asdict(st)
            data["db_path"] = str(st.db_path)
            print(json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True), file=out)
            return EXIT_OK

        if args.cmd == "verify":
            res = verify_backup(args.backup)
            print(json.dumps(asdict(res), ensure_ascii=False, indent=2, sort_keys=True), file=out)
            return EXIT_OK if res.ok else EXIT_ERROR

        if args.cmd == "release-v2":
            rel = release_restore_lock(
                args.db,
                confirm=args.confirm,
                actor=args.actor,
                force_with_open_orders=args.force_open_orders,
            )
            print(json.dumps(asdict(rel), ensure_ascii=False, indent=2, sort_keys=True), file=out)
            return EXIT_OK
    except DatabaseInUseError as exc:
        print(f"error: {exc}", file=err)
        return EXIT_IN_USE
    except BackupError as exc:
        print(f"error: {exc}", file=err)
        return EXIT_ERROR
    return EXIT_ERROR


def main(argv: Sequence[str] | None = None) -> int:
    return run_cli(argv)


if __name__ == "__main__":
    raise SystemExit(main())
