"""Read-only loader for ACTIVE gateway.db account_mappings overlay rows (Issue #40 §2.4)."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from qmt_gateway.config import OverlayAccount
from qmt_gateway.errors import ConfigError
from qmt_gateway.storage.db import canonical_db_path


def read_account_overlay(db_path: str | Path) -> list[OverlayAccount]:
    """Read ACTIVE account_mappings rows from gateway.db without mutating the database.

    Returns [] for ':memory:', non-existent DB files, uninitialized databases (user_version < 1),
    or databases without an ``account_mappings`` table.
    """
    if str(db_path) == ":memory:":
        return []
    resolved = canonical_db_path(db_path)
    if not resolved.exists():
        return []
    conn: sqlite3.Connection | None = None
    try:
        uri = f"{resolved.as_uri()}?mode=ro"
        conn = sqlite3.connect(uri, uri=True, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only = ON")
        conn.execute("PRAGMA busy_timeout = 5000")
        ver_row = conn.execute("PRAGMA user_version").fetchone()
        user_version = int(ver_row[0]) if ver_row is not None else 0
        if user_version < 1:
            return []
        tbl = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='account_mappings'"
        ).fetchone()
        if tbl is None:
            return []
        rows = conn.execute(
            "SELECT mapping_id, version, account_id, agent_id, broker_account_id, "
            "account_type, direct_repay_symbol "
            "FROM account_mappings WHERE state = 'ACTIVE' ORDER BY account_id ASC"
        ).fetchall()
        return [
            OverlayAccount(
                mapping_id=int(r["mapping_id"]),
                version=int(r["version"]),
                account_id=str(r["account_id"]),
                agent_id=str(r["agent_id"]),
                broker_account_id=str(r["broker_account_id"]),
                account_type=str(r["account_type"]),
                direct_repay_symbol=str(r["direct_repay_symbol"]),
            )
            for r in rows
        ]
    except sqlite3.Error:
        raise ConfigError("account mapping overlay database cannot be read (sqlite error)") from None
    finally:
        if conn is not None:
            conn.close()


def read_yaml_strategies_digest(db_path: str | Path) -> str | None:
    """Read ``meta.yaml_strategies_digest`` read-only without mutating the database (R§9.10).

    Returns ``None`` for ``:memory:``, non-existent DB files, or databases without a ``meta`` table / key.
    """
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

