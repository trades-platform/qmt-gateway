"""Pure-SQL SQLite schema bootstrap and version guard (§7.2, §7.10, allocation §3)."""

from __future__ import annotations

import logging
import sqlite3
import uuid
from pathlib import Path

from qmt_gateway.storage.db import Database, enable_and_verify_recursive_triggers

SCHEMA_VERSION: int = 1
# Tables added to v1 in place during development; an older v1 file lacking any of them must be recreated.
_REQUIRED_V1_TABLES: tuple[str, ...] = ("account_fee_revs", "system_settings", "system_secrets")
_SCHEMA_SQL_PATH: Path = Path(__file__).with_name("schema.sql")
_PNL_SCHEMA_SQL_PATH: Path = Path(__file__).with_name("pnl_schema.sql")

log = logging.getLogger("qmt_gateway.storage.migrate")


def read_schema_sql() -> str:
    return _SCHEMA_SQL_PATH.read_text(encoding="utf-8")


def read_pnl_schema_sql() -> str:
    return _PNL_SCHEMA_SQL_PATH.read_text(encoding="utf-8")


def _ensure_pnl_tables(db: Database) -> None:
    """Create the derived statistics tables where missing. They hold nothing trading needs, so failing is not fatal."""
    try:
        db.conn.executescript(read_pnl_schema_sql())
    except (OSError, sqlite3.Error):
        log.exception("strategy PnL tables could not be created; statistics stay unavailable")
    finally:
        db.conn.execute("PRAGMA foreign_keys = ON")
        enable_and_verify_recursive_triggers(db.conn)


def migrate(
    db: Database,
    *,
    node_id: str,
) -> str:
    """Initialize a fresh database at ``SCHEMA_VERSION = 1`` and return persistent ``db_uuid`` (``seq_epoch``).

    Existing databases whose ``PRAGMA user_version`` does not match ``SCHEMA_VERSION`` are rejected loudly.
    """
    row = db.conn.execute("PRAGMA user_version").fetchone()
    current_version = int(row[0]) if row is not None else 0

    if current_version == 0:
        tbl = db.conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='meta'"
        ).fetchone()
        if tbl is None:
            sql = read_schema_sql()
            db.conn.executescript(sql)
            # executescript may reset connection pragmas or commit implicitly; re-ensure FK & recursive_triggers
            db.conn.execute("PRAGMA foreign_keys = ON")
            enable_and_verify_recursive_triggers(db.conn)
            current_version = SCHEMA_VERSION
        else:
            raise RuntimeError(
                f"database schema user_version=0 does not match supported schema v{SCHEMA_VERSION}; "
                "please recreate gateway.db"
            )
    elif current_version != SCHEMA_VERSION:
        raise RuntimeError(
            f"database schema user_version={current_version} does not match supported schema v{SCHEMA_VERSION}; "
            "please recreate gateway.db"
        )
    else:
        tables = {str(r[0]) for r in db.conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        missing = [t for t in _REQUIRED_V1_TABLES if t not in tables]
        if missing:
            raise RuntimeError(
                f"database schema v{SCHEMA_VERSION} is missing {', '.join(missing)}; please recreate gateway.db"
            )

    _ensure_pnl_tables(db)

    db_uuid_row = db.conn.execute("SELECT value FROM meta WHERE key = 'db_uuid'").fetchone()
    if db_uuid_row is None:
        db_uuid = f"db-{uuid.uuid4().hex}"
        db.conn.execute("BEGIN IMMEDIATE")
        try:
            db.conn.execute(
                "INSERT OR REPLACE INTO meta(key, value) VALUES('schema_version', ?)",
                (str(SCHEMA_VERSION),),
            )
            db.conn.execute("INSERT OR REPLACE INTO meta(key, value) VALUES('db_uuid', ?)", (db_uuid,))
            db.conn.execute("INSERT OR REPLACE INTO meta(key, value) VALUES('node_id', ?)", (node_id,))
            db.conn.execute("COMMIT")
        except BaseException:
            if db.conn.in_transaction:
                db.conn.execute("ROLLBACK")
            raise
        return db_uuid

    return str(db_uuid_row[0])

