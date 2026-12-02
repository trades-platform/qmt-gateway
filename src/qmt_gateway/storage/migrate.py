"""Pure-SQL SQLite schema migration and startup bootstrap (§7.2, §7.10)."""

from __future__ import annotations

import uuid
from pathlib import Path

from qmt_gateway.storage.db import Database

SCHEMA_VERSION: int = 1
_SCHEMA_SQL_PATH: Path = Path(__file__).with_name("schema.sql")


def read_schema_sql() -> str:
    return _SCHEMA_SQL_PATH.read_text(encoding="utf-8")


def migrate(db: Database, *, node_id: str) -> str:
    """Ensure database schema is at SCHEMA_VERSION and return persistent db_uuid (seq_epoch)."""
    row = db.conn.execute("PRAGMA user_version").fetchone()
    current_version = int(row[0]) if row is not None else 0

    if current_version == 0:
        # Check if empty DB (no meta table)
        tbl = db.conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='meta'"
        ).fetchone()
        if tbl is None:
            sql = read_schema_sql()
            db.conn.executescript(sql)
            # executescript may reset connection pragmas or commit implicitly; re-ensure FK/WAL
            db.conn.execute("PRAGMA foreign_keys = ON")
            current_version = SCHEMA_VERSION
    elif current_version > SCHEMA_VERSION:
        raise RuntimeError(
            f"database schema user_version={current_version} is newer than supported {SCHEMA_VERSION}"
        )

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
        except Exception:
            if db.conn.in_transaction:
                db.conn.execute("ROLLBACK")
            raise
        return db_uuid

    return str(db_uuid_row[0])
