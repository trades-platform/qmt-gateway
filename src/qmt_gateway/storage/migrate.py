"""Pure-SQL SQLite schema migration and startup bootstrap (§7.2, §7.10)."""

from __future__ import annotations

import uuid
from pathlib import Path

from qmt_gateway.storage.db import Database

SCHEMA_VERSION: int = 2
_SCHEMA_SQL_PATH: Path = Path(__file__).with_name("schema.sql")

MIGRATIONS: dict[int, tuple[str, ...]] = {
    2: (
        "CREATE INDEX ix_audit_target ON audit_log(target, id)",
        """CREATE TABLE discovered_accounts (
  discovery_id      INTEGER PRIMARY KEY AUTOINCREMENT,
  agent_id          TEXT NOT NULL,
  provider          TEXT NOT NULL,
  broker_account_id TEXT NOT NULL,
  reported_types    TEXT NOT NULL DEFAULT '',
  status            TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','IGNORED','APPROVED')),
  version           INTEGER NOT NULL DEFAULT 1,
  first_seen_us     INTEGER NOT NULL,
  last_reported_us  INTEGER NOT NULL,
  report_count      INTEGER NOT NULL DEFAULT 1,
  last_instance_id  TEXT,
  decided_us        INTEGER,
  decided_by        TEXT,
  decision_note     TEXT,
  UNIQUE (agent_id, broker_account_id)
)""",
        "CREATE INDEX ix_discovered_status ON discovered_accounts(status, agent_id)",
        """CREATE TABLE account_mappings (
  mapping_id          INTEGER PRIMARY KEY AUTOINCREMENT,
  account_id          TEXT NOT NULL,
  agent_id            TEXT NOT NULL,
  broker_account_id   TEXT NOT NULL,
  account_type        TEXT NOT NULL CHECK (account_type IN ('STOCK','CREDIT')),
  direct_repay_symbol TEXT NOT NULL DEFAULT '',
  state               TEXT NOT NULL CHECK (state IN ('ACTIVE','REVOKED')),
  version             INTEGER NOT NULL DEFAULT 1,
  discovery_id        INTEGER REFERENCES discovered_accounts(discovery_id),
  created_us          INTEGER NOT NULL,
  created_by          TEXT NOT NULL,
  updated_us          INTEGER NOT NULL,
  updated_by          TEXT NOT NULL
)""",
        "CREATE UNIQUE INDEX ux_mappings_active_id   ON account_mappings(account_id) WHERE state = 'ACTIVE'",
        (
            "CREATE UNIQUE INDEX ux_mappings_active_phys "
            "ON account_mappings(agent_id, broker_account_id) WHERE state = 'ACTIVE'"
        ),
    ),
}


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

    if 1 <= current_version < SCHEMA_VERSION:
        for target_ver in range(current_version + 1, SCHEMA_VERSION + 1):
            stmts = MIGRATIONS.get(target_ver)
            if stmts is None:
                raise RuntimeError(f"missing schema migration for user_version={target_ver}")
            db.conn.execute("BEGIN IMMEDIATE")
            try:
                for stmt in stmts:
                    db.conn.execute(stmt)
                db.conn.execute(f"PRAGMA user_version = {target_ver}")
                db.conn.execute(
                    "INSERT INTO meta(key, value) VALUES('schema_version', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    (str(target_ver),),
                )
                db.conn.execute("COMMIT")
            except Exception:
                if db.conn.in_transaction:
                    db.conn.execute("ROLLBACK")
                raise
        current_version = SCHEMA_VERSION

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
