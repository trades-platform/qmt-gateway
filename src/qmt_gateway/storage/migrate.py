"""Pure-SQL SQLite schema bootstrap and version guard (§7.2, §7.10, allocation §3)."""

from __future__ import annotations

import functools
import logging
import sqlite3
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from qmt_gateway.storage.db import Database, enable_and_verify_recursive_triggers

SCHEMA_VERSION: int = 1
# Tables added to v1 in place during development; an older v1 file lacking any of them must be recreated.
_REQUIRED_V1_TABLES: tuple[str, ...] = ("account_fee_revs", "system_settings", "system_secrets")
_SCHEMA_SQL_PATH: Path = Path(__file__).with_name("schema.sql")
_PNL_SCHEMA_SQL_PATH: Path = Path(__file__).with_name("pnl_schema.sql")
_WORKER_SCHEMA_SQL_PATH: Path = Path(__file__).with_name("worker_schema.sql")
_INSTRUMENT_SCHEMA_SQL_PATH: Path = Path(__file__).with_name("instrument_schema.sql")

log = logging.getLogger("qmt_gateway.storage.migrate")


def read_schema_sql() -> str:
    return _SCHEMA_SQL_PATH.read_text(encoding="utf-8")


def read_pnl_schema_sql() -> str:
    return _PNL_SCHEMA_SQL_PATH.read_text(encoding="utf-8")


def read_worker_schema_sql() -> str:
    return _WORKER_SCHEMA_SQL_PATH.read_text(encoding="utf-8")


def read_instrument_schema_sql() -> str:
    return _INSTRUMENT_SCHEMA_SQL_PATH.read_text(encoding="utf-8")


def _ensure_optional_tables(db: Database, read_sql: Callable[[], str], what: str) -> None:
    """Create tables that trading does not need where they are missing, so failing is not fatal."""
    try:
        db.conn.executescript(read_sql())
    except (OSError, sqlite3.Error):
        log.exception("%s tables could not be created; the feature stays unavailable", what)
    finally:
        db.conn.execute("PRAGMA foreign_keys = ON")
        enable_and_verify_recursive_triggers(db.conn)


@dataclass(frozen=True, slots=True)
class _SchemaShape:
    columns: dict[str, frozenset[str]]
    unique: dict[str, frozenset[tuple[str, ...]]]  # by table: column sets of all unique constraints
    guards: dict[str, str]  # name -> SQL of the unique indexes and triggers


def _read_shape(conn: sqlite3.Connection, tables: tuple[str, ...]) -> _SchemaShape:
    unique: dict[str, frozenset[tuple[str, ...]]] = {}
    unique_names: set[str] = set()
    for table in tables:
        found = [str(r[1]) for r in conn.execute(f"PRAGMA index_list({table})") if r[2]]
        unique[table] = frozenset(
            tuple(str(c[2]) for c in conn.execute(f'PRAGMA index_info("{name}")')) for name in found
        )
        unique_names.update(found)
    return _SchemaShape(
        columns={t: frozenset(str(r[1]) for r in conn.execute(f"PRAGMA table_info({t})")) for t in tables},
        unique=unique,
        guards={
            str(name): " ".join(str(sql).split())
            for kind, name, sql in conn.execute("SELECT type, name, sql FROM sqlite_master WHERE sql IS NOT NULL")
            if kind == "trigger" or name in unique_names
        },
    )


@functools.lru_cache(maxsize=1)
def _expected_worker_shape() -> _SchemaShape:
    conn = sqlite3.connect(":memory:")
    try:
        conn.executescript(read_worker_schema_sql())
        tables = tuple(str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'"))
        return _read_shape(conn, tuple(t for t in tables if not t.startswith("sqlite_")))
    finally:
        conn.close()


def worker_schema_problem(conn: sqlite3.Connection) -> str | None:
    """Why the background worker tables cannot be used, or ``None``.

    ``CREATE ... IF NOT EXISTS`` keeps whatever has the right name. Without the unique indexes a task could run twice
    at once, so existing objects are compared with ``worker_schema.sql`` before the feature is offered.
    """
    try:
        want = _expected_worker_shape()
        have = _read_shape(conn, tuple(want.columns))
    except (OSError, sqlite3.Error) as exc:
        return f"tables cannot be checked: {exc}"
    for table, columns in want.columns.items():
        if not have.columns[table]:
            return f"table {table} is missing"
        if missing := columns - have.columns[table]:
            return f"table {table} lacks columns {', '.join(sorted(missing))}"
        if lost := want.unique[table] - have.unique[table]:
            return f"table {table} lacks a unique constraint on ({', '.join(sorted(lost)[0])})"
    for name, sql in want.guards.items():
        if have.guards.get(name) != sql:
            return f"{name} is missing or differs"
    return None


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

    _ensure_optional_tables(db, read_pnl_schema_sql, "strategy PnL")
    _ensure_optional_tables(db, read_worker_schema_sql, "background worker")
    _ensure_optional_tables(db, read_instrument_schema_sql, "instrument name")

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

