"""Pure-SQL SQLite schema migration and startup bootstrap (§7.2, §7.10, allocation §3)."""

from __future__ import annotations

import uuid
from collections.abc import Callable
from pathlib import Path

from qmt_gateway.storage.db import Database, enable_and_verify_recursive_triggers

SCHEMA_VERSION: int = 3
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
    3: (
        """CREATE TABLE alloc_fee_schedules (
  fee_ver    INTEGER PRIMARY KEY AUTOINCREMENT,
  params_json TEXT NOT NULL UNIQUE,
  created_us INTEGER NOT NULL
)""",
        "ALTER TABLE orders ADD COLUMN unpriced_qty INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE orders ADD COLUMN unproven_qty INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE orders ADD COLUMN unproven_reason TEXT",
        "ALTER TABLE orders ADD COLUMN manual_qty INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE orders ADD COLUMN manual_amount_e4 INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE orders ADD COLUMN fee_ver INTEGER REFERENCES alloc_fee_schedules(fee_ver)",
        "ALTER TABLE orders ADD COLUMN breaker_mark INTEGER NOT NULL DEFAULT 0",
        """UPDATE orders SET unpriced_qty = (
  SELECT COALESCE(SUM(t.qty), 0) FROM trades t
  WHERE t.order_uid = orders.order_uid AND t.link_state = 'LINKED' AND t.price_e4 = 0 AND t.amount_e4 = 0
)""",
        """CREATE TRIGGER tr_orders_fee_ver_immutable BEFORE UPDATE OF fee_ver ON orders
  WHEN OLD.fee_ver IS NOT NEW.fee_ver
  BEGIN SELECT RAISE(ABORT, 'orders.fee_ver is immutable'); END""",
        """CREATE TABLE alloc_accounts (
  account_id        TEXT PRIMARY KEY,
  agent_id          TEXT NOT NULL,
  broker_account_id TEXT NOT NULL,
  account_type      TEXT NOT NULL,
  state             TEXT NOT NULL CHECK (state IN ('ENABLING','ACTIVE','DISABLING','DISABLED')),
  config_rev        INTEGER NOT NULL,
  members_version   INTEGER NOT NULL DEFAULT 1,
  account_day       TEXT NOT NULL,
  last_post_us      INTEGER NOT NULL DEFAULT 0,
  enabled_us        INTEGER NOT NULL,
  FOREIGN KEY (account_id, config_rev) REFERENCES alloc_config_revs(account_id, rev)
    DEFERRABLE INITIALLY DEFERRED
) WITHOUT ROWID""",
        """CREATE TABLE alloc_config_revs (
  account_id  TEXT NOT NULL REFERENCES alloc_accounts(account_id) DEFERRABLE INITIALLY DEFERRED,
  rev         INTEGER NOT NULL CHECK (rev >= 1),
  fee_ver     INTEGER NOT NULL REFERENCES alloc_fee_schedules(fee_ver),
  config_json TEXT NOT NULL,
  request_id  TEXT NOT NULL,
  actor       TEXT NOT NULL,
  note        TEXT,
  created_us  INTEGER NOT NULL,
  PRIMARY KEY (account_id, rev)
) WITHOUT ROWID""",
        """CREATE TABLE alloc_owners (
  account_id      TEXT NOT NULL REFERENCES alloc_accounts(account_id),
  owner           TEXT NOT NULL REFERENCES strategy_configs(sid),
  state           TEXT NOT NULL CHECK (state IN ('ACTIVE','RETIRED')),
  trade_suspended INTEGER NOT NULL DEFAULT 0 CHECK (trade_suspended IN (0,1)),
  cash_e4         INTEGER NOT NULL DEFAULT 0,
  version         INTEGER NOT NULL DEFAULT 0,
  updated_us      INTEGER NOT NULL,
  PRIMARY KEY (account_id, owner),
  CHECK (state = 'RETIRED' OR trade_suspended = 0)
) WITHOUT ROWID""",
        """CREATE TABLE alloc_pos (
  account_id   TEXT NOT NULL,
  owner        TEXT NOT NULL,
  symbol       TEXT NOT NULL,
  total_qty    INTEGER NOT NULL DEFAULT 0,
  sellable_qty INTEGER NOT NULL DEFAULT 0,
  cost_e4      INTEGER NOT NULL DEFAULT 0,
  pos_epoch    INTEGER NOT NULL DEFAULT 0,
  updated_us   INTEGER NOT NULL,
  PRIMARY KEY (account_id, owner, symbol),
  FOREIGN KEY (account_id, owner) REFERENCES alloc_owners(account_id, owner)
) WITHOUT ROWID""",
        """CREATE TABLE alloc_order_posted (
  order_uid    INTEGER PRIMARY KEY REFERENCES orders(order_uid),
  fill_qty     INTEGER NOT NULL DEFAULT 0,
  principal_e4 INTEGER NOT NULL DEFAULT 0,
  fee_e4       INTEGER NOT NULL DEFAULT 0,
  pos_epoch    INTEGER NOT NULL DEFAULT 0
)""",
        """CREATE TABLE alloc_freeze (
  account_id TEXT NOT NULL REFERENCES alloc_accounts(account_id),
  symbol     TEXT NOT NULL,
  reason     TEXT NOT NULL CHECK (
    reason IN ('DRIFT','NEGATIVE','OVERFILL','SETTLE_CONFLICT','ROLLOVER_UNCONFIRMED','MANUAL')
  ),
  side       TEXT NOT NULL CHECK (side IN ('BUY','SELL','BOTH')),
  actor      TEXT NOT NULL,
  ts_us      INTEGER NOT NULL,
  PRIMARY KEY (account_id, symbol, reason)
) WITHOUT ROWID""",
        """CREATE TABLE alloc_requests (
  request_id    TEXT PRIMARY KEY,
  op            TEXT NOT NULL,
  params_sha256 TEXT NOT NULL,
  result_json   TEXT NOT NULL,
  actor         TEXT NOT NULL,
  ts_us         INTEGER NOT NULL
) WITHOUT ROWID""",
        """CREATE TABLE alloc_journal (
  jid                INTEGER PRIMARY KEY AUTOINCREMENT,
  account_id         TEXT NOT NULL,
  owner              TEXT NOT NULL,
  trading_day        TEXT NOT NULL,
  kind               TEXT NOT NULL CHECK (kind IN ('FILL','TRANSFER','ADJUST','CORP_ACTION','ROLLOVER')),
  symbol             TEXT,
  qty_delta          INTEGER NOT NULL DEFAULT 0,
  sellable_delta     INTEGER NOT NULL DEFAULT 0,
  cash_delta_e4      INTEGER NOT NULL DEFAULT 0,
  cost_delta_e4      INTEGER NOT NULL DEFAULT 0,
  fill_qty_delta     INTEGER NOT NULL DEFAULT 0,
  principal_delta_e4 INTEGER NOT NULL DEFAULT 0,
  fee_delta_e4       INTEGER NOT NULL DEFAULT 0,
  order_uid          INTEGER REFERENCES orders(order_uid),
  request_id         TEXT,
  actor              TEXT NOT NULL,
  note               TEXT,
  ts_us              INTEGER NOT NULL,
  FOREIGN KEY (account_id, owner) REFERENCES alloc_owners(account_id, owner),
  CHECK ((kind = 'FILL') = (order_uid IS NOT NULL)),
  CHECK (kind = 'FILL' OR (fill_qty_delta = 0 AND principal_delta_e4 = 0 AND fee_delta_e4 = 0))
)""",
        "CREATE INDEX ix_alloc_journal ON alloc_journal(account_id, owner, jid)",
        "CREATE INDEX ix_alloc_journal_order ON alloc_journal(order_uid) WHERE order_uid IS NOT NULL",
        "CREATE INDEX ix_alloc_journal_req ON alloc_journal(request_id) WHERE request_id IS NOT NULL",
        """CREATE TRIGGER tr_fee_no_update BEFORE UPDATE ON alloc_fee_schedules
  BEGIN SELECT RAISE(ABORT, 'alloc_fee_schedules is append-only'); END""",
        """CREATE TRIGGER tr_fee_no_delete BEFORE DELETE ON alloc_fee_schedules
  BEGIN SELECT RAISE(ABORT, 'alloc_fee_schedules is append-only'); END""",
        """CREATE TRIGGER tr_alloc_revs_no_update BEFORE UPDATE ON alloc_config_revs
  BEGIN SELECT RAISE(ABORT, 'alloc_config_revs is append-only'); END""",
        """CREATE TRIGGER tr_alloc_revs_no_delete BEFORE DELETE ON alloc_config_revs
  BEGIN SELECT RAISE(ABORT, 'alloc_config_revs is append-only'); END""",
        """CREATE TABLE strategy_configs (
  sid                  TEXT PRIMARY KEY,
  sid_norm             TEXT NOT NULL UNIQUE,
  state                TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (state IN ('ACTIVE','ARCHIVED')),
  current_rev          INTEGER NOT NULL,
  effective_rev        INTEGER,
  restorable_rev       INTEGER,
  auto_restore         INTEGER NOT NULL DEFAULT 0 CHECK (auto_restore IN (0,1)),
  auto_restore_version INTEGER NOT NULL DEFAULT 1,
  created_us           INTEGER NOT NULL,
  updated_us           INTEGER NOT NULL,
  FOREIGN KEY (sid, current_rev) REFERENCES strategy_config_revs(sid, rev) DEFERRABLE INITIALLY DEFERRED,
  FOREIGN KEY (sid, effective_rev) REFERENCES strategy_config_revs(sid, rev) DEFERRABLE INITIALLY DEFERRED,
  FOREIGN KEY (sid, restorable_rev) REFERENCES strategy_config_revs(sid, rev) DEFERRABLE INITIALLY DEFERRED
) WITHOUT ROWID""",
        """CREATE TABLE strategy_config_revs (
  sid         TEXT NOT NULL REFERENCES strategy_configs(sid) DEFERRABLE INITIALLY DEFERRED,
  rev         INTEGER NOT NULL CHECK (rev >= 1),
  kind        TEXT NOT NULL CHECK (kind IN ('managed','external_host','unmanaged_sdk')),
  config_json TEXT NOT NULL,
  request_id  TEXT NOT NULL,
  actor       TEXT NOT NULL,
  note        TEXT,
  created_us  INTEGER NOT NULL,
  PRIMARY KEY (sid, rev)
) WITHOUT ROWID""",
        """CREATE TABLE strategy_limits (
  sid                       TEXT PRIMARY KEY REFERENCES strategy_configs(sid),
  max_daily_buy_notional_e4 INTEGER,
  max_open_orders           INTEGER,
  max_consecutive_rejects   INTEGER,
  version                   INTEGER NOT NULL DEFAULT 1,
  actor                     TEXT NOT NULL,
  updated_us                INTEGER NOT NULL
) WITHOUT ROWID""",
        """CREATE TABLE strategy_credentials (
  sid        TEXT PRIMARY KEY REFERENCES strategy_configs(sid),
  state      TEXT NOT NULL CHECK (state IN ('ACTIVE','REVOKED')),
  key_hex    TEXT,
  version    INTEGER NOT NULL DEFAULT 1,
  actor      TEXT NOT NULL,
  updated_us INTEGER NOT NULL,
  CHECK ((state = 'ACTIVE') = (key_hex IS NOT NULL))
) WITHOUT ROWID""",
        """CREATE TABLE strategy_desired (
  sid        TEXT PRIMARY KEY REFERENCES strategy_configs(sid),
  desired    TEXT NOT NULL CHECK (desired IN ('running','stopped')),
  action     TEXT NOT NULL DEFAULT 'none' CHECK (
    action IN ('none','start','stop','restart','restart_wait','switch_wait','apply')
  ),
  action_rev INTEGER NOT NULL DEFAULT 0,
  target_rev INTEGER,
  run_id     TEXT,
  reason     TEXT,
  actor      TEXT NOT NULL,
  updated_us INTEGER NOT NULL,
  CHECK (action NOT IN ('start','restart','restart_wait','switch_wait','apply') OR target_rev IS NOT NULL),
  FOREIGN KEY (sid, target_rev) REFERENCES strategy_config_revs(sid, rev)
) WITHOUT ROWID""",
        """CREATE TABLE cancel_jobs (
  job_id        INTEGER PRIMARY KEY AUTOINCREMENT,
  kind          TEXT NOT NULL CHECK (kind IN ('STOP','PAUSE','TAKEOVER','DISCONNECT')),
  scope         TEXT NOT NULL CHECK (scope IN ('GLOBAL','ACCOUNT','STRATEGY')),
  scope_id      TEXT NOT NULL,
  max_order_uid INTEGER NOT NULL,
  state         TEXT NOT NULL CHECK (state IN ('OPEN','WAITING_BROKER','DONE')),
  actor         TEXT NOT NULL,
  reason        TEXT,
  created_us    INTEGER NOT NULL,
  updated_us    INTEGER NOT NULL
)""",
        "CREATE UNIQUE INDEX ux_cancel_jobs_live ON cancel_jobs(kind, scope, scope_id) WHERE state <> 'DONE'",
        """CREATE TABLE account_daily_actions (
  account_id  TEXT NOT NULL,
  trading_day TEXT NOT NULL,
  kind        TEXT NOT NULL CHECK (kind IN ('PLACE','CANCEL')),
  n           INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (account_id, trading_day, kind)
) WITHOUT ROWID""",
        """CREATE TABLE strategy_breaker (
  strategy_id TEXT PRIMARY KEY,
  trading_day TEXT NOT NULL,
  consecutive INTEGER NOT NULL DEFAULT 0,
  updated_us  INTEGER NOT NULL
) WITHOUT ROWID""",
        """CREATE TABLE intent_checks (
  strategy_id     TEXT NOT NULL REFERENCES strategy_configs(sid),
  client_order_id TEXT NOT NULL,
  seq_epoch       TEXT NOT NULL,
  account_id      TEXT NOT NULL,
  symbol          TEXT NOT NULL,
  side            TEXT NOT NULL CHECK (side IN ('BUY','SELL')),
  qty             INTEGER NOT NULL,
  price_e4        INTEGER NOT NULL,
  state           TEXT NOT NULL CHECK (state IN ('OPEN','NOT_SENT','ACCOUNTED')),
  actor           TEXT,
  note            TEXT,
  created_us      INTEGER NOT NULL,
  resolved_us     INTEGER,
  PRIMARY KEY (strategy_id, client_order_id)
) WITHOUT ROWID""",
        """CREATE TABLE restore_items (
  batch_id    TEXT NOT NULL,
  kind        TEXT NOT NULL CHECK (kind IN ('OP','PARTICIPANT','CREDENTIAL')),
  item_key    TEXT NOT NULL,
  ord         INTEGER NOT NULL,
  state       TEXT NOT NULL CHECK (state IN ('OPEN','REDONE','DISCARDED','CONFIRMED','NA','DEFERRED')),
  detail_json TEXT NOT NULL,
  actor       TEXT,
  note        TEXT,
  updated_us  INTEGER NOT NULL,
  PRIMARY KEY (batch_id, kind, item_key)
) WITHOUT ROWID""",
        """CREATE TRIGGER tr_strategy_revs_no_update BEFORE UPDATE ON strategy_config_revs
  BEGIN SELECT RAISE(ABORT, 'strategy_config_revs is append-only'); END""",
        """CREATE TRIGGER tr_strategy_revs_no_delete BEFORE DELETE ON strategy_config_revs
  BEGIN SELECT RAISE(ABORT, 'strategy_config_revs is append-only'); END""",
    ),
}


def read_schema_sql() -> str:
    return _SCHEMA_SQL_PATH.read_text(encoding="utf-8")


def migrate(
    db: Database,
    *,
    node_id: str,
    pre_migrate_hook: Callable[[int, int], None] | None = None,
    statement_hook: Callable[[int, int, str], None] | None = None,
) -> str:
    """Ensure database schema is at SCHEMA_VERSION and return persistent db_uuid (seq_epoch).

    ``pre_migrate_hook(from_version, to_version)`` runs before upgrading an existing schema; if it raises,
    migration is refused and the database is left completely untouched.
    ``statement_hook(target_version, stmt_index, sql)`` is an optional test seam invoked before each SQL
    statement in a migration transaction (e.g. to verify prefix-rollback atomicity).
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
    elif current_version > SCHEMA_VERSION:
        raise RuntimeError(
            f"database schema user_version={current_version} is newer than supported {SCHEMA_VERSION}"
        )

    if 1 <= current_version < SCHEMA_VERSION:
        if pre_migrate_hook is not None:
            pre_migrate_hook(current_version, SCHEMA_VERSION)

        for target_ver in range(current_version + 1, SCHEMA_VERSION + 1):
            if target_ver not in MIGRATIONS:
                raise RuntimeError(f"missing schema migration for user_version={target_ver}")

        db.conn.execute("BEGIN IMMEDIATE")
        try:
            for target_ver in range(current_version + 1, SCHEMA_VERSION + 1):
                stmts = MIGRATIONS[target_ver]
                for idx, stmt in enumerate(stmts):
                    if statement_hook is not None:
                        statement_hook(target_ver, idx, stmt)
                    db.conn.execute(stmt)
            fk_errors = db.conn.execute("PRAGMA foreign_key_check").fetchall()
            if fk_errors:
                raise RuntimeError(f"foreign_key_check failed after migration: {len(fk_errors)} violation(s)")
            db.conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
            db.conn.execute(
                "INSERT INTO meta(key, value) VALUES('schema_version', ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (str(SCHEMA_VERSION),),
            )
            db.conn.execute("COMMIT")
        except BaseException:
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
        except BaseException:
            if db.conn.in_transaction:
                db.conn.execute("ROLLBACK")
            raise
        return db_uuid

    return str(db_uuid_row[0])

