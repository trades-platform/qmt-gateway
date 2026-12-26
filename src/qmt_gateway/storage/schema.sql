-- storage/schema.sql   PRAGMA user_version = 1
CREATE TABLE meta (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
) WITHOUT ROWID;

CREATE TABLE agents (
  agent_id         TEXT PRIMARY KEY,
  provider         TEXT NOT NULL,
  link_epoch       INTEGER NOT NULL DEFAULT 0,
  instance_gen     INTEGER NOT NULL DEFAULT 0,
  last_instance_id TEXT,
  last_register_us INTEGER,
  host             TEXT,
  agent_version    TEXT,
  py_version       TEXT,
  dispatch_mode    TEXT
) WITHOUT ROWID;

CREATE TABLE accounts (
  account_id        TEXT PRIMARY KEY,
  provider          TEXT NOT NULL,
  agent_id          TEXT NOT NULL REFERENCES agents(agent_id),
  broker_account_id TEXT NOT NULL,
  account_type      TEXT NOT NULL CHECK (account_type IN ('STOCK','CREDIT')),
  enabled           INTEGER NOT NULL DEFAULT 1,
  created_us        INTEGER NOT NULL,
  updated_us        INTEGER NOT NULL,
  UNIQUE (provider, broker_account_id, account_type)
) WITHOUT ROWID;

CREATE TABLE agent_ingest (
  agent_id     TEXT NOT NULL,
  instance_id  TEXT NOT NULL,
  instance_gen INTEGER NOT NULL,
  last_aseq    INTEGER NOT NULL DEFAULT 0,
  updated_us   INTEGER NOT NULL,
  PRIMARY KEY (agent_id, instance_id)
) WITHOUT ROWID;

CREATE TABLE tag_alloc (
  node_id      TEXT NOT NULL,
  trading_day  TEXT NOT NULL,
  next_counter INTEGER NOT NULL,
  PRIMARY KEY (node_id, trading_day)
) WITHOUT ROWID;

CREATE TABLE orders (
  order_uid               INTEGER PRIMARY KEY AUTOINCREMENT,
  strategy_id             TEXT    NOT NULL,
  client_order_id         TEXT    NOT NULL,
  account_id              TEXT    NOT NULL REFERENCES accounts(account_id),
  account_type            TEXT    NOT NULL CHECK (account_type IN ('STOCK','CREDIT')),
  trading_day             TEXT    NOT NULL,
  exchange                TEXT    NOT NULL CHECK (exchange IN ('SH','SZ','NA')),
  symbol                  TEXT    NOT NULL,
  biz                     TEXT    NOT NULL,
  risk_class              TEXT    NOT NULL,
  side                    TEXT    NOT NULL CHECK (side IN ('BUY','SELL','NONE')),
  price_type              TEXT    NOT NULL,
  price_e4                INTEGER NOT NULL DEFAULT 0,
  protect_price_e4        INTEGER,
  qty                     INTEGER NOT NULL DEFAULT 0 CHECK (qty >= 0),
  amount_e4               INTEGER,
  op_type                 INTEGER NOT NULL,
  order_type              INTEGER NOT NULL,
  pr_type                 INTEGER NOT NULL,
  ref_price_e4            INTEGER,
  notional_e4             INTEGER NOT NULL DEFAULT 0,
  broker_tag              TEXT    NOT NULL,
  broker_order_id         TEXT,
  state                   TEXT    NOT NULL,
  state_source            TEXT    NOT NULL DEFAULT 'GATEWAY' CHECK (state_source IN ('GATEWAY','BROKER')),
  broker_status           INTEGER,
  filled_qty              INTEGER NOT NULL DEFAULT 0,
  filled_amount_e4        INTEGER NOT NULL DEFAULT 0,
  avg_price_e4            INTEGER,
  status_filled_qty       INTEGER NOT NULL DEFAULT 0,
  status_filled_amount_e4 INTEGER NOT NULL DEFAULT 0,
  trade_qty_sum           INTEGER NOT NULL DEFAULT 0,
  trade_amount_sum_e4     INTEGER NOT NULL DEFAULT 0,
  cancel_state            TEXT    NOT NULL DEFAULT 'NONE',
  reject_code             TEXT,
  reject_msg              TEXT,
  recon_flag              TEXT,
  grace_enter_gen         INTEGER,
  grace_enter_aseq        INTEGER,
  grace_deadline_us       INTEGER,
  grace_misses            INTEGER NOT NULL DEFAULT 0,
  req_fingerprint         TEXT    NOT NULL,
  agent_id                TEXT    NOT NULL,
  agent_instance_id       TEXT,
  link_epoch              INTEGER,
  agent_req_id            INTEGER,
  last_obs_gen            INTEGER NOT NULL DEFAULT 0,
  last_obs_aseq           INTEGER NOT NULL DEFAULT 0,
  last_obs_qseq           INTEGER NOT NULL DEFAULT 0,
  ack_seq                 INTEGER,
  tags_json               TEXT,
  created_us              INTEGER NOT NULL,
  sent_us                 INTEGER,
  dispatched_us           INTEGER,
  broker_ack_us           INTEGER,
  updated_us              INTEGER NOT NULL,
  terminal_us             INTEGER,
  version                 INTEGER NOT NULL DEFAULT 0,
  unpriced_qty            INTEGER NOT NULL DEFAULT 0,
  unproven_qty            INTEGER NOT NULL DEFAULT 0,
  unproven_reason         TEXT,
  manual_qty              INTEGER NOT NULL DEFAULT 0,
  manual_amount_e4        INTEGER NOT NULL DEFAULT 0,
  fee_ver                 INTEGER REFERENCES alloc_fee_schedules(fee_ver),
  breaker_mark            INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX ux_orders_idem   ON orders(strategy_id, client_order_id);
CREATE UNIQUE INDEX ux_orders_tag    ON orders(broker_tag);
CREATE UNIQUE INDEX ux_orders_broker ON orders(account_id, trading_day, exchange, broker_order_id)
       WHERE broker_order_id IS NOT NULL;
CREATE UNIQUE INDEX ux_orders_uid_acct ON orders(order_uid, account_id);
CREATE INDEX ix_orders_open ON orders(account_id, state)
       WHERE state NOT IN ('FILLED','CANCELLED','REJECTED','EXPIRED');
CREATE INDEX ix_orders_day  ON orders(trading_day, account_id, strategy_id);
CREATE TRIGGER tr_orders_fee_ver_immutable BEFORE UPDATE OF fee_ver ON orders
  WHEN OLD.fee_ver IS NOT NEW.fee_ver
  BEGIN SELECT RAISE(ABORT, 'orders.fee_ver is immutable'); END;

CREATE TABLE trades (
  trade_uid       INTEGER PRIMARY KEY AUTOINCREMENT,
  account_id      TEXT NOT NULL,
  trading_day     TEXT NOT NULL,
  exchange        TEXT NOT NULL CHECK (exchange IN ('SH','SZ','NA')),
  broker_trade_id TEXT NOT NULL,
  broker_order_id TEXT NOT NULL,
  order_uid       INTEGER REFERENCES orders(order_uid),
  link_state      TEXT NOT NULL CHECK (link_state IN ('LINKED','ORPHAN','EXTERNAL')),
  symbol          TEXT NOT NULL,
  side            TEXT,
  biz             TEXT,
  price_e4        INTEGER NOT NULL,
  qty             INTEGER NOT NULL,
  amount_e4       INTEGER NOT NULL,
  commission_e4   INTEGER,
  remark          TEXT,
  trade_time      TEXT,
  source          TEXT NOT NULL CHECK (source IN ('CALLBACK','RECON')),
  recv_us         INTEGER NOT NULL,
  broker_op_type  INTEGER
);
CREATE UNIQUE INDEX ux_trades_key ON trades(account_id, trading_day, exchange, broker_trade_id, broker_order_id);
CREATE INDEX ix_trades_order  ON trades(order_uid);
CREATE INDEX ix_trades_orphan ON trades(account_id, trading_day, exchange, broker_order_id) WHERE link_state = 'ORPHAN';

CREATE TABLE account_events (
  account_id        TEXT    NOT NULL,
  seq               INTEGER NOT NULL,
  owner_strategy_id TEXT,
  owner_prev_seq    INTEGER NOT NULL,
  type              TEXT    NOT NULL CHECK (type IN ('ack','order_update','trade')),
  order_uid         INTEGER,
  trading_day       TEXT    NOT NULL,
  ts_us             INTEGER NOT NULL,
  payload_json      TEXT    NOT NULL,
  PRIMARY KEY (account_id, seq)
) WITHOUT ROWID;
CREATE INDEX ix_events_owner ON account_events(account_id, owner_strategy_id, seq);
CREATE INDEX ix_events_day   ON account_events(trading_day);

CREATE TABLE cancel_requests (
  cancel_uid       INTEGER PRIMARY KEY AUTOINCREMENT,
  order_uid        INTEGER NOT NULL REFERENCES orders(order_uid),
  strategy_id      TEXT,
  client_cancel_id TEXT,
  source           TEXT NOT NULL CHECK (source IN ('CALLER','KILL','ADMIN','STRATEGY','DISCONNECT')),
  state            TEXT NOT NULL CHECK (state IN ('DEFERRED','SENT','ACCEPTED','FAILED','DONE','ABANDONED')),
  err_code         TEXT,
  err_msg          TEXT,
  created_us       INTEGER NOT NULL,
  updated_us       INTEGER NOT NULL
);
CREATE UNIQUE INDEX ux_cancel_idem ON cancel_requests(strategy_id, client_cancel_id) WHERE client_cancel_id IS NOT NULL;
CREATE INDEX ix_cancel_order ON cancel_requests(order_uid);

CREATE TABLE broker_orders_external (
  account_id      TEXT NOT NULL,
  trading_day     TEXT NOT NULL,
  exchange        TEXT NOT NULL,
  broker_order_id TEXT NOT NULL,
  symbol          TEXT,
  remark          TEXT,
  status          INTEGER,
  volume          INTEGER,
  traded_volume   INTEGER,
  price_e4        INTEGER,
  op_name         TEXT,
  broker_op_type  INTEGER,
  conflict        INTEGER NOT NULL DEFAULT 0,
  last_obs_json   TEXT,
  updated_us      INTEGER NOT NULL,
  PRIMARY KEY (account_id, trading_day, exchange, broker_order_id)
) WITHOUT ROWID;

CREATE TABLE risk_switches (
  scope    TEXT NOT NULL CHECK (scope IN ('GLOBAL','ACCOUNT','STRATEGY')),
  scope_id TEXT NOT NULL,
  paused   INTEGER NOT NULL,
  reason   TEXT,
  actor    TEXT,
  ts_us    INTEGER NOT NULL,
  PRIMARY KEY (scope, scope_id)
) WITHOUT ROWID;

CREATE TABLE recon_runs (
  run_id      INTEGER PRIMARY KEY AUTOINCREMENT,
  account_id  TEXT NOT NULL,
  trigger     TEXT NOT NULL,
  query_seq   INTEGER,
  started_us  INTEGER NOT NULL,
  finished_us INTEGER,
  result      TEXT,
  stats_json  TEXT
);

CREATE TABLE audit_log (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  ts_us       INTEGER NOT NULL,
  actor       TEXT NOT NULL,
  action      TEXT NOT NULL,
  target      TEXT,
  detail_json TEXT
);
CREATE INDEX ix_audit_target ON audit_log(target, id);

CREATE TABLE system_settings (
  section    TEXT PRIMARY KEY CHECK (length(section) BETWEEN 1 AND 64),
  value_json TEXT NOT NULL CHECK (json_valid(value_json)),
  version    INTEGER NOT NULL CHECK (version >= 1),
  actor      TEXT NOT NULL,
  updated_us INTEGER NOT NULL
) WITHOUT ROWID;

-- Plaintext credentials live only here so backups can drop them wholesale; never copy them into value_json/audit_log.
CREATE TABLE system_secrets (
  key        TEXT PRIMARY KEY CHECK (length(key) BETWEEN 1 AND 128),
  value      TEXT NOT NULL CHECK (length(value) >= 1),
  version    INTEGER NOT NULL CHECK (version >= 1),
  actor      TEXT NOT NULL,
  updated_us INTEGER NOT NULL
) WITHOUT ROWID;

CREATE TABLE alloc_fee_schedules (
  fee_ver    INTEGER PRIMARY KEY AUTOINCREMENT,
  params_json TEXT NOT NULL UNIQUE,
  name       TEXT,
  created_us INTEGER NOT NULL
);

CREATE TABLE account_fee_revs (
  account_id        TEXT NOT NULL,
  rev               INTEGER NOT NULL CHECK (rev >= 1),
  agent_id          TEXT NOT NULL,
  broker_account_id TEXT NOT NULL,
  account_type      TEXT NOT NULL CHECK (account_type IN ('STOCK','CREDIT')),
  stock_fee_ver     INTEGER NOT NULL REFERENCES alloc_fee_schedules(fee_ver),
  fund_fee_ver      INTEGER NOT NULL REFERENCES alloc_fee_schedules(fee_ver),
  bond_fee_ver      INTEGER NOT NULL REFERENCES alloc_fee_schedules(fee_ver),
  source            TEXT NOT NULL CHECK (source IN ('OPERATOR','DEFAULT','LEGACY')),
  request_id        TEXT NOT NULL,
  actor             TEXT NOT NULL,
  note              TEXT,
  created_us        INTEGER NOT NULL,
  PRIMARY KEY (account_id, rev)
) WITHOUT ROWID;

CREATE TABLE alloc_accounts (
  account_id        TEXT PRIMARY KEY,
  agent_id          TEXT NOT NULL,
  broker_account_id TEXT NOT NULL,
  account_type      TEXT NOT NULL CHECK (account_type IN ('STOCK','CREDIT')),
  state             TEXT NOT NULL CHECK (state IN ('ENABLING','ACTIVE','DISABLING','DISABLED')),
  config_rev        INTEGER NOT NULL,
  members_version   INTEGER NOT NULL DEFAULT 1,
  account_day       TEXT NOT NULL,
  last_post_us      INTEGER NOT NULL DEFAULT 0,
  enabled_us        INTEGER NOT NULL,
  FOREIGN KEY (account_id, config_rev) REFERENCES alloc_config_revs(account_id, rev)
    DEFERRABLE INITIALLY DEFERRED
) WITHOUT ROWID;

CREATE TABLE alloc_config_revs (
  account_id  TEXT NOT NULL REFERENCES alloc_accounts(account_id) DEFERRABLE INITIALLY DEFERRED,
  rev         INTEGER NOT NULL CHECK (rev >= 1),
  fee_ver     INTEGER NOT NULL REFERENCES alloc_fee_schedules(fee_ver),
  config_json TEXT NOT NULL,
  request_id  TEXT NOT NULL,
  actor       TEXT NOT NULL,
  note        TEXT,
  created_us  INTEGER NOT NULL,
  PRIMARY KEY (account_id, rev)
) WITHOUT ROWID;

CREATE TABLE alloc_owners (
  account_id      TEXT NOT NULL REFERENCES alloc_accounts(account_id),
  owner           TEXT NOT NULL REFERENCES strategy_configs(sid),
  state           TEXT NOT NULL CHECK (state IN ('ACTIVE','RETIRED')),
  trade_suspended INTEGER NOT NULL DEFAULT 0 CHECK (trade_suspended IN (0,1)),
  cash_e4         INTEGER NOT NULL DEFAULT 0,
  fin_debt_e4     INTEGER NOT NULL DEFAULT 0 CHECK (fin_debt_e4 >= 0),
  version         INTEGER NOT NULL DEFAULT 0,
  updated_us      INTEGER NOT NULL,
  PRIMARY KEY (account_id, owner),
  CHECK (state = 'RETIRED' OR trade_suspended = 0)
) WITHOUT ROWID;

CREATE TABLE alloc_pos (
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
) WITHOUT ROWID;

CREATE TABLE alloc_order_posted (
  order_uid      INTEGER PRIMARY KEY REFERENCES orders(order_uid),
  fill_qty       INTEGER NOT NULL DEFAULT 0,
  principal_e4   INTEGER NOT NULL DEFAULT 0,
  fee_e4         INTEGER NOT NULL DEFAULT 0,
  pos_epoch      INTEGER NOT NULL DEFAULT 0,
  debt_posted_e4 INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE alloc_requests (
  request_id    TEXT PRIMARY KEY,
  op            TEXT NOT NULL,
  params_sha256 TEXT NOT NULL,
  result_json   TEXT NOT NULL,
  actor         TEXT NOT NULL,
  ts_us         INTEGER NOT NULL
) WITHOUT ROWID;

CREATE TABLE alloc_journal (
  jid                INTEGER PRIMARY KEY AUTOINCREMENT,
  account_id         TEXT NOT NULL,
  owner              TEXT NOT NULL,
  trading_day        TEXT NOT NULL,
  kind               TEXT NOT NULL CHECK (kind IN ('FILL','TRANSFER','ADJUST','CORP_ACTION','ROLLOVER')),
  symbol             TEXT,
  qty_delta          INTEGER NOT NULL DEFAULT 0,
  sellable_delta     INTEGER NOT NULL DEFAULT 0,
  cash_delta_e4      INTEGER NOT NULL DEFAULT 0,
  debt_delta_e4      INTEGER NOT NULL DEFAULT 0,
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
);
CREATE INDEX ix_alloc_journal ON alloc_journal(account_id, owner, jid);
CREATE INDEX ix_alloc_journal_order ON alloc_journal(order_uid) WHERE order_uid IS NOT NULL;
CREATE INDEX ix_alloc_journal_req ON alloc_journal(request_id) WHERE request_id IS NOT NULL;

CREATE TRIGGER tr_fee_no_update BEFORE UPDATE ON alloc_fee_schedules
  BEGIN SELECT RAISE(ABORT, 'alloc_fee_schedules is append-only'); END;
CREATE TRIGGER tr_fee_no_delete BEFORE DELETE ON alloc_fee_schedules
  BEGIN SELECT RAISE(ABORT, 'alloc_fee_schedules is append-only'); END;
CREATE TRIGGER tr_account_fee_revs_no_update BEFORE UPDATE ON account_fee_revs
  BEGIN SELECT RAISE(ABORT, 'account_fee_revs is append-only'); END;
CREATE TRIGGER tr_account_fee_revs_no_delete BEFORE DELETE ON account_fee_revs
  BEGIN SELECT RAISE(ABORT, 'account_fee_revs is append-only'); END;
CREATE TRIGGER tr_alloc_revs_no_update BEFORE UPDATE ON alloc_config_revs
  BEGIN SELECT RAISE(ABORT, 'alloc_config_revs is append-only'); END;
CREATE TRIGGER tr_alloc_revs_no_delete BEFORE DELETE ON alloc_config_revs
  BEGIN SELECT RAISE(ABORT, 'alloc_config_revs is append-only'); END;

CREATE TABLE strategy_configs (
  sid                  TEXT PRIMARY KEY,
  sid_norm             TEXT NOT NULL UNIQUE,
  display_name         TEXT,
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
) WITHOUT ROWID;

CREATE TABLE strategy_config_revs (
  sid         TEXT NOT NULL REFERENCES strategy_configs(sid) DEFERRABLE INITIALLY DEFERRED,
  rev         INTEGER NOT NULL CHECK (rev >= 1),
  kind        TEXT NOT NULL CHECK (kind IN ('managed','external_host','unmanaged_sdk')),
  config_json TEXT NOT NULL,
  request_id  TEXT NOT NULL,
  actor       TEXT NOT NULL,
  note        TEXT,
  created_us  INTEGER NOT NULL,
  PRIMARY KEY (sid, rev)
) WITHOUT ROWID;

CREATE TABLE strategy_limits (
  sid                       TEXT PRIMARY KEY REFERENCES strategy_configs(sid),
  max_daily_buy_notional_e4 INTEGER,
  max_open_orders           INTEGER,
  max_consecutive_rejects   INTEGER,
  version                   INTEGER NOT NULL DEFAULT 1,
  actor                     TEXT NOT NULL,
  updated_us                INTEGER NOT NULL
) WITHOUT ROWID;

CREATE TABLE strategy_credentials (
  sid        TEXT PRIMARY KEY REFERENCES strategy_configs(sid),
  state      TEXT NOT NULL CHECK (state IN ('ACTIVE','REVOKED')),
  key_hex    TEXT,
  version    INTEGER NOT NULL DEFAULT 1,
  actor      TEXT NOT NULL,
  updated_us INTEGER NOT NULL,
  CHECK ((state = 'ACTIVE') = (key_hex IS NOT NULL))
) WITHOUT ROWID;

CREATE TABLE strategy_desired (
  sid        TEXT PRIMARY KEY REFERENCES strategy_configs(sid),
  desired    TEXT NOT NULL CHECK (desired IN ('running','stopped')),
  action     TEXT NOT NULL DEFAULT 'none' CHECK (action IN ('none','start','stop','restart','restart_wait','switch_wait','apply')),
  action_rev INTEGER NOT NULL DEFAULT 0,
  target_rev INTEGER,
  run_id     TEXT,
  reason     TEXT,
  actor      TEXT NOT NULL,
  updated_us INTEGER NOT NULL,
  CHECK (action NOT IN ('start','restart','restart_wait','switch_wait','apply') OR target_rev IS NOT NULL),
  FOREIGN KEY (sid, target_rev) REFERENCES strategy_config_revs(sid, rev)
) WITHOUT ROWID;

CREATE TABLE cancel_jobs (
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
);
CREATE UNIQUE INDEX ux_cancel_jobs_live ON cancel_jobs(kind, scope, scope_id) WHERE state <> 'DONE';

CREATE TABLE account_daily_actions (
  account_id  TEXT NOT NULL,
  trading_day TEXT NOT NULL,
  kind        TEXT NOT NULL CHECK (kind IN ('PLACE','CANCEL')),
  n           INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (account_id, trading_day, kind)
) WITHOUT ROWID;

CREATE TABLE strategy_breaker (
  strategy_id TEXT PRIMARY KEY,
  trading_day TEXT NOT NULL,
  consecutive INTEGER NOT NULL DEFAULT 0,
  updated_us  INTEGER NOT NULL
) WITHOUT ROWID;

CREATE TABLE intent_checks (
  strategy_id     TEXT NOT NULL REFERENCES strategy_configs(sid),
  client_order_id TEXT NOT NULL,
  seq_epoch       TEXT NOT NULL,
  account_id      TEXT NOT NULL,
  symbol          TEXT NOT NULL,
  side            TEXT NOT NULL CHECK (side IN ('BUY','SELL','NONE')),
  biz             TEXT,
  amount_e4       INTEGER,
  qty             INTEGER NOT NULL,
  price_e4        INTEGER NOT NULL,
  state           TEXT NOT NULL CHECK (state IN ('OPEN','NOT_SENT','ACCOUNTED')),
  actor           TEXT,
  note            TEXT,
  created_us      INTEGER NOT NULL,
  resolved_us     INTEGER,
  PRIMARY KEY (strategy_id, client_order_id)
) WITHOUT ROWID;

CREATE TABLE restore_items (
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
) WITHOUT ROWID;

CREATE TRIGGER tr_strategy_revs_no_update BEFORE UPDATE ON strategy_config_revs
  BEGIN SELECT RAISE(ABORT, 'strategy_config_revs is append-only'); END;
CREATE TRIGGER tr_strategy_revs_no_delete BEFORE DELETE ON strategy_config_revs
  BEGIN SELECT RAISE(ABORT, 'strategy_config_revs is append-only'); END;

PRAGMA user_version = 1;
