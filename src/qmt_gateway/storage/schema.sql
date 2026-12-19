-- storage/schema.sql   PRAGMA user_version = 2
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
  version                 INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX ux_orders_idem   ON orders(strategy_id, client_order_id);
CREATE UNIQUE INDEX ux_orders_tag    ON orders(broker_tag);
CREATE UNIQUE INDEX ux_orders_broker ON orders(account_id, trading_day, exchange, broker_order_id)
       WHERE broker_order_id IS NOT NULL;
CREATE INDEX ix_orders_open ON orders(account_id, state)
       WHERE state NOT IN ('FILLED','CANCELLED','REJECTED','EXPIRED');
CREATE INDEX ix_orders_day  ON orders(trading_day, account_id, strategy_id);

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
  recv_us         INTEGER NOT NULL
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

CREATE TABLE discovered_accounts (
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
);
CREATE INDEX ix_discovered_status ON discovered_accounts(status, agent_id);

CREATE TABLE account_mappings (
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
);
CREATE UNIQUE INDEX ux_mappings_active_id   ON account_mappings(account_id) WHERE state = 'ACTIVE';
CREATE UNIQUE INDEX ux_mappings_active_phys ON account_mappings(agent_id, broker_account_id) WHERE state = 'ACTIVE';

PRAGMA user_version = 2;
