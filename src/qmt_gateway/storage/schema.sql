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
  breaker_mark            INTEGER NOT NULL DEFAULT 0,
  credit_terms_json       TEXT CHECK (credit_terms_json IS NULL OR json_valid(credit_terms_json)),
  credit_phase            TEXT CHECK (credit_phase IN ('WAIT','PARTIAL','SETTLED')),
  settle_fact_id          INTEGER,
  proved_debit_e4         INTEGER NOT NULL DEFAULT 0 CHECK (proved_debit_e4 >= 0),
  proved_not_exec_e4      INTEGER NOT NULL DEFAULT 0 CHECK (proved_not_exec_e4 >= 0),
  proved_financed_e4      INTEGER NOT NULL DEFAULT 0 CHECK (proved_financed_e4 >= 0),
  proved_financed_qty     INTEGER NOT NULL DEFAULT 0 CHECK (proved_financed_qty >= 0),
  FOREIGN KEY (settle_fact_id, account_id) REFERENCES alloc_credit_fact(fact_id, account_id)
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

CREATE TABLE alloc_fee_schedules (
  fee_ver    INTEGER PRIMARY KEY AUTOINCREMENT,
  params_json TEXT NOT NULL UNIQUE,
  created_us INTEGER NOT NULL
);

CREATE TABLE alloc_accounts (
  account_id        TEXT PRIMARY KEY,
  agent_id          TEXT NOT NULL,
  broker_account_id TEXT NOT NULL,
  account_type      TEXT NOT NULL CHECK (account_type IN ('STOCK','CREDIT')),
  state             TEXT NOT NULL CHECK (state IN ('SHADOW','ENABLING','ACTIVE','DISABLING','DISABLED')),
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
  fin_limit_e4    INTEGER NOT NULL DEFAULT 0 CHECK (fin_limit_e4 >= 0),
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
  order_uid        INTEGER PRIMARY KEY REFERENCES orders(order_uid),
  fill_qty         INTEGER NOT NULL DEFAULT 0,
  principal_e4     INTEGER NOT NULL DEFAULT 0,
  fee_e4           INTEGER NOT NULL DEFAULT 0,
  pos_epoch        INTEGER NOT NULL DEFAULT 0,
  net_generated_e4 INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE alloc_freeze (
  account_id TEXT NOT NULL REFERENCES alloc_accounts(account_id),
  symbol     TEXT NOT NULL,
  reason     TEXT NOT NULL CHECK (reason IN ('DRIFT','NEGATIVE','OVERFILL','SETTLE_CONFLICT','ROLLOVER_UNCONFIRMED','MANUAL')),
  side       TEXT NOT NULL CHECK (side IN ('BUY','SELL','BOTH')),
  actor      TEXT NOT NULL,
  ts_us      INTEGER NOT NULL,
  PRIMARY KEY (account_id, symbol, reason)
) WITHOUT ROWID;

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

-- CREDIT shared-account allocation tables & triggers (R7.5-C rev5 §3.2, SCHEMA_VERSION = 1)
CREATE TABLE alloc_credit_gate (
  account_id   TEXT PRIMARY KEY REFERENCES alloc_accounts(account_id),
  stage        TEXT NOT NULL CHECK (stage IN ('S0','S1')),
  debt_owner   TEXT,
  risk_rev     INTEGER NOT NULL CHECK (risk_rev >= 1),
  caps_version INTEGER NOT NULL CHECK (caps_version >= 1),
  caps_json    TEXT NOT NULL CHECK (json_valid(caps_json)),
  snapshot_key TEXT,
  flow_wm_json TEXT CHECK (flow_wm_json IS NULL OR json_valid(flow_wm_json)),
  FOREIGN KEY (account_id, debt_owner) REFERENCES alloc_owners(account_id, owner),
  CHECK (stage = 'S1' OR debt_owner IS NULL)
) WITHOUT ROWID;

CREATE TABLE alloc_credit_fact (
  fact_id          INTEGER PRIMARY KEY,
  account_id       TEXT NOT NULL REFERENCES alloc_accounts(account_id),
  fact_key         TEXT NOT NULL,
  kind             TEXT NOT NULL CHECK (kind IN ('OPEN','REPAY','DEBIT','NOT_EXEC','TAIL_AVAILABLE','FINAL',
                     'INTEREST_ACCRUE','INTEREST_DEBIT','CAPITALIZE','RENEW','CLOSE','CORRECTION','LIMIT',
                     'FORCED','EXTERNAL','RULE','MANUAL_EVIDENCE')),
  order_uid        INTEGER,
  corrects_fact_id INTEGER,
  source_json      TEXT NOT NULL CHECK (json_valid(source_json)),
  ts_us            INTEGER NOT NULL,
  UNIQUE (account_id, fact_key),
  FOREIGN KEY (order_uid, account_id) REFERENCES orders(order_uid, account_id),
  FOREIGN KEY (corrects_fact_id, account_id) REFERENCES alloc_credit_fact(fact_id, account_id),
  CHECK ((kind = 'CORRECTION') = (corrects_fact_id IS NOT NULL)),
  CHECK (kind NOT IN ('OPEN','DEBIT','NOT_EXEC','TAIL_AVAILABLE','FINAL') OR order_uid IS NOT NULL)
);
CREATE UNIQUE INDEX ux_credit_fact_id_acct ON alloc_credit_fact(fact_id, account_id);
CREATE TRIGGER tr_credit_fact_correction_prior BEFORE INSERT ON alloc_credit_fact
  WHEN NEW.corrects_fact_id IS NOT NULL
  BEGIN
    SELECT RAISE(ABORT, 'CORRECTION must reference a pre-existing fact of the same account')
    WHERE NOT EXISTS (SELECT 1 FROM alloc_credit_fact f WHERE f.fact_id = NEW.corrects_fact_id
                      AND f.account_id = NEW.account_id);
    SELECT RAISE(ABORT, 'CORRECTION must reference a fact of the same order (or both orderless)')
    WHERE (SELECT order_uid FROM alloc_credit_fact WHERE fact_id = NEW.corrects_fact_id) IS NOT NEW.order_uid;
  END;
CREATE TRIGGER tr_credit_fact_no_update BEFORE UPDATE ON alloc_credit_fact
  BEGIN SELECT RAISE(ABORT, 'alloc_credit_fact is immutable'); END;
CREATE TRIGGER tr_credit_fact_no_delete BEFORE DELETE ON alloc_credit_fact
  BEGIN SELECT RAISE(ABORT, 'alloc_credit_fact is immutable'); END;

CREATE TABLE alloc_fin_contract (
  account_id   TEXT NOT NULL REFERENCES alloc_accounts(account_id),
  contract_key TEXT NOT NULL,
  owner        TEXT,
  symbol       TEXT NOT NULL,
  open_day     TEXT,
  due_day      TEXT,
  state        TEXT NOT NULL CHECK (state IN ('OPEN','CLOSED','DISPUTED')),
  principal_e4 INTEGER NOT NULL,
  interest_e4  INTEGER NOT NULL,
  fee_e4       INTEGER NOT NULL,
  margin_bp    INTEGER CHECK (margin_bp IS NULL OR margin_bp > 0),
  version      INTEGER NOT NULL,
  last_fact_id INTEGER NOT NULL,
  PRIMARY KEY (account_id, contract_key),
  FOREIGN KEY (account_id, owner) REFERENCES alloc_owners(account_id, owner),
  FOREIGN KEY (last_fact_id, account_id) REFERENCES alloc_credit_fact(fact_id, account_id),
  CHECK (state <> 'CLOSED' OR (principal_e4 = 0 AND interest_e4 = 0 AND fee_e4 = 0)),
  CHECK (owner IS NULL OR margin_bp IS NOT NULL)
) WITHOUT ROWID;
CREATE TRIGGER tr_contract_no_delete BEFORE DELETE ON alloc_fin_contract
  BEGIN SELECT RAISE(ABORT, 'alloc_fin_contract rows are never deleted (INSERT OR REPLACE forbidden)'); END;
CREATE TRIGGER tr_contract_open_terms BEFORE INSERT ON alloc_fin_contract
  WHEN NEW.owner IS NOT NULL
  BEGIN
    SELECT RAISE(ABORT, 'owned contract must come from its owner MARGIN_BUY OPEN with the sealed margin_bp, a same-owner same-margin RENEW, or genesis adoption RULE during DISABLED enable under ADMIN lock')
    WHERE NOT EXISTS (SELECT 1 FROM alloc_credit_fact f JOIN orders o ON o.order_uid = f.order_uid
                      WHERE f.fact_id = NEW.last_fact_id AND f.kind = 'OPEN' AND o.account_id = NEW.account_id
                        AND o.strategy_id = NEW.owner AND o.biz = 'MARGIN_BUY'
                        AND json_extract(o.credit_terms_json, '$.margin_bp') = NEW.margin_bp)
      AND NOT EXISTS (SELECT 1 FROM alloc_credit_fact f JOIN alloc_fin_contract old
                        ON old.account_id = f.account_id AND old.contract_key = json_extract(f.source_json, '$.old_contract_key')
                      WHERE f.fact_id = NEW.last_fact_id AND f.kind = 'RENEW' AND old.owner = NEW.owner
                        AND old.margin_bp = NEW.margin_bp)
      AND NOT EXISTS (SELECT 1 FROM alloc_credit_fact f
                        JOIN alloc_accounts a ON a.account_id = NEW.account_id
                        JOIN alloc_credit_gate g ON g.account_id = NEW.account_id
                        JOIN alloc_credit_lock l ON l.account_id = NEW.account_id
                      WHERE f.fact_id = NEW.last_fact_id AND f.kind = 'RULE'
                        AND json_extract(f.source_json, '$.adopt') = 1
                        AND json_extract(f.source_json, '$.contract_key') = NEW.contract_key
                        AND a.state = 'DISABLED' AND g.stage = 'S1' AND g.debt_owner = NEW.owner
                        AND l.kind = 'ADMIN');
  END;
CREATE TRIGGER tr_contract_owner_immutable BEFORE UPDATE OF owner, margin_bp ON alloc_fin_contract
  WHEN OLD.owner IS NOT NEW.owner OR OLD.margin_bp IS NOT NEW.margin_bp
  BEGIN SELECT RAISE(ABORT, 'contract owner/margin_bp are immutable (no CLAIM in MVP)'); END;

CREATE TABLE alloc_credit_leg (
  leg_id             INTEGER PRIMARY KEY,
  account_id         TEXT NOT NULL REFERENCES alloc_accounts(account_id),
  fact_id            INTEGER NOT NULL,
  contract_key       TEXT,
  owner              TEXT,
  order_uid          INTEGER,
  principal_delta_e4 INTEGER NOT NULL DEFAULT 0,
  interest_delta_e4  INTEGER NOT NULL DEFAULT 0,
  fee_delta_e4       INTEGER NOT NULL DEFAULT 0,
  cash_delta_e4      INTEGER NOT NULL DEFAULT 0,
  limit_delta_e4     INTEGER NOT NULL DEFAULT 0,
  pending_delta_e4   INTEGER NOT NULL DEFAULT 0,
  debit_delta_e4     INTEGER NOT NULL DEFAULT 0,
  not_exec_delta_e4  INTEGER NOT NULL DEFAULT 0,
  financed_delta_e4  INTEGER NOT NULL DEFAULT 0,
  financed_qty_delta INTEGER NOT NULL DEFAULT 0,
  FOREIGN KEY (fact_id, account_id) REFERENCES alloc_credit_fact(fact_id, account_id),
  FOREIGN KEY (account_id, contract_key) REFERENCES alloc_fin_contract(account_id, contract_key),
  FOREIGN KEY (account_id, owner) REFERENCES alloc_owners(account_id, owner),
  FOREIGN KEY (order_uid, account_id) REFERENCES orders(order_uid, account_id),
  CHECK (owner IS NOT NULL OR (cash_delta_e4 = 0 AND limit_delta_e4 = 0 AND pending_delta_e4 = 0)),
  CHECK (contract_key IS NOT NULL OR (principal_delta_e4 = 0 AND interest_delta_e4 = 0 AND fee_delta_e4 = 0)),
  CHECK (order_uid IS NOT NULL OR (pending_delta_e4 = 0 AND debit_delta_e4 = 0 AND not_exec_delta_e4 = 0
                                   AND financed_delta_e4 = 0 AND financed_qty_delta = 0))
);
CREATE INDEX ix_credit_leg_contract ON alloc_credit_leg(account_id, contract_key);
CREATE INDEX ix_credit_leg_owner ON alloc_credit_leg(account_id, owner);
CREATE INDEX ix_credit_leg_order ON alloc_credit_leg(order_uid) WHERE order_uid IS NOT NULL;
CREATE TRIGGER tr_credit_leg_no_update BEFORE UPDATE ON alloc_credit_leg
  BEGIN SELECT RAISE(ABORT, 'alloc_credit_leg is append-only'); END;
CREATE TRIGGER tr_credit_leg_no_delete BEFORE DELETE ON alloc_credit_leg
  BEGIN SELECT RAISE(ABORT, 'alloc_credit_leg is append-only'); END;
CREATE TRIGGER tr_credit_leg_bind BEFORE INSERT ON alloc_credit_leg
  BEGIN
    SELECT RAISE(ABORT, 'leg order_uid must equal its fact order_uid')
    WHERE NEW.order_uid IS NOT (SELECT order_uid FROM alloc_credit_fact WHERE fact_id = NEW.fact_id);
    SELECT RAISE(ABORT, 'leg owner must equal contract owner')
    WHERE NEW.contract_key IS NOT NULL AND NEW.owner IS NOT (SELECT owner FROM alloc_fin_contract
          WHERE account_id = NEW.account_id AND contract_key = NEW.contract_key);
    SELECT RAISE(ABORT, 'leg owner must equal order strategy')
    WHERE NEW.order_uid IS NOT NULL AND NEW.owner IS NOT NULL
      AND NEW.owner IS NOT (SELECT strategy_id FROM orders WHERE order_uid = NEW.order_uid);
    SELECT RAISE(ABORT, 'LIMIT legs require the ADMIN lock')
    WHERE (SELECT kind FROM alloc_credit_fact WHERE fact_id = NEW.fact_id) = 'LIMIT'
      AND NOT EXISTS (SELECT 1 FROM alloc_credit_lock l WHERE l.account_id = NEW.account_id AND l.kind = 'ADMIN');
    SELECT RAISE(ABORT, 'CORRECTION/MANUAL_EVIDENCE legs require ADMIN lock, or the ORDER lock of the same order')
    WHERE (SELECT kind FROM alloc_credit_fact WHERE fact_id = NEW.fact_id) IN ('CORRECTION','MANUAL_EVIDENCE')
      AND NOT EXISTS (SELECT 1 FROM alloc_credit_lock l WHERE l.account_id = NEW.account_id
                      AND (l.kind = 'ADMIN' OR (l.kind = 'ORDER' AND NEW.order_uid IS NOT NULL
                                                AND l.holder_order_uid = NEW.order_uid)));
  END;

CREATE TABLE alloc_credit_lock (
  account_id       TEXT PRIMARY KEY REFERENCES alloc_accounts(account_id),
  kind             TEXT NOT NULL CHECK (kind IN ('ORDER','ADMIN')),
  holder_order_uid INTEGER,
  admin_request_id TEXT,
  acquired_us      INTEGER NOT NULL,
  FOREIGN KEY (holder_order_uid, account_id) REFERENCES orders(order_uid, account_id),
  CHECK ((kind = 'ORDER') = (holder_order_uid IS NOT NULL)),
  CHECK ((kind = 'ADMIN') = (admin_request_id IS NOT NULL))
) WITHOUT ROWID;
CREATE TRIGGER tr_credit_lock_no_update BEFORE UPDATE ON alloc_credit_lock
  BEGIN SELECT RAISE(ABORT, 'alloc_credit_lock holder is immutable'); END;
CREATE TRIGGER tr_credit_lock_order_release_guard BEFORE DELETE ON alloc_credit_lock
  WHEN OLD.kind = 'ORDER'
  BEGIN
    SELECT RAISE(ABORT, 'order lock released only by SETTLED phase')
    WHERE NOT EXISTS (SELECT 1 FROM orders WHERE order_uid = OLD.holder_order_uid AND credit_phase = 'SETTLED');
  END;

-- Shared CREDIT admission (non-bypassable; local never-dispatched rejects are the only exemption)
CREATE TRIGGER tr_credit_order_admit BEFORE INSERT ON orders
  WHEN EXISTS (SELECT 1 FROM alloc_accounts a WHERE a.account_id = NEW.account_id
               AND a.account_type = 'CREDIT' AND a.state IN ('ENABLING','ACTIVE','DISABLING'))
   AND NOT (NEW.state = 'REJECTED' AND NEW.state_source = 'GATEWAY' AND NEW.broker_order_id IS NULL
            AND NEW.sent_us IS NULL AND NEW.credit_phase IS NULL AND NEW.settle_fact_id IS NULL)
  BEGIN
    SELECT RAISE(ABORT, 'shared CREDIT: biz not whitelisted')
    WHERE NEW.biz NOT IN ('COLLATERAL_BUY','COLLATERAL_SELL','MARGIN_BUY','SELL_TO_REPAY','DIRECT_REPAY');
    SELECT RAISE(ABORT, 'shared CREDIT: sealed terms, fee_ver and WAIT phase required')
    WHERE NEW.credit_terms_json IS NULL OR NEW.fee_ver IS NULL OR NEW.credit_phase IS NOT 'WAIT'
       OR NEW.settle_fact_id IS NOT NULL;
    SELECT RAISE(ABORT, 'shared CREDIT: COLLATERAL_SELL requires auto_repay_34=NEVER')
    WHERE NEW.biz = 'COLLATERAL_SELL'
      AND (SELECT json_extract(caps_json, '$.auto_repay_34.value') FROM alloc_credit_gate g
           WHERE g.account_id = NEW.account_id) IS NOT 'NEVER';
    SELECT RAISE(ABORT, 'shared CREDIT: 27/31/32 only by the S1 debt owner')
    WHERE NEW.biz IN ('MARGIN_BUY','SELL_TO_REPAY','DIRECT_REPAY')
      AND NEW.strategy_id IS NOT (SELECT debt_owner FROM alloc_credit_gate g
                                  WHERE g.account_id = NEW.account_id AND g.stage = 'S1');
    SELECT RAISE(ABORT, 'shared CREDIT: account credit lock is held')
    WHERE NEW.biz IN ('MARGIN_BUY','SELL_TO_REPAY','DIRECT_REPAY')
      AND EXISTS (SELECT 1 FROM alloc_credit_lock l WHERE l.account_id = NEW.account_id);
  END;
CREATE TRIGGER tr_credit_order_lock_acquire AFTER INSERT ON orders
  WHEN NEW.credit_phase = 'WAIT' AND NEW.biz IN ('MARGIN_BUY','SELL_TO_REPAY','DIRECT_REPAY')
  BEGIN
    INSERT INTO alloc_credit_lock(account_id, kind, holder_order_uid, acquired_us)
    VALUES (NEW.account_id, 'ORDER', NEW.order_uid, NEW.created_us);
  END;
CREATE TRIGGER tr_credit_local_reject_stays BEFORE UPDATE OF state, credit_phase ON orders
  WHEN OLD.credit_phase IS NULL AND OLD.state = 'REJECTED'
   AND EXISTS (SELECT 1 FROM alloc_accounts a WHERE a.account_id = OLD.account_id
               AND a.account_type = 'CREDIT' AND a.state IN ('ENABLING','ACTIVE','DISABLING'))
  BEGIN
    SELECT RAISE(ABORT, 'local credit reject is terminal')
    WHERE NEW.state IS NOT 'REJECTED' OR NEW.credit_phase IS NOT NULL;
  END;
CREATE TRIGGER tr_credit_order_identity_frozen BEFORE UPDATE OF account_id, strategy_id, biz, side, symbol, qty,
    price_e4, amount_e4, fee_ver, credit_terms_json, op_type, order_type, pr_type, price_type ON orders
  WHEN OLD.credit_terms_json IS NOT NULL OR NEW.credit_terms_json IS NOT NULL
  BEGIN
    SELECT RAISE(ABORT, 'credit order identity/terms are immutable')
    WHERE OLD.account_id IS NOT NEW.account_id OR OLD.strategy_id IS NOT NEW.strategy_id OR OLD.biz IS NOT NEW.biz
       OR OLD.side IS NOT NEW.side OR OLD.symbol IS NOT NEW.symbol OR OLD.qty IS NOT NEW.qty
       OR OLD.price_e4 IS NOT NEW.price_e4 OR OLD.amount_e4 IS NOT NEW.amount_e4 OR OLD.fee_ver IS NOT NEW.fee_ver
       OR OLD.credit_terms_json IS NOT NEW.credit_terms_json OR OLD.op_type IS NOT NEW.op_type
       OR OLD.order_type IS NOT NEW.order_type OR OLD.pr_type IS NOT NEW.pr_type OR OLD.price_type IS NOT NEW.price_type;
  END;
CREATE TRIGGER tr_credit_settle_fact_once BEFORE UPDATE OF settle_fact_id ON orders
  WHEN OLD.settle_fact_id IS NOT NEW.settle_fact_id
  BEGIN
    SELECT RAISE(ABORT, 'settle_fact_id set once, only with SETTLED')
    WHERE OLD.settle_fact_id IS NOT NULL OR NEW.credit_phase IS NOT 'SETTLED';
  END;
CREATE TRIGGER tr_credit_phase_transition BEFORE UPDATE OF credit_phase ON orders
  WHEN OLD.credit_phase IS NOT NEW.credit_phase
  BEGIN
    SELECT RAISE(ABORT, 'illegal credit_phase transition')
    WHERE NOT ((COALESCE(OLD.credit_phase, '') = 'WAIT' AND COALESCE(NEW.credit_phase, '') IN ('PARTIAL','SETTLED'))
            OR (COALESCE(OLD.credit_phase, '') = 'PARTIAL' AND COALESCE(NEW.credit_phase, '') = 'SETTLED'));
    SELECT RAISE(ABORT, 'SETTLED requires a FINAL fact of this order and account')
    WHERE NEW.credit_phase = 'SETTLED' AND NOT EXISTS (
      SELECT 1 FROM alloc_credit_fact f WHERE f.fact_id = NEW.settle_fact_id
        AND f.account_id = NEW.account_id AND f.order_uid = NEW.order_uid AND f.kind = 'FINAL');
    SELECT RAISE(ABORT, 'DIRECT_REPAY SETTLED requires proved_debit + proved_not_exec = amount_e4')
    WHERE NEW.credit_phase = 'SETTLED' AND NEW.biz = 'DIRECT_REPAY'
      AND NEW.proved_debit_e4 + NEW.proved_not_exec_e4 IS NOT NEW.amount_e4;
  END;
CREATE TRIGGER tr_credit_lock_release AFTER UPDATE OF credit_phase ON orders
  WHEN NEW.credit_phase = 'SETTLED'
  BEGIN
    DELETE FROM alloc_credit_lock WHERE account_id = NEW.account_id AND kind = 'ORDER'
      AND holder_order_uid = NEW.order_uid;
  END;

CREATE TABLE alloc_credit_conflict (
  conflict_id INTEGER PRIMARY KEY,
  account_id  TEXT NOT NULL REFERENCES alloc_accounts(account_id),
  order_uid   INTEGER,
  fact_id     INTEGER NOT NULL,
  scope       TEXT NOT NULL CHECK (scope IN ('EXTERNAL','INTERNAL')),
  reason      TEXT NOT NULL,
  ts_us       INTEGER NOT NULL,
  FOREIGN KEY (order_uid, account_id) REFERENCES orders(order_uid, account_id),
  FOREIGN KEY (fact_id, account_id) REFERENCES alloc_credit_fact(fact_id, account_id)
);

CREATE TABLE alloc_credit_block (
  account_id   TEXT NOT NULL REFERENCES alloc_accounts(account_id),
  reason       TEXT NOT NULL CHECK (reason IN ('CREDIT_STALE','DEBT_DRIFT','QUOTA_DRIFT','MAINT_WARN','MAINT_BLOCK',
                 'MAINT_EMERGENCY','SLO_PRESENT','EXTERNAL_ACTIVITY','FLOW_GAP','REPAY_CONFLICT','CONTRACT_DISPUTED',
                 'DUE_SOON','NO_REPAY_EXIT','FORCED_LIQUIDATION','RESTORE_PENDING','MANUAL')),
  scope_key    TEXT NOT NULL CHECK (scope_key = '*' OR scope_key GLOB 'owner:?*' OR scope_key GLOB 'contract:?*'
                                    OR scope_key GLOB 'order:?*'),
  severity     TEXT NOT NULL CHECK (severity IN ('TRANSIENT','MANUAL')),
  blocked_ops  TEXT NOT NULL CHECK (json_valid(blocked_ops) AND json_type(blocked_ops) = 'array'
                                    AND json_array_length(blocked_ops) > 0),
  evidence_key TEXT NOT NULL,
  actor        TEXT NOT NULL,
  ts_us        INTEGER NOT NULL,
  PRIMARY KEY (account_id, reason, scope_key)
) WITHOUT ROWID;
CREATE TRIGGER tr_credit_block_ops_enum BEFORE INSERT ON alloc_credit_block
  WHEN json_valid(NEW.blocked_ops)
  BEGIN
    SELECT RAISE(ABORT, 'blocked_ops contains unknown op')
    WHERE EXISTS (SELECT 1 FROM json_each(NEW.blocked_ops) WHERE type <> 'text' OR value NOT IN
      ('TRADE','27','31','32','33','34','TRANSFER_OUT','LIMIT_IN','ADJUST','CONFIRM_TAKEOVER'));
  END;
CREATE TRIGGER tr_credit_block_no_update BEFORE UPDATE ON alloc_credit_block
  BEGIN SELECT RAISE(ABORT, 'credit blocks are immutable; release = audited DELETE'); END;

CREATE TRIGGER tr_limit_only_debt_owner_ins BEFORE INSERT ON alloc_owners
  WHEN NEW.fin_limit_e4 > 0
  BEGIN
    SELECT RAISE(ABORT, 'fin_limit_e4 > 0 only for gate debt_owner')
    WHERE NEW.owner IS NOT (SELECT debt_owner FROM alloc_credit_gate WHERE account_id = NEW.account_id);
  END;
CREATE TRIGGER tr_limit_only_debt_owner_upd BEFORE UPDATE OF fin_limit_e4 ON alloc_owners
  WHEN NEW.fin_limit_e4 > 0
  BEGIN
    SELECT RAISE(ABORT, 'fin_limit_e4 > 0 only for gate debt_owner')
    WHERE NEW.owner IS NOT (SELECT debt_owner FROM alloc_credit_gate WHERE account_id = NEW.account_id);
  END;
CREATE TRIGGER tr_gate_stage_debt_owner BEFORE UPDATE OF stage, debt_owner ON alloc_credit_gate
  BEGIN
    SELECT RAISE(ABORT, 'S0 -> S1 only with zero debt (no OPEN/DISPUTED contract)')
    WHERE OLD.stage = 'S0' AND NEW.stage = 'S1'
      AND EXISTS (SELECT 1 FROM alloc_fin_contract c WHERE c.account_id = NEW.account_id AND c.state <> 'CLOSED');
    SELECT RAISE(ABORT, 'debt owner exit requires zero contracts, zero limit, no open credit orders, ADMIN lock')
    WHERE OLD.debt_owner IS NOT NULL AND OLD.debt_owner IS NOT NEW.debt_owner AND (
         EXISTS (SELECT 1 FROM alloc_fin_contract c WHERE c.account_id = OLD.account_id
                   AND c.owner = OLD.debt_owner AND c.state <> 'CLOSED')
      OR (SELECT fin_limit_e4 FROM alloc_owners WHERE account_id = OLD.account_id AND owner = OLD.debt_owner) > 0
      OR EXISTS (SELECT 1 FROM orders o WHERE o.account_id = OLD.account_id AND o.strategy_id = OLD.debt_owner
                   AND o.credit_phase IN ('WAIT','PARTIAL'))
      OR NOT EXISTS (SELECT 1 FROM alloc_credit_lock l WHERE l.account_id = OLD.account_id AND l.kind = 'ADMIN'));
  END;

CREATE TRIGGER tr_rr_order_ins AFTER INSERT ON orders WHEN NEW.credit_phase IS NOT NULL
  BEGIN UPDATE alloc_credit_gate SET risk_rev = risk_rev + 1 WHERE account_id = NEW.account_id; END;
CREATE TRIGGER tr_rr_order_upd AFTER UPDATE OF state, credit_phase, filled_qty, status_filled_qty,
    status_filled_amount_e4, trade_qty_sum, trade_amount_sum_e4, unpriced_qty, unproven_qty, manual_qty,
    manual_amount_e4, proved_debit_e4, proved_not_exec_e4, proved_financed_e4 ON orders
  WHEN NEW.credit_phase IS NOT NULL
  BEGIN UPDATE alloc_credit_gate SET risk_rev = risk_rev + 1 WHERE account_id = NEW.account_id; END;
CREATE TRIGGER tr_rr_leg AFTER INSERT ON alloc_credit_leg
  BEGIN UPDATE alloc_credit_gate SET risk_rev = risk_rev + 1 WHERE account_id = NEW.account_id; END;
CREATE TRIGGER tr_rr_block_ins AFTER INSERT ON alloc_credit_block
  BEGIN UPDATE alloc_credit_gate SET risk_rev = risk_rev + 1 WHERE account_id = NEW.account_id; END;
CREATE TRIGGER tr_rr_block_del AFTER DELETE ON alloc_credit_block
  BEGIN UPDATE alloc_credit_gate SET risk_rev = risk_rev + 1 WHERE account_id = OLD.account_id; END;
CREATE TRIGGER tr_rr_owner AFTER UPDATE OF cash_e4, fin_limit_e4 ON alloc_owners
  BEGIN UPDATE alloc_credit_gate SET risk_rev = risk_rev + 1 WHERE account_id = NEW.account_id; END;
CREATE TRIGGER tr_rr_gate AFTER UPDATE OF stage, debt_owner, caps_version, caps_json ON alloc_credit_gate
  BEGIN UPDATE alloc_credit_gate SET risk_rev = risk_rev + 1 WHERE account_id = NEW.account_id; END;
CREATE TRIGGER tr_rr_owner_state AFTER UPDATE OF state, trade_suspended ON alloc_owners
  BEGIN UPDATE alloc_credit_gate SET risk_rev = risk_rev + 1 WHERE account_id = NEW.account_id; END;
CREATE TRIGGER tr_rr_contract_ins AFTER INSERT ON alloc_fin_contract
  BEGIN UPDATE alloc_credit_gate SET risk_rev = risk_rev + 1 WHERE account_id = NEW.account_id; END;
CREATE TRIGGER tr_rr_contract_upd AFTER UPDATE ON alloc_fin_contract
  BEGIN UPDATE alloc_credit_gate SET risk_rev = risk_rev + 1 WHERE account_id = NEW.account_id; END;

-- SA-5: Enforce alloc_accounts(CREDIT, in-use) <-> alloc_credit_gate.credit_enabled = 1
CREATE TRIGGER tr_alloc_credit_insert_disabled BEFORE INSERT ON alloc_accounts
  WHEN NEW.account_type = 'CREDIT' AND NEW.state NOT IN ('DISABLED','SHADOW')
  BEGIN SELECT RAISE(ABORT, 'CREDIT shared account must be created DISABLED then enabled with gate'); END;
CREATE TRIGGER tr_alloc_credit_state_needs_gate BEFORE UPDATE OF state ON alloc_accounts
  WHEN NEW.account_type = 'CREDIT' AND NEW.state IN ('ENABLING','ACTIVE')
   AND NOT EXISTS (SELECT 1 FROM alloc_credit_gate g WHERE g.account_id = NEW.account_id
                   AND json_extract(g.caps_json, '$.credit_enabled') = 1)
  BEGIN SELECT RAISE(ABORT, 'CREDIT shared account requires credit gate with credit_enabled'); END;
CREATE TRIGGER tr_gate_enabled_while_active BEFORE UPDATE OF caps_json ON alloc_credit_gate
  WHEN json_extract(NEW.caps_json, '$.credit_enabled') IS NOT 1
   AND EXISTS (SELECT 1 FROM alloc_accounts a WHERE a.account_id = NEW.account_id
               AND a.state IN ('ENABLING','ACTIVE','DISABLING'))
  BEGIN SELECT RAISE(ABORT, 'credit_enabled cannot be cleared while shared CREDIT is in use'); END;

PRAGMA user_version = 1;
