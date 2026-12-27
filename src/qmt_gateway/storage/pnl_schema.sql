-- storage/pnl_schema.sql   strategy PnL statistics (derived data; every row can be recomputed from alloc_journal)
-- Executed on every start, on new and existing v1 databases alike, so there is a single definition of these tables.
-- No foreign keys to ledger tables: statistics must never be able to reject a ledger write.

CREATE TABLE IF NOT EXISTS pnl_daily (
  account_id  TEXT NOT NULL,
  sid         TEXT NOT NULL,
  trading_day TEXT NOT NULL,
  equity_e4   INTEGER NOT NULL,
  cash_e4     INTEGER NOT NULL,
  mv_e4       INTEGER NOT NULL,
  cum_flow_e4 INTEGER NOT NULL,
  cum_pnl_e4  INTEGER NOT NULL,
  inflow_e4   INTEGER NOT NULL,
  outflow_e4  INTEGER NOT NULL,
  jid_upto    INTEGER NOT NULL,
  quality     TEXT NOT NULL CHECK (quality IN ('OK','EST')),
  finalized   INTEGER NOT NULL CHECK (finalized IN (0,1)),
  updated_us  INTEGER NOT NULL,
  PRIMARY KEY (account_id, sid, trading_day)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS pnl_marks (
  trading_day TEXT NOT NULL,
  symbol      TEXT NOT NULL,
  close_e4    INTEGER NOT NULL CHECK (close_e4 > 0),
  source      TEXT NOT NULL CHECK (source IN ('QUOTE','BROKER','BAR1D')),
  updated_us  INTEGER NOT NULL,
  PRIMARY KEY (trading_day, symbol)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS pnl_flow_marks (
  jid        INTEGER PRIMARY KEY,
  price_e4   INTEGER NOT NULL CHECK (price_e4 > 0),
  mv_e4      INTEGER NOT NULL,
  estimated  INTEGER NOT NULL CHECK (estimated IN (0,1)),
  updated_us INTEGER NOT NULL
);
