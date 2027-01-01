-- storage/instrument_schema.sql   security names seen so far (derived data; can be asked from QMT again)
-- Executed on every start, on new and existing v1 databases alike, so there is a single definition of this table.

CREATE TABLE IF NOT EXISTS instrument_names (
  symbol     TEXT PRIMARY KEY,
  name       TEXT NOT NULL,
  source     TEXT NOT NULL,
  updated_us INTEGER NOT NULL
) WITHOUT ROWID;
