-- storage/worker_schema.sql   background workers: configuration, tasks, process history and run history
-- Executed on every start, on new and existing v1 databases alike, so there is a single definition of these tables.
-- An index or trigger changed here is NOT updated in existing databases: migrate.worker_schema_problem() then reports
-- the feature as unavailable. No foreign keys: publishing a strategy checks them for the whole database.

CREATE TABLE IF NOT EXISTS workers (
  worker_id      TEXT PRIMARY KEY,
  worker_id_norm TEXT NOT NULL UNIQUE,
  display_name   TEXT,
  state          TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (state IN ('ACTIVE','ARCHIVED')),
  desired        TEXT NOT NULL DEFAULT 'stopped' CHECK (desired IN ('running','stopped')),
  current_rev    INTEGER NOT NULL CHECK (current_rev >= 1),
  effective_rev  INTEGER,
  sched_paused   INTEGER NOT NULL DEFAULT 0 CHECK (sched_paused IN (0,1)),
  created_us     INTEGER NOT NULL,
  updated_us     INTEGER NOT NULL,
  CHECK (state = 'ACTIVE' OR desired = 'stopped'),
  CHECK (desired = 'stopped' OR effective_rev IS NOT NULL)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS worker_revs (
  worker_id   TEXT NOT NULL,
  rev         INTEGER NOT NULL CHECK (rev >= 1),
  config_json TEXT NOT NULL CHECK (json_valid(config_json)),
  actor       TEXT NOT NULL,
  note        TEXT,
  created_us  INTEGER NOT NULL,
  PRIMARY KEY (worker_id, rev)
) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS tr_worker_revs_no_update BEFORE UPDATE ON worker_revs
  BEGIN SELECT RAISE(ABORT, 'worker_revs is append-only'); END;
CREATE TRIGGER IF NOT EXISTS tr_worker_revs_no_delete BEFORE DELETE ON worker_revs
  BEGIN SELECT RAISE(ABORT, 'worker_revs is append-only'); END;

CREATE TABLE IF NOT EXISTS worker_tasks (
  worker_id   TEXT NOT NULL,
  task        TEXT NOT NULL,
  enabled     INTEGER NOT NULL DEFAULT 0 CHECK (enabled IN (0,1)),
  config_json TEXT NOT NULL CHECK (json_valid(config_json)),
  version     INTEGER NOT NULL CHECK (version >= 1),
  cursors_json TEXT NOT NULL CHECK (json_valid(cursors_json)),
  actor       TEXT NOT NULL,
  updated_us  INTEGER NOT NULL,
  PRIMARY KEY (worker_id, task)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS worker_procs (
  proc_id      TEXT PRIMARY KEY,
  worker_id    TEXT NOT NULL,
  rev          INTEGER NOT NULL,
  pid          INTEGER,
  start_reason TEXT NOT NULL CHECK (start_reason IN ('user','boot','recover')),
  actor        TEXT NOT NULL,
  started_us   INTEGER NOT NULL,
  ready_us     INTEGER,
  exited_us    INTEGER,
  exit_code    INTEGER,
  exit_reason  TEXT
) WITHOUT ROWID;
CREATE UNIQUE INDEX IF NOT EXISTS ux_worker_procs_live ON worker_procs(worker_id) WHERE exited_us IS NULL;
CREATE INDEX IF NOT EXISTS ix_worker_procs_time ON worker_procs(worker_id, started_us);

CREATE TABLE IF NOT EXISTS worker_runs (
  seq           INTEGER PRIMARY KEY AUTOINCREMENT,
  run_id        TEXT NOT NULL UNIQUE,
  worker_id     TEXT NOT NULL,
  task          TEXT NOT NULL,
  task_version  INTEGER NOT NULL,
  proc_id       TEXT,
  source        TEXT NOT NULL CHECK (source IN ('TIMES','EVERY','EVENT','MANUAL')),
  slot_us       INTEGER,
  attempt       INTEGER NOT NULL DEFAULT 1 CHECK (attempt >= 1),
  catch_up      INTEGER NOT NULL DEFAULT 0 CHECK (catch_up IN (0,1)),
  state         TEXT NOT NULL CHECK (state IN ('QUEUED','RUNNING','CANCELLING','SUCCEEDED','FAILED',
                                               'TIMED_OUT','CANCELLED','INTERRUPTED','SKIPPED')),
  reason        TEXT,
  skip_count    INTEGER NOT NULL DEFAULT 0,
  last_slot_us  INTEGER,
  not_before_us INTEGER NOT NULL,
  deadline_us   INTEGER NOT NULL,
  queued_us     INTEGER NOT NULL,
  started_us    INTEGER,
  finished_us   INTEGER,
  result_json   TEXT CHECK (result_json IS NULL OR json_valid(result_json)),
  request_id    TEXT UNIQUE,
  actor         TEXT NOT NULL,
  CHECK ((source = 'MANUAL') = (slot_us IS NULL)),
  CHECK (state NOT IN ('RUNNING','CANCELLING') OR proc_id IS NOT NULL)
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_worker_runs_slot
  ON worker_runs(worker_id, task, slot_us, attempt) WHERE source IN ('TIMES','EVERY');
CREATE UNIQUE INDEX IF NOT EXISTS ux_worker_runs_event
  ON worker_runs(worker_id, task, slot_us, attempt) WHERE source = 'EVENT';
CREATE UNIQUE INDEX IF NOT EXISTS ux_worker_runs_running
  ON worker_runs(worker_id, task) WHERE state IN ('RUNNING','CANCELLING');
CREATE UNIQUE INDEX IF NOT EXISTS ux_worker_runs_queued
  ON worker_runs(worker_id, task) WHERE state = 'QUEUED';
CREATE INDEX IF NOT EXISTS ix_worker_runs_time ON worker_runs(worker_id, seq);
