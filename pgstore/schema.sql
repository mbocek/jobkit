CREATE SCHEMA IF NOT EXISTS {schema};

CREATE TABLE IF NOT EXISTS {schema}.leader_leases (
    job        TEXT PRIMARY KEY,
    holder     UUID NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS {schema}.job_status (
    job           TEXT PRIMARY KEY,
    last_beat_at  TIMESTAMPTZ NOT NULL,
    last_ok_at    TIMESTAMPTZ,
    last_error_at TIMESTAMPTZ,
    last_error    TEXT NOT NULL DEFAULT '',
    last_host     TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS {schema}.job_runs (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    job         TEXT NOT NULL,
    started_at  TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL,
    -- Values must match jobs.RunOK / RunFailed / RunInterrupted.
    status      TEXT NOT NULL CHECK (status IN ('ok', 'failed', 'interrupted')),
    items       INT,
    error       TEXT NOT NULL DEFAULT '',
    host        TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_job_runs_job_started ON {schema}.job_runs (job, started_at DESC);

-- paused_by and changed_by are whatever the application calls its users; nothing here reads them.
CREATE TABLE IF NOT EXISTS {schema}.job_pauses (
    job       TEXT PRIMARY KEY,
    reason    TEXT NOT NULL CHECK (btrim(reason) <> ''),
    paused_by TEXT,
    paused_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- change is the admin's edit as pgstore/schedule.go writes it; the core re-applies it to the
-- job's current default, so the store needs no schedule types.
CREATE TABLE IF NOT EXISTS {schema}.job_schedules (
    job        TEXT PRIMARY KEY,
    change     JSONB NOT NULL,
    changed_by TEXT,
    changed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
