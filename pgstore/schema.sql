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

CREATE TABLE IF NOT EXISTS {schema}.job_pauses (
    job       TEXT PRIMARY KEY,
    reason    TEXT NOT NULL CHECK (btrim(reason) <> ''),
    paused_by UUID,
    paused_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS {schema}.job_schedules (
    job           TEXT PRIMARY KEY,
    -- Values must match the type constants in pgstore/schedule.go.
    type          TEXT NOT NULL CHECK (type IN ('interval', 'daily', 'working_days', 'monthly')),
    every_seconds INT CHECK (every_seconds > 0),
    day           SMALLINT CHECK (day BETWEEN 1 AND 28),
    hour          SMALLINT CHECK (hour BETWEEN 0 AND 23),
    minute        SMALLINT CHECK (minute BETWEEN 0 AND 59),
    zone          TEXT NOT NULL DEFAULT '',
    changed_by    UUID,
    changed_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT job_schedules_columns_fit_type CHECK (CASE type
        WHEN 'interval' THEN every_seconds IS NOT NULL AND day IS NULL AND hour IS NULL AND minute IS NULL
        WHEN 'monthly' THEN every_seconds IS NULL AND day IS NOT NULL AND hour IS NOT NULL AND minute IS NOT NULL
        ELSE every_seconds IS NULL AND day IS NULL AND hour IS NOT NULL AND minute IS NOT NULL
    END)
);
