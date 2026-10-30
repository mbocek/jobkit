CREATE SCHEMA IF NOT EXISTS platform;

CREATE TABLE IF NOT EXISTS platform.leader_leases (
    obj_id     INT PRIMARY KEY,
    job        TEXT NOT NULL,
    holder     UUID NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS platform.job_status (
    job           TEXT PRIMARY KEY,
    last_beat_at  TIMESTAMPTZ NOT NULL,
    last_ok_at    TIMESTAMPTZ,
    last_error_at TIMESTAMPTZ,
    last_error    TEXT NOT NULL DEFAULT '',
    last_host     TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS platform.job_runs (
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

CREATE INDEX IF NOT EXISTS idx_job_runs_job_started ON platform.job_runs (job, started_at DESC);

CREATE TABLE IF NOT EXISTS platform.job_pauses (
    job       TEXT PRIMARY KEY,
    reason    TEXT NOT NULL CHECK (btrim(reason) <> ''),
    paused_by UUID,
    paused_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS platform.job_schedules (
    job           TEXT PRIMARY KEY,
    every_seconds INT CHECK (every_seconds > 0),
    day           SMALLINT CHECK (day BETWEEN 1 AND 28),
    hour          SMALLINT CHECK (hour BETWEEN 0 AND 23),
    minute        SMALLINT CHECK (minute BETWEEN 0 AND 59),
    changed_by    UUID,
    changed_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
