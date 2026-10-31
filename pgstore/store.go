package pgstore

import (
	"context"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"edumeal-api/pkg/jobs"
)

type Store struct {
	pool   *pgxpool.Pool
	schema string
}

// New reads and writes the tables EnsureSchema creates in schema; empty means "platform".
func New(pool *pgxpool.Pool, schema string) *Store {
	return &Store{pool: pool, schema: schemaOrDefault(schema)}
}

func schemaOrDefault(schema string) string {
	if schema == "" {
		return "platform"
	}
	return schema
}

// sql puts the store's schema into a query written against {schema}.
func (s *Store) sql(query string) string {
	return withSchema(query, s.schema)
}

func withSchema(query, schema string) string {
	return strings.ReplaceAll(query, "{schema}", pgx.Identifier{schema}.Sanitize())
}

const upsertStatusOK = `
	INSERT INTO {schema}.job_status (job, last_beat_at, last_ok_at, last_host)
	VALUES ($1, $2, $2, $3)
	ON CONFLICT (job) DO UPDATE SET last_beat_at = $2, last_ok_at = $2, last_host = $3`

const upsertStatusError = `
	INSERT INTO {schema}.job_status (job, last_beat_at, last_error_at, last_error, last_host)
	VALUES ($1, $2, $2, $4, $3)
	ON CONFLICT (job) DO UPDATE SET last_beat_at = $2, last_error_at = $2, last_error = $4, last_host = $3`

type statusExecer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func (s *Store) upsertStatus(ctx context.Context, db statusExecer, key jobs.Key, at time.Time, host string, failed bool, errText string) error {
	if failed {
		_, execErr := db.Exec(ctx, s.sql(upsertStatusError), string(key), at, host, errText)
		return execErr
	}
	_, execErr := db.Exec(ctx, s.sql(upsertStatusOK), string(key), at, host)
	return execErr
}

func (s *Store) WriteBeat(ctx context.Context, b jobs.Beat) error {
	return s.upsertStatus(ctx, s.pool, b.Job, b.At, b.Host, b.Failed, storableText(b.Error))
}

// storableText drops what a TEXT column refuses: invalid UTF-8 and NUL.
func storableText(s string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "")
}

func (s *Store) WriteRun(ctx context.Context, run jobs.Run, retention time.Duration) error {
	run.Error = storableText(run.Error)
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, s.sql(`
		INSERT INTO {schema}.job_runs (job, started_at, finished_at, status, items, error, host)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`),
		string(run.Job), run.StartedAt, run.FinishedAt, string(run.Status), run.Items, run.Error, run.Host); err != nil {
		return err
	}
	if err := s.upsertStatus(ctx, tx, run.Job, run.FinishedAt, run.Host, run.Status == jobs.RunFailed, run.Error); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx,
		s.sql(`DELETE FROM {schema}.job_runs WHERE job = $1 AND started_at < $2`),
		string(run.Job), run.FinishedAt.Add(-retention)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Store) LastRunAt(ctx context.Context, key jobs.Key) (time.Time, error) {
	var last *time.Time
	if err := s.pool.QueryRow(ctx,
		s.sql(`SELECT max(started_at) FROM {schema}.job_runs WHERE job = $1 AND status <> 'interrupted'`),
		string(key)).Scan(&last); err != nil {
		return time.Time{}, err
	}
	if last == nil {
		return time.Time{}, nil
	}
	return *last, nil
}

func (s *Store) Overview(ctx context.Context, runsPerJob int) (jobs.Overview, error) {
	ov := jobs.Overview{
		Statuses:  map[jobs.Key]jobs.Status{},
		Runs:      map[jobs.Key][]jobs.Run{},
		Leases:    map[jobs.Key]jobs.Lease{},
		Pauses:    map[jobs.Key]jobs.Pause{},
		Schedules: map[jobs.Key]jobs.Schedule{},
	}
	if err := s.loadStatuses(ctx, ov.Statuses); err != nil {
		return jobs.Overview{}, err
	}
	if err := s.loadRuns(ctx, runsPerJob, ov.Runs); err != nil {
		return jobs.Overview{}, err
	}
	if err := s.loadLeases(ctx, ov.Leases); err != nil {
		return jobs.Overview{}, err
	}
	if err := s.loadPauses(ctx, ov.Pauses); err != nil {
		return jobs.Overview{}, err
	}
	if err := s.loadSchedules(ctx, ov.Schedules); err != nil {
		return jobs.Overview{}, err
	}
	return ov, nil
}

func (s *Store) loadStatuses(ctx context.Context, into map[jobs.Key]jobs.Status) error {
	rows, err := s.pool.Query(ctx, s.sql(`
		SELECT job, last_beat_at, last_ok_at, last_error_at, last_error, last_host
		FROM {schema}.job_status`))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var st jobs.Status
		if err := rows.Scan(&st.Job, &st.LastBeatAt, &st.LastOKAt, &st.LastErrorAt, &st.LastError, &st.LastHost); err != nil {
			return err
		}
		into[st.Job] = st
	}
	return rows.Err()
}

func (s *Store) loadRuns(ctx context.Context, runsPerJob int, into map[jobs.Key][]jobs.Run) error {
	rows, err := s.pool.Query(ctx, s.sql(`
		SELECT id, job, started_at, finished_at, status, items, error, host
		FROM (
			SELECT *, row_number() OVER (PARTITION BY job ORDER BY started_at DESC, id DESC) rn
			FROM {schema}.job_runs
		) x
		WHERE rn <= $1
		ORDER BY job, started_at DESC, id DESC`), runsPerJob)
	if err != nil {
		return err
	}
	defer rows.Close()
	return collectRuns(rows, into)
}

func collectRuns(rows pgx.Rows, into map[jobs.Key][]jobs.Run) error {
	for rows.Next() {
		var run jobs.Run
		if err := rows.Scan(&run.ID, &run.Job, &run.StartedAt, &run.FinishedAt, &run.Status, &run.Items, &run.Error, &run.Host); err != nil {
			return err
		}
		into[run.Job] = append(into[run.Job], run)
	}
	return rows.Err()
}

func (s *Store) loadLeases(ctx context.Context, into map[jobs.Key]jobs.Lease) error {
	rows, err := s.pool.Query(ctx, s.sql(`SELECT job, expires_at, expires_at > now() FROM {schema}.leader_leases`))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var job jobs.Key
		var lease jobs.Lease
		if err := rows.Scan(&job, &lease.ExpiresAt, &lease.Held); err != nil {
			return err
		}
		into[job] = lease
	}
	return rows.Err()
}
