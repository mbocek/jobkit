package pgstore

import (
	"context"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mbocek/jobkit"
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

func (s *Store) upsertStatus(ctx context.Context, db statusExecer, key jobkit.Key, at time.Time, host string, failed bool, errText string) error {
	if failed {
		_, execErr := db.Exec(ctx, s.sql(upsertStatusError), string(key), at, host, errText)
		return execErr
	}
	_, execErr := db.Exec(ctx, s.sql(upsertStatusOK), string(key), at, host)
	return execErr
}

func (s *Store) WriteBeat(ctx context.Context, b jobkit.Beat) error {
	return s.upsertStatus(ctx, s.pool, b.Job, b.At, b.Host, b.Failed, storableText(b.Error))
}

// storableText drops what a TEXT column refuses: invalid UTF-8 and NUL.
func storableText(s string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "")
}

func (s *Store) WriteRun(ctx context.Context, run jobkit.Run, retention time.Duration) error {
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
	if err := s.upsertStatus(ctx, tx, run.Job, run.FinishedAt, run.Host, run.Status == jobkit.RunFailed, run.Error); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx,
		s.sql(`DELETE FROM {schema}.job_runs WHERE job = $1 AND started_at < $2`),
		string(run.Job), run.FinishedAt.Add(-retention)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Store) LastRunAt(ctx context.Context, key jobkit.Key) (time.Time, error) {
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

// The column lists below follow the field order of the struct each row is scanned into.
const (
	selectStatuses = `
		SELECT job, last_beat_at, last_ok_at, last_error_at, last_error, last_host
		FROM {schema}.job_status`
	// Driven by job_status, which WriteRun upserts with every run, so each job's newest runs come
	// off idx_job_runs_job_started instead of a rank over every retained row.
	selectNewestRuns = `
		SELECT r.id, r.job, r.started_at, r.finished_at, r.status, r.items, r.error, r.host
		FROM {schema}.job_status s
		CROSS JOIN LATERAL (
			SELECT * FROM {schema}.job_runs
			WHERE job = s.job
			ORDER BY started_at DESC, id DESC
			LIMIT $1
		) r
		ORDER BY r.job, r.started_at DESC, r.id DESC`
	selectLeases = `SELECT job, expires_at, expires_at > now() FROM {schema}.leader_leases`
)

type leaseRow struct {
	Job       jobkit.Key
	ExpiresAt time.Time
	Held      bool
}

// Snapshot reads its five tables in one round trip.
func (s *Store) Snapshot(ctx context.Context, runsPerJob int) (jobkit.Snapshot, error) {
	var snap jobkit.Snapshot
	batch := &pgx.Batch{}
	batch.Queue(s.sql(selectStatuses)).Query(func(rows pgx.Rows) (err error) {
		snap.Statuses, err = collectByJob(rows, pgx.RowToStructByPos[jobkit.Status],
			func(st jobkit.Status) (jobkit.Key, jobkit.Status) { return st.Job, st })
		return err
	})
	batch.Queue(s.sql(selectNewestRuns), runsPerJob).Query(func(rows pgx.Rows) (err error) {
		snap.Runs, err = groupByJob(rows)
		return err
	})
	batch.Queue(s.sql(selectLeases)).Query(func(rows pgx.Rows) (err error) {
		snap.Leases, err = collectByJob(rows, pgx.RowToStructByPos[leaseRow],
			func(r leaseRow) (jobkit.Key, jobkit.Lease) {
				return r.Job, jobkit.Lease{ExpiresAt: r.ExpiresAt, Held: r.Held}
			})
		return err
	})
	batch.Queue(s.sql(selectPauses)).Query(func(rows pgx.Rows) (err error) {
		snap.Pauses, err = collectByJob(rows, pgx.RowToStructByPos[pauseRow],
			func(r pauseRow) (jobkit.Key, jobkit.Pause) { return r.Job, r.pause() })
		return err
	})
	batch.Queue(s.sql(selectSchedules)).Query(func(rows pgx.Rows) (err error) {
		snap.Overrides, err = collectByJob(rows, pgx.RowToStructByPos[scheduleRow],
			func(r scheduleRow) (jobkit.Key, jobkit.Override) { return r.Job, r.override() })
		return err
	})
	if err := s.pool.SendBatch(ctx, batch).Close(); err != nil {
		return jobkit.Snapshot{}, err
	}
	return snap, nil
}

func (s *Store) Settings(ctx context.Context) (jobkit.Settings, error) {
	var settings jobkit.Settings
	batch := &pgx.Batch{}
	batch.Queue(s.sql(`SELECT job FROM {schema}.job_pauses`)).Query(func(rows pgx.Rows) (err error) {
		settings.Paused, err = collectByJob(rows, pgx.RowTo[jobkit.Key],
			func(key jobkit.Key) (jobkit.Key, bool) { return key, true })
		return err
	})
	batch.Queue(s.sql(selectSchedules)).Query(func(rows pgx.Rows) (err error) {
		settings.Schedules, err = collectByJob(rows, pgx.RowToStructByPos[scheduleRow],
			func(r scheduleRow) (jobkit.Key, jobkit.ScheduleChange) { return r.Job, r.Change.change() })
		return err
	})
	if err := s.pool.SendBatch(ctx, batch).Close(); err != nil {
		return jobkit.Settings{}, err
	}
	return settings, nil
}

// collectByJob keys a map by what entry makes of each scanned row.
func collectByJob[R, V any](rows pgx.Rows, scan pgx.RowToFunc[R], entry func(R) (jobkit.Key, V)) (map[jobkit.Key]V, error) {
	scanned, err := pgx.CollectRows(rows, scan)
	if err != nil {
		return nil, err
	}
	out := make(map[jobkit.Key]V, len(scanned))
	for _, r := range scanned {
		key, v := entry(r)
		out[key] = v
	}
	return out, nil
}

func groupByJob(rows pgx.Rows) (map[jobkit.Key][]jobkit.Run, error) {
	runs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[jobkit.Run])
	if err != nil {
		return nil, err
	}
	out := map[jobkit.Key][]jobkit.Run{}
	for _, run := range runs {
		out[run.Job] = append(out[run.Job], run)
	}
	return out, nil
}
