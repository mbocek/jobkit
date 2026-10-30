//go:build integration

package pgstore_test

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"edumeal-api/pkg/jobs"
	"edumeal-api/pkg/jobs/internal/pgtest"
	"edumeal-api/pkg/jobs/pgstore"
)

var pool *pgxpool.Pool

func TestMain(m *testing.M) {
	ctx := context.Background()
	p, stop, err := pgtest.Start(ctx)
	if err != nil {
		panic(err)
	}
	pool = p
	code := m.Run()
	stop()
	os.Exit(code)
}

func truncateJobs(t *testing.T) {
	t.Helper()
	_, err := pool.Exec(context.Background(),
		`TRUNCATE platform.job_runs, platform.job_status, platform.leader_leases`)
	require.NoError(t, err)
}

type clock struct{ now time.Time }

func (c *clock) Now() time.Time { return c.now }

func (c *clock) After(d time.Duration) <-chan time.Time { return time.After(d) }

func newRecorder(c *clock) *jobs.Recorder {
	return jobs.NewRecorder(pgstore.New(pool, testCatalog), "api-test", slog.New(slog.DiscardHandler), jobs.WithClock(c))
}

func overview(t *testing.T) jobs.Overview {
	t.Helper()
	ov, err := pgstore.New(pool, testCatalog).Overview(context.Background(), 10)
	require.NoError(t, err)
	return ov
}

func TestRecordRunItems_WritesRunAndStatus(t *testing.T) {
	truncateJobs(t)
	c := &clock{now: time.Now().UTC().Truncate(time.Second)}
	rec := newRecorder(c)
	started := c.now.Add(-3 * time.Second)

	rec.RecordRunItems(context.Background(), keyEmailAuditCleanup, started, 42, nil)

	ov := overview(t)
	runs := ov.Runs[keyEmailAuditCleanup]
	require.Len(t, runs, 1)
	require.Equal(t, jobs.RunOK, runs[0].Status)
	require.NotNil(t, runs[0].Items)
	require.Equal(t, 42, *runs[0].Items)
	require.Equal(t, "api-test", runs[0].Host)
	require.WithinDuration(t, started, runs[0].StartedAt, time.Millisecond)
	require.WithinDuration(t, c.now, runs[0].FinishedAt, time.Millisecond)

	status, ok := ov.Statuses[keyEmailAuditCleanup]
	require.True(t, ok)
	require.NotNil(t, status.LastOKAt)
	require.Nil(t, status.LastErrorAt)
	require.WithinDuration(t, c.now, status.LastBeatAt, time.Millisecond)
}

func TestRecordRun_FailureKeepsErrorAndNoItems(t *testing.T) {
	truncateJobs(t)
	c := &clock{now: time.Now().UTC()}
	rec := newRecorder(c)

	rec.RecordRun(context.Background(), keyWhatsNewDigest, c.now.Add(-time.Second), errors.New("feed 503"))

	ov := overview(t)
	runs := ov.Runs[keyWhatsNewDigest]
	require.Len(t, runs, 1)
	require.Equal(t, jobs.RunFailed, runs[0].Status)
	require.Nil(t, runs[0].Items)
	require.Contains(t, runs[0].Error, "feed 503")

	status := ov.Statuses[keyWhatsNewDigest]
	require.NotNil(t, status.LastErrorAt)
	require.Contains(t, status.LastError, "feed 503")
}

func TestRecordRun_CancelledContextIsInterruptedAndStillWritten(t *testing.T) {
	truncateJobs(t)
	c := &clock{now: time.Now().UTC()}
	rec := newRecorder(c)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	rec.RecordRun(ctx, keyConsumptionBasketWorker, c.now.Add(-time.Minute), context.Canceled)

	runs := overview(t).Runs[keyConsumptionBasketWorker]
	require.Len(t, runs, 1)
	require.Equal(t, jobs.RunInterrupted, runs[0].Status)
}

func TestRecordRun_DropsRunsOlderThanRetention(t *testing.T) {
	truncateJobs(t)
	_, err := pool.Exec(context.Background(), `
		INSERT INTO platform.job_runs (job, started_at, finished_at, status, host)
		VALUES ('email_audit_cleanup', now() - interval '91 days', now() - interval '91 days', 'ok', 'old'),
		       ('email_audit_cleanup', now() - interval '89 days', now() - interval '89 days', 'ok', 'kept')`)
	require.NoError(t, err)
	c := &clock{now: time.Now().UTC()}

	newRecorder(c).RecordRunItems(context.Background(), keyEmailAuditCleanup, c.now, 0, nil)

	var hosts []string
	rows, err := pool.Query(context.Background(),
		`SELECT host FROM platform.job_runs WHERE job = 'email_audit_cleanup' ORDER BY started_at`)
	require.NoError(t, err)
	defer rows.Close()
	for rows.Next() {
		var h string
		require.NoError(t, rows.Scan(&h))
		hosts = append(hosts, h)
	}
	require.Equal(t, []string{"kept", "api-test"}, hosts)
}

func TestOverview_ReturnsNewestRunsFirstUpToLimit(t *testing.T) {
	truncateJobs(t)
	c := &clock{now: time.Now().UTC()}
	rec := newRecorder(c)
	base := c.now.Add(-time.Hour)
	for i := range 12 {
		c.now = base.Add(time.Duration(i) * time.Minute)
		rec.RecordRunItems(context.Background(), keyClientUsageCleanup, c.now, i, nil)
	}

	runs := overview(t).Runs[keyClientUsageCleanup]
	require.Len(t, runs, 10)
	require.Equal(t, 11, *runs[0].Items)
	require.Equal(t, 2, *runs[9].Items)
}

func TestBeat_ThrottledToOneWritePerMinuteWhileOutcomeHolds(t *testing.T) {
	truncateJobs(t)
	c := &clock{now: time.Now().UTC().Truncate(time.Second)}
	rec := newRecorder(c)
	first := c.now

	rec.Beat(context.Background(), keyNotificationWorker, nil)
	c.now = first.Add(30 * time.Second)
	rec.Beat(context.Background(), keyNotificationWorker, nil)

	status := overview(t).Statuses[keyNotificationWorker]
	require.WithinDuration(t, first, status.LastBeatAt, time.Millisecond, "second beat inside the minute is not written")

	c.now = first.Add(61 * time.Second)
	rec.Beat(context.Background(), keyNotificationWorker, nil)

	status = overview(t).Statuses[keyNotificationWorker]
	require.WithinDuration(t, c.now, status.LastBeatAt, time.Millisecond)
}

func TestBeat_OutcomeChangeIsWrittenImmediately(t *testing.T) {
	truncateJobs(t)
	c := &clock{now: time.Now().UTC().Truncate(time.Second)}
	rec := newRecorder(c)

	rec.Beat(context.Background(), keyClosureSweeper, nil)
	c.now = c.now.Add(5 * time.Second)
	rec.Beat(context.Background(), keyClosureSweeper, errors.New("db gone"))

	status := overview(t).Statuses[keyClosureSweeper]
	require.NotNil(t, status.LastErrorAt)
	require.WithinDuration(t, c.now, *status.LastErrorAt, time.Millisecond)
	require.Contains(t, status.LastError, "db gone")

	c.now = c.now.Add(5 * time.Second)
	rec.Beat(context.Background(), keyClosureSweeper, nil)

	status = overview(t).Statuses[keyClosureSweeper]
	require.WithinDuration(t, c.now, *status.LastOKAt, time.Millisecond, "recovery is written at once too")
	require.Contains(t, status.LastError, "db gone", "the last error stays visible after recovery")
}

func TestBeat_CancelledContextWritesNothing(t *testing.T) {
	truncateJobs(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	newRecorder(&clock{now: time.Now().UTC()}).Beat(ctx, keyGeocoder, nil)

	_, ok := overview(t).Statuses[keyGeocoder]
	require.False(t, ok)
}

func TestNilRecorder_RecordsNothingAndDoesNotPanic(t *testing.T) {
	truncateJobs(t)
	var rec *jobs.Recorder

	rec.Beat(context.Background(), keyGeocoder, nil)
	rec.RecordRun(context.Background(), keyWhatsNewDigest, time.Now(), nil)
	rec.RecordRunItems(context.Background(), keyEmailAuditCleanup, time.Now(), 1, nil)

	ov := overview(t)
	require.Empty(t, ov.Statuses)
	require.Empty(t, ov.Runs)
}

func TestOverview_ReadsLeaderLeasesByJobName(t *testing.T) {
	truncateJobs(t)
	_, err := pool.Exec(context.Background(), `
		INSERT INTO platform.leader_leases (obj_id, job, holder, expires_at)
		VALUES (4, 'email_audit_cleanup', gen_random_uuid(), now() + interval '30 seconds')`)
	require.NoError(t, err)

	lease, ok := overview(t).Leases[keyEmailAuditCleanup]
	require.True(t, ok)
	require.WithinDuration(t, time.Now().Add(30*time.Second), lease.ExpiresAt, 5*time.Second)
}
