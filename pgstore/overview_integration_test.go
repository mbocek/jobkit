//go:build integration

package pgstore_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/edumeal/edumeal-api/pkg/jobs"
	"github.com/edumeal/edumeal-api/pkg/jobs/internal/pgtest"
	"github.com/edumeal/edumeal-api/pkg/jobs/pgstore"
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

// databaseNow is what now() in a stored row is measured against: the container's clock drifts from
// the host's while the machine sleeps.
func databaseNow(t *testing.T) time.Time {
	t.Helper()
	var now time.Time
	require.NoError(t, pool.QueryRow(context.Background(), `SELECT now()`).Scan(&now))
	return now
}

func overview(t *testing.T) jobs.Snapshot {
	t.Helper()
	ov, err := pgstore.New(pool, "").Snapshot(context.Background(), 10)
	require.NoError(t, err)
	return ov
}

func TestOverview_ReadsLeaderLeasesByJobName(t *testing.T) {
	truncateJobs(t)
	_, err := pool.Exec(context.Background(), `
		INSERT INTO platform.leader_leases (job, holder, expires_at)
		VALUES ('email_audit_cleanup', gen_random_uuid(), now() + interval '30 seconds')`)
	require.NoError(t, err)

	lease, ok := overview(t).Leases[keyEmailAuditCleanup]
	require.True(t, ok)
	require.WithinDuration(t, databaseNow(t).Add(30*time.Second), lease.ExpiresAt, 5*time.Second)
	require.True(t, lease.Held)
}

func TestOverview_ExpiredLeaseIsNotHeld(t *testing.T) {
	truncateJobs(t)
	_, err := pool.Exec(context.Background(), `
		INSERT INTO platform.leader_leases (job, holder, expires_at)
		VALUES ('email_audit_cleanup', gen_random_uuid(), now() - interval '1 second')`)
	require.NoError(t, err)

	lease, ok := overview(t).Leases[keyEmailAuditCleanup]
	require.True(t, ok)
	require.False(t, lease.Held)
}

func TestWrite_ErrorTextKeepsWhatATextColumnCanHold(t *testing.T) {
	truncateJobs(t)
	ctx := context.Background()
	store := pgstore.New(pool, "")
	garbled := "smtp\x00 said \xff no"

	require.NoError(t, store.WriteBeat(ctx, jobs.Beat{Job: keyGeocoder, At: time.Now(), Host: "h", Failed: true, Error: garbled}))
	require.NoError(t, store.WriteRun(ctx, jobs.Run{Job: keyEmailAuditCleanup, StartedAt: time.Now(), FinishedAt: time.Now(),
		Status: jobs.RunFailed, Error: garbled, Host: "h"}, time.Hour))

	ov := overview(t)
	require.Equal(t, "smtp said � no", ov.Statuses[keyGeocoder].LastError)
	require.Equal(t, "smtp said � no", ov.Runs[keyEmailAuditCleanup][0].Error)
}
