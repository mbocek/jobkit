//go:build integration

package pgstore_test

import (
	"context"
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

func overview(t *testing.T) jobs.Overview {
	t.Helper()
	ov, err := pgstore.New(pool, testCatalog).Overview(context.Background(), 10)
	require.NoError(t, err)
	return ov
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
