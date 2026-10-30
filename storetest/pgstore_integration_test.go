//go:build integration

package storetest_test

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"edumeal-api/pkg/jobs"
	"edumeal-api/pkg/jobs/internal/pgtest"
	"edumeal-api/pkg/jobs/pgstore"
	"edumeal-api/pkg/jobs/storetest"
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

func TestPostgresStoreContract(t *testing.T) {
	storetest.Run(t, func(t *testing.T, defs []jobs.Definition) jobs.Store {
		_, err := pool.Exec(context.Background(),
			`TRUNCATE platform.job_runs, platform.job_status, platform.job_pauses, platform.job_schedules, platform.leader_leases`)
		require.NoError(t, err)
		return pgstore.New(pool, defs)
	})
}

func TestEnsureSchemaIsIdempotent(t *testing.T) {
	require.NoError(t, pgstore.EnsureSchema(context.Background(), pool))
	require.NoError(t, pgstore.EnsureSchema(context.Background(), pool))
}
