//go:build integration

package storetest_test

import (
	"cmp"
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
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
	storetest.Run(t, emptyStoreIn(""))
}

func TestPostgresStoreContractInItsOwnSchema(t *testing.T) {
	require.NoError(t, pgstore.EnsureSchema(context.Background(), pool, "background jobs"))
	storetest.Run(t, emptyStoreIn("background jobs"))
}

func emptyStoreIn(schema string) storetest.NewStore {
	return func(t *testing.T) jobs.Store {
		table := func(name string) string {
			return pgx.Identifier{cmp.Or(schema, "platform"), name}.Sanitize()
		}
		_, err := pool.Exec(context.Background(), "TRUNCATE "+table("job_runs")+", "+table("job_status")+", "+
			table("job_pauses")+", "+table("job_schedules")+", "+table("leader_leases"))
		require.NoError(t, err)
		return pgstore.New(pool, schema)
	}
}

func TestEnsureSchemaIsIdempotent(t *testing.T) {
	require.NoError(t, pgstore.EnsureSchema(context.Background(), pool, ""))
	require.NoError(t, pgstore.EnsureSchema(context.Background(), pool, ""))
}
