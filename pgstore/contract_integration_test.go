//go:build integration

package pgstore_test

import (
	"cmp"
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/mbocek/jobkit"
	"github.com/mbocek/jobkit/pgstore"
	"github.com/mbocek/jobkit/storetest"
)

func TestPostgresStoreContract(t *testing.T) {
	storetest.Run(t, emptyStoreIn(""))
}

func TestPostgresStoreContractInItsOwnSchema(t *testing.T) {
	require.NoError(t, pgstore.EnsureSchema(context.Background(), pool, "background jobs"))
	storetest.Run(t, emptyStoreIn("background jobs"))
}

func emptyStoreIn(schema string) storetest.NewStore {
	return func(t *testing.T) jobkit.Store {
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
