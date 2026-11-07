//go:build integration

package pgtest

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/edumeal/edumeal-api/pkg/jobs/pgstore"
)

// Start runs a throwaway Postgres 17 with the jobs schema; stop closes the pool and the container.
func Start(ctx context.Context) (pool *pgxpool.Pool, stop func(), err error) {
	container, err := tcpostgres.Run(ctx,
		"postgres:17-alpine",
		tcpostgres.WithUsername("postgres"),
		tcpostgres.WithPassword("postgres"),
		tcpostgres.WithDatabase("jobs"),
		tcpostgres.BasicWaitStrategies(),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("start postgres container: %w", err)
	}

	dsn, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		_ = container.Terminate(ctx)
		return nil, nil, fmt.Errorf("get postgres connection string: %w", err)
	}

	pool, err = pgxpool.New(ctx, dsn)
	if err != nil {
		_ = container.Terminate(ctx)
		return nil, nil, fmt.Errorf("create pgxpool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		_ = container.Terminate(ctx)
		return nil, nil, fmt.Errorf("ping postgres: %w", err)
	}

	if err := pgstore.EnsureSchema(ctx, pool, ""); err != nil {
		pool.Close()
		_ = container.Terminate(ctx)
		return nil, nil, fmt.Errorf("ensure jobs schema: %w", err)
	}

	stop = func() {
		pool.Close()
		_ = container.Terminate(context.Background())
	}
	return pool, stop, nil
}
