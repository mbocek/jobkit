package pgstore

import (
	"context"
	_ "embed"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schemaSQL string

// EnsureSchema creates schema (empty means "platform") and the tables pgstore and pgleader use
// where they are missing. An application that migrates its own database copies schema.sql into a
// migration instead, with {schema} replaced.
func EnsureSchema(ctx context.Context, pool *pgxpool.Pool, schema string) error {
	_, err := pool.Exec(ctx, withSchema(schemaSQL, schemaOrDefault(schema)))
	return err
}
