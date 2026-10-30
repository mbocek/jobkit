package pgleader

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"edumeal-api/pkg/jobs"
)

type Provider struct {
	pool     *pgxpool.Pool
	leaseIDs map[jobs.Key]int32
	log      *slog.Logger
	options  func(key jobs.Key) []Option // nil = no extra options
}

func NewProvider(pool *pgxpool.Pool, leaseIDs map[jobs.Key]int32, log *slog.Logger, options func(key jobs.Key) []Option) *Provider {
	return &Provider{pool: pool, leaseIDs: leaseIDs, log: log, options: options}
}

// Run panics on a key without a lease id: that is a wiring bug caught at startup.
func (p *Provider) Run(ctx context.Context, key jobs.Key, fn func(ctx context.Context)) {
	id, ok := p.leaseIDs[key]
	if !ok {
		panic(fmt.Sprintf("pgleader: %q has no lease id", key))
	}
	var opts []Option
	if p.options != nil {
		opts = p.options(key)
	}
	New(p.pool, id, string(key), p.log, opts...).Run(ctx, fn)
}
