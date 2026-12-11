package pgleader

import (
	"context"
	"log/slog"
	"slices"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mbocek/jobkit"
)

type Config struct {
	Pool   *pgxpool.Pool // the one NewPool opens
	Schema string        // holds leader_leases; empty = "platform"
	Log    *slog.Logger
	Hooks  func(key jobkit.Key) Hooks // nil observes nothing
}

// Hooks observe one job's leadership; neither may block.
type Hooks struct {
	OnState     func(isLeader bool)
	OnSurrender func(reason string) // one of the Surrender* reasons
}

type Provider struct {
	cfg  Config
	opts []option
}

func New(cfg Config) *Provider {
	return &Provider{cfg: cfg}
}

func (p *Provider) Run(ctx context.Context, key jobkit.Key, fn func(ctx context.Context)) {
	opts := slices.Clone(p.opts)
	if p.cfg.Hooks != nil {
		opts = append(opts, withHooks(p.cfg.Hooks(key)))
	}
	newElector(p.cfg.Pool, p.cfg.Schema, string(key), p.cfg.Log, opts...).Run(ctx, fn)
}

func schemaOrDefault(schema string) string {
	if schema == "" {
		return "platform"
	}
	return schema
}
