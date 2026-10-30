package pgleader

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"edumeal-api/pkg/jobs"
)

type Config struct {
	Pool *pgxpool.Pool // the one NewPool opens
	// LeaseIDs are the lease rows' ids on a running fleet: renumbering one lets two jobs share a
	// lease during a rolling deploy.
	LeaseIDs map[jobs.Key]int32
	Log      *slog.Logger
	Hooks    func(key jobs.Key) Hooks // nil observes nothing
}

// Hooks observe one job's leadership; neither may block.
type Hooks struct {
	OnState     func(isLeader bool)
	OnSurrender func(reason string) // one of the Surrender* reasons
}

type Provider struct {
	cfg Config
}

func New(cfg Config) *Provider {
	return &Provider{cfg: cfg}
}

// Run panics on a key without a lease id: that is a wiring bug caught at startup.
func (p *Provider) Run(ctx context.Context, key jobs.Key, fn func(ctx context.Context)) {
	id, ok := p.cfg.LeaseIDs[key]
	if !ok {
		panic(fmt.Sprintf("pgleader: %q has no lease id", key))
	}
	var opts []option
	if p.cfg.Hooks != nil {
		opts = append(opts, withHooks(p.cfg.Hooks(key)))
	}
	newElector(p.cfg.Pool, id, string(key), p.cfg.Log, opts...).Run(ctx, fn)
}
