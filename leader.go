package jobs

import "context"

// LeaderProvider runs fn whenever this replica leads key. The Postgres provider keeps contending
// until ctx ends; SingleLeader runs fn once and returns with it.
type LeaderProvider interface {
	Run(ctx context.Context, key Key, fn func(ctx context.Context))
}

// SingleLeader is the provider for one process: it always leads.
type SingleLeader struct{}

func (SingleLeader) Run(ctx context.Context, _ Key, fn func(ctx context.Context)) { fn(ctx) }
