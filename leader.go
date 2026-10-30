package jobs

import "context"

// LeaderProvider runs fn whenever this replica leads key. The Postgres provider keeps contending
// until ctx ends; the provider for a single process runs fn once and returns with it.
type LeaderProvider interface {
	Run(ctx context.Context, key Key, fn func(ctx context.Context))
}

type singleLeader struct{}

func (singleLeader) Run(ctx context.Context, _ Key, fn func(ctx context.Context)) { fn(ctx) }
