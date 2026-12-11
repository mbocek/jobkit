package jobkit

import "context"

// LeaderProvider runs fn whenever this replica leads key, never on two replicas at once, and keeps
// contending until ctx ends. fn's context ends when the leadership does; leadertest.Run is the
// contract a provider for a fleet must pass.
type LeaderProvider interface {
	Run(ctx context.Context, key Key, fn func(ctx context.Context))
}

type singleLeader struct{}

func (singleLeader) Run(ctx context.Context, _ Key, fn func(ctx context.Context)) { fn(ctx) }
