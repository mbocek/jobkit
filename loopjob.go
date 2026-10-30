package jobs

import (
	"context"
	"time"
)

// LoopJob is the job a Loop runs as. The zero value records nothing and is never paused, which is
// what a unit test of the loop passes.
type LoopJob struct {
	key Key
	rec *recorder
}

// Beat is written at most once a minute, and at once when err turns nil or non-nil.
func (j LoopJob) Beat(ctx context.Context, err error) {
	j.rec.Beat(ctx, j.key, err)
}

func (j LoopJob) Paused() bool {
	return j.rec.Paused(j.key)
}

// Every is the admin's interval for the job, or def when there is none.
func (j LoopJob) Every(def time.Duration) time.Duration {
	return j.rec.EveryFor(j.key, def)
}
