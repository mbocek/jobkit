package jobs

import (
	"context"
	"log/slog"
	"time"
)

// Handle is the job a Runner runs as. The zero value records nothing and is never paused, which is
// what a unit test of a runner passes.
type Handle struct {
	def Definition // Schedule and MaxSilence already replaced by the job's
	rec *recorder
	log *slog.Logger
}

// Beat is written at most once a minute, and at once when err turns nil or non-nil.
func (h Handle) Beat(ctx context.Context, err error) {
	h.rec.Beat(ctx, h.def.Key, err)
}

func (h Handle) Paused() bool {
	return h.rec.Paused(h.def.Key)
}

// Schedule is the admin's override, or the job's own schedule; nil for the zero Handle.
func (h Handle) Schedule() Schedule {
	return h.rec.scheduleFor(h.def.Key, h.def.Schedule)
}

// Every is the interval in force, or def for a job that is not on an interval.
func (h Handle) Every(def time.Duration) time.Duration {
	if every := intervalOf(h.Schedule()); every > 0 {
		return every
	}
	return def
}

// Record writes what one cycle that began at started left behind: a heartbeat for a KindPoller job
// or a skipped cycle, a run otherwise.
func (h Handle) Record(ctx context.Context, started time.Time, out Outcome) {
	key := h.def.Key
	switch {
	case h.def.Kind == KindPoller:
		h.rec.Beat(ctx, key, out.Err)
	case out.Skipped && out.Err == nil:
		h.rec.Beat(ctx, key, nil)
	case out.Items != nil:
		h.rec.recordRunItems(ctx, key, started, *out.Items, out.Err)
	default:
		h.rec.recordRun(ctx, key, started, out.Err)
	}
}

// Changed is closed by the next change of any job's pause or schedule, on this replica at once and
// from another within the settings refresh; ask Paused and Schedule again after it fires.
func (h Handle) Changed() <-chan struct{} {
	return h.rec.changes()
}

// LastRun is when the job last finished a run other than an interrupted one; zero when it never did
// or the store could not say.
func (h Handle) LastRun(ctx context.Context) time.Time {
	return h.rec.lastRunAt(ctx, h.def.Key)
}
