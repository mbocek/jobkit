package jobs

import (
	"context"
	"errors"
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

// Every is the interval in force; zero for a job that is not on an interval and for the zero Handle.
func (h Handle) Every() time.Duration {
	return intervalOf(h.schedule())
}

// schedule is the admin's override, or the job's own schedule; nil for the zero Handle.
func (h Handle) schedule() Schedule {
	return h.rec.scheduleFor(h.def.Key, h.def.Schedule)
}

// record writes what one cycle that began at started left behind: a heartbeat for a KindPoller job
// or a cycle that found nothing due, a run otherwise.
func (h Handle) record(ctx context.Context, started time.Time, items *int, err error) {
	key := h.def.Key
	nothingDue := errors.Is(err, ErrNothingDue)
	if nothingDue {
		err = nil
	}
	switch {
	case h.def.Kind == KindPoller || nothingDue:
		h.rec.Beat(ctx, key, err)
	case items != nil:
		h.rec.recordRunItems(ctx, key, started, *items, err)
	default:
		h.rec.recordRun(ctx, key, started, err)
	}
}

// lastRun is when the job last finished a run other than an interrupted one; zero when it never did
// or the store could not say.
func (h Handle) lastRun(ctx context.Context) time.Time {
	return h.rec.lastRunAt(ctx, h.def.Key)
}
