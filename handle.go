package jobs

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

// Handle is the job a Runner runs as, and everything a Runner needs from the scheduler. The zero
// value records nothing, is never paused and runs on no schedule, which is what a unit test of a
// runner passes.
type Handle struct {
	def      Definition // Schedule and MaxSilence already replaced by the job's
	rec      *recorder
	settings *settingsCache
	log      *slog.Logger
}

func (h Handle) Key() Key {
	return h.def.Key
}

// Schedule is the schedule in force: the admin's override, or the job's own.
func (h Handle) Schedule() Schedule {
	if h.settings == nil {
		return h.def.Schedule
	}
	return h.settings.scheduleFor(h.def.Key, h.def.Schedule)
}

// Paused answers from memory, so it is cheap enough to ask every cycle.
func (h Handle) Paused() bool {
	return h.settings != nil && h.settings.paused(h.def.Key)
}

// Changed is closed by the next pause, resume or schedule change of any job; ask again after it
// fires. Nil, which never fires, for the zero Handle.
func (h Handle) Changed() <-chan struct{} {
	if h.settings == nil {
		return nil
	}
	return h.settings.changes()
}

// Beat is written at most once a minute, and at once when err turns nil or non-nil.
func (h Handle) Beat(ctx context.Context, err error) {
	if h.rec == nil {
		return
	}
	h.rec.beat(ctx, h.def.Key, err)
}

// Record writes what one cycle that began at started left behind: a heartbeat for a KindPoller job
// or a cycle that returned ErrNothingDue, a run otherwise. A nil items records no count.
func (h Handle) Record(ctx context.Context, started time.Time, items *int, err error) {
	if h.rec == nil {
		return
	}
	nothingDue := errors.Is(err, ErrNothingDue)
	if nothingDue {
		err = nil
	}
	if h.def.Kind == KindPoller || nothingDue {
		h.rec.beat(ctx, h.def.Key, err)
		return
	}
	h.rec.run(ctx, h.def.Key, started, items, err)
}

// LastRun is when the job last finished a run other than an interrupted one, on any replica; zero
// when it never did.
func (h Handle) LastRun(ctx context.Context) (time.Time, error) {
	if h.rec == nil {
		return time.Time{}, nil
	}
	return h.rec.store.LastRunAt(ctx, h.def.Key)
}

// Log carries the job's key on every line.
func (h Handle) Log() *slog.Logger {
	if h.log == nil {
		return slog.New(slog.DiscardHandler)
	}
	return h.log
}
