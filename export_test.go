package jobs

import (
	"context"
	"log/slog"
	"time"
)

// The black-box tests in jobs_test reach the scheduler's own machinery through these.

type (
	Recorder      = recorder
	Clock         = clock
	Registry      = registry
	RegisteredJob = registeredJob
	SingleLeader  = singleLeader
)

var NextCalendarRun = nextCalendarRun

func (r *Recorder) WaitForInterval(ctx context.Context, key Key, def time.Duration, since time.Time) bool {
	return r.waitForInterval(ctx, key, def, since)
}

func (r *Recorder) WaitForCalendarRun(ctx context.Context, key Key, def Schedule, lastFired time.Time) (time.Time, bool) {
	return r.waitForCalendarRun(ctx, key, def, lastFired)
}

func (r *Recorder) LastRunAt(ctx context.Context, key Key) time.Time {
	return r.lastRunAt(ctx, key)
}

func (r *Recorder) RefreshSettings(ctx context.Context) error {
	return r.refreshSettings(ctx)
}

func (r *Recorder) RecordRun(ctx context.Context, key Key, startedAt time.Time, err error) {
	r.recordRun(ctx, key, startedAt, err)
}

func (r *Recorder) RecordRunItems(ctx context.Context, key Key, startedAt time.Time, items int, err error) {
	r.recordRunItems(ctx, key, startedAt, items, err)
}

var HealthOf = healthOf

var (
	ValidateSchedule     = validateSchedule
	NormalizePauseReason = normalizePauseReason
	MaxPauseReasonLen    = maxPauseReasonLen
)

func SystemClock() Clock { return wallClock{} }

type Option func(*Recorder)

func WithClock(c Clock) Option {
	return func(r *Recorder) { r.clock = c }
}

func NewRecorder(store Store, host string, log *slog.Logger, opts ...Option) *Recorder {
	r := newRecorder(store, host, log, wallClock{})
	for _, opt := range opts {
		opt(r)
	}
	return r
}

func NewRegistry(defs []Definition) *Registry {
	return newRegistry(defs)
}

// NewScheduler assembles a scheduler around parts a test keeps its hands on.
func NewScheduler(reg *Registry, rec *Recorder, leaders LeaderProvider, log *slog.Logger) *Scheduler {
	var store Store
	if rec != nil {
		store = rec.store
	}
	return &Scheduler{reg: reg, store: store, rec: rec, leaders: leaders, log: log.With("component", "job_scheduler")}
}

func NewWithClock(cfg Config, c Clock) *Scheduler {
	return newScheduler(cfg, c)
}

func (r *Registry) MarkStarted(key Key) {
	def, _ := r.definitionOf(key)
	r.markStarted(def)
}

func (r *Registry) MarkStartedWith(key Key, s Schedule, maxSilence time.Duration) {
	def, _ := r.definitionOf(key)
	def.Schedule = s
	def.MaxSilence = maxSilence
	r.markStarted(def)
}

func (r *Recorder) LoadSettingsAtStartup(ctx context.Context) {
	r.loadSettingsAtStartup(ctx)
}

func (r *Registry) Jobs() []RegisteredJob {
	return r.jobs()
}

func (r *Registry) DefinitionOf(key Key) (Definition, bool) {
	return r.definitionOf(key)
}

func (r *Recorder) SetPaused(key Key, paused bool) {
	r.setPaused(key, paused)
}

func (r *Recorder) SetSchedule(key Key, s *Schedule) {
	r.setSchedule(key, s)
}

func (r *Recorder) ScheduleFor(key Key, def Schedule) Schedule {
	return r.scheduleFor(key, def)
}

func (s *Scheduler) Recorder() *Recorder {
	return s.rec
}
