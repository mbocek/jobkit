package jobkit

import (
	"context"
	"log/slog"
	"time"
)

// The black-box tests in jobs_test reach the scheduler's own machinery through these.

type (
	Recorder      = recorder
	SettingsCache = settingsCache
	Registry      = registry
	RegisteredJob = registeredJob
	SingleLeader  = singleLeader
)

var (
	NextOccurrence       = nextOccurrence
	WaitForInterval      = waitForInterval
	WaitForOccurrence    = waitForOccurrence
	HealthOf             = healthOf
	ValidateSchedule     = validateSchedule
	NormalizePauseReason = normalizePauseReason
	MaxPauseReasonLen    = maxPauseReasonLen
	MaxSilenceFor        = maxSilenceFor
)

func NewRecorder(store Store, host string, log *slog.Logger) *Recorder {
	return newRecorder(store, host, log, nil, 0)
}

func (r *Recorder) Beat(ctx context.Context, key Key, err error) {
	r.beat(ctx, key, err)
}

func (r *Recorder) RecordRun(ctx context.Context, key Key, startedAt time.Time, err error) {
	r.run(ctx, key, startedAt, nil, err)
}

func (r *Recorder) RecordRunItems(ctx context.Context, key Key, startedAt time.Time, items int, err error) {
	r.run(ctx, key, startedAt, &items, err)
}

func NewSettingsCache(store Store, log *slog.Logger) *SettingsCache {
	return newSettingsCache(store, log)
}

func (c *SettingsCache) Paused(key Key) bool                        { return c.paused(key) }
func (c *SettingsCache) SetPaused(key Key, paused bool)             { c.setPaused(key, paused) }
func (c *SettingsCache) SetSchedule(key Key, change ScheduleChange) { c.setSchedule(key, change) }
func (c *SettingsCache) ResetSchedule(key Key)                      { c.resetSchedule(key) }
func (c *SettingsCache) ScheduleFor(def Definition) Schedule        { return c.scheduleFor(def) }
func (c *SettingsCache) Refresh(ctx context.Context) error          { return c.refresh(ctx) }
func (c *SettingsCache) LoadAtStartup(ctx context.Context)          { c.loadAtStartup(ctx) }

type RunnerFunc func(ctx context.Context, job Handle)

func (f RunnerFunc) Run(ctx context.Context, job Handle) { f(ctx, job) }

func (h Handle) Record(ctx context.Context, started time.Time, items *int, err error) {
	h.record(ctx, started, items, err)
}

func (h Handle) LastRun(ctx context.Context) (time.Time, error) { return h.lastRun(ctx) }

// NewHandle binds def to parts a test keeps its hands on; a nil part behaves as in the zero Handle.
func NewHandle(def Definition, rec *Recorder, settings *SettingsCache) Handle {
	return Handle{def: def, rec: rec, settings: settings, log: slog.New(slog.DiscardHandler)}
}

func NewRegistry(defs []Definition) *Registry {
	return newRegistry(defs)
}

// NewScheduler assembles a scheduler around a registry a test keeps its hands on.
func NewScheduler(reg *Registry, store Store, leaders LeaderProvider, log *slog.Logger) *Scheduler {
	return &Scheduler{
		reg:      reg,
		store:    store,
		rec:      newRecorder(store, "test", log, nil, 0),
		settings: newSettingsCache(store, log),
		leaders:  leaders,
		log:      log.With("component", "job_scheduler"),
	}
}

func (s *Scheduler) Recorder() *Recorder      { return s.rec }
func (s *Scheduler) Settings() *SettingsCache { return s.settings }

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

func (r *Registry) Jobs() []RegisteredJob {
	return r.jobs()
}

func (r *Registry) DefinitionOf(key Key) (Definition, bool) {
	return r.definitionOf(key)
}
