package jobs

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

type Job struct {
	Key        Key
	Runner     Runner
	Schedule   Schedule      // nil keeps the catalog's schedule
	MaxSilence time.Duration // zero keeps the catalog's silence budget
}

// Runner runs a job for as long as ctx lives, and stops soon after it ends: a leader-elected job's
// ctx ends with its leadership. Periodic and Polled are the runners for a job the scheduler cycles.
type Runner interface {
	Run(ctx context.Context, job Handle)
}

// ScheduleValidator is a Runner that refuses a schedule it cannot run; Register panics on the error.
type ScheduleValidator interface {
	ValidateSchedule(Schedule) error
}

// FixedSilence is a Runner that beats on its own clock, so its silence budget does not stretch
// with an interval an admin lengthens.
type FixedSilence interface {
	FixedSilence() bool
}

type RunnerFunc func(ctx context.Context, job Handle)

func (f RunnerFunc) Run(ctx context.Context, job Handle) { f(ctx, job) }

type Config struct {
	Catalog []Definition
	Store   Store
	Leaders LeaderProvider // nil runs every leader-elected job in this process
	Host    string
	Log     *slog.Logger // nil logs through slog.Default
}

type Scheduler struct {
	reg      *registry
	store    Store
	rec      *recorder
	settings *settingsCache
	leaders  LeaderProvider
	log      *slog.Logger
	jobs     []scheduledJob
	running  atomic.Bool
}

type scheduledJob struct {
	runner Runner
	def    Definition // Schedule and MaxSilence already replaced by the job's
}

// New panics on a catalog entry that is Editable on a schedule an admin cannot change: that is a
// wiring bug caught at startup.
func New(cfg Config) *Scheduler {
	for _, def := range cfg.Catalog {
		if def.Editable && !editable(def.Schedule) {
			panic(fmt.Sprintf("jobs: %q is Editable, but a %T schedule cannot be edited", def.Key, def.Schedule))
		}
	}
	leaders := cfg.Leaders
	if leaders == nil {
		leaders = singleLeader{}
	}
	log := cmp.Or(cfg.Log, slog.Default())
	return &Scheduler{
		reg:      newRegistry(cfg.Catalog),
		store:    cfg.Store,
		rec:      newRecorder(cfg.Store, cfg.Host, log),
		settings: newSettingsCache(cfg.Store, log),
		leaders:  leaders,
		log:      log.With("component", "job_scheduler"),
	}
}

// Paused answers from memory, so it is cheap enough to ask on every request.
func (s *Scheduler) Paused(key Key) bool {
	return s.settings.paused(key)
}

// Register panics on a job the catalog does not know, on fields that contradict its schedule and
// once Run has started: that is a wiring bug caught at startup.
func (s *Scheduler) Register(job Job) {
	if s.running.Load() {
		panic(fmt.Sprintf("jobs: %q registered after Run started", job.Key))
	}
	def, ok := s.reg.definitionOf(job.Key)
	if !ok {
		panic(fmt.Sprintf("jobs: %q is not in the catalog", job.Key))
	}
	if job.Runner == nil {
		panic(fmt.Sprintf("jobs: %q has no Runner", job.Key))
	}
	if job.MaxSilence < 0 {
		panic(fmt.Sprintf("jobs: %q has a negative MaxSilence", job.Key))
	}
	if job.Schedule != nil {
		if def.Editable && !sameType(job.Schedule, def.Schedule) {
			panic(fmt.Sprintf("jobs: %q is Editable as %T, but registers a %T schedule an admin's override would not apply to", job.Key, def.Schedule, job.Schedule))
		}
		def.Schedule = job.Schedule
	}
	if def.Schedule == nil {
		panic(fmt.Sprintf("jobs: %q has no schedule", job.Key))
	}
	if v, ok := job.Runner.(ScheduleValidator); ok {
		if err := v.ValidateSchedule(def.Schedule); err != nil {
			panic(fmt.Sprintf("jobs: %q: %v", job.Key, err))
		}
	}
	if f, ok := job.Runner.(FixedSilence); ok {
		def.fixedSilence = f.FixedSilence()
	}
	if job.MaxSilence > 0 {
		def.MaxSilence = job.MaxSilence
	}
	s.reg.markStarted(def)
	s.jobs = append(s.jobs, scheduledJob{runner: job.Runner, def: def})
}

// Run loads the pauses and schedule overrides before any job runs, so a paused job gets no cycle
// in after a restart, then runs every registered job until ctx ends and all of them have stopped.
func (s *Scheduler) Run(ctx context.Context) {
	s.running.Store(true)
	s.settings.loadAtStartup(ctx)
	var wg sync.WaitGroup
	wg.Go(func() { s.settings.runRefresh(ctx) })
	for _, sj := range s.jobs {
		wg.Go(func() { s.run(ctx, sj) })
	}
	wg.Wait()
}

func (s *Scheduler) run(ctx context.Context, sj scheduledJob) {
	if sj.def.LeaderElected {
		s.leaders.Run(ctx, sj.def.Key, func(lctx context.Context) { s.runTerm(lctx, sj) })
		return
	}
	s.runTerm(ctx, sj)
}

func (s *Scheduler) runTerm(ctx context.Context, sj scheduledJob) {
	log := s.log.With("job", string(sj.def.Key))
	log.Info("job started")
	sj.runner.Run(ctx, Handle{def: sj.def, rec: s.rec, settings: s.settings, log: log})
	log.Info("job stopped")
}
