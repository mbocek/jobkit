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
// ctx ends with its leadership. Periodic is the runner for a job the scheduler cycles.
type Runner interface {
	Run(ctx context.Context, job Handle)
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
	reg     *registry
	store   Store
	rec     *recorder
	leaders LeaderProvider
	log     *slog.Logger
	jobs    []scheduledJob
	running atomic.Bool
}

type scheduledJob struct {
	runner Runner
	def    Definition // Schedule and MaxSilence already replaced by the job's
}

func New(cfg Config) *Scheduler {
	leaders := cfg.Leaders
	if leaders == nil {
		leaders = singleLeader{}
	}
	log := cmp.Or(cfg.Log, slog.Default())
	return &Scheduler{
		reg:     newRegistry(cfg.Catalog),
		store:   cfg.Store,
		rec:     newRecorder(cfg.Store, cfg.Host, log),
		leaders: leaders,
		log:     log.With("component", "job_scheduler"),
	}
}

// Paused answers from memory, so it is cheap enough to ask on every request.
func (s *Scheduler) Paused(key Key) bool {
	return s.rec.Paused(key)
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
		def.Schedule = job.Schedule
	}
	switch def.Schedule.(type) {
	case Interval, Daily, Monthly, WorkingDays, PerTenant:
	default:
		panic(fmt.Sprintf("jobs: %q has a %T schedule; a schedule is one of the jobs schedule values", job.Key, def.Schedule))
	}
	if err := runnerFits(job.Runner, def.Schedule); err != nil {
		panic(fmt.Sprintf("jobs: %q %v", job.Key, err))
	}
	_, def.fixedSilence = job.Runner.(Polled)
	if job.MaxSilence > 0 {
		def.MaxSilence = job.MaxSilence
	}
	s.reg.markStarted(def)
	s.jobs = append(s.jobs, scheduledJob{runner: job.Runner, def: def})
}

func runnerFits(r Runner, schedule Schedule) error {
	switch r := r.(type) {
	case Periodic:
		return r.fits(schedule)
	case Polled:
		return r.fits(schedule)
	default:
		return nil
	}
}

// Run loads the pauses and schedule overrides before any job runs, so a paused job gets no cycle
// in after a restart, then runs every registered job until ctx ends and all of them have stopped.
func (s *Scheduler) Run(ctx context.Context) {
	s.running.Store(true)
	s.rec.loadSettingsAtStartup(ctx)
	var wg sync.WaitGroup
	wg.Go(func() { s.rec.runSettingsRefresh(ctx) })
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
	key := string(sj.def.Key)
	s.log.Info("job started", "job", key)
	sj.runner.Run(ctx, Handle{def: sj.def, rec: s.rec, log: s.log})
	s.log.Info("job stopped", "job", key)
}
