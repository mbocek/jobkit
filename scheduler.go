package jobkit

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Job is a runner for one entry of the catalog, which alone defines the job.
type Job struct {
	Key    Key
	Runner Runner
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

type Config struct {
	Catalog []Definition
	Store   Store
	Leaders LeaderProvider // nil runs every leader-elected job in this process
	Host    string
	Log     *slog.Logger // nil logs through slog.Default
	// OnRun hears every run this process records, whether or not the store took it; nil hears
	// nothing. It must not block.
	OnRun func(Run)
	// RunRetention is how long a job's runs are kept; zero keeps them 90 days.
	RunRetention time.Duration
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
	started  atomic.Pointer[time.Time]
}

type scheduledJob struct {
	runner Runner
	def    Definition
}

// New panics without a Store and on a catalog entry its own fields contradict: that is a wiring
// bug caught at startup.
func New(cfg Config) *Scheduler {
	if cfg.Store == nil {
		panic("jobkit: Config has no Store")
	}
	if err := validateCatalog(cfg.Catalog); err != nil {
		panic("jobkit: " + err.Error())
	}
	leaders := cfg.Leaders
	if leaders == nil {
		leaders = singleLeader{}
	}
	log := cmp.Or(cfg.Log, slog.Default())
	return &Scheduler{
		reg:      newRegistry(cfg.Catalog),
		store:    cfg.Store,
		rec:      newRecorder(cfg.Store, cfg.Host, log, cfg.OnRun, cfg.RunRetention),
		settings: newSettingsCache(cfg.Store, log),
		leaders:  leaders,
		log:      log.With("component", "job_scheduler"),
	}
}

// Paused answers from memory, so it is cheap enough to ask on every request.
func (s *Scheduler) Paused(key Key) bool {
	return s.settings.paused(key)
}

// Register panics on a job the catalog does not know or that is registered already, on fields
// that contradict its schedule and once Run has started: that is a wiring bug caught at startup.
func (s *Scheduler) Register(job Job) {
	if s.running.Load() {
		panic(fmt.Sprintf("jobkit: %q registered after Run started", job.Key))
	}
	def, ok := s.reg.definitionOf(job.Key)
	if !ok {
		panic(fmt.Sprintf("jobkit: %q is not in the catalog", job.Key))
	}
	if job.Runner == nil {
		panic(fmt.Sprintf("jobkit: %q has no Runner", job.Key))
	}
	if s.registered(job.Key) {
		panic(fmt.Sprintf("jobkit: %q registered twice", job.Key))
	}
	if v, ok := job.Runner.(ScheduleValidator); ok {
		if err := v.ValidateSchedule(def.Schedule); err != nil {
			panic(fmt.Sprintf("jobkit: %q: %v", job.Key, err))
		}
	}
	if f, ok := job.Runner.(FixedSilence); ok {
		def.fixedSilence = f.FixedSilence()
	}
	s.reg.markStarted(def)
	s.jobs = append(s.jobs, scheduledJob{runner: job.Runner, def: def})
}

func (s *Scheduler) registered(key Key) bool {
	return slices.ContainsFunc(s.jobs, func(sj scheduledJob) bool { return sj.def.Key == key })
}

// Run loads the pauses and schedule overrides before any job runs, so a paused job gets no cycle
// in after a restart, then runs every registered job until ctx ends and all of them have stopped.
// A second Run panics: it would start every job a second time in this process.
func (s *Scheduler) Run(ctx context.Context) {
	if !s.running.CompareAndSwap(false, true) {
		panic("jobkit: Run called twice")
	}
	started := time.Now()
	s.started.Store(&started)
	s.settings.loadAtStartup(ctx)
	if ctx.Err() != nil {
		return
	}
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

const (
	firstPanicRestart = 30 * time.Second
	maxPanicRestart   = 10 * time.Minute
)

// runTerm keeps a runner's panic inside the job, instead of taking the HTTP server down with it,
// and restarts the runner after a pause that doubles with every panic. A leader-elected job keeps
// its lease meanwhile: one bug fails on every replica alike, so handing it over gains nothing.
func (s *Scheduler) runTerm(ctx context.Context, sj scheduledJob) {
	log := s.log.With("job", string(sj.def.Key))
	log.Info("job started")
	defer log.Info("job stopped")
	restartIn := firstPanicRestart
	for s.runRecovered(ctx, sj, log) {
		log.Error("job panicked; restarting it", "restart_in", restartIn)
		if !sleepUnlessChanged(ctx, restartIn, nil) {
			return
		}
		restartIn = min(2*restartIn, maxPanicRestart)
	}
}

func (s *Scheduler) runRecovered(ctx context.Context, sj scheduledJob, log *slog.Logger) (panicked bool) {
	defer func() {
		if r := recover(); r != nil {
			log.Error("job panicked", "panic", r, "stack", string(debug.Stack()))
			panicked = true
		}
	}()
	sj.runner.Run(ctx, Handle{def: sj.def, rec: s.rec, settings: s.settings, log: log})
	return false
}
