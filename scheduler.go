package jobs

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

type Outcome struct {
	Err   error
	Items *int // nil records a run without a count
	// Skipped means a KindRun job found nothing due; it is recorded as a heartbeat unless Err is set.
	Skipped bool
}

// Cycle is what one run is for.
type Cycle struct {
	At       time.Time // the calendar occurrence; zero for an interval or polled job
	Schedule Schedule  // in force for this cycle: the admin's override, or the job's own
}

type Job struct {
	Key Key
	Run func(ctx context.Context, cycle Cycle) Outcome
	// Loop replaces Run for a job that keeps its own loop; it beats and checks its pause through job.
	Loop func(ctx context.Context, job LoopJob)
	// RunAtStart runs an interval job at once in every leadership term instead of a whole interval later.
	RunAtStart bool
	// Poll is a fixed loop period that an admin's interval does not move; the job decides itself what is due.
	Poll       time.Duration
	OnStart    func(ctx context.Context)
	Schedule   Schedule      // nil keeps the catalog's schedule
	MaxSilence time.Duration // zero keeps the catalog's silence budget
}

type Config struct {
	Catalog []Definition
	Store   Store
	Leaders LeaderProvider // nil runs every leader-elected job in this process
	Host    string
	Log     *slog.Logger
}

type Scheduler struct {
	reg     *registry
	store   Store
	rec     *recorder
	leaders LeaderProvider
	log     *slog.Logger
	jobs    []scheduledJob
}

type scheduledJob struct {
	job Job
	def Definition // Schedule and MaxSilence already replaced by the job's
}

func New(cfg Config) *Scheduler {
	leaders := cfg.Leaders
	if leaders == nil {
		leaders = singleLeader{}
	}
	return &Scheduler{
		reg:     newRegistry(cfg.Catalog),
		store:   cfg.Store,
		rec:     newRecorder(cfg.Store, cfg.Host, cfg.Log),
		leaders: leaders,
		log:     cfg.Log.With("component", "job_scheduler"),
	}
}

// Paused answers from memory, so it is cheap enough to ask on every request.
func (s *Scheduler) Paused(key Key) bool {
	return s.rec.Paused(key)
}

// Register panics on a job the catalog does not know or whose fields contradict its schedule:
// that is a wiring bug caught at startup.
func (s *Scheduler) Register(job Job) {
	def, ok := s.reg.definitionOf(job.Key)
	if !ok {
		panic(fmt.Sprintf("jobs: %q is not in the catalog", job.Key))
	}
	if (job.Run == nil) == (job.Loop == nil) {
		panic(fmt.Sprintf("jobs: %q needs exactly one of Run and Loop", job.Key))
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
	if job.Run != nil {
		validateRunJob(job, def.Schedule)
	}
	if job.MaxSilence > 0 {
		def.MaxSilence = job.MaxSilence
	}
	s.reg.markStarted(def)
	s.jobs = append(s.jobs, scheduledJob{job: job, def: def})
}

func validateRunJob(job Job, schedule Schedule) {
	switch s := schedule.(type) {
	case Interval:
		if job.Poll < 0 || (job.Poll == 0 && s.Every <= 0) {
			panic(fmt.Sprintf("jobs: %q has no positive interval", job.Key))
		}
	case calendar:
		if job.RunAtStart || job.Poll > 0 {
			panic(fmt.Sprintf("jobs: %q is a calendar job; RunAtStart and Poll are for interval jobs", job.Key))
		}
	case WorkingDays, PerTenant:
		if job.Poll <= 0 {
			panic(fmt.Sprintf("jobs: %q needs a Poll: it decides itself when a %T schedule is due", job.Key, schedule))
		}
	}
}

// Start loads the pauses and schedule overrides before any job runs, so a paused job gets no cycle
// in after a restart, then hands spawn their refresh and every registered job.
func (s *Scheduler) Start(ctx context.Context, spawn func(func())) {
	s.rec.loadSettingsAtStartup(ctx)
	spawn(func() { s.rec.runSettingsRefresh(ctx) })
	for _, sj := range s.jobs {
		spawn(func() { s.run(ctx, sj) })
	}
}

func (s *Scheduler) run(ctx context.Context, sj scheduledJob) {
	key := sj.job.Key
	if sj.def.LeaderElected {
		s.leaders.Run(ctx, key, func(lctx context.Context) { s.loop(lctx, sj) })
		return
	}
	s.loop(ctx, sj)
}

func (s *Scheduler) loop(ctx context.Context, sj scheduledJob) {
	key := sj.job.Key
	s.log.Info("job started", "job", string(key))
	if sj.job.OnStart != nil {
		sj.job.OnStart(ctx)
	}
	cal, isCalendar := sj.def.Schedule.(calendar)
	switch {
	case sj.job.Loop != nil:
		sj.job.Loop(ctx, LoopJob{key: key, rec: s.rec})
	case isCalendar:
		s.calendarLoop(ctx, sj, cal)
	default:
		s.intervalLoop(ctx, sj)
	}
	s.log.Info("job stopped", "job", string(key))
}

func (s *Scheduler) intervalLoop(ctx context.Context, sj scheduledJob) {
	if sj.job.RunAtStart {
		s.cycleUnlessPaused(ctx, sj)
	}
	since := time.Now()
	for {
		if !s.waitInterval(ctx, sj, since) {
			return
		}
		since = time.Now()
		s.cycleUnlessPaused(ctx, sj)
	}
}

func (s *Scheduler) cycleUnlessPaused(ctx context.Context, sj scheduledJob) {
	key := sj.job.Key
	if s.rec.Paused(key) {
		return
	}
	s.runCycle(ctx, sj, time.Time{})
}

func (s *Scheduler) waitInterval(ctx context.Context, sj scheduledJob, since time.Time) bool {
	key := sj.job.Key
	if sj.job.Poll > 0 {
		return waitUntil(ctx, since.Add(sj.job.Poll))
	}
	return s.rec.waitForInterval(ctx, key, intervalOf(sj.def.Schedule), since)
}

func waitUntil(ctx context.Context, due time.Time) bool {
	for {
		wait := time.Until(due)
		if wait <= 0 {
			return true
		}
		if !sleep(ctx, min(wait, settingsWakeEvery)) {
			return false
		}
	}
}

func (s *Scheduler) calendarLoop(ctx context.Context, sj scheduledJob, def calendar) {
	key := sj.job.Key
	lastFired := s.rec.lastRunAt(ctx, key)
	for {
		s.rec.Beat(ctx, key, nil)
		next := s.rec.calendarFor(key, def).next(time.Now(), lastFired)
		s.log.Info("scheduled next job run", "job", string(key), "next_run_at", next)
		fired, ok := s.rec.waitForCalendarRun(ctx, key, def, lastFired)
		if !ok {
			return
		}
		lastFired = fired
		if s.rec.Paused(key) {
			s.log.Warn("job run skipped: the job is paused", "job", string(key), "occurrence", fired)
			continue
		}
		s.runCycle(ctx, sj, fired)
	}
}

func (s *Scheduler) runCycle(ctx context.Context, sj scheduledJob, at time.Time) {
	started := time.Now()
	out := sj.job.Run(ctx, Cycle{At: at, Schedule: s.rec.scheduleFor(sj.job.Key, sj.def.Schedule)})
	s.record(ctx, sj, started, out)
}

func (s *Scheduler) record(ctx context.Context, sj scheduledJob, started time.Time, out Outcome) {
	key := sj.job.Key
	switch {
	case sj.def.Kind == KindPoller:
		s.rec.Beat(ctx, key, out.Err)
	case out.Skipped && out.Err == nil:
		s.rec.Beat(ctx, key, nil)
	case out.Items != nil:
		s.rec.recordRunItems(ctx, key, started, *out.Items, out.Err)
	default:
		s.rec.recordRun(ctx, key, started, out.Err)
	}
}
