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

type Job struct {
	Key Key
	// at is the calendar occurrence the run is for; zero for an interval job.
	Run func(ctx context.Context, at time.Time) Outcome
	// RunAtStart runs an interval job at once in every leadership term instead of a whole interval later.
	RunAtStart bool
	// Poll is a fixed loop period that an admin's interval does not move; the job decides itself what is due.
	Poll       time.Duration
	OnStart    func(ctx context.Context)
	Schedule   *Schedule     // nil keeps the catalog's schedule
	MaxSilence time.Duration // zero keeps the catalog's silence budget
}

type Scheduler struct {
	reg     *Registry
	rec     *Recorder
	leaders LeaderProvider
	log     *slog.Logger
	jobs    []scheduledJob
}

type scheduledJob struct {
	job Job
	def Definition // Schedule and MaxSilence already replaced by the job's
}

func NewScheduler(reg *Registry, rec *Recorder, leaders LeaderProvider, log *slog.Logger) *Scheduler {
	log = log.With("component", "job_scheduler")
	return &Scheduler{reg: reg, rec: rec, leaders: leaders, log: log}
}

func (s *Scheduler) Register(job Job) {
	def, ok := s.reg.DefinitionOf(job.Key)
	if !ok {
		panic(fmt.Sprintf("jobs: %q is not in the catalog", job.Key))
	}
	if job.Run == nil {
		panic(fmt.Sprintf("jobs: %q has no Run", job.Key))
	}
	if job.MaxSilence < 0 {
		panic(fmt.Sprintf("jobs: %q has a negative MaxSilence", job.Key))
	}
	if job.Schedule != nil {
		def.Schedule = *job.Schedule
	}
	switch def.Schedule.Type {
	case ScheduleInterval:
		if job.Poll < 0 || (job.Poll == 0 && def.Schedule.EverySeconds <= 0) {
			panic(fmt.Sprintf("jobs: %q has no positive interval", job.Key))
		}
	case ScheduleDaily, ScheduleMonthly:
		if job.RunAtStart || job.Poll > 0 {
			panic(fmt.Sprintf("jobs: %q is a calendar job; RunAtStart and Poll are for interval jobs", job.Key))
		}
	case ScheduleWorkingDays, SchedulePerTenant:
		if job.Poll <= 0 {
			panic(fmt.Sprintf("jobs: %q needs a Poll: it decides itself when a %s schedule is due", job.Key, def.Schedule.Type))
		}
	default:
		panic(fmt.Sprintf("jobs: %q keeps its own loop: %s schedules are not supported", job.Key, def.Schedule.Type))
	}
	if job.MaxSilence > 0 {
		def.MaxSilence = job.MaxSilence
	}
	if job.Schedule != nil || job.MaxSilence > 0 {
		s.reg.MarkStartedWith(job.Key, def.Schedule, def.MaxSilence)
	} else {
		s.reg.MarkStarted(job.Key)
	}
	s.jobs = append(s.jobs, scheduledJob{job: job, def: def})
}

func (s *Scheduler) Start(ctx context.Context, spawn func(func())) {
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
	switch sj.def.Schedule.Type {
	case ScheduleDaily, ScheduleMonthly:
		s.calendarLoop(ctx, sj)
	default:
		s.intervalLoop(ctx, sj)
	}
	s.log.Info("job stopped", "job", string(key))
}

func (s *Scheduler) intervalLoop(ctx context.Context, sj scheduledJob) {
	c := s.rec.clockOrSystem()
	if sj.job.RunAtStart {
		s.cycleUnlessPaused(ctx, sj)
	}
	since := c.Now()
	for {
		if !s.waitInterval(ctx, sj, c, since) {
			return
		}
		since = c.Now()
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

func (s *Scheduler) waitInterval(ctx context.Context, sj scheduledJob, c Clock, since time.Time) bool {
	key := sj.job.Key
	if sj.job.Poll > 0 {
		return waitUntil(ctx, c, since.Add(sj.job.Poll))
	}
	return s.rec.WaitForInterval(ctx, key, time.Duration(sj.def.Schedule.EverySeconds)*time.Second, since)
}

func waitUntil(ctx context.Context, c Clock, due time.Time) bool {
	for {
		wait := due.Sub(c.Now())
		if wait <= 0 {
			return true
		}
		if !sleep(ctx, c, min(wait, settingsWakeEvery)) {
			return false
		}
	}
}

func (s *Scheduler) calendarLoop(ctx context.Context, sj scheduledJob) {
	key := sj.job.Key
	c := s.rec.clockOrSystem()
	lastFired := s.rec.LastRunAt(ctx, key)
	for {
		s.rec.Beat(ctx, key, nil)
		next := NextCalendarRun(s.rec.ScheduleFor(key, sj.def.Schedule), c.Now(), lastFired)
		s.log.Info("scheduled next job run", "job", string(key), "next_run_at", next)
		fired, ok := s.rec.WaitForCalendarRun(ctx, key, sj.def.Schedule, lastFired)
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
	started := s.rec.clockOrSystem().Now()
	out := sj.job.Run(ctx, at)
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
		s.rec.RecordRunItems(ctx, key, started, *out.Items, out.Err)
	default:
		s.rec.RecordRun(ctx, key, started, out.Err)
	}
}
