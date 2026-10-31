package jobs

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Periodic runs Do on the job's schedule: every interval, at each Daily or Monthly occurrence, or
// every Poll for a job that decides itself what is due.
type Periodic struct {
	Do func(ctx context.Context, cycle Cycle) Outcome
	// RunAtStart runs an interval job at once in every leadership term instead of a whole interval later.
	RunAtStart bool
	// Poll is a fixed loop period that an admin's interval does not move; the job decides itself what is due.
	Poll time.Duration
	// OnStart runs at the start of every leadership term, before the first cycle.
	OnStart func(ctx context.Context)
}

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

func (p Periodic) fits(schedule Schedule) error {
	if p.Do == nil {
		return errors.New("is Periodic without Do")
	}
	switch s := schedule.(type) {
	case Interval:
		if p.Poll < 0 || (p.Poll == 0 && s.Every <= 0) {
			return errors.New("has no positive interval")
		}
	case calendar:
		if p.RunAtStart || p.Poll > 0 {
			return errors.New("is a calendar job; RunAtStart and Poll are for interval jobs")
		}
	case WorkingDays, PerTenant:
		if p.Poll <= 0 {
			return fmt.Errorf("needs a Poll: it decides itself when a %T schedule is due", schedule)
		}
	}
	return nil
}

func (p Periodic) Run(ctx context.Context, job Handle) {
	if p.OnStart != nil {
		p.OnStart(ctx)
	}
	if cal, ok := job.def.Schedule.(calendar); ok {
		p.calendarLoop(ctx, job, cal)
		return
	}
	p.intervalLoop(ctx, job)
}

func (p Periodic) intervalLoop(ctx context.Context, job Handle) {
	if p.RunAtStart {
		p.cycleUnlessPaused(ctx, job)
	}
	since := time.Now()
	for {
		if !p.waitInterval(ctx, job, since) {
			return
		}
		since = time.Now()
		p.cycleUnlessPaused(ctx, job)
	}
}

func (p Periodic) cycleUnlessPaused(ctx context.Context, job Handle) {
	if job.Paused() {
		return
	}
	p.cycle(ctx, job, time.Time{})
}

func (p Periodic) waitInterval(ctx context.Context, job Handle, since time.Time) bool {
	if p.Poll > 0 {
		return waitUntil(ctx, since.Add(p.Poll))
	}
	return job.rec.waitForInterval(ctx, job.def.Key, intervalOf(job.def.Schedule), since)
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

func (p Periodic) calendarLoop(ctx context.Context, job Handle, def calendar) {
	key := job.def.Key
	lastFired := job.LastRun(ctx)
	for {
		job.Beat(ctx, nil)
		next := job.rec.calendarFor(key, def).next(time.Now(), lastFired)
		job.log.Info("scheduled next job run", "job", string(key), "next_run_at", next)
		fired, ok := job.rec.waitForCalendarRun(ctx, key, def, lastFired)
		if !ok {
			return
		}
		lastFired = fired
		if job.Paused() {
			job.log.Warn("job run skipped: the job is paused", "job", string(key), "occurrence", fired)
			continue
		}
		p.cycle(ctx, job, fired)
	}
}

func (p Periodic) cycle(ctx context.Context, job Handle, at time.Time) {
	started := time.Now()
	out := p.Do(ctx, Cycle{At: at, Schedule: job.Schedule()})
	job.Record(ctx, started, out)
}
