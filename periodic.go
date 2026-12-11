package jobkit

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"time"
)

// ErrNothingDue, returned from Do, records the cycle as a heartbeat: the job looked and found
// nothing to do, which is neither a run nor a failure.
var ErrNothingDue = errors.New("jobkit: nothing was due")

// Periodic runs Do on the job's schedule: every interval, or at each occurrence of a Calendar.
type Periodic struct {
	Do func(ctx context.Context, cycle Cycle) error
	// RunAtStart runs an interval job at once in every leadership term instead of a whole interval later.
	RunAtStart bool
}

// Polled runs Do every Every, a period an admin's schedule does not move: Do reads the schedule in
// force from the cycle and decides itself what is due.
type Polled struct {
	Every      time.Duration
	Do         func(ctx context.Context, cycle Cycle) error
	RunAtStart bool
}

// Cycle is what one run is for.
type Cycle struct {
	At       time.Time // the calendar occurrence; zero for an interval or polled job
	Schedule Schedule  // in force for this cycle: the admin's override, or the job's own
	First    bool      // the first cycle of this leadership term
	count    *cycleCount
}

type cycleCount struct {
	items *int
}

// Count records how many items the run handled; a run that never counts shows no count.
func (c Cycle) Count(n int) {
	if c.count != nil {
		c.count.items = &n
	}
}

func (p Periodic) ValidateSchedule(schedule Schedule) error {
	if p.Do == nil {
		return errors.New("Periodic has no Do")
	}
	switch s := schedule.(type) {
	case Interval:
		if s.Every <= 0 {
			return errors.New("Periodic needs a positive interval")
		}
	case Calendar:
		if p.RunAtStart {
			return errors.New("RunAtStart is for interval jobs, not a calendar")
		}
	default:
		return fmt.Errorf("a %T schedule needs Polled: the job decides itself when it is due", schedule)
	}
	return nil
}

func (p Polled) ValidateSchedule(schedule Schedule) error {
	if p.Do == nil {
		return errors.New("Polled has no Do")
	}
	if p.Every <= 0 {
		return errors.New("Polled needs a positive Every")
	}
	if _, ok := schedule.(Calendar); ok {
		return errors.New("a calendar job fires at its occurrence, not on a poll")
	}
	return nil
}

func (Polled) FixedSilence() bool { return true }

func (p Periodic) Run(ctx context.Context, job Handle) {
	c := &cycler{do: p.Do, job: job, first: true}
	if _, ok := job.Schedule().(Calendar); ok {
		c.calendarLoop(ctx)
		return
	}
	c.intervalLoop(ctx, p.RunAtStart, func(since time.Time) bool {
		return waitForInterval(ctx, job, since)
	})
}

func (p Polled) Run(ctx context.Context, job Handle) {
	c := &cycler{do: p.Do, job: job, first: true}
	c.intervalLoop(ctx, p.RunAtStart, func(since time.Time) bool {
		return sleepUnlessChanged(ctx, time.Until(since.Add(p.Every)), nil)
	})
}

// cycler runs one leadership term of a Periodic or Polled job.
type cycler struct {
	do    func(ctx context.Context, cycle Cycle) error
	job   Handle
	first bool
}

// intervalLoop waits with wait, which returns false once ctx ends.
func (c *cycler) intervalLoop(ctx context.Context, runAtStart bool, wait func(since time.Time) bool) {
	since := time.Now()
	if runAtStart {
		c.cycleUnlessPaused(ctx)
	}
	for {
		if !wait(since) {
			return
		}
		since = time.Now()
		c.cycleUnlessPaused(ctx)
	}
}

// cycleUnlessPaused beats for a paused job: the pause is deliberate silence, and a job resumed
// after days must not read as stale until its next cycle.
func (c *cycler) cycleUnlessPaused(ctx context.Context) {
	if c.job.Paused() {
		c.job.Beat(ctx, nil)
		return
	}
	c.cycle(ctx, time.Time{})
}

// calendarLoop seeds lastFired from the store, so the once-a-day (month) guard survives a restart
// or a leadership handover. lastFired is the last run, never an occurrence skipped while paused.
func (c *cycler) calendarLoop(ctx context.Context) {
	job := c.job
	lastFired, err := job.lastRun(ctx)
	if err != nil {
		job.Log().Warn("could not read the job's last run; a time moved later today may run it again", "error", err)
	}
	// Without a readable record nothing is owed: the occurrence may have run.
	recordKnown := err == nil
	owesCatchUp := recordKnown
	for {
		if owesCatchUp && !job.Paused() {
			owesCatchUp = false
			if missed, ok := c.missedOccurrence(lastFired); ok {
				job.Log().Warn("catching up a missed job run", "occurrence", missed)
				lastFired, recordKnown = missed, true
				c.cycle(ctx, missed)
			}
		}
		job.Beat(ctx, nil)
		job.Log().Info("scheduled next job run", "next_run_at", nextOccurrence(calendarOf(job), time.Now(), lastFired))
		var resumed func() bool
		if owesCatchUp {
			resumed = func() bool { return !job.Paused() }
		}
		fired, ok := waitForOccurrence(ctx, job, lastFired, resumed)
		if !ok {
			return
		}
		if fired.IsZero() {
			continue
		}
		if job.Paused() {
			job.Log().Warn("job run skipped: the job is paused", "occurrence", fired)
			owesCatchUp = recordKnown
			continue
		}
		lastFired, recordKnown = fired, true
		c.cycle(ctx, fired)
	}
}

// missedOccurrence is this period's occurrence when it has passed within the job's CatchUp window
// and no run of this period is on record: a deploy, crash, lost lease or pause at that moment.
func (c *cycler) missedOccurrence(lastFired time.Time) (time.Time, bool) {
	window := c.job.def.CatchUp
	period, ok := calendarOf(c.job).(oncePerPeriod)
	if window <= 0 || !ok {
		return time.Time{}, false
	}
	now := time.Now()
	due := period.occurrenceIn(now)
	if due.After(now) || now.Sub(due) > window {
		return time.Time{}, false
	}
	if !lastFired.IsZero() && period.samePeriod(due, lastFired) {
		return time.Time{}, false
	}
	return due, true
}

func (c *cycler) cycle(ctx context.Context, at time.Time) {
	started := time.Now()
	var count cycleCount
	err := c.doRecovered(ctx, Cycle{At: at, Schedule: c.job.Schedule(), First: c.first, count: &count})
	c.first = false
	c.job.record(ctx, started, count.items, err)
}

// doRecovered turns a panic into the cycle's error: the jobs share a process with the HTTP
// server, and one job's nil map must not take the service down with it.
func (c *cycler) doRecovered(ctx context.Context, cycle Cycle) (err error) {
	defer func() {
		if r := recover(); r != nil {
			c.job.Log().Error("job cycle panicked", "panic", r, "stack", string(debug.Stack()))
			err = fmt.Errorf("jobkit: cycle panicked: %v", r)
		}
	}()
	return c.do(ctx, cycle)
}

func calendarOf(job Handle) Calendar {
	return job.Schedule().(Calendar) //nolint:forcetypeassert // an override keeps the type ValidateSchedule accepted
}

// waitForInterval returns once the interval in force since `since` has passed, false when ctx
// ends. An interval an admin changes meanwhile counts from since too.
func waitForInterval(ctx context.Context, job Handle, since time.Time) bool {
	for {
		changed := job.Changed()
		wait := time.Until(since.Add(intervalOf(job.Schedule())))
		if wait <= 0 {
			return true
		}
		if !sleepUnlessChanged(ctx, wait, changed) {
			return false
		}
	}
}

// waitForOccurrence returns the occurrence it woke for, not the wake time: a wake delayed past
// midnight still belongs to the day before. Only an occurrence that falls while it waits fires; an
// earlier time set mid-wait is not caught up. It returns a zero time once a non-nil until holds.
func waitForOccurrence(ctx context.Context, job Handle, lastFired time.Time, until func() bool) (time.Time, bool) {
	anchor := time.Now()
	for {
		changed := job.Changed()
		if until != nil && until() {
			return time.Time{}, true
		}
		next := nextOccurrence(calendarOf(job), anchor, lastFired)
		now := time.Now()
		if !next.IsZero() && !next.After(now) {
			return next, true
		}
		anchor = now
		// A job weeks from its next run beats meanwhile, or it would read as stale.
		wait := beatWriteEvery
		if !next.IsZero() {
			wait = min(next.Sub(now), beatWriteEvery)
		}
		if !sleepUnlessChanged(ctx, wait, changed) {
			return time.Time{}, false
		}
		job.Beat(ctx, nil)
	}
}

// sleepUnlessChanged returns early, and true, when changed fires; false when ctx ends.
func sleepUnlessChanged(ctx context.Context, d time.Duration, changed <-chan struct{}) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	case <-changed:
		return true
	}
}
