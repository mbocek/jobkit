package jobs

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ErrNothingDue, returned from Do, records the cycle as a heartbeat: the job looked and found
// nothing to do, which is neither a run nor a failure.
var ErrNothingDue = errors.New("jobs: nothing was due")

// Periodic runs Do on the job's schedule: every interval, or at each Daily or Monthly occurrence.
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

func (p Periodic) fits(schedule Schedule) error {
	if p.Do == nil {
		return errors.New("is Periodic without Do")
	}
	switch s := schedule.(type) {
	case Interval:
		if s.Every <= 0 {
			return errors.New("has no positive interval")
		}
	case calendar:
		if p.RunAtStart {
			return errors.New("is a calendar job; RunAtStart is for interval jobs")
		}
	default:
		return fmt.Errorf("needs Polled: it decides itself when a %T schedule is due", schedule)
	}
	return nil
}

func (p Polled) fits(schedule Schedule) error {
	if p.Do == nil {
		return errors.New("is Polled without Do")
	}
	if p.Every <= 0 {
		return errors.New("is Polled without a positive Every")
	}
	if _, ok := schedule.(calendar); ok {
		return errors.New("is a calendar job; the scheduler fires it at its occurrence, not on a poll")
	}
	return nil
}

func (p Periodic) Run(ctx context.Context, job Handle) {
	c := &cycler{do: p.Do, job: job, first: true}
	if cal, ok := job.def.Schedule.(calendar); ok {
		c.calendarLoop(ctx, cal)
		return
	}
	c.intervalLoop(ctx, p.RunAtStart, func(since time.Time) bool {
		return job.rec.waitForInterval(ctx, job.def.Key, intervalOf(job.def.Schedule), since)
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
	if runAtStart {
		c.cycleUnlessPaused(ctx)
	}
	since := time.Now()
	for {
		if !wait(since) {
			return
		}
		since = time.Now()
		c.cycleUnlessPaused(ctx)
	}
}

func (c *cycler) cycleUnlessPaused(ctx context.Context) {
	if c.job.Paused() {
		return
	}
	c.cycle(ctx, time.Time{})
}

func (c *cycler) calendarLoop(ctx context.Context, def calendar) {
	job := c.job
	key := job.def.Key
	lastFired := job.lastRun(ctx)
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
		c.cycle(ctx, fired)
	}
}

func (c *cycler) cycle(ctx context.Context, at time.Time) {
	started := time.Now()
	var count cycleCount
	err := c.do(ctx, Cycle{At: at, Schedule: c.job.schedule(), First: c.first, count: &count})
	c.first = false
	c.job.record(ctx, started, count.items, err)
}
