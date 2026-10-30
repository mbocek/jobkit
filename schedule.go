package jobs

import (
	"context"
	"errors"
	"sync"
	"time"
)

var (
	ErrScheduleNotEditable = errors.New("jobs: this job's schedule cannot be changed")
	ErrScheduleInvalid     = errors.New("jobs: schedule out of range for this job")
)

// MaxSilenceFor stretches the job's silence budget in proportion to an interval longer than its
// default. A job whose heartbeat does not follow its interval keeps its budget.
func MaxSilenceFor(def Definition, s Schedule) time.Duration {
	if def.FixedSilence || s.Type != ScheduleInterval || def.Schedule.EverySeconds <= 0 ||
		s.EverySeconds <= def.Schedule.EverySeconds {
		return def.MaxSilence
	}
	return def.MaxSilence * time.Duration(s.EverySeconds) / time.Duration(def.Schedule.EverySeconds)
}

// ValidateSchedule returns the override as it is stored: the job's own type, calendar times in the
// zone of the job's default schedule, every field outside that type zeroed.
func ValidateSchedule(def Definition, in Schedule) (Schedule, error) {
	if !def.Editable {
		return Schedule{}, ErrScheduleNotEditable
	}
	switch def.Schedule.Type {
	case ScheduleInterval:
		every := time.Duration(in.EverySeconds) * time.Second
		if every < def.MinEvery || every > def.MaxEvery || (def.EveryStep > 0 && every%def.EveryStep != 0) {
			return Schedule{}, ErrScheduleInvalid
		}
		return Every(every), nil
	case ScheduleDaily, ScheduleWorkingDays:
		if !validClock(in.Hour, in.Minute) {
			return Schedule{}, ErrScheduleInvalid
		}
		return Schedule{Type: def.Schedule.Type, Hour: in.Hour, Minute: in.Minute, Zone: def.Schedule.Zone}, nil
	case ScheduleMonthly:
		if !validClock(in.Hour, in.Minute) || in.Day < 1 || in.Day > 28 {
			return Schedule{}, ErrScheduleInvalid
		}
		return Monthly(in.Day, in.Hour, in.Minute, def.Schedule.Zone), nil
	default:
		return Schedule{}, ErrScheduleNotEditable
	}
}

func validClock(hour, minute int) bool {
	return hour >= 0 && hour <= 23 && minute >= 0 && minute <= 59
}

var (
	zoneMu    sync.Mutex
	zoneCache = map[string]*time.Location{}
)

func zone(name string) *time.Location {
	if name == "" || name == "UTC" {
		return time.UTC
	}
	zoneMu.Lock()
	defer zoneMu.Unlock()
	if loc, ok := zoneCache[name]; ok {
		return loc
	}
	loc, err := time.LoadLocation(name)
	if err != nil {
		loc = time.UTC
	}
	zoneCache[name] = loc
	return loc
}

// NextCalendarRun is the first occurrence of a daily or monthly schedule after anchor. An occurrence
// on the same day (daily) or month (monthly) as lastFired is skipped: moving the time later after
// today's run must not run the job twice today. A zero lastFired skips nothing.
func NextCalendarRun(s Schedule, anchor, lastFired time.Time) time.Time {
	loc := zone(s.Zone)
	a := anchor.In(loc)
	switch s.Type {
	case ScheduleMonthly:
		for i := 0; ; i++ {
			c := time.Date(a.Year(), a.Month()+time.Month(i), s.Day, s.Hour, s.Minute, 0, 0, loc)
			if c.After(anchor) && !sameMonth(c, lastFired, loc) {
				return c
			}
		}
	default:
		for i := 0; ; i++ {
			c := time.Date(a.Year(), a.Month(), a.Day()+i, s.Hour, s.Minute, 0, 0, loc)
			if c.After(anchor) && !sameDay(c, lastFired, loc) {
				return c
			}
		}
	}
}

func sameDay(c, fired time.Time, loc *time.Location) bool {
	if fired.IsZero() {
		return false
	}
	f := fired.In(loc)
	return c.Year() == f.Year() && c.YearDay() == f.YearDay()
}

func sameMonth(c, fired time.Time, loc *time.Location) bool {
	if fired.IsZero() {
		return false
	}
	f := fired.In(loc)
	return c.Year() == f.Year() && c.Month() == f.Month()
}

// settingsWakeEvery bounds how long a waiting job goes without re-reading its schedule, so a
// change reaches a job that is days away from its next run.
const settingsWakeEvery = 30 * time.Second

// ScheduleFor is the admin's override for key, or def when there is none.
func (r *Recorder) ScheduleFor(key Key, def Schedule) Schedule {
	if r == nil {
		return def
	}
	r.settingsMu.RLock()
	defer r.settingsMu.RUnlock()
	if s, ok := r.schedules[key]; ok && s.Type == def.Type {
		return s
	}
	return def
}

func (r *Recorder) EveryFor(key Key, def time.Duration) time.Duration {
	if r == nil {
		return def
	}
	r.settingsMu.RLock()
	defer r.settingsMu.RUnlock()
	if s, ok := r.schedules[key]; ok && s.Type == ScheduleInterval && s.EverySeconds > 0 {
		return time.Duration(s.EverySeconds) * time.Second
	}
	return def
}

// WaitForInterval returns once the job's interval since `since` has passed, false when ctx ends.
func (r *Recorder) WaitForInterval(ctx context.Context, key Key, def time.Duration, since time.Time) bool {
	c := r.clockOrSystem()
	for {
		due := since.Add(r.EveryFor(key, def))
		wait := due.Sub(c.Now())
		if wait <= 0 {
			return true
		}
		if !sleep(ctx, c, min(wait, settingsWakeEvery)) {
			return false
		}
	}
}

// WaitForCalendarRun returns the occurrence it woke for, false when ctx ends. Callers keep that
// occurrence as lastFired and derive what the run covers from it, not from the wall clock: a wake
// delayed past midnight still belongs to the day before. Only an occurrence that falls while it
// waits fires; an earlier time set mid-wait is not caught up.
func (r *Recorder) WaitForCalendarRun(ctx context.Context, key Key, def Schedule, lastFired time.Time) (time.Time, bool) {
	c := r.clockOrSystem()
	anchor := c.Now()
	for {
		next := NextCalendarRun(r.ScheduleFor(key, def), anchor, lastFired)
		now := c.Now()
		if !next.After(now) {
			return next, true
		}
		anchor = now
		if !sleep(ctx, c, min(next.Sub(now), settingsWakeEvery)) {
			return time.Time{}, false
		}
		r.Beat(ctx, key, nil)
	}
}

// LastRunAt seeds a calendar job's lastFired when it takes over, so the same-day guard survives a
// restart or a leadership handover. Zero when the job never ran or the read failed.
func (r *Recorder) LastRunAt(ctx context.Context, key Key) time.Time {
	if r == nil {
		return time.Time{}
	}
	last, err := r.store.LastRunAt(ctx, key)
	if err != nil {
		return time.Time{}
	}
	return last
}

func sleep(ctx context.Context, c Clock, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-c.After(d):
		return true
	}
}

func (r *Recorder) clockOrSystem() Clock {
	if r == nil {
		return SystemClock()
	}
	return r.clock
}
