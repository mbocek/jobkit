package jobs

import (
	"cmp"
	"context"
	"errors"
	"time"
)

var (
	ErrScheduleNotEditable = errors.New("jobs: this job's schedule cannot be changed")
	ErrScheduleInvalid     = errors.New("jobs: schedule out of range for this job")
)

// ScheduleChange is an admin's edit of a job's schedule; SetSchedule reads only the fields of the
// job's own schedule type.
type ScheduleChange struct {
	Every             time.Duration
	Day, Hour, Minute int
}

// maxSilenceFor stretches the job's silence budget in proportion to an interval longer than its
// default. A job whose heartbeat does not follow its interval keeps its budget.
func maxSilenceFor(def Definition, s Schedule) time.Duration {
	every, defEvery := intervalOf(s), intervalOf(def.Schedule)
	if def.FixedSilence || defEvery <= 0 || every <= defEvery {
		return def.MaxSilence
	}
	stretch, base := int64(every/time.Second), int64(defEvery/time.Second)
	return time.Duration(int64(def.MaxSilence) * stretch / base)
}

// intervalOf is zero for a schedule that is not an Interval.
func intervalOf(s Schedule) time.Duration {
	if i, ok := s.(Interval); ok {
		return i.Every
	}
	return 0
}

// validateSchedule returns the override as it is stored: the job's own type, calendar times in the
// zone of the job's default schedule.
func validateSchedule(def Definition, in ScheduleChange) (Schedule, error) {
	if !def.Editable {
		return nil, ErrScheduleNotEditable
	}
	switch d := def.Schedule.(type) {
	case Interval:
		if in.Every < def.MinEvery || in.Every > def.MaxEvery || (def.EveryStep > 0 && in.Every%def.EveryStep != 0) {
			return nil, ErrScheduleInvalid
		}
		return Interval{Every: in.Every}, nil
	case Daily:
		if !validClock(in.Hour, in.Minute) {
			return nil, ErrScheduleInvalid
		}
		return Daily{Hour: in.Hour, Minute: in.Minute, Zone: d.Zone}, nil
	case WorkingDays:
		if !validClock(in.Hour, in.Minute) {
			return nil, ErrScheduleInvalid
		}
		return WorkingDays{Hour: in.Hour, Minute: in.Minute, Zone: d.Zone}, nil
	case Monthly:
		if !validClock(in.Hour, in.Minute) || in.Day < 1 || in.Day > 28 {
			return nil, ErrScheduleInvalid
		}
		return Monthly{Day: in.Day, Hour: in.Hour, Minute: in.Minute, Zone: d.Zone}, nil
	default:
		return nil, ErrScheduleNotEditable
	}
}

func validClock(hour, minute int) bool {
	return hour >= 0 && hour <= 23 && minute >= 0 && minute <= 59
}

// overrideOf is the stored override in force for a job whose default is def, in def's zone: the
// store keeps no zone, and an override of another type, left by an older release, does not apply.
func overrideOf(def, stored Schedule) (Schedule, bool) {
	if stored == nil || !def.sameKind(stored) {
		return nil, false
	}
	return inZone(stored, zoneOf(def)), true
}

func zoneOf(s Schedule) *time.Location {
	switch v := s.(type) {
	case Daily:
		return v.Zone
	case Monthly:
		return v.Zone
	case WorkingDays:
		return v.Zone
	default:
		return nil
	}
}

func inZone(s Schedule, loc *time.Location) Schedule {
	switch v := s.(type) {
	case Daily:
		v.Zone = loc
		return v
	case Monthly:
		v.Zone = loc
		return v
	case WorkingDays:
		v.Zone = loc
		return v
	default:
		return s
	}
}

// calendar is a schedule the scheduler fires itself at its occurrences.
type calendar interface {
	Schedule
	// next is the first occurrence after anchor. One on the same day (month) as lastFired is skipped:
	// moving the time later after today's run must not run the job twice today. A zero lastFired
	// skips nothing.
	next(anchor, lastFired time.Time) time.Time
}

func (d Daily) next(anchor, lastFired time.Time) time.Time {
	loc := cmp.Or(d.Zone, time.UTC)
	a := anchor.In(loc)
	for i := 0; ; i++ {
		c := time.Date(a.Year(), a.Month(), a.Day()+i, d.Hour, d.Minute, 0, 0, loc)
		if c.After(anchor) && !sameDay(c, lastFired, loc) {
			return c
		}
	}
}

func (m Monthly) next(anchor, lastFired time.Time) time.Time {
	loc := cmp.Or(m.Zone, time.UTC)
	a := anchor.In(loc)
	for i := 0; ; i++ {
		c := time.Date(a.Year(), a.Month()+time.Month(i), m.Day, m.Hour, m.Minute, 0, 0, loc)
		if c.After(anchor) && !sameMonth(c, lastFired, loc) {
			return c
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

// scheduleFor is the admin's override for key, or def when there is none.
func (r *recorder) scheduleFor(key Key, def Schedule) Schedule {
	if r == nil {
		return def
	}
	r.settingsMu.RLock()
	defer r.settingsMu.RUnlock()
	if s, ok := overrideOf(def, r.schedules[key]); ok {
		return s
	}
	return def
}

func (r *recorder) calendarFor(key Key, def calendar) calendar {
	return r.scheduleFor(key, def).(calendar) //nolint:forcetypeassert // overrideOf keeps def's type
}

func (r *recorder) EveryFor(key Key, def time.Duration) time.Duration {
	if r == nil {
		return def
	}
	r.settingsMu.RLock()
	defer r.settingsMu.RUnlock()
	if every := intervalOf(r.schedules[key]); every > 0 {
		return every
	}
	return def
}

// waitForInterval returns once the job's interval since `since` has passed, false when ctx ends.
// An interval an admin changes meanwhile counts from since too.
func (r *recorder) waitForInterval(ctx context.Context, key Key, def time.Duration, since time.Time) bool {
	for {
		changed := r.changes()
		wait := time.Until(since.Add(r.EveryFor(key, def)))
		if wait <= 0 {
			return true
		}
		if !sleepUnlessChanged(ctx, wait, changed) {
			return false
		}
	}
}

// waitForCalendarRun returns the occurrence it woke for, false when ctx ends. Callers keep that
// occurrence as lastFired and derive what the run covers from it, not from the wall clock: a wake
// delayed past midnight still belongs to the day before. Only an occurrence that falls while it
// waits fires; an earlier time set mid-wait is not caught up.
func (r *recorder) waitForCalendarRun(ctx context.Context, key Key, def calendar, lastFired time.Time) (time.Time, bool) {
	anchor := time.Now()
	for {
		changed := r.changes()
		next := r.calendarFor(key, def).next(anchor, lastFired)
		now := time.Now()
		if !next.After(now) {
			return next, true
		}
		anchor = now
		// A job weeks from its next run beats meanwhile, or it would read as stale.
		if !sleepUnlessChanged(ctx, min(next.Sub(now), beatWriteEvery), changed) {
			return time.Time{}, false
		}
		r.Beat(ctx, key, nil)
	}
}

// lastRunAt seeds a calendar job's lastFired when it takes over, so the same-day guard survives a
// restart or a leadership handover. Zero when the job never ran or the read failed.
func (r *recorder) lastRunAt(ctx context.Context, key Key) time.Time {
	if r == nil {
		return time.Time{}
	}
	last, err := r.store.LastRunAt(ctx, key)
	if err != nil {
		return time.Time{}
	}
	return last
}

// sleepUnlessChanged returns early, and true, when changed fires; false when ctx ends.
func sleepUnlessChanged(ctx context.Context, d time.Duration, changed <-chan struct{}) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	case <-changed:
		return true
	}
}
