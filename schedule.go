package jobs

import (
	"errors"
	"reflect"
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
	if def.fixedSilence || defEvery <= 0 || every <= defEvery {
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

// editable is whether validateSchedule can take an admin's change to a schedule like s.
func editable(s Schedule) bool {
	switch s.(type) {
	case Interval, Daily, WorkingDays, Monthly:
		return true
	default:
		return false
	}
}

func validClock(hour, minute int) bool {
	return hour >= 0 && hour <= 23 && minute >= 0 && minute <= 59
}

// overrideOf is the stored override in force for a job whose default is def, in def's zone: the
// store keeps no zone, and an override of another type, left by an older release, does not apply.
func overrideOf(def, stored Schedule) (Schedule, bool) {
	if stored == nil || !sameType(def, stored) {
		return nil, false
	}
	return inZone(stored, zoneOf(def)), true
}

func sameType(a, b Schedule) bool {
	return reflect.TypeOf(a) == reflect.TypeOf(b)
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

func (d Daily) Next(t time.Time) time.Time {
	loc := zoneOrUTC(d.Zone)
	a := t.In(loc)
	for i := 0; ; i++ {
		c := time.Date(a.Year(), a.Month(), a.Day()+i, d.Hour, d.Minute, 0, 0, loc)
		if c.After(t) {
			return c
		}
	}
}

func (m Monthly) Next(t time.Time) time.Time {
	loc := zoneOrUTC(m.Zone)
	a := t.In(loc)
	for i := 0; ; i++ {
		c := time.Date(a.Year(), a.Month()+time.Month(i), m.Day, m.Hour, m.Minute, 0, 0, loc)
		if c.After(t) {
			return c
		}
	}
}

// oncePerPeriod is a calendar an admin can move: moving its time later after today's run must not
// run the job twice today (this month).
type oncePerPeriod interface {
	samePeriod(a, b time.Time) bool
}

func (d Daily) samePeriod(a, b time.Time) bool {
	loc := zoneOrUTC(d.Zone)
	a, b = a.In(loc), b.In(loc)
	return a.Year() == b.Year() && a.YearDay() == b.YearDay()
}

func (m Monthly) samePeriod(a, b time.Time) bool {
	loc := zoneOrUTC(m.Zone)
	a, b = a.In(loc), b.In(loc)
	return a.Year() == b.Year() && a.Month() == b.Month()
}

// nextOccurrence is the first occurrence of cal after anchor, skipping one in the period lastFired
// already ran in; zero when cal has none. A zero lastFired skips nothing.
func nextOccurrence(cal Calendar, anchor, lastFired time.Time) time.Time {
	next := cal.Next(anchor)
	period, ok := cal.(oncePerPeriod)
	if !ok || lastFired.IsZero() {
		return next
	}
	for !next.IsZero() && period.samePeriod(next, lastFired) {
		next = cal.Next(next)
	}
	return next
}
