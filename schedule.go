package jobkit

import (
	"errors"
	"time"
)

var (
	ErrScheduleNotEditable = errors.New("jobkit: this job's schedule cannot be changed")
	ErrScheduleInvalid     = errors.New("jobkit: schedule out of range for this job")
)

// ScheduleChange is an admin's edit of a job's schedule, and what a Store keeps of it: the
// override in force is the change re-applied to the job's current default. Edit reads only the
// fields of its own type and refuses a change that sets any other.
type ScheduleChange struct {
	Every             time.Duration // whole seconds, the precision a Store keeps
	Day, Hour, Minute int
}

// maxSilenceFor stretches the job's silence budget in proportion to an interval longer than its
// default. A job whose heartbeat does not follow its interval keeps its budget.
func maxSilenceFor(def Definition, s Schedule) time.Duration {
	every, defEvery := intervalOf(s), intervalOf(def.Schedule)
	if def.fixedSilence || defEvery <= 0 || every <= defEvery {
		return def.MaxSilence
	}
	// float64: a day's budget times a week, both in nanoseconds, overflows int64.
	return time.Duration(float64(def.MaxSilence) * float64(every) / float64(defEvery))
}

// intervalOf is zero for a schedule that is not an Interval.
func intervalOf(s Schedule) time.Duration {
	if i, ok := s.(Interval); ok {
		return i.Every
	}
	return 0
}

func validateSchedule(def Definition, in ScheduleChange) (Schedule, error) {
	e, ok := def.Schedule.(Editable)
	if !def.Editable || !ok {
		return nil, ErrScheduleNotEditable
	}
	return e.Edit(in)
}

// overrideOf is the override in force for def: change re-applied to its current default. A change
// the job can no longer take (left by a release where it had another schedule type, looser bounds
// or an editable schedule) does not apply.
func overrideOf(def Definition, change ScheduleChange) (Schedule, bool) {
	s, err := validateSchedule(def, change)
	if err != nil {
		return nil, false
	}
	return s, true
}

func (i Interval) Edit(in ScheduleChange) (Schedule, error) {
	every := in.Every
	if in.Day != 0 || in.Hour != 0 || in.Minute != 0 {
		return nil, ErrScheduleInvalid
	}
	if every < max(i.Min, time.Second) || every%time.Second != 0 || (i.Max > 0 && every > i.Max) || (i.Step > 0 && every%i.Step != 0) {
		return nil, ErrScheduleInvalid
	}
	return Interval{Every: every}, nil
}

func (d Daily) Edit(in ScheduleChange) (Schedule, error) {
	edited := Daily{Hour: in.Hour, Minute: in.Minute, Zone: d.Zone}
	if in.Every != 0 || in.Day != 0 || !edited.valid() {
		return nil, ErrScheduleInvalid
	}
	return edited, nil
}

func (m Monthly) Edit(in ScheduleChange) (Schedule, error) {
	edited := Monthly{Day: in.Day, Hour: in.Hour, Minute: in.Minute, Zone: m.Zone}
	if in.Every != 0 || !edited.valid() {
		return nil, ErrScheduleInvalid
	}
	return edited, nil
}

func (d Daily) valid() bool { return validClock(d.Hour, d.Minute) }

// valid takes a day up to the 28th, so the schedule fires in every month: time.Date would move
// the 31st of February to 3 March.
func (m Monthly) valid() bool { return validClock(m.Hour, m.Minute) && m.Day >= 1 && m.Day <= 28 }

func validClock(hour, minute int) bool {
	return hour >= 0 && hour <= 23 && minute >= 0 && minute <= 59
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
	// occurrenceIn is the occurrence of the period t falls in, whether before t or after it.
	occurrenceIn(t time.Time) time.Time
}

func (d Daily) occurrenceIn(t time.Time) time.Time {
	loc := zoneOrUTC(d.Zone)
	a := t.In(loc)
	return time.Date(a.Year(), a.Month(), a.Day(), d.Hour, d.Minute, 0, 0, loc)
}

func (m Monthly) occurrenceIn(t time.Time) time.Time {
	loc := zoneOrUTC(m.Zone)
	a := t.In(loc)
	return time.Date(a.Year(), a.Month(), m.Day, m.Hour, m.Minute, 0, 0, loc)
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
