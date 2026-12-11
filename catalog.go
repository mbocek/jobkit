package jobkit

import (
	"cmp"
	"errors"
	"fmt"
	"time"
)

type Key string

type Kind string

const (
	KindRun    Kind = "run"
	KindPoller Kind = "poller"
)

// Schedule is Interval, a Calendar such as Daily, Monthly or one of another package, or any other
// type for a job that decides itself what is due and runs as Polled.
type Schedule interface {
	String() string
}

// Calendar is a schedule the scheduler fires itself, at each occurrence Next returns.
type Calendar interface {
	Schedule
	// Next is the first occurrence strictly after t; zero when there is none.
	Next(t time.Time) time.Time
}

// Editable is a schedule an admin can change; Edit reads the fields of change its own type has.
type Editable interface {
	Schedule
	Edit(change ScheduleChange) (Schedule, error)
}

// Interval runs every Every. Min, Max and Step bound an admin's override: a zero Max is unbounded,
// a zero Step accepts any whole second. An override carries only Every.
type Interval struct {
	Every          time.Duration
	Min, Max, Step time.Duration
}

// Daily and Monthly read their hour in Zone; a nil Zone is UTC.
type Daily struct {
	Hour, Minute int
	Zone         *time.Location
}

type Monthly struct {
	Day, Hour, Minute int
	Zone              *time.Location
}

func (i Interval) valid() bool {
	withinBounds := i.Every >= i.Min && (i.Max == 0 || i.Every <= i.Max)
	onStep := i.Step == 0 || i.Every%i.Step == 0
	return i.Every > 0 && withinBounds && onStep
}

func (i Interval) String() string { return "every " + i.Every.String() }

func (d Daily) String() string {
	return fmt.Sprintf("daily at %02d:%02d %s", d.Hour, d.Minute, zoneOrUTC(d.Zone))
}

func (m Monthly) String() string {
	return fmt.Sprintf("monthly on day %d at %02d:%02d %s", m.Day, m.Hour, m.Minute, zoneOrUTC(m.Zone))
}

func zoneOrUTC(loc *time.Location) *time.Location { return cmp.Or(loc, time.UTC) }

type Definition struct {
	Key           Key
	Kind          Kind
	LeaderElected bool
	Schedule      Schedule
	MaxSilence    time.Duration
	// Editable lets an admin override Schedule, which must then be an Editable schedule.
	Editable bool
	// CatchUp runs a Daily or Monthly occurrence missed by at most this long when a term starts or
	// the job is resumed, so Do must be safe to repeat.
	CatchUp time.Duration

	// fixedSilence keeps MaxSilence when the interval grows: the runner beats on its own clock.
	fixedSilence bool
}

func validateCatalog(defs []Definition) error {
	seen := make(map[Key]bool, len(defs))
	for _, def := range defs {
		if seen[def.Key] {
			return fmt.Errorf("%q is in the catalog twice", def.Key)
		}
		seen[def.Key] = true
		if err := validateDefinition(def); err != nil {
			return fmt.Errorf("%q: %w", def.Key, err)
		}
	}
	return nil
}

func validateDefinition(def Definition) error {
	if def.Key == "" {
		return errors.New("a job needs a Key")
	}
	if def.Kind != KindRun && def.Kind != KindPoller {
		return fmt.Errorf("Kind %q is neither KindRun nor KindPoller", def.Kind)
	}
	if def.Schedule == nil {
		return errors.New("a job needs a Schedule")
	}
	if def.MaxSilence <= 0 {
		return errors.New("MaxSilence must be positive, or the job reads stale from its first beat")
	}
	if _, ok := def.Schedule.(Editable); def.Editable && !ok {
		return fmt.Errorf("Editable, but a %T schedule cannot be edited", def.Schedule)
	}
	if v, ok := def.Schedule.(interface{ valid() bool }); ok && !v.valid() {
		return fmt.Errorf("schedule %v is out of range", def.Schedule)
	}
	if _, ok := def.Schedule.(oncePerPeriod); ok && def.Kind == KindPoller {
		return fmt.Errorf("a %T job must be KindRun: its once-per-period guard reads its last run", def.Schedule)
	}
	if _, ok := def.Schedule.(oncePerPeriod); def.CatchUp > 0 && !ok {
		return fmt.Errorf("CatchUp needs a Daily or Monthly schedule, not %T", def.Schedule)
	}
	return nil
}
