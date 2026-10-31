package jobs

import (
	"cmp"
	"fmt"
	"time"
)

type Key string

type Kind string

const (
	KindRun    Kind = "run"
	KindPoller Kind = "poller"
)

// Schedule is one of Interval, Daily, Monthly, WorkingDays, PerTenant, or a Calendar of another
// package.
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

// Daily, Monthly and WorkingDays read their hour in Zone; a nil Zone is UTC.
type Daily struct {
	Hour, Minute int
	Zone         *time.Location
}

type Monthly struct {
	Day, Hour, Minute int
	Zone              *time.Location
}

// WorkingDays and PerTenant describe a job that decides itself what is due; it runs as Polled.
type WorkingDays struct {
	Hour, Minute int
	Zone         *time.Location
}

type PerTenant struct{}

func (i Interval) String() string { return "every " + i.Every.String() }

func (d Daily) String() string {
	return fmt.Sprintf("daily at %02d:%02d %s", d.Hour, d.Minute, zoneOrUTC(d.Zone))
}

func (m Monthly) String() string {
	return fmt.Sprintf("monthly on day %d at %02d:%02d %s", m.Day, m.Hour, m.Minute, zoneOrUTC(m.Zone))
}

func (w WorkingDays) String() string {
	return fmt.Sprintf("working days at %02d:%02d %s", w.Hour, w.Minute, zoneOrUTC(w.Zone))
}

func (PerTenant) String() string { return "per tenant" }

func zoneOrUTC(loc *time.Location) *time.Location { return cmp.Or(loc, time.UTC) }

type Definition struct {
	Key           Key
	Kind          Kind
	LeaderElected bool
	Schedule      Schedule
	MaxSilence    time.Duration
	// Editable lets an admin override Schedule, which must then be an Editable schedule.
	Editable bool

	// fixedSilence keeps MaxSilence when the interval grows: the runner beats on its own clock.
	fixedSilence bool
}
