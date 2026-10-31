package jobs

import "time"

type Key string

type Kind string

const (
	KindRun    Kind = "run"
	KindPoller Kind = "poller"
)

// Schedule is one of Interval, Daily, Monthly, WorkingDays or PerTenant.
type Schedule interface {
	sameKind(Schedule) bool
}

type Interval struct {
	Every time.Duration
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

// WorkingDays and PerTenant describe a job that decides itself what is due; it runs on a fixed Job.Poll.
type WorkingDays struct {
	Hour, Minute int
	Zone         *time.Location
}

type PerTenant struct{}

func (Interval) sameKind(s Schedule) bool    { _, ok := s.(Interval); return ok }
func (Daily) sameKind(s Schedule) bool       { _, ok := s.(Daily); return ok }
func (Monthly) sameKind(s Schedule) bool     { _, ok := s.(Monthly); return ok }
func (WorkingDays) sameKind(s Schedule) bool { _, ok := s.(WorkingDays); return ok }
func (PerTenant) sameKind(s Schedule) bool   { _, ok := s.(PerTenant); return ok }

type Definition struct {
	Key           Key
	Kind          Kind
	LeaderElected bool
	Schedule      Schedule
	MaxSilence    time.Duration
	// Editable lets an admin override Schedule; MinEvery/MaxEvery bound an interval override and
	// a non-zero EveryStep is the only granularity it honours.
	Editable  bool
	MinEvery  time.Duration
	MaxEvery  time.Duration
	EveryStep time.Duration

	// fixedSilence keeps MaxSilence when the interval grows: a Polled job beats on its own clock.
	fixedSilence bool
}
