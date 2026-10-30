package jobs

import "time"

type Key string

type Kind string

const (
	KindRun    Kind = "run"
	KindPoller Kind = "poller"
)

type ScheduleType string

const (
	ScheduleInterval    ScheduleType = "interval"
	ScheduleDaily       ScheduleType = "daily"
	ScheduleMonthly     ScheduleType = "monthly"
	ScheduleWorkingDays ScheduleType = "working_days"
	SchedulePerTenant   ScheduleType = "per_tenant"
)

type Schedule struct {
	Type         ScheduleType `json:"type"`
	EverySeconds int          `json:"every_seconds,omitempty"`
	Day          int          `json:"day,omitempty"`
	Hour         int          `json:"hour"`
	Minute       int          `json:"minute"`
	Zone         string       `json:"zone,omitempty"`
}

func Every(d time.Duration) Schedule {
	return Schedule{Type: ScheduleInterval, EverySeconds: int(d / time.Second)}
}

func Daily(hour, minute int, zone string) Schedule {
	return Schedule{Type: ScheduleDaily, Hour: hour, Minute: minute, Zone: zone}
}

func Monthly(day, hour, minute int, zone string) Schedule {
	return Schedule{Type: ScheduleMonthly, Day: day, Hour: hour, Minute: minute, Zone: zone}
}

func WorkingDays(hour, minute int, zone string) Schedule {
	return Schedule{Type: ScheduleWorkingDays, Hour: hour, Minute: minute, Zone: zone}
}

func PerTenant() Schedule {
	return Schedule{Type: SchedulePerTenant}
}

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
	// FixedSilence keeps MaxSilence when the interval grows: the job beats on its own clock.
	FixedSilence bool
}
