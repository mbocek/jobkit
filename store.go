package jobs

import (
	"context"
	"time"
)

type Status struct {
	Job         Key
	LastBeatAt  time.Time
	LastOKAt    *time.Time
	LastErrorAt *time.Time
	LastError   string
	LastHost    string
}

type Run struct {
	ID         int64 // assigned by the store; zero in a run handed to WriteRun
	Job        Key
	StartedAt  time.Time
	FinishedAt time.Time
	Status     RunStatus
	Items      *int
	Error      string // truncated before WriteRun
	Host       string
}

type Lease struct {
	ExpiresAt time.Time
	// Held is judged on the database clock when read: ExpiresAt compared against a viewer's clock
	// turns stale within one lease TTL and drifts with that clock.
	Held bool
}

type Overview struct {
	Statuses map[Key]Status
	Runs     map[Key][]Run
	Leases   map[Key]Lease
	Pauses   map[Key]Pause
	// Schedules holds only the overridden jobs.
	Schedules map[Key]Schedule
}

type Pause struct {
	Reason   string
	PausedBy string // empty when nobody was recorded
	PausedAt time.Time
}

// Settings is what admins changed: the paused jobs and the schedule overrides.
type Settings struct {
	Paused    map[Key]bool
	Schedules map[Key]Schedule
}

type Beat struct {
	Job    Key
	At     time.Time
	Host   string
	Failed bool
	Error  string // already truncated
}

// Store keeps the record of every job and the admin's pauses and schedule overrides. A pause
// reason and a schedule arrive already validated. storetest.Run is the contract an implementation
// must pass.
type Store interface {
	WriteBeat(ctx context.Context, b Beat) error
	// WriteRun stores the run, upserts the job's status and drops its runs older than retention, atomically.
	WriteRun(ctx context.Context, run Run, retention time.Duration) error
	// LastRunAt is zero when the job never finished a run other than an interrupted one.
	LastRunAt(ctx context.Context, key Key) (time.Time, error)
	Settings(ctx context.Context) (Settings, error)
	Overview(ctx context.Context, runsPerJob int) (Overview, error)
	Pause(ctx context.Context, key Key, reason string, by string) error
	Resume(ctx context.Context, key Key) (bool, error)
	SetSchedule(ctx context.Context, key Key, s Schedule, by string) error
	ResetSchedule(ctx context.Context, key Key) (bool, error)
}
