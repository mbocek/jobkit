package jobkit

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

// Pause is an admin's pause of a job. The store stamps PausedAt on its own clock.
type Pause struct {
	Reason   string
	PausedBy string // empty when nobody was recorded
	PausedAt time.Time
}

// Override is an admin's change of a job's schedule. The store stamps ChangedAt on its own clock.
type Override struct {
	Change    ScheduleChange
	ChangedBy string // empty when nobody was recorded
	ChangedAt time.Time
}

// Settings is what admins changed: the paused jobs and the schedule overrides.
type Settings struct {
	Paused    map[Key]bool
	Schedules map[Key]ScheduleChange
}

// Snapshot is everything the store knows, for an overview page.
type Snapshot struct {
	Statuses  map[Key]Status
	Runs      map[Key][]Run
	Leases    map[Key]Lease
	Pauses    map[Key]Pause
	Overrides map[Key]Override
}

type Beat struct {
	Job    Key
	At     time.Time
	Host   string
	Failed bool
	Error  string // already truncated
}

// Store keeps the record of every job and the admin's pauses and schedule overrides. A pause
// reason and a schedule change arrive already validated. storetest.Run is the contract an
// implementation must pass.
type Store interface {
	WriteBeat(ctx context.Context, b Beat) error
	// WriteRun stores the run, upserts the job's status and drops its runs older than retention, atomically.
	WriteRun(ctx context.Context, run Run, retention time.Duration) error
	// LastRunAt is zero when the job never finished a run other than an interrupted one.
	LastRunAt(ctx context.Context, key Key) (time.Time, error)
	Settings(ctx context.Context) (Settings, error)
	Snapshot(ctx context.Context, runsPerJob int) (Snapshot, error)
	// SetPause pauses the job, or resumes it when p is nil; changed reports whether that flipped
	// the job between paused and running (a new reason on a paused job does not).
	SetPause(ctx context.Context, key Key, p *Pause) (changed bool, err error)
	// SetSchedule overrides the job's schedule, or returns it to its default when o is nil;
	// changed reports whether an override appeared or went away.
	SetSchedule(ctx context.Context, key Key, o *Override) (changed bool, err error)
}
