package jobs

import (
	"context"
	"time"

	"github.com/google/uuid"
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
	ID         int64
	Job        Key
	StartedAt  time.Time
	FinishedAt time.Time
	Status     RunStatus
	Items      *int
	Error      string
	Host       string
}

type Lease struct {
	ExpiresAt time.Time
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
	PausedBy uuid.UUID // uuid.Nil when nobody was recorded
	PausedAt time.Time
}

type Beat struct {
	Job    Key
	At     time.Time
	Host   string
	Failed bool
	Error  string // already truncated
}

type RunRecord struct {
	Job        Key
	StartedAt  time.Time
	FinishedAt time.Time
	Status     RunStatus
	Items      *int
	Error      string // already truncated
	Host       string
}

type Store interface {
	WriteBeat(ctx context.Context, b Beat) error
	// WriteRun stores the run, upserts the job's status and drops its runs older than retention, atomically.
	WriteRun(ctx context.Context, run RunRecord, retention time.Duration) error
	// LastRunAt is zero when the job never finished a run other than an interrupted one.
	LastRunAt(ctx context.Context, key Key) (time.Time, error)
	PausedKeys(ctx context.Context) (map[Key]bool, error)
	Schedules(ctx context.Context) (map[Key]Schedule, error)
	Overview(ctx context.Context, runsPerJob int) (Overview, error)
	Pause(ctx context.Context, key Key, reason string, by uuid.UUID) error
	Resume(ctx context.Context, key Key) (bool, error)
	SetSchedule(ctx context.Context, key Key, s Schedule, by uuid.UUID) error
	ResetSchedule(ctx context.Context, key Key) (bool, error)
}
