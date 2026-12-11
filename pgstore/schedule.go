package pgstore

import (
	"context"
	"time"

	"github.com/mbocek/jobkit"
)

// SetSchedule stamps changed_at on the database clock; a second change replaces the first.
func (s *Store) SetSchedule(ctx context.Context, key jobkit.Key, o *jobkit.Override) (bool, error) {
	if o == nil {
		tag, err := s.pool.Exec(ctx, s.sql(`DELETE FROM {schema}.job_schedules WHERE job = $1`), string(key))
		if err != nil {
			return false, err
		}
		return tag.RowsAffected() > 0, nil
	}
	var inserted bool
	err := s.pool.QueryRow(ctx, s.sql(`
		INSERT INTO {schema}.job_schedules (job, change, changed_by, changed_at)
		VALUES ($1, $2, $3, now())
		ON CONFLICT (job) DO UPDATE SET change = $2, changed_by = $3, changed_at = now()
		RETURNING xmax = 0`),
		string(key), changeJSON(o.Change), actorOrNull(o.ChangedBy)).Scan(&inserted)
	return inserted, err
}

// A row without a change was written by a release that stored a typed override instead; it is
// skipped until the migration that backfills change runs.
const selectSchedules = `SELECT job, change, changed_by, changed_at FROM {schema}.job_schedules WHERE change IS NOT NULL`

// scheduleChange is the JSON of the change column: the admin's change, in whole seconds.
type scheduleChange struct {
	EverySeconds int `json:"every_seconds,omitempty"`
	Day          int `json:"day,omitempty"`
	Hour         int `json:"hour,omitempty"`
	Minute       int `json:"minute,omitempty"`
}

func changeJSON(c jobkit.ScheduleChange) scheduleChange {
	return scheduleChange{EverySeconds: int(c.Every / time.Second), Day: c.Day, Hour: c.Hour, Minute: c.Minute}
}

func (c scheduleChange) change() jobkit.ScheduleChange {
	return jobkit.ScheduleChange{Every: time.Duration(c.EverySeconds) * time.Second, Day: c.Day, Hour: c.Hour, Minute: c.Minute}
}

type scheduleRow struct {
	Job       jobkit.Key
	Change    scheduleChange
	ChangedBy *string
	ChangedAt time.Time
}

func (r scheduleRow) override() jobkit.Override {
	return jobkit.Override{Change: r.Change.change(), ChangedBy: actorOf(r.ChangedBy), ChangedAt: r.ChangedAt}
}
