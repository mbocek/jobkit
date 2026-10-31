package pgstore

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"

	"edumeal-api/pkg/jobs"
)

// The type values must match the CHECK on job_schedules.type.
const (
	typeInterval    = "interval"
	typeDaily       = "daily"
	typeMonthly     = "monthly"
	typeWorkingDays = "working_days"
)

// SetSchedule leaves the zone column empty: an override is read in the zone of the job's default.
func (s *Store) SetSchedule(ctx context.Context, key jobs.Key, sched jobs.Schedule, by uuid.UUID) error {
	var byPtr *uuid.UUID
	if by != uuid.Nil {
		byPtr = &by
	}
	row, err := scheduleColumns(sched)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, s.sql(`
		INSERT INTO {schema}.job_schedules (job, type, every_seconds, day, hour, minute, zone, changed_by, changed_at)
		VALUES ($1, $2, $3, $4, $5, $6, '', $7, now())
		ON CONFLICT (job) DO UPDATE SET type = $2, every_seconds = $3, day = $4, hour = $5, minute = $6,
			zone = '', changed_by = $7, changed_at = now()`),
		string(key), row.typ, row.every, row.day, row.hour, row.minute, byPtr)
	return err
}

// ResetSchedule reports whether there was an override to remove.
func (s *Store) ResetSchedule(ctx context.Context, key jobs.Key) (bool, error) {
	tag, err := s.pool.Exec(ctx, s.sql(`DELETE FROM {schema}.job_schedules WHERE job = $1`), string(key))
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

// scheduleRow leaves nil the columns the type does not use, as the CHECK on job_schedules requires.
type scheduleRow struct {
	typ                      string
	every, day, hour, minute *int
}

func scheduleColumns(sched jobs.Schedule) (scheduleRow, error) {
	switch v := sched.(type) {
	case jobs.Interval:
		seconds := int(v.Every / time.Second)
		return scheduleRow{typ: typeInterval, every: &seconds}, nil
	case jobs.Daily:
		return scheduleRow{typ: typeDaily, hour: &v.Hour, minute: &v.Minute}, nil
	case jobs.WorkingDays:
		return scheduleRow{typ: typeWorkingDays, hour: &v.Hour, minute: &v.Minute}, nil
	case jobs.Monthly:
		return scheduleRow{typ: typeMonthly, day: &v.Day, hour: &v.Hour, minute: &v.Minute}, nil
	default:
		return scheduleRow{}, fmt.Errorf("pgstore: a %T schedule cannot be stored", sched)
	}
}

// A row without a type was written by a release that did not store one; it is skipped until the
// migration that backfills the type runs.
func (s *Store) Schedules(ctx context.Context) (map[jobs.Key]jobs.Schedule, error) {
	rows, err := s.pool.Query(ctx, s.sql(`
		SELECT job, type, coalesce(every_seconds, 0), coalesce(day, 0), coalesce(hour, 0), coalesce(minute, 0)
		FROM {schema}.job_schedules
		WHERE type IS NOT NULL`))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[jobs.Key]jobs.Schedule{}
	for rows.Next() {
		var key jobs.Key
		var typ string
		var every, day, hour, minute int
		if err := rows.Scan(&key, &typ, &every, &day, &hour, &minute); err != nil {
			return nil, err
		}
		if sched := scheduleOf(typ, every, day, hour, minute); sched != nil {
			out[key] = sched
		}
	}
	return out, rows.Err()
}

// scheduleOf is nil for a type this release does not know.
func scheduleOf(typ string, everySeconds, day, hour, minute int) jobs.Schedule {
	switch typ {
	case typeInterval:
		return jobs.Interval{Every: time.Duration(everySeconds) * time.Second}
	case typeDaily:
		return jobs.Daily{Hour: hour, Minute: minute}
	case typeWorkingDays:
		return jobs.WorkingDays{Hour: hour, Minute: minute}
	case typeMonthly:
		return jobs.Monthly{Day: day, Hour: hour, Minute: minute}
	default:
		return nil
	}
}
