package pgstore

import (
	"context"

	"github.com/google/uuid"

	"edumeal-api/pkg/jobs"
)

func (s *Store) SetSchedule(ctx context.Context, key jobs.Key, sched jobs.Schedule, by uuid.UUID) error {
	var byPtr *uuid.UUID
	if by != uuid.Nil {
		byPtr = &by
	}
	every, day, hour, minute := scheduleColumns(sched)
	_, err := s.pool.Exec(ctx, `
		INSERT INTO platform.job_schedules (job, every_seconds, day, hour, minute, changed_by, changed_at)
		VALUES ($1, $2, $3, $4, $5, $6, now())
		ON CONFLICT (job) DO UPDATE SET every_seconds = $2, day = $3, hour = $4, minute = $5,
			changed_by = $6, changed_at = now()`,
		string(key), every, day, hour, minute, byPtr)
	return err
}

// ResetSchedule reports whether there was an override to remove.
func (s *Store) ResetSchedule(ctx context.Context, key jobs.Key) (bool, error) {
	tag, err := s.pool.Exec(ctx, `DELETE FROM platform.job_schedules WHERE job = $1`, string(key))
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func scheduleColumns(s jobs.Schedule) (every, day, hour, minute *int) {
	if s.Type == jobs.ScheduleInterval {
		return &s.EverySeconds, nil, nil, nil
	}
	if s.Type == jobs.ScheduleMonthly {
		day = &s.Day
	}
	return nil, day, &s.Hour, &s.Minute
}

// The row carries no type, so the job's definition decides how its columns read; a row whose
// columns do not fit that type (the catalog changed under it) is ignored.
func (s *Store) Schedules(ctx context.Context) (map[jobs.Key]jobs.Schedule, error) {
	rows, err := s.pool.Query(ctx, `SELECT job, every_seconds, day, hour, minute FROM platform.job_schedules`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[jobs.Key]jobs.Schedule{}
	for rows.Next() {
		var key jobs.Key
		var every, day, hour, minute *int
		if err := rows.Scan(&key, &every, &day, &hour, &minute); err != nil {
			return nil, err
		}
		def, ok := s.defs[key]
		if !ok {
			continue
		}
		if sched, ok := scheduleFromColumns(def, every, day, hour, minute); ok {
			out[key] = sched
		}
	}
	return out, rows.Err()
}

func scheduleFromColumns(def jobs.Definition, every, day, hour, minute *int) (jobs.Schedule, bool) {
	t := def.Schedule.Type
	switch t {
	case jobs.ScheduleInterval:
		if every == nil {
			return jobs.Schedule{}, false
		}
		return jobs.Schedule{Type: t, EverySeconds: *every}, true
	case jobs.ScheduleDaily, jobs.ScheduleWorkingDays:
		if hour == nil || minute == nil {
			return jobs.Schedule{}, false
		}
		return jobs.Schedule{Type: t, Hour: *hour, Minute: *minute, Zone: def.Schedule.Zone}, true
	case jobs.ScheduleMonthly:
		if day == nil || hour == nil || minute == nil {
			return jobs.Schedule{}, false
		}
		return jobs.Monthly(*day, *hour, *minute, def.Schedule.Zone), true
	default:
		return jobs.Schedule{}, false
	}
}
