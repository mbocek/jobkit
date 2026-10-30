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
	_, err := s.pool.Exec(ctx, s.sql(`
		INSERT INTO {schema}.job_schedules (job, type, every_seconds, day, hour, minute, zone, changed_by, changed_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now())
		ON CONFLICT (job) DO UPDATE SET type = $2, every_seconds = $3, day = $4, hour = $5, minute = $6,
			zone = $7, changed_by = $8, changed_at = now()`),
		string(key), string(sched.Type), every, day, hour, minute, sched.Zone, byPtr)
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

func scheduleColumns(s jobs.Schedule) (every, day, hour, minute *int) {
	switch s.Type {
	case jobs.ScheduleInterval:
		return &s.EverySeconds, nil, nil, nil
	case jobs.ScheduleMonthly:
		return nil, &s.Day, &s.Hour, &s.Minute
	default:
		return nil, nil, &s.Hour, &s.Minute
	}
}

// A row without a type was written by a release that did not store one; it is skipped until the
// migration that backfills the type runs.
func (s *Store) Schedules(ctx context.Context) (map[jobs.Key]jobs.Schedule, error) {
	rows, err := s.pool.Query(ctx, s.sql(`
		SELECT job, type, coalesce(every_seconds, 0), coalesce(day, 0), coalesce(hour, 0), coalesce(minute, 0), zone
		FROM {schema}.job_schedules
		WHERE type IS NOT NULL`))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[jobs.Key]jobs.Schedule{}
	for rows.Next() {
		var key jobs.Key
		var sched jobs.Schedule
		if err := rows.Scan(&key, &sched.Type, &sched.EverySeconds, &sched.Day, &sched.Hour, &sched.Minute, &sched.Zone); err != nil {
			return nil, err
		}
		out[key] = sched
	}
	return out, rows.Err()
}
