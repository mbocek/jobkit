package pgstore

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"edumeal-api/pkg/jobs"
)

// Pausing a paused job replaces its reason.
func (s *Store) Pause(ctx context.Context, key jobs.Key, reason, by string) error {
	actor, err := actorID(by)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, s.sql(`
		INSERT INTO {schema}.job_pauses (job, reason, paused_by, paused_at)
		VALUES ($1, $2, $3, now())
		ON CONFLICT (job) DO UPDATE SET reason = $2, paused_by = $3, paused_at = now()`),
		string(key), reason, actor)
	return err
}

// actorID is the UUID the paused_by and changed_by columns hold; an empty actor is NULL.
func actorID(by string) (uuid.NullUUID, error) {
	if by == "" {
		return uuid.NullUUID{}, nil
	}
	id, err := uuid.Parse(by)
	if err != nil {
		return uuid.NullUUID{}, fmt.Errorf("pgstore: actor %q is not a UUID: %w", by, err)
	}
	return uuid.NullUUID{UUID: id, Valid: true}, nil
}

// Resume reports whether the job was paused at all.
func (s *Store) Resume(ctx context.Context, key jobs.Key) (bool, error) {
	tag, err := s.pool.Exec(ctx, s.sql(`DELETE FROM {schema}.job_pauses WHERE job = $1`), string(key))
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func (s *Store) loadPauses(ctx context.Context, into map[jobs.Key]jobs.Pause) error {
	rows, err := s.pool.Query(ctx, s.sql(`
		SELECT job, reason, paused_by, paused_at FROM {schema}.job_pauses`))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var job jobs.Key
		var p jobs.Pause
		var by *uuid.UUID
		if err := rows.Scan(&job, &p.Reason, &by, &p.PausedAt); err != nil {
			return err
		}
		if by != nil {
			p.PausedBy = by.String()
		}
		into[job] = p
	}
	return rows.Err()
}

func (s *Store) Settings(ctx context.Context) (jobs.Settings, error) {
	settings := jobs.Settings{Paused: map[jobs.Key]bool{}, Schedules: map[jobs.Key]jobs.Schedule{}}
	if err := s.loadPausedKeys(ctx, settings.Paused); err != nil {
		return jobs.Settings{}, err
	}
	if err := s.loadSchedules(ctx, settings.Schedules); err != nil {
		return jobs.Settings{}, err
	}
	return settings, nil
}

func (s *Store) loadPausedKeys(ctx context.Context, into map[jobs.Key]bool) error {
	rows, err := s.pool.Query(ctx, s.sql(`SELECT job FROM {schema}.job_pauses`))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var job jobs.Key
		if err := rows.Scan(&job); err != nil {
			return err
		}
		into[job] = true
	}
	return rows.Err()
}
