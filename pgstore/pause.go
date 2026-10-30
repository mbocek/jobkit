package pgstore

import (
	"context"

	"github.com/google/uuid"

	"edumeal-api/pkg/jobs"
)

// Pausing a paused job replaces its reason.
func (s *Store) Pause(ctx context.Context, key jobs.Key, reason string, by uuid.UUID) error {
	reason, err := jobs.NormalizePauseReason(reason)
	if err != nil {
		return err
	}
	var byPtr *uuid.UUID
	if by != uuid.Nil {
		byPtr = &by
	}
	_, err = s.pool.Exec(ctx, `
		INSERT INTO platform.job_pauses (job, reason, paused_by, paused_at)
		VALUES ($1, $2, $3, now())
		ON CONFLICT (job) DO UPDATE SET reason = $2, paused_by = $3, paused_at = now()`,
		string(key), reason, byPtr)
	return err
}

// Resume reports whether the job was paused at all.
func (s *Store) Resume(ctx context.Context, key jobs.Key) (bool, error) {
	tag, err := s.pool.Exec(ctx, `DELETE FROM platform.job_pauses WHERE job = $1`, string(key))
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func (s *Store) loadPauses(ctx context.Context, into map[jobs.Key]jobs.Pause) error {
	rows, err := s.pool.Query(ctx, `
		SELECT job, reason, paused_by, paused_at FROM platform.job_pauses`)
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
			p.PausedBy = *by
		}
		into[job] = p
	}
	return rows.Err()
}

func (s *Store) PausedKeys(ctx context.Context) (map[jobs.Key]bool, error) {
	rows, err := s.pool.Query(ctx, `SELECT job FROM platform.job_pauses`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	paused := map[jobs.Key]bool{}
	for rows.Next() {
		var job jobs.Key
		if err := rows.Scan(&job); err != nil {
			return nil, err
		}
		paused[job] = true
	}
	return paused, rows.Err()
}
