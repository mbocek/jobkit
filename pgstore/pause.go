package pgstore

import (
	"context"
	"time"

	"github.com/edumeal/edumeal-api/pkg/jobs"
)

// SetPause stamps paused_at on the database clock; pausing a paused job replaces its reason.
func (s *Store) SetPause(ctx context.Context, key jobs.Key, p *jobs.Pause) (bool, error) {
	if p == nil {
		tag, err := s.pool.Exec(ctx, s.sql(`DELETE FROM {schema}.job_pauses WHERE job = $1`), string(key))
		if err != nil {
			return false, err
		}
		return tag.RowsAffected() > 0, nil
	}
	var inserted bool
	err := s.pool.QueryRow(ctx, s.sql(`
		INSERT INTO {schema}.job_pauses (job, reason, paused_by, paused_at)
		VALUES ($1, $2, $3, now())
		ON CONFLICT (job) DO UPDATE SET reason = $2, paused_by = $3, paused_at = now()
		RETURNING xmax = 0`),
		string(key), p.Reason, actorOrNull(p.PausedBy)).Scan(&inserted)
	return inserted, err
}

// actorOrNull keeps the columns NULL for an actor nobody recorded.
func actorOrNull(by string) *string {
	if by == "" {
		return nil
	}
	return &by
}

func actorOf(column *string) string {
	if column == nil {
		return ""
	}
	return *column
}

const selectPauses = `SELECT job, reason, paused_by, paused_at FROM {schema}.job_pauses`

type pauseRow struct {
	Job      jobs.Key
	Reason   string
	PausedBy *string
	PausedAt time.Time
}

func (r pauseRow) pause() jobs.Pause {
	return jobs.Pause{Reason: r.Reason, PausedBy: actorOf(r.PausedBy), PausedAt: r.PausedAt}
}
