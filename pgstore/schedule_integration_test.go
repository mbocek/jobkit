//go:build integration

package pgstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/edumeal/edumeal-api/pkg/jobs"
	"github.com/edumeal/edumeal-api/pkg/jobs/pgstore"
)

func truncateSchedules(t *testing.T) {
	t.Helper()
	_, err := pool.Exec(context.Background(), `TRUNCATE platform.job_schedules`)
	require.NoError(t, err)
}

func TestSetSchedule_StoresTheChangeAsJSONAnyReleaseCanRead(t *testing.T) {
	truncateSchedules(t)
	ctx := context.Background()
	store := pgstore.New(pool, "")

	_, err := store.SetSchedule(ctx, keyNotificationScheduler, &jobs.Override{Change: jobs.ScheduleChange{Day: 5, Hour: 2, Minute: 30}, ChangedBy: "admin@example.com"})
	require.NoError(t, err)
	_, err = store.SetSchedule(ctx, keyGeocoder, &jobs.Override{Change: jobs.ScheduleChange{Every: 90 * time.Second}})
	require.NoError(t, err)

	var monthly, interval string
	require.NoError(t, pool.QueryRow(ctx, `SELECT change::text FROM platform.job_schedules WHERE job = $1`, string(keyNotificationScheduler)).Scan(&monthly))
	require.NoError(t, pool.QueryRow(ctx, `SELECT change::text FROM platform.job_schedules WHERE job = $1`, string(keyGeocoder)).Scan(&interval))
	require.JSONEq(t, `{"day": 5, "hour": 2, "minute": 30}`, monthly)
	require.JSONEq(t, `{"every_seconds": 90}`, interval)

	snap, err := store.Snapshot(ctx, 10)
	require.NoError(t, err)
	require.Equal(t, jobs.ScheduleChange{Day: 5, Hour: 2, Minute: 30}, snap.Overrides[keyNotificationScheduler].Change)
	require.Equal(t, "admin@example.com", snap.Overrides[keyNotificationScheduler].ChangedBy)
	require.WithinDuration(t, databaseNow(t), snap.Overrides[keyNotificationScheduler].ChangedAt, 5*time.Second)
	require.Equal(t, jobs.ScheduleChange{Every: 90 * time.Second}, snap.Overrides[keyGeocoder].Change)
}

// A row migration 227 backfilled from the typed columns carries the keys the backfill writes, zero
// values included; the store must read it like one of its own.
func TestSetSchedule_ReadsABackfilledRow(t *testing.T) {
	truncateSchedules(t)
	ctx := context.Background()
	_, err := pool.Exec(ctx, `INSERT INTO platform.job_schedules (job, change) VALUES ($1, '{"hour": 0, "minute": 15}')`, string(keyEmailAuditCleanup))
	require.NoError(t, err)

	settings, err := pgstore.New(pool, "").Settings(ctx)

	require.NoError(t, err)
	require.Equal(t, jobs.ScheduleChange{Minute: 15}, settings.Schedules[keyEmailAuditCleanup])
}
