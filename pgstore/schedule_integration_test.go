//go:build integration

package pgstore_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"edumeal-api/pkg/jobs"
	"edumeal-api/pkg/jobs/pgstore"
)

func truncateSchedules(t *testing.T) {
	t.Helper()
	_, err := pool.Exec(context.Background(), `TRUNCATE platform.job_schedules`)
	require.NoError(t, err)
}

func TestSchedule_OverrideRoundTripsThroughOverviewAndReset(t *testing.T) {
	truncateSchedules(t)
	ctx := context.Background()
	store := pgstore.New(pool, testCatalog)

	require.NoError(t, store.SetSchedule(ctx, keyNotificationScheduler, jobs.Monthly(5, 2, 30, pragueZone), uuid.New()))
	require.NoError(t, store.SetSchedule(ctx, keyGeocoder, jobs.Every(time.Minute), uuid.Nil))

	ov, err := store.Overview(ctx, 10)
	require.NoError(t, err)
	require.Equal(t, jobs.Monthly(5, 2, 30, pragueZone), ov.Schedules[keyNotificationScheduler])
	require.Equal(t, jobs.Every(time.Minute), ov.Schedules[keyGeocoder])

	removed, err := store.ResetSchedule(ctx, keyGeocoder)
	require.NoError(t, err)
	require.True(t, removed)
	removed, err = store.ResetSchedule(ctx, keyGeocoder)
	require.NoError(t, err)
	require.False(t, removed)

	ov, err = store.Overview(ctx, 10)
	require.NoError(t, err)
	require.NotContains(t, ov.Schedules, keyGeocoder)
}

func TestSchedule_RowThatNoLongerFitsTheJobTypeIsIgnored(t *testing.T) {
	truncateSchedules(t)
	_, err := pool.Exec(context.Background(),
		`INSERT INTO platform.job_schedules (job, hour, minute) VALUES ('geocoder', 3, 0)`)
	require.NoError(t, err)

	ov, err := pgstore.New(pool, testCatalog).Overview(context.Background(), 10)
	require.NoError(t, err)
	require.NotContains(t, ov.Schedules, keyGeocoder, "an interval job cannot read a time of day")
}

func TestRecorder_RefreshPicksUpScheduleOverrides(t *testing.T) {
	truncateSchedules(t)
	truncatePauses(t)
	ctx := context.Background()
	rec := jobs.NewRecorder(pgstore.New(pool, testCatalog), "api-test", slog.New(slog.DiscardHandler))
	require.Equal(t, time.Hour, rec.EveryFor(keyIdempotencyCleanup, time.Hour))

	require.NoError(t, pgstore.New(pool, testCatalog).SetSchedule(ctx, keyIdempotencyCleanup, jobs.Every(15*time.Minute), uuid.Nil))
	require.NoError(t, rec.RefreshSettings(ctx))
	require.Equal(t, 15*time.Minute, rec.EveryFor(keyIdempotencyCleanup, time.Hour))

	rec.SetSchedule(keyIdempotencyCleanup, nil)
	require.Equal(t, time.Hour, rec.EveryFor(keyIdempotencyCleanup, time.Hour))
}

func TestRecorder_WaitForIntervalFollowsAShorterOverride(t *testing.T) {
	rec := jobs.NewRecorder(pgstore.New(pool, testCatalog), "api-test", slog.New(slog.DiscardHandler))
	override := jobs.Every(time.Second)
	rec.SetSchedule(keyIdempotencyCleanup, &override)

	start := time.Now()
	require.True(t, rec.WaitForInterval(context.Background(), keyIdempotencyCleanup, time.Hour, start))
	require.Less(t, time.Since(start), 5*time.Second, "the hour default must not apply")
}

func TestRecorder_WaitForIntervalStopsWithTheContext(t *testing.T) {
	rec := jobs.NewRecorder(pgstore.New(pool, testCatalog), "api-test", slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	require.False(t, rec.WaitForInterval(ctx, keyIdempotencyCleanup, time.Hour, time.Now()))
}

func TestRecorder_LastRunAtSeedsTheSameDayGuard(t *testing.T) {
	ctx := context.Background()
	_, err := pool.Exec(ctx, `TRUNCATE platform.job_runs`)
	require.NoError(t, err)
	rec := jobs.NewRecorder(pgstore.New(pool, testCatalog), "api-test", slog.New(slog.DiscardHandler))
	require.True(t, rec.LastRunAt(ctx, keyConsumptionBasketWorker).IsZero())

	_, err = pool.Exec(ctx, `
		INSERT INTO platform.job_runs (job, started_at, finished_at, status, host) VALUES
		('consumption_basket_worker', now() - interval '2 hours', now() - interval '2 hours', 'ok', 'a'),
		('consumption_basket_worker', now() - interval '1 hour', now() - interval '1 hour', 'interrupted', 'a')`)
	require.NoError(t, err)

	last := rec.LastRunAt(ctx, keyConsumptionBasketWorker)
	require.WithinDuration(t, time.Now().Add(-2*time.Hour), last, 5*time.Second,
		"an interrupted run did not do the work and must not block a re-run today")
}
