//go:build integration

package pgstore_test

import (
	"context"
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
	store := pgstore.New(pool, "")

	require.NoError(t, store.SetSchedule(ctx, keyNotificationScheduler, jobs.Monthly{Day: 5, Hour: 2, Minute: 30}, uuid.NewString()))
	require.NoError(t, store.SetSchedule(ctx, keyGeocoder, jobs.Interval{Every: time.Minute}, ""))

	ov, err := store.Overview(ctx, 10)
	require.NoError(t, err)
	require.Equal(t, jobs.Monthly{Day: 5, Hour: 2, Minute: 30}, ov.Schedules[keyNotificationScheduler])
	require.Equal(t, jobs.Interval{Every: time.Minute}, ov.Schedules[keyGeocoder])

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

func TestSchedule_TableRefusesColumnsThatDoNotFitTheType(t *testing.T) {
	truncateSchedules(t)
	_, err := pool.Exec(context.Background(),
		`INSERT INTO platform.job_schedules (job, type, hour, minute) VALUES ('geocoder', 'interval', 3, 0)`)
	require.ErrorContains(t, err, "job_schedules_columns_fit_type")
}

// Releases before the typed schedule stored the zone of the job's default beside an override.
func TestSchedule_ZoneOfAnOlderReleaseIsNotReadBack(t *testing.T) {
	truncateSchedules(t)
	_, err := pool.Exec(context.Background(),
		`INSERT INTO platform.job_schedules (job, type, hour, minute, zone) VALUES ('whats_new_digest', 'daily', 6, 15, 'Europe/Prague')`)
	require.NoError(t, err)

	got, err := pgstore.New(pool, "").Settings(context.Background())

	require.NoError(t, err)
	require.Equal(t, jobs.Daily{Hour: 6, Minute: 15}, got.Schedules["whats_new_digest"])
}
