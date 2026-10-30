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
