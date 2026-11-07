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

func truncatePauses(t *testing.T) {
	t.Helper()
	_, err := pool.Exec(context.Background(), `TRUNCATE platform.job_pauses`)
	require.NoError(t, err)
}

func TestSetPause_StampsTheDatabaseClockAndNilResumes(t *testing.T) {
	truncatePauses(t)
	store := pgstore.New(pool, "")
	ctx := context.Background()

	changed, err := store.SetPause(ctx, keyNotificationWorker, &jobs.Pause{Reason: "SMTP provider down", PausedBy: "admin@example.com", PausedAt: time.Unix(0, 0)})
	require.NoError(t, err)
	require.True(t, changed)

	snap, err := store.Snapshot(ctx, 10)
	require.NoError(t, err)
	pause, ok := snap.Pauses[keyNotificationWorker]
	require.True(t, ok)
	require.Equal(t, "SMTP provider down", pause.Reason)
	require.Equal(t, "admin@example.com", pause.PausedBy)
	require.WithinDuration(t, databaseNow(t), pause.PausedAt, 5*time.Second, "the store's clock, not the caller's")

	wasPaused, err := store.SetPause(ctx, keyNotificationWorker, nil)
	require.NoError(t, err)
	require.True(t, wasPaused)
	snap, err = store.Snapshot(ctx, 10)
	require.NoError(t, err)
	require.NotContains(t, snap.Pauses, keyNotificationWorker)

	wasPaused, err = store.SetPause(ctx, keyNotificationWorker, nil)
	require.NoError(t, err)
	require.False(t, wasPaused, "resuming a running job is a no-op")
}
