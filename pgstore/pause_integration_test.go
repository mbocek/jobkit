//go:build integration

package pgstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"edumeal-api/pkg/jobs/pgstore"
)

func truncatePauses(t *testing.T) {
	t.Helper()
	_, err := pool.Exec(context.Background(), `TRUNCATE platform.job_pauses`)
	require.NoError(t, err)
}

func TestPause_ShowsInOverviewWithReasonAndResumeRemovesIt(t *testing.T) {
	truncatePauses(t)
	store := pgstore.New(pool, "")
	ctx := context.Background()

	by := uuid.NewString()
	require.NoError(t, store.Pause(ctx, keyNotificationWorker, "SMTP provider down", by))

	ov, err := store.Overview(ctx, 10)
	require.NoError(t, err)
	pause, ok := ov.Pauses[keyNotificationWorker]
	require.True(t, ok)
	require.Equal(t, "SMTP provider down", pause.Reason)
	require.Equal(t, by, pause.PausedBy)
	require.WithinDuration(t, databaseNow(t), pause.PausedAt, 5*time.Second)

	wasPaused, err := store.Resume(ctx, keyNotificationWorker)
	require.NoError(t, err)
	require.True(t, wasPaused)
	ov, err = store.Overview(ctx, 10)
	require.NoError(t, err)
	require.NotContains(t, ov.Pauses, keyNotificationWorker)

	wasPaused, err = store.Resume(ctx, keyNotificationWorker)
	require.NoError(t, err)
	require.False(t, wasPaused, "resuming a running job is a no-op")
}

func TestPause_PausingAgainReplacesTheReason(t *testing.T) {
	truncatePauses(t)
	store := pgstore.New(pool, "")
	ctx := context.Background()

	require.NoError(t, store.Pause(ctx, keyGeocoder, "first", ""))
	require.NoError(t, store.Pause(ctx, keyGeocoder, "second", ""))

	ov, err := store.Overview(ctx, 10)
	require.NoError(t, err)
	require.Equal(t, "second", ov.Pauses[keyGeocoder].Reason)
}

func TestPause_RefusesAnActorThatIsNoUUID(t *testing.T) {
	err := pgstore.New(pool, "").Pause(context.Background(), keyGeocoder, "maintenance", "admin@example.com")

	require.ErrorContains(t, err, "is not a UUID")
}
