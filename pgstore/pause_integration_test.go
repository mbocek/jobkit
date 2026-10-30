//go:build integration

package pgstore_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"edumeal-api/pkg/jobs"
	"edumeal-api/pkg/jobs/pgstore"
)

func truncatePauses(t *testing.T) {
	t.Helper()
	_, err := pool.Exec(context.Background(), `TRUNCATE platform.job_pauses`)
	require.NoError(t, err)
}

func TestPause_ShowsInOverviewWithReasonAndResumeRemovesIt(t *testing.T) {
	truncatePauses(t)
	store := pgstore.New(pool, testCatalog)
	ctx := context.Background()

	by := uuid.New()
	require.NoError(t, store.Pause(ctx, keyNotificationWorker, "  SMTP provider down  ", by))

	ov, err := store.Overview(ctx, 10)
	require.NoError(t, err)
	pause, ok := ov.Pauses[keyNotificationWorker]
	require.True(t, ok)
	require.Equal(t, "SMTP provider down", pause.Reason)
	require.Equal(t, by, pause.PausedBy)
	require.WithinDuration(t, time.Now(), pause.PausedAt, 5*time.Second)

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
	store := pgstore.New(pool, testCatalog)
	ctx := context.Background()

	require.NoError(t, store.Pause(ctx, keyGeocoder, "first", uuid.Nil))
	require.NoError(t, store.Pause(ctx, keyGeocoder, "second", uuid.Nil))

	ov, err := store.Overview(ctx, 10)
	require.NoError(t, err)
	require.Equal(t, "second", ov.Pauses[keyGeocoder].Reason)
}

func TestPause_RefusesMissingAndOverlongReason(t *testing.T) {
	truncatePauses(t)
	store := pgstore.New(pool, testCatalog)
	ctx := context.Background()

	require.ErrorIs(t, store.Pause(ctx, keyGeocoder, "   ", uuid.Nil), jobs.ErrReasonRequired)
	require.ErrorIs(t, store.Pause(ctx, keyGeocoder, strings.Repeat("č", jobs.MaxPauseReasonLen+1), uuid.Nil), jobs.ErrReasonTooLong)
}

func TestPause_RefusesControlCharactersInTheReason(t *testing.T) {
	truncatePauses(t)
	err := pgstore.New(pool, testCatalog).Pause(context.Background(), keyGeocoder, "bad\x00reason", uuid.Nil)
	require.ErrorIs(t, err, jobs.ErrReasonInvalid)
}
