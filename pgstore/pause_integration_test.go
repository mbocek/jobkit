//go:build integration

package pgstore_test

import (
	"context"
	"log/slog"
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

func TestRecorder_RefreshPicksUpPausesMadeElsewhere(t *testing.T) {
	truncatePauses(t)
	ctx := context.Background()
	rec := jobs.NewRecorder(pgstore.New(pool, testCatalog), "api-test", slog.New(slog.DiscardHandler))
	require.NoError(t, rec.RefreshSettings(ctx))
	require.False(t, rec.Paused(keyBankSyncPoller))

	require.NoError(t, pgstore.New(pool, testCatalog).Pause(ctx, keyBankSyncPoller, "bank maintenance", uuid.Nil))
	require.False(t, rec.Paused(keyBankSyncPoller), "another replica's pause lands only on refresh")
	require.NoError(t, rec.RefreshSettings(ctx))
	require.True(t, rec.Paused(keyBankSyncPoller))

	_, err := pgstore.New(pool, testCatalog).Resume(ctx, keyBankSyncPoller)
	require.NoError(t, err)
	require.NoError(t, rec.RefreshSettings(ctx))
	require.False(t, rec.Paused(keyBankSyncPoller))
}

func TestRecorder_FailedRefreshKeepsTheLastKnownPauses(t *testing.T) {
	truncatePauses(t)
	rec := jobs.NewRecorder(pgstore.New(pool, testCatalog), "api-test", slog.New(slog.DiscardHandler))
	rec.SetPaused(keyClosureSweeper, true)

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	require.Error(t, rec.RefreshSettings(cancelled))

	require.True(t, rec.Paused(keyClosureSweeper))
}

func TestNilRecorder_IsNeverPaused(t *testing.T) {
	var rec *jobs.Recorder
	rec.SetPaused(keyGeocoder, true)
	require.NoError(t, rec.RefreshSettings(context.Background()))
	require.False(t, rec.Paused(keyGeocoder))
}

// Run with -race: SetPaused and a refresh share the paused set, and a write during iteration is a
// fatal "concurrent map iteration and map write", not a wrong answer.
func TestRecorder_SetPausedDuringRefreshIsRaceFree(t *testing.T) {
	truncatePauses(t)
	ctx := context.Background()
	require.NoError(t, pgstore.New(pool, testCatalog).Pause(ctx, keyGeocoder, "race", uuid.Nil))
	rec := jobs.NewRecorder(pgstore.New(pool, testCatalog), "api-test", slog.New(slog.DiscardHandler))

	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 300 {
			_ = rec.RefreshSettings(ctx)
		}
	}()
	for i := range 200000 {
		rec.SetPaused(keyClosureSweeper, i%2 == 0)
		_ = rec.Paused(keyGeocoder)
	}
	<-done
}

func TestPause_RefusesControlCharactersInTheReason(t *testing.T) {
	truncatePauses(t)
	err := pgstore.New(pool, testCatalog).Pause(context.Background(), keyGeocoder, "bad\x00reason", uuid.Nil)
	require.ErrorIs(t, err, jobs.ErrReasonInvalid)
}
