package jobkit_test

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/mbocek/jobkit"
	"github.com/mbocek/jobkit/memstore"
)

func newMemSettings() (*jobkit.SettingsCache, *memstore.Store) {
	store := memstore.New()
	return jobkit.NewSettingsCache(store, slog.New(slog.DiscardHandler)), store
}

func cleanupHandle(settings *jobkit.SettingsCache) jobkit.Handle {
	return jobkit.NewHandle(jobkit.Definition{Key: recCleanup, Schedule: jobkit.Interval{Every: 24 * time.Hour}, Editable: true}, nil, settings)
}

func TestSettings_RefreshPicksUpPausesMadeElsewhere(t *testing.T) {
	settings, store := newMemSettings()
	ctx := context.Background()
	require.NoError(t, settings.Refresh(ctx))
	require.False(t, settings.Paused(recPoller))

	pauseInStore(t, store, recPoller, "bank maintenance")
	require.False(t, settings.Paused(recPoller), "another replica's pause lands only on refresh")
	require.NoError(t, settings.Refresh(ctx))
	require.True(t, settings.Paused(recPoller))

	_, err := store.SetPause(ctx, recPoller, nil)
	require.NoError(t, err)
	require.NoError(t, settings.Refresh(ctx))
	require.False(t, settings.Paused(recPoller))
}

func TestSettings_FailedRefreshKeepsTheLastKnownPauses(t *testing.T) {
	settings := jobkit.NewSettingsCache(failingStore{}, slog.New(slog.DiscardHandler))
	settings.SetPaused(recPoller, true)

	require.ErrorIs(t, settings.Refresh(context.Background()), errStoreDown)

	require.True(t, settings.Paused(recPoller))
}

// Run with -race: SetPaused and a refresh share the paused set, and a write during iteration is a
// fatal "concurrent map iteration and map write", not a wrong answer.
func TestSettings_SetPausedDuringRefreshIsRaceFree(t *testing.T) {
	settings, store := newMemSettings()
	ctx := context.Background()
	pauseInStore(t, store, recPoller, "race")

	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 300 {
			_ = settings.Refresh(ctx)
		}
	}()
	for i := range 200000 {
		settings.SetPaused(recDigest, i%2 == 0)
		_ = settings.Paused(recPoller)
	}
	<-done
}

func TestSettings_RefreshPicksUpScheduleOverrides(t *testing.T) {
	settings, store := newMemSettings()
	ctx := context.Background()
	job := cleanupHandle(settings)
	require.Equal(t, jobkit.Interval{Every: 24 * time.Hour}, job.Schedule())

	overrideInStore(t, store, recCleanup, jobkit.ScheduleChange{Every: 15 * time.Minute})
	require.NoError(t, settings.Refresh(ctx))
	require.Equal(t, jobkit.Interval{Every: 15 * time.Minute}, job.Schedule())

	settings.ResetSchedule(recCleanup)
	require.Equal(t, jobkit.Interval{Every: 24 * time.Hour}, job.Schedule())
}

func TestSettings_AnOverrideOfAnotherTypeDoesNotApply(t *testing.T) {
	settings, _ := newMemSettings()
	settings.SetSchedule(recCleanup, jobkit.ScheduleChange{Hour: 3})

	require.Equal(t, jobkit.Interval{Every: 24 * time.Hour}, cleanupHandle(settings).Schedule(),
		"an override left by a release where the job had another schedule")
}

func TestWaitForInterval_FollowsAShorterOverride(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC)
		travelTo(start)
		settings, _ := newMemSettings()
		settings.SetSchedule(recCleanup, jobkit.ScheduleChange{Every: time.Minute})

		done := make(chan bool, 1)
		go func() { done <- jobkit.WaitForInterval(context.Background(), cleanupHandle(settings), start) }()

		time.Sleep(time.Minute)

		require.True(t, received(t, done), "the day-long default applied instead of the one-minute override")
	})
}

func TestWaitForInterval_StopsWithTheContext(t *testing.T) {
	settings, _ := newMemSettings()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	require.False(t, jobkit.WaitForInterval(ctx, cleanupHandle(settings), time.Now()))
}

func TestWaitForInterval_TakesAShorterOverrideAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		settings, _ := newMemSettings()
		since := time.Now()
		done := make(chan bool, 1)
		go func() { done <- jobkit.WaitForInterval(t.Context(), cleanupHandle(settings), since) }()
		synctest.Wait()

		time.Sleep(time.Second)
		settings.SetSchedule(recCleanup, jobkit.ScheduleChange{Every: 2 * time.Second})
		time.Sleep(time.Second)

		require.True(t, received(t, done), "the override counts from since, not from the next wake")
	})
}

func TestHandle_LastRunSkipsAnInterruptedRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		travelTo(time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		rec, store := newMemRecorder()
		job := jobkit.NewHandle(jobkit.Definition{Key: recDigest}, rec, nil)
		ctx := context.Background()
		last, err := job.LastRun(ctx)
		require.NoError(t, err)
		require.True(t, last.IsZero())

		ok := time.Now().Add(-2 * time.Hour)
		interrupted := time.Now().Add(-time.Hour)
		require.NoError(t, store.WriteRun(ctx, jobkit.Run{Job: recDigest, StartedAt: ok, FinishedAt: ok, Status: jobkit.RunOK, Host: "a"}, 90*24*time.Hour))
		require.NoError(t, store.WriteRun(ctx, jobkit.Run{Job: recDigest, StartedAt: interrupted, FinishedAt: interrupted, Status: jobkit.RunInterrupted, Host: "a"}, 90*24*time.Hour))

		last, err = job.LastRun(ctx)
		require.NoError(t, err)
		require.Equal(t, ok, last, "an interrupted run did not do the work and must not block a re-run today")
	})
}

func TestHandle_LastRunReportsAFailedRead(t *testing.T) {
	rec := jobkit.NewRecorder(failingStore{}, "api-test", slog.New(slog.DiscardHandler))

	_, err := jobkit.NewHandle(jobkit.Definition{Key: recDigest}, rec, nil).LastRun(context.Background())

	require.ErrorIs(t, err, errStoreDown)
}

func TestHandle_ChangedFiresOnAPauseAndNotOnARefreshOfTheSameSettings(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAdminHarness(t)
		h.register(testInterval)
		changed := make(chan struct{}, 1)
		h.sched.Register(jobkit.Job{Key: testDaily, Runner: jobkit.RunnerFunc(func(ctx context.Context, job jobkit.Handle) {
			for {
				select {
				case <-ctx.Done():
					return
				case <-job.Changed():
					changed <- struct{}{}
				}
			}
		})})
		ctx, cancel := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		wg.Go(func() { h.sched.Run(ctx) })
		t.Cleanup(func() { cancel(); wg.Wait() })
		synctest.Wait()

		time.Sleep(time.Minute) // two settings refreshes with nothing new
		synctest.Wait()
		require.Empty(t, changed)

		_, err := h.sched.Pause(t.Context(), testInterval, "maintenance", "")
		require.NoError(t, err)
		received(t, changed)
	})
}

func pauseInStore(t *testing.T, store jobkit.Store, key jobkit.Key, reason string) {
	t.Helper()
	_, err := store.SetPause(context.Background(), key, &jobkit.Pause{Reason: reason})
	require.NoError(t, err)
}

func overrideInStore(t *testing.T, store jobkit.Store, key jobkit.Key, change jobkit.ScheduleChange) {
	t.Helper()
	_, err := store.SetSchedule(context.Background(), key, &jobkit.Override{Change: change})
	require.NoError(t, err)
}
