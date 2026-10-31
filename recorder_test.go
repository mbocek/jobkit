package jobs_test

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"edumeal-api/pkg/jobs"
	"edumeal-api/pkg/jobs/memstore"
)

const (
	recCleanup jobs.Key = "rec_cleanup"
	recDigest  jobs.Key = "rec_digest"
	recPoller  jobs.Key = "rec_poller"
)

func newMemRecorder() (*jobs.Recorder, *memstore.Store) {
	store := memstore.New()
	return jobs.NewRecorder(store, "api-test", slog.New(slog.DiscardHandler)), store
}

func memOverview(t *testing.T, store jobs.Store) jobs.Overview {
	t.Helper()
	ov, err := store.Overview(context.Background(), 10)
	require.NoError(t, err)
	return ov
}

// failingStore fails every read the recorder makes, as an unreachable database would.
type failingStore struct{ nopStore }

var errStoreDown = errors.New("store down")

func (failingStore) LastRunAt(context.Context, jobs.Key) (time.Time, error) {
	return time.Time{}, errStoreDown
}
func (failingStore) PausedKeys(context.Context) (map[jobs.Key]bool, error) { return nil, errStoreDown }
func (failingStore) Schedules(context.Context) (map[jobs.Key]jobs.Schedule, error) {
	return nil, errStoreDown
}

func TestRecordRunItems_WritesRunAndStatus(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		travelTo(time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		rec, store := newMemRecorder()
		started := time.Now().Add(-3 * time.Second)

		rec.RecordRunItems(context.Background(), recCleanup, started, 42, nil)

		ov := memOverview(t, store)
		runs := ov.Runs[recCleanup]
		require.Len(t, runs, 1)
		require.Equal(t, jobs.RunOK, runs[0].Status)
		require.NotNil(t, runs[0].Items)
		require.Equal(t, 42, *runs[0].Items)
		require.Equal(t, "api-test", runs[0].Host)
		require.Equal(t, started, runs[0].StartedAt)
		require.Equal(t, time.Now(), runs[0].FinishedAt)

		status, ok := ov.Statuses[recCleanup]
		require.True(t, ok)
		require.NotNil(t, status.LastOKAt)
		require.Nil(t, status.LastErrorAt)
		require.Equal(t, time.Now(), status.LastBeatAt)
	})
}

func TestRecordRun_FailureKeepsErrorAndNoItems(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		travelTo(time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		rec, store := newMemRecorder()

		rec.RecordRun(context.Background(), recDigest, time.Now().Add(-time.Second), errors.New("feed 503"))

		ov := memOverview(t, store)
		runs := ov.Runs[recDigest]
		require.Len(t, runs, 1)
		require.Equal(t, jobs.RunFailed, runs[0].Status)
		require.Nil(t, runs[0].Items)
		require.Contains(t, runs[0].Error, "feed 503")

		status := ov.Statuses[recDigest]
		require.NotNil(t, status.LastErrorAt)
		require.Contains(t, status.LastError, "feed 503")
	})
}

func TestRecordRun_CancelledContextIsInterruptedAndStillWritten(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		travelTo(time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		rec, store := newMemRecorder()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		rec.RecordRun(ctx, recDigest, time.Now().Add(-time.Minute), context.Canceled)

		runs := memOverview(t, store).Runs[recDigest]
		require.Len(t, runs, 1)
		require.Equal(t, jobs.RunInterrupted, runs[0].Status)
	})
}

func TestRecordRun_KeepsNinetyDaysOfRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		travelTo(time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		rec, store := newMemRecorder()
		ctx := context.Background()
		for _, seed := range []struct {
			host string
			age  time.Duration
		}{{"old", 91 * 24 * time.Hour}, {"kept", 89 * 24 * time.Hour}} {
			at := time.Now().Add(-seed.age)
			require.NoError(t, store.WriteRun(ctx, jobs.Run{
				Job: recCleanup, StartedAt: at, FinishedAt: at, Status: jobs.RunOK, Host: seed.host,
			}, 1000*24*time.Hour))
		}

		rec.RecordRunItems(ctx, recCleanup, time.Now(), 0, nil)

		hosts := make([]string, 0, 2)
		for _, run := range memOverview(t, store).Runs[recCleanup] {
			hosts = append(hosts, run.Host)
		}
		require.Equal(t, []string{"api-test", "kept"}, hosts)
	})
}

func TestBeat_ThrottledToOneWritePerMinuteWhileOutcomeHolds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		travelTo(time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		rec, store := newMemRecorder()
		first := time.Now()

		rec.Beat(context.Background(), recPoller, nil)
		time.Sleep(30 * time.Second)
		rec.Beat(context.Background(), recPoller, nil)

		status := memOverview(t, store).Statuses[recPoller]
		require.Equal(t, first, status.LastBeatAt, "second beat inside the minute is not written")

		time.Sleep(31 * time.Second)
		rec.Beat(context.Background(), recPoller, nil)

		status = memOverview(t, store).Statuses[recPoller]
		require.Equal(t, time.Now(), status.LastBeatAt)
	})
}

func TestBeat_OutcomeChangeIsWrittenImmediately(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		travelTo(time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		rec, store := newMemRecorder()

		rec.Beat(context.Background(), recPoller, nil)
		time.Sleep(5 * time.Second)
		rec.Beat(context.Background(), recPoller, errors.New("db gone"))

		status := memOverview(t, store).Statuses[recPoller]
		require.NotNil(t, status.LastErrorAt)
		require.Equal(t, time.Now(), *status.LastErrorAt)
		require.Contains(t, status.LastError, "db gone")

		time.Sleep(5 * time.Second)
		rec.Beat(context.Background(), recPoller, nil)

		status = memOverview(t, store).Statuses[recPoller]
		require.Equal(t, time.Now(), *status.LastOKAt, "recovery is written at once too")
		require.Contains(t, status.LastError, "db gone", "the last error stays visible after recovery")
	})
}

func TestBeat_CancelledContextWritesNothing(t *testing.T) {
	rec, store := newMemRecorder()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	rec.Beat(ctx, recPoller, nil)

	_, ok := memOverview(t, store).Statuses[recPoller]
	require.False(t, ok)
}

func TestNilRecorder_RecordsNothingAndIsNeverPaused(t *testing.T) {
	var rec *jobs.Recorder
	ctx := context.Background()

	rec.Beat(ctx, recPoller, nil)
	rec.RecordRun(ctx, recDigest, time.Now(), nil)
	rec.RecordRunItems(ctx, recCleanup, time.Now(), 1, nil)
	rec.SetPaused(recPoller, true)

	require.NoError(t, rec.RefreshSettings(ctx))
	require.False(t, rec.Paused(recPoller))
	require.True(t, rec.LastRunAt(ctx, recDigest).IsZero())
}

func TestRecorder_RefreshPicksUpPausesMadeElsewhere(t *testing.T) {
	rec, store := newMemRecorder()
	ctx := context.Background()
	require.NoError(t, rec.RefreshSettings(ctx))
	require.False(t, rec.Paused(recPoller))

	require.NoError(t, store.Pause(ctx, recPoller, "bank maintenance", uuid.Nil))
	require.False(t, rec.Paused(recPoller), "another replica's pause lands only on refresh")
	require.NoError(t, rec.RefreshSettings(ctx))
	require.True(t, rec.Paused(recPoller))

	_, err := store.Resume(ctx, recPoller)
	require.NoError(t, err)
	require.NoError(t, rec.RefreshSettings(ctx))
	require.False(t, rec.Paused(recPoller))
}

func TestRecorder_FailedRefreshKeepsTheLastKnownPauses(t *testing.T) {
	rec := jobs.NewRecorder(failingStore{}, "api-test", slog.New(slog.DiscardHandler))
	rec.SetPaused(recPoller, true)

	require.ErrorIs(t, rec.RefreshSettings(context.Background()), errStoreDown)

	require.True(t, rec.Paused(recPoller))
}

// Run with -race: SetPaused and a refresh share the paused set, and a write during iteration is a
// fatal "concurrent map iteration and map write", not a wrong answer.
func TestRecorder_SetPausedDuringRefreshIsRaceFree(t *testing.T) {
	rec, store := newMemRecorder()
	ctx := context.Background()
	require.NoError(t, store.Pause(ctx, recPoller, "race", uuid.Nil))

	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 300 {
			_ = rec.RefreshSettings(ctx)
		}
	}()
	for i := range 200000 {
		rec.SetPaused(recDigest, i%2 == 0)
		_ = rec.Paused(recPoller)
	}
	<-done
}

func TestRecorder_RefreshPicksUpScheduleOverrides(t *testing.T) {
	rec, store := newMemRecorder()
	ctx := context.Background()
	require.Equal(t, 24*time.Hour, rec.EveryFor(recCleanup, 24*time.Hour))

	require.NoError(t, store.SetSchedule(ctx, recCleanup, jobs.Interval{Every: 15 * time.Minute}, uuid.Nil))
	require.NoError(t, rec.RefreshSettings(ctx))
	require.Equal(t, 15*time.Minute, rec.EveryFor(recCleanup, 24*time.Hour))

	rec.SetSchedule(recCleanup, nil)
	require.Equal(t, 24*time.Hour, rec.EveryFor(recCleanup, 24*time.Hour))
}

func TestRecorder_WaitForIntervalFollowsAShorterOverride(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC)
		travelTo(start)
		rec, _ := newMemRecorder()
		override := jobs.Interval{Every: time.Minute}
		rec.SetSchedule(recCleanup, override)

		done := make(chan bool, 1)
		go func() { done <- rec.WaitForInterval(context.Background(), recCleanup, 24*time.Hour, start) }()

		time.Sleep(time.Minute)

		require.True(t, received(t, done), "the day-long default applied instead of the one-minute override")
	})
}

func TestRecorder_WaitForIntervalStopsWithTheContext(t *testing.T) {
	rec, _ := newMemRecorder()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	require.False(t, rec.WaitForInterval(ctx, recCleanup, time.Hour, time.Now()))
}

func TestRecorder_LastRunAtSeedsTheSameDayGuard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		travelTo(time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		rec, store := newMemRecorder()
		ctx := context.Background()
		require.True(t, rec.LastRunAt(ctx, recDigest).IsZero())

		ok := time.Now().Add(-2 * time.Hour)
		interrupted := time.Now().Add(-time.Hour)
		require.NoError(t, store.WriteRun(ctx, jobs.Run{Job: recDigest, StartedAt: ok, FinishedAt: ok, Status: jobs.RunOK, Host: "a"}, 90*24*time.Hour))
		require.NoError(t, store.WriteRun(ctx, jobs.Run{Job: recDigest, StartedAt: interrupted, FinishedAt: interrupted, Status: jobs.RunInterrupted, Host: "a"}, 90*24*time.Hour))

		require.Equal(t, ok, rec.LastRunAt(ctx, recDigest),
			"an interrupted run did not do the work and must not block a re-run today")
	})
}

func TestRecorder_LastRunAtIsZeroWhenTheReadFails(t *testing.T) {
	rec := jobs.NewRecorder(failingStore{}, "api-test", slog.New(slog.DiscardHandler))

	require.True(t, rec.LastRunAt(context.Background(), recDigest).IsZero())
}

func TestRecorder_WaitForIntervalTakesAShorterOverrideAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec, _ := newMemRecorder()
		since := time.Now()
		done := make(chan bool, 1)
		go func() { done <- rec.WaitForInterval(t.Context(), recCleanup, 24*time.Hour, since) }()
		synctest.Wait()

		time.Sleep(time.Second)
		rec.SetSchedule(recCleanup, jobs.Interval{Every: 2 * time.Second})
		time.Sleep(time.Second)

		require.True(t, received(t, done), "the override counts from since, not from the next wake")
	})
}

func TestHandle_ChangedFiresOnAPauseAndNotOnARefreshOfTheSameSettings(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAdminHarness(t)
		h.register(testInterval)
		changed := make(chan struct{}, 1)
		h.sched.Register(jobs.Job{Key: testDaily, Runner: jobs.RunnerFunc(func(ctx context.Context, job jobs.Handle) {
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

		_, err := h.sched.Pause(t.Context(), testInterval, "maintenance", uuid.Nil)
		require.NoError(t, err)
		received(t, changed)
	})
}
