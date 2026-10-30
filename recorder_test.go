package jobs_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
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

func recorderDefinitions() []jobs.Definition {
	return []jobs.Definition{
		{Key: recCleanup, Kind: jobs.KindRun, Schedule: jobs.Every(24 * time.Hour), MaxSilence: 26 * time.Hour, Editable: true, MinEvery: time.Hour, MaxEvery: 7 * 24 * time.Hour},
		{Key: recDigest, Kind: jobs.KindRun, Schedule: jobs.Daily(6, 0, "Europe/Prague"), MaxSilence: 26 * time.Hour, Editable: true},
		{Key: recPoller, Kind: jobs.KindPoller, Schedule: jobs.Every(10 * time.Second), MaxSilence: 5 * time.Minute},
	}
}

func newMemRecorder(clock jobs.Clock) (*jobs.Recorder, *memstore.Store) {
	store := memstore.New(recorderDefinitions())
	return jobs.NewRecorder(store, "api-test", slog.New(slog.DiscardHandler), jobs.WithClock(clock)), store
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
	clock := &fakeClock{now: time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC)}
	rec, store := newMemRecorder(clock)
	started := clock.Now().Add(-3 * time.Second)

	rec.RecordRunItems(context.Background(), recCleanup, started, 42, nil)

	ov := memOverview(t, store)
	runs := ov.Runs[recCleanup]
	require.Len(t, runs, 1)
	require.Equal(t, jobs.RunOK, runs[0].Status)
	require.NotNil(t, runs[0].Items)
	require.Equal(t, 42, *runs[0].Items)
	require.Equal(t, "api-test", runs[0].Host)
	require.Equal(t, started, runs[0].StartedAt)
	require.Equal(t, clock.Now(), runs[0].FinishedAt)

	status, ok := ov.Statuses[recCleanup]
	require.True(t, ok)
	require.NotNil(t, status.LastOKAt)
	require.Nil(t, status.LastErrorAt)
	require.Equal(t, clock.Now(), status.LastBeatAt)
}

func TestRecordRun_FailureKeepsErrorAndNoItems(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC)}
	rec, store := newMemRecorder(clock)

	rec.RecordRun(context.Background(), recDigest, clock.Now().Add(-time.Second), errors.New("feed 503"))

	ov := memOverview(t, store)
	runs := ov.Runs[recDigest]
	require.Len(t, runs, 1)
	require.Equal(t, jobs.RunFailed, runs[0].Status)
	require.Nil(t, runs[0].Items)
	require.Contains(t, runs[0].Error, "feed 503")

	status := ov.Statuses[recDigest]
	require.NotNil(t, status.LastErrorAt)
	require.Contains(t, status.LastError, "feed 503")
}

func TestRecordRun_CancelledContextIsInterruptedAndStillWritten(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC)}
	rec, store := newMemRecorder(clock)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	rec.RecordRun(ctx, recDigest, clock.Now().Add(-time.Minute), context.Canceled)

	runs := memOverview(t, store).Runs[recDigest]
	require.Len(t, runs, 1)
	require.Equal(t, jobs.RunInterrupted, runs[0].Status)
}

func TestRecordRun_KeepsNinetyDaysOfRuns(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC)}
	rec, store := newMemRecorder(clock)
	ctx := context.Background()
	for _, seed := range []struct {
		host string
		age  time.Duration
	}{{"old", 91 * 24 * time.Hour}, {"kept", 89 * 24 * time.Hour}} {
		at := clock.Now().Add(-seed.age)
		require.NoError(t, store.WriteRun(ctx, jobs.RunRecord{
			Job: recCleanup, StartedAt: at, FinishedAt: at, Status: jobs.RunOK, Host: seed.host,
		}, 1000*24*time.Hour))
	}

	rec.RecordRunItems(ctx, recCleanup, clock.Now(), 0, nil)

	hosts := make([]string, 0, 2)
	for _, run := range memOverview(t, store).Runs[recCleanup] {
		hosts = append(hosts, run.Host)
	}
	require.Equal(t, []string{"api-test", "kept"}, hosts)
}

func TestBeat_ThrottledToOneWritePerMinuteWhileOutcomeHolds(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC)}
	rec, store := newMemRecorder(clock)
	first := clock.Now()

	rec.Beat(context.Background(), recPoller, nil)
	clock.Advance(30 * time.Second)
	rec.Beat(context.Background(), recPoller, nil)

	status := memOverview(t, store).Statuses[recPoller]
	require.Equal(t, first, status.LastBeatAt, "second beat inside the minute is not written")

	clock.Advance(31 * time.Second)
	rec.Beat(context.Background(), recPoller, nil)

	status = memOverview(t, store).Statuses[recPoller]
	require.Equal(t, clock.Now(), status.LastBeatAt)
}

func TestBeat_OutcomeChangeIsWrittenImmediately(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC)}
	rec, store := newMemRecorder(clock)

	rec.Beat(context.Background(), recPoller, nil)
	clock.Advance(5 * time.Second)
	rec.Beat(context.Background(), recPoller, errors.New("db gone"))

	status := memOverview(t, store).Statuses[recPoller]
	require.NotNil(t, status.LastErrorAt)
	require.Equal(t, clock.Now(), *status.LastErrorAt)
	require.Contains(t, status.LastError, "db gone")

	clock.Advance(5 * time.Second)
	rec.Beat(context.Background(), recPoller, nil)

	status = memOverview(t, store).Statuses[recPoller]
	require.Equal(t, clock.Now(), *status.LastOKAt, "recovery is written at once too")
	require.Contains(t, status.LastError, "db gone", "the last error stays visible after recovery")
}

func TestBeat_CancelledContextWritesNothing(t *testing.T) {
	rec, store := newMemRecorder(&fakeClock{now: time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC)})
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
	rec, store := newMemRecorder(jobs.SystemClock())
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
	rec, store := newMemRecorder(jobs.SystemClock())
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
	rec, store := newMemRecorder(jobs.SystemClock())
	ctx := context.Background()
	require.Equal(t, 24*time.Hour, rec.EveryFor(recCleanup, 24*time.Hour))

	require.NoError(t, store.SetSchedule(ctx, recCleanup, jobs.Every(15*time.Minute), uuid.Nil))
	require.NoError(t, rec.RefreshSettings(ctx))
	require.Equal(t, 15*time.Minute, rec.EveryFor(recCleanup, 24*time.Hour))

	rec.SetSchedule(recCleanup, nil)
	require.Equal(t, 24*time.Hour, rec.EveryFor(recCleanup, 24*time.Hour))
}

func TestRecorder_WaitForIntervalFollowsAShorterOverride(t *testing.T) {
	start := time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC)
	clock := &fakeClock{now: start}
	rec, _ := newMemRecorder(clock)
	override := jobs.Every(time.Minute)
	rec.SetSchedule(recCleanup, &override)

	done := make(chan bool, 1)
	go func() { done <- rec.WaitForInterval(context.Background(), recCleanup, 24*time.Hour, start) }()

	clock.awaitSleeper(t)
	clock.Advance(30 * time.Second)
	clock.awaitSleeper(t)
	clock.Advance(30 * time.Second)

	select {
	case ok := <-done:
		require.True(t, ok)
	case <-time.After(2 * time.Second):
		t.Fatal("the day-long default applied instead of the one-minute override")
	}
}

func TestRecorder_WaitForIntervalStopsWithTheContext(t *testing.T) {
	rec, _ := newMemRecorder(&fakeClock{now: time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC)})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	require.False(t, rec.WaitForInterval(ctx, recCleanup, time.Hour, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC)))
}

func TestRecorder_LastRunAtSeedsTheSameDayGuard(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC)}
	rec, store := newMemRecorder(clock)
	ctx := context.Background()
	require.True(t, rec.LastRunAt(ctx, recDigest).IsZero())

	ok := clock.Now().Add(-2 * time.Hour)
	interrupted := clock.Now().Add(-time.Hour)
	require.NoError(t, store.WriteRun(ctx, jobs.RunRecord{Job: recDigest, StartedAt: ok, FinishedAt: ok, Status: jobs.RunOK, Host: "a"}, 90*24*time.Hour))
	require.NoError(t, store.WriteRun(ctx, jobs.RunRecord{Job: recDigest, StartedAt: interrupted, FinishedAt: interrupted, Status: jobs.RunInterrupted, Host: "a"}, 90*24*time.Hour))

	require.Equal(t, ok, rec.LastRunAt(ctx, recDigest),
		"an interrupted run did not do the work and must not block a re-run today")
}

func TestRecorder_LastRunAtIsZeroWhenTheReadFails(t *testing.T) {
	rec := jobs.NewRecorder(failingStore{}, "api-test", slog.New(slog.DiscardHandler))

	require.True(t, rec.LastRunAt(context.Background(), recDigest).IsZero())
}
