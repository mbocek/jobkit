package jobkit_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/mbocek/jobkit"
	"github.com/mbocek/jobkit/memstore"
)

const (
	recCleanup jobkit.Key = "rec_cleanup"
	recDigest  jobkit.Key = "rec_digest"
	recPoller  jobkit.Key = "rec_poller"
)

func newMemRecorder() (*jobkit.Recorder, *memstore.Store) {
	store := memstore.New()
	return jobkit.NewRecorder(store, "api-test", slog.New(slog.DiscardHandler)), store
}

func memOverview(t *testing.T, store jobkit.Store) jobkit.Snapshot {
	t.Helper()
	ov, err := store.Snapshot(context.Background(), 10)
	require.NoError(t, err)
	return ov
}

// failingStore fails every read the recorder makes, as an unreachable database would.
type failingStore struct{ nopStore }

var errStoreDown = errors.New("store down")

func (failingStore) LastRunAt(context.Context, jobkit.Key) (time.Time, error) {
	return time.Time{}, errStoreDown
}
func (failingStore) Settings(context.Context) (jobkit.Settings, error) {
	return jobkit.Settings{}, errStoreDown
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
		require.Equal(t, jobkit.RunOK, runs[0].Status)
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
		require.Equal(t, jobkit.RunFailed, runs[0].Status)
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
		require.Equal(t, jobkit.RunInterrupted, runs[0].Status)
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
			require.NoError(t, store.WriteRun(ctx, jobkit.Run{
				Job: recCleanup, StartedAt: at, FinishedAt: at, Status: jobkit.RunOK, Host: seed.host,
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

type retentionStore struct {
	nopStore
	retentions chan time.Duration
}

func (s retentionStore) WriteRun(_ context.Context, _ jobkit.Run, retention time.Duration) error {
	s.retentions <- retention
	return nil
}

func TestScheduler_DropsRunsOlderThanTheConfiguredRetention(t *testing.T) {
	for name, tc := range map[string]struct {
		configured, want time.Duration
	}{
		"configured": {7 * 24 * time.Hour, 7 * 24 * time.Hour},
		"default":    {0, 90 * 24 * time.Hour},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := retentionStore{retentions: make(chan time.Duration, 1)}
				sched := jobkit.New(jobkit.Config{Catalog: schedulerDefinitions(), Store: store, RunRetention: tc.configured})
				sched.Register(jobkit.Job{Key: schedRun, Runner: jobkit.Periodic{RunAtStart: true, Do: func(context.Context, jobkit.Cycle) error {
					return nil
				}}})
				ctx, cancel := context.WithCancel(t.Context())
				done := make(chan struct{})
				go func() { sched.Run(ctx); close(done) }()

				require.Equal(t, tc.want, received(t, store.retentions))
				cancel()
				<-done
			})
		})
	}
}

// cancelAwareStore refuses a write on an ended context, as a database driver does.
type cancelAwareStore struct {
	nopStore
	runs chan jobkit.Run
}

func (s cancelAwareStore) WriteRun(ctx context.Context, run jobkit.Run, _ time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.runs <- run
	return nil
}

func TestRecorder_WritesARunCutShortByTheEndOfItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := cancelAwareStore{runs: make(chan jobkit.Run, 1)}
		rec := jobkit.NewRecorder(store, "host-1", slog.New(slog.DiscardHandler))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		rec.RecordRun(ctx, "statements", time.Now(), context.Canceled)

		require.Equal(t, jobkit.RunInterrupted, received(t, store.runs).Status,
			"the work happened; a shutdown must not erase its record")
	})
}
