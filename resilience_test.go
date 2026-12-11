package jobkit_test

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/mbocek/jobkit"
	"github.com/mbocek/jobkit/memstore"
)

func TestScheduler_APanickingCycleIsAFailedRunAndTheJobGoesOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		var cycles atomic.Int32
		h.sched.Register(jobkit.Job{Key: schedRun, Runner: jobkit.Periodic{RunAtStart: true, Do: func(context.Context, jobkit.Cycle) error {
			if cycles.Add(1) == 1 {
				panic("nil map")
			}
			return nil
		}}})
		h.start(t)

		settled(t, func() bool { _, runs := h.store.snapshot(); return len(runs) == 1 })
		_, runs := h.store.snapshot()
		require.Equal(t, jobkit.RunFailed, runs[0].Status)
		require.Contains(t, runs[0].Error, "panicked")

		time.Sleep(time.Hour)
		settled(t, func() bool { _, runs := h.store.snapshot(); return len(runs) == 2 })
		_, runs = h.store.snapshot()
		require.Equal(t, jobkit.RunOK, runs[1].Status)
	})
}

func TestScheduler_APanickingRunnerRestartsLaterAndLeavesTheOtherJobsAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		var starts atomic.Int32
		h.sched.Register(jobkit.Job{Key: schedShift, Runner: jobkit.RunnerFunc(func(context.Context, jobkit.Handle) {
			starts.Add(1)
			panic("own loop broke")
		})})
		var cycles atomic.Int32
		h.sched.Register(jobkit.Job{Key: schedPoller, Runner: jobkit.Periodic{Do: func(context.Context, jobkit.Cycle) error {
			cycles.Add(1)
			return nil
		}}})
		h.start(t)

		time.Sleep(20 * time.Second)
		settled(t, func() bool { return cycles.Load() == 1 }, "the other jobs keep running")
		require.Equal(t, int32(1), starts.Load(), "no restart before the first pause has passed")

		time.Sleep(10 * time.Second)
		settled(t, func() bool { return starts.Load() == 2 }, "restarted 30 s after the panic")
		time.Sleep(59 * time.Second)
		require.Equal(t, int32(2), starts.Load(), "the next pause is twice as long")
		time.Sleep(time.Second)
		settled(t, func() bool { return starts.Load() == 3 }, "restarted a minute after the second panic")
	})
}

func TestScheduler_RunTwicePanics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		h.start(t)
		synctest.Wait()

		ended, cancel := context.WithCancel(t.Context())
		cancel()
		require.Panics(t, func() { h.sched.Run(ended) }, "every job would run twice in this process")
	})
}

func TestNew_RefusesAContradictoryWiring(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	cases := map[string]jobkit.Config{
		"no store": {Catalog: nil, Log: log},
		"a day not in every month": {Store: memstore.New(), Log: log, Catalog: []jobkit.Definition{
			{Key: "monthly", Kind: jobkit.KindRun, Schedule: jobkit.Monthly{Day: 31}, MaxSilence: time.Hour},
		}},
		"an hour past the day": {Store: memstore.New(), Log: log, Catalog: []jobkit.Definition{
			{Key: "daily", Kind: jobkit.KindRun, Schedule: jobkit.Daily{Hour: 24}, MaxSilence: time.Hour},
		}},
		"catch-up on an interval": {Store: memstore.New(), Log: log, Catalog: []jobkit.Definition{
			{Key: "interval", Kind: jobkit.KindRun, Schedule: jobkit.Interval{Every: time.Hour}, MaxSilence: time.Hour, CatchUp: time.Hour},
		}},
		"editable without an editable schedule": {Store: memstore.New(), Log: log, Catalog: []jobkit.Definition{
			{Key: "self_paced", Kind: jobkit.KindRun, Schedule: selfPaced{}, MaxSilence: time.Hour, Editable: true},
		}},
		"one key twice": {Store: memstore.New(), Log: log, Catalog: []jobkit.Definition{
			{Key: "twice", Kind: jobkit.KindRun, Schedule: jobkit.Interval{Every: time.Hour}, MaxSilence: time.Hour},
			{Key: "twice", Kind: jobkit.KindPoller, Schedule: jobkit.Interval{Every: time.Minute}, MaxSilence: time.Hour},
		}},
		"no key": {Store: memstore.New(), Log: log, Catalog: []jobkit.Definition{
			{Kind: jobkit.KindRun, Schedule: jobkit.Interval{Every: time.Hour}, MaxSilence: time.Hour},
		}},
		"no kind": {Store: memstore.New(), Log: log, Catalog: []jobkit.Definition{
			{Key: "kindless", Schedule: jobkit.Interval{Every: time.Hour}, MaxSilence: time.Hour},
		}},
		"no schedule": {Store: memstore.New(), Log: log, Catalog: []jobkit.Definition{
			{Key: "unscheduled", Kind: jobkit.KindRun, MaxSilence: time.Hour},
		}},
		"no silence budget": {Store: memstore.New(), Log: log, Catalog: []jobkit.Definition{
			{Key: "silent", Kind: jobkit.KindRun, Schedule: jobkit.Interval{Every: time.Hour}},
		}},
		"a zero interval": {Store: memstore.New(), Log: log, Catalog: []jobkit.Definition{
			{Key: "spinning", Kind: jobkit.KindPoller, Schedule: jobkit.Interval{}, MaxSilence: time.Hour},
		}},
		"an interval outside its own bounds": {Store: memstore.New(), Log: log, Catalog: []jobkit.Definition{
			{Key: "unbounded", Kind: jobkit.KindPoller, Schedule: jobkit.Interval{Every: 2 * time.Hour, Max: time.Hour}, MaxSilence: time.Hour},
		}},
		"a daily poller, which records no run to guard the day with": {Store: memstore.New(), Log: log, Catalog: []jobkit.Definition{
			{Key: "daily_poller", Kind: jobkit.KindPoller, Schedule: jobkit.Daily{Hour: 4}, MaxSilence: 26 * time.Hour},
		}},
		"an interval off its own step": {Store: memstore.New(), Log: log, Catalog: []jobkit.Definition{
			{Key: "off_step", Kind: jobkit.KindPoller, Schedule: jobkit.Interval{Every: 90 * time.Minute, Step: time.Hour}, MaxSilence: time.Hour},
		}},
	}
	for name, cfg := range cases {
		t.Run(name, func(t *testing.T) {
			require.Panics(t, func() { jobkit.New(cfg) })
		})
	}
}

func TestNew_AcceptsCatchUpOnADailyOrMonthlyJob(t *testing.T) {
	require.NotPanics(t, func() {
		jobkit.New(jobkit.Config{Store: memstore.New(), Log: slog.New(slog.DiscardHandler), Catalog: []jobkit.Definition{
			{Key: "daily", Kind: jobkit.KindRun, Schedule: jobkit.Daily{Hour: 4}, MaxSilence: 26 * time.Hour, CatchUp: time.Hour},
			{Key: "monthly", Kind: jobkit.KindRun, Schedule: jobkit.Monthly{Day: 28, Hour: 23, Minute: 59}, MaxSilence: 26 * time.Hour, CatchUp: time.Hour},
		}})
	})
}

// flakyStore fails the settings reads until it is healed.
type flakyStore struct {
	nopStore
	mu     sync.Mutex
	healed bool
}

func (s *flakyStore) heal() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.healed = true
}

func (s *flakyStore) Settings(ctx context.Context) (jobkit.Settings, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.healed {
		return jobkit.Settings{}, errStoreDown
	}
	return s.nopStore.Settings(ctx)
}

func TestSettings_UnreadableAtStartupEveryJobWaitsForTheFirstRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &flakyStore{}
		settings := jobkit.NewSettingsCache(store, slog.New(slog.DiscardHandler))

		settings.LoadAtStartup(t.Context())
		require.True(t, settings.Paused("anything"), "a job paused before the restart must not run")

		store.heal()
		require.NoError(t, settings.Refresh(t.Context()))
		require.False(t, settings.Paused("anything"))
	})
}

func TestSettings_ALocalChangeWhileUnreadableKeepsEveryJobWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		settings := jobkit.NewSettingsCache(&flakyStore{}, slog.New(slog.DiscardHandler))
		settings.LoadAtStartup(t.Context())

		settings.SetPaused("maintenance", true)
		settings.SetPaused("maintenance", false)
		settings.SetSchedule("maintenance", jobkit.ScheduleChange{Every: time.Hour})

		require.True(t, settings.Paused("anything"), "one admin's edit says nothing about the pauses in the store")
	})
}

// stuckStore holds every heartbeat write until its context ends, as a saturated pool does.
type stuckStore struct{ nopStore }

func (stuckStore) WriteBeat(ctx context.Context, _ jobkit.Beat) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestBeat_AStuckWriteGivesUpSoon(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := jobkit.NewRecorder(stuckStore{}, "test", slog.New(slog.DiscardHandler))
		started := time.Now()

		rec.Beat(t.Context(), schedPoller, nil)

		require.LessOrEqual(t, time.Since(started), 5*time.Second, "the job gets back to work")
	})
}

func TestScheduler_RunAtStartCountsTheIntervalFromTheCycleStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		starts := make(chan time.Time, 4)
		h.sched.Register(jobkit.Job{Key: schedPoller, Runner: jobkit.Periodic{RunAtStart: true, Do: func(context.Context, jobkit.Cycle) error {
			starts <- time.Now()
			time.Sleep(5 * time.Second)
			return nil
		}}})
		h.start(t)

		first := received(t, starts)
		time.Sleep(20 * time.Second)
		require.Equal(t, 20*time.Second, received(t, starts).Sub(first), "every cycle starts an interval after the one before")
	})
}

func TestScheduler_ShutdownDuringTheStartupLoadStartsNoJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var cycles atomic.Int32
		sched := jobkit.New(jobkit.Config{Store: &flakyStore{}, Log: slog.New(slog.DiscardHandler), Catalog: []jobkit.Definition{
			{Key: "eager", Kind: jobkit.KindRun, Schedule: jobkit.Interval{Every: time.Hour}, MaxSilence: 3 * time.Hour},
		}})
		sched.Register(jobkit.Job{Key: "eager", Runner: jobkit.Periodic{RunAtStart: true, Do: func(context.Context, jobkit.Cycle) error {
			cycles.Add(1)
			return nil
		}}})
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()

		sched.Run(ctx)

		require.Zero(t, cycles.Load(), "a cycle on a dead context records nothing but a spurious interruption")
	})
}
