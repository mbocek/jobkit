package jobs_test

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/edumeal/edumeal-api/pkg/jobs"
	"github.com/edumeal/edumeal-api/pkg/jobs/memstore"
)

func TestScheduler_APanickingCycleIsAFailedRunAndTheJobGoesOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		var cycles atomic.Int32
		h.sched.Register(jobs.Job{Key: schedRun, Runner: jobs.Periodic{RunAtStart: true, Do: func(context.Context, jobs.Cycle) error {
			if cycles.Add(1) == 1 {
				panic("nil map")
			}
			return nil
		}}})
		h.start(t)

		settled(t, func() bool { _, runs := h.store.snapshot(); return len(runs) == 1 })
		_, runs := h.store.snapshot()
		require.Equal(t, jobs.RunFailed, runs[0].Status)
		require.Contains(t, runs[0].Error, "panicked")

		time.Sleep(time.Hour)
		settled(t, func() bool { _, runs := h.store.snapshot(); return len(runs) == 2 })
		_, runs = h.store.snapshot()
		require.Equal(t, jobs.RunOK, runs[1].Status)
	})
}

func TestScheduler_APanickingRunnerRestartsLaterAndLeavesTheOtherJobsAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		var starts atomic.Int32
		h.sched.Register(jobs.Job{Key: schedShift, Runner: jobs.RunnerFunc(func(context.Context, jobs.Handle) {
			starts.Add(1)
			panic("own loop broke")
		})})
		var cycles atomic.Int32
		h.sched.Register(jobs.Job{Key: schedPoller, Runner: jobs.Periodic{Do: func(context.Context, jobs.Cycle) error {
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
	cases := map[string]jobs.Config{
		"no store": {Catalog: nil, Log: log},
		"a day not in every month": {Store: memstore.New(), Log: log, Catalog: []jobs.Definition{
			{Key: "monthly", Kind: jobs.KindRun, Schedule: jobs.Monthly{Day: 31}, MaxSilence: time.Hour},
		}},
		"an hour past the day": {Store: memstore.New(), Log: log, Catalog: []jobs.Definition{
			{Key: "daily", Kind: jobs.KindRun, Schedule: jobs.Daily{Hour: 24}, MaxSilence: time.Hour},
		}},
		"catch-up on an interval": {Store: memstore.New(), Log: log, Catalog: []jobs.Definition{
			{Key: "interval", Kind: jobs.KindRun, Schedule: jobs.Interval{Every: time.Hour}, MaxSilence: time.Hour, CatchUp: time.Hour},
		}},
		"editable without an editable schedule": {Store: memstore.New(), Log: log, Catalog: []jobs.Definition{
			{Key: "self_paced", Kind: jobs.KindRun, Schedule: selfPaced{}, MaxSilence: time.Hour, Editable: true},
		}},
		"one key twice": {Store: memstore.New(), Log: log, Catalog: []jobs.Definition{
			{Key: "twice", Kind: jobs.KindRun, Schedule: jobs.Interval{Every: time.Hour}, MaxSilence: time.Hour},
			{Key: "twice", Kind: jobs.KindPoller, Schedule: jobs.Interval{Every: time.Minute}, MaxSilence: time.Hour},
		}},
		"no key": {Store: memstore.New(), Log: log, Catalog: []jobs.Definition{
			{Kind: jobs.KindRun, Schedule: jobs.Interval{Every: time.Hour}, MaxSilence: time.Hour},
		}},
		"no kind": {Store: memstore.New(), Log: log, Catalog: []jobs.Definition{
			{Key: "kindless", Schedule: jobs.Interval{Every: time.Hour}, MaxSilence: time.Hour},
		}},
		"no schedule": {Store: memstore.New(), Log: log, Catalog: []jobs.Definition{
			{Key: "unscheduled", Kind: jobs.KindRun, MaxSilence: time.Hour},
		}},
		"no silence budget": {Store: memstore.New(), Log: log, Catalog: []jobs.Definition{
			{Key: "silent", Kind: jobs.KindRun, Schedule: jobs.Interval{Every: time.Hour}},
		}},
		"a zero interval": {Store: memstore.New(), Log: log, Catalog: []jobs.Definition{
			{Key: "spinning", Kind: jobs.KindPoller, Schedule: jobs.Interval{}, MaxSilence: time.Hour},
		}},
		"an interval outside its own bounds": {Store: memstore.New(), Log: log, Catalog: []jobs.Definition{
			{Key: "unbounded", Kind: jobs.KindPoller, Schedule: jobs.Interval{Every: 2 * time.Hour, Max: time.Hour}, MaxSilence: time.Hour},
		}},
		"a daily poller, which records no run to guard the day with": {Store: memstore.New(), Log: log, Catalog: []jobs.Definition{
			{Key: "daily_poller", Kind: jobs.KindPoller, Schedule: jobs.Daily{Hour: 4}, MaxSilence: 26 * time.Hour},
		}},
		"an interval off its own step": {Store: memstore.New(), Log: log, Catalog: []jobs.Definition{
			{Key: "off_step", Kind: jobs.KindPoller, Schedule: jobs.Interval{Every: 90 * time.Minute, Step: time.Hour}, MaxSilence: time.Hour},
		}},
	}
	for name, cfg := range cases {
		t.Run(name, func(t *testing.T) {
			require.Panics(t, func() { jobs.New(cfg) })
		})
	}
}

func TestNew_AcceptsCatchUpOnADailyOrMonthlyJob(t *testing.T) {
	require.NotPanics(t, func() {
		jobs.New(jobs.Config{Store: memstore.New(), Log: slog.New(slog.DiscardHandler), Catalog: []jobs.Definition{
			{Key: "daily", Kind: jobs.KindRun, Schedule: jobs.Daily{Hour: 4}, MaxSilence: 26 * time.Hour, CatchUp: time.Hour},
			{Key: "monthly", Kind: jobs.KindRun, Schedule: jobs.Monthly{Day: 28, Hour: 23, Minute: 59}, MaxSilence: 26 * time.Hour, CatchUp: time.Hour},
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

func (s *flakyStore) Settings(ctx context.Context) (jobs.Settings, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.healed {
		return jobs.Settings{}, errStoreDown
	}
	return s.nopStore.Settings(ctx)
}

func TestSettings_UnreadableAtStartupEveryJobWaitsForTheFirstRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &flakyStore{}
		settings := jobs.NewSettingsCache(store, slog.New(slog.DiscardHandler))

		settings.LoadAtStartup(t.Context())
		require.True(t, settings.Paused("anything"), "a job paused before the restart must not run")

		store.heal()
		require.NoError(t, settings.Refresh(t.Context()))
		require.False(t, settings.Paused("anything"))
	})
}

func TestSettings_ALocalChangeWhileUnreadableKeepsEveryJobWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		settings := jobs.NewSettingsCache(&flakyStore{}, slog.New(slog.DiscardHandler))
		settings.LoadAtStartup(t.Context())

		settings.SetPaused("maintenance", true)
		settings.SetPaused("maintenance", false)
		settings.SetSchedule("maintenance", jobs.ScheduleChange{Every: time.Hour})

		require.True(t, settings.Paused("anything"), "one admin's edit says nothing about the pauses in the store")
	})
}

// stuckStore holds every heartbeat write until its context ends, as a saturated pool does.
type stuckStore struct{ nopStore }

func (stuckStore) WriteBeat(ctx context.Context, _ jobs.Beat) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestBeat_AStuckWriteGivesUpSoon(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := jobs.NewRecorder(stuckStore{}, "test", slog.New(slog.DiscardHandler))
		started := time.Now()

		rec.Beat(t.Context(), schedPoller, nil)

		require.LessOrEqual(t, time.Since(started), 5*time.Second, "the job gets back to work")
	})
}

func TestScheduler_RunAtStartCountsTheIntervalFromTheCycleStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		starts := make(chan time.Time, 4)
		h.sched.Register(jobs.Job{Key: schedPoller, Runner: jobs.Periodic{RunAtStart: true, Do: func(context.Context, jobs.Cycle) error {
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
		sched := jobs.New(jobs.Config{Store: &flakyStore{}, Log: slog.New(slog.DiscardHandler), Catalog: []jobs.Definition{
			{Key: "eager", Kind: jobs.KindRun, Schedule: jobs.Interval{Every: time.Hour}, MaxSilence: 3 * time.Hour},
		}})
		sched.Register(jobs.Job{Key: "eager", Runner: jobs.Periodic{RunAtStart: true, Do: func(context.Context, jobs.Cycle) error {
			cycles.Add(1)
			return nil
		}}})
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()

		sched.Run(ctx)

		require.Zero(t, cycles.Load(), "a cycle on a dead context records nothing but a spurious interruption")
	})
}
