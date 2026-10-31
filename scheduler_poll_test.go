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

	"edumeal-api/pkg/jobs"
)

const (
	pollWorkingDays jobs.Key = "poll_working_days"
	pollPerTenant   jobs.Key = "poll_per_tenant"
	pollInterval    jobs.Key = "poll_interval"
	pollDaily       jobs.Key = "poll_daily"
)

func pollDefinitions() []jobs.Definition {
	return []jobs.Definition{
		{Key: pollWorkingDays, Kind: jobs.KindRun, LeaderElected: true, Schedule: jobs.WorkingDays{Hour: 15, Zone: berlinZone}, MaxSilence: 5 * time.Minute},
		{Key: pollPerTenant, Kind: jobs.KindPoller, LeaderElected: true, Schedule: jobs.PerTenant{}, MaxSilence: 35 * time.Minute},
		{Key: pollInterval, Kind: jobs.KindPoller, Schedule: jobs.Interval{Every: 10 * time.Minute}, MaxSilence: 32 * time.Minute},
		{Key: pollDaily, Kind: jobs.KindRun, Schedule: jobs.Daily{Hour: 3, Zone: berlinZone}, MaxSilence: 26 * time.Hour},
	}
}

// termLeaders hands out leadership a fixed number of times in a row, as a provider does when a
// replica loses its lease and wins it back.
type termLeaders struct {
	terms int
}

func (p termLeaders) Run(ctx context.Context, _ jobs.Key, fn func(context.Context)) {
	for range p.terms {
		termCtx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { fn(termCtx); close(done) }()
		select {
		case <-ctx.Done():
		case <-time.After(50 * time.Millisecond):
		}
		cancel()
		<-done
	}
}

type pollHarness struct {
	store  *recordingStore
	reg    *jobs.Registry
	sched  *jobs.Scheduler
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func newPollHarness(t *testing.T, leaders jobs.LeaderProvider) *pollHarness {
	t.Helper()
	travelTo(time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
	h := &pollHarness{store: &recordingStore{}}
	h.reg = jobs.NewRegistry(pollDefinitions())
	rec := jobs.NewRecorder(h.store, "test", slog.New(slog.DiscardHandler))
	h.sched = jobs.NewScheduler(h.reg, rec, leaders, slog.New(slog.DiscardHandler))
	return h
}

func (h *pollHarness) start(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	h.wg.Go(func() { h.sched.Run(ctx) })
	t.Cleanup(func() { h.cancel(); h.wg.Wait() })
}

func (h *pollHarness) registered(t *testing.T, key jobs.Key) jobs.RegisteredJob {
	t.Helper()
	for _, j := range h.reg.Jobs() {
		if j.Definition.Key == key {
			return j
		}
	}
	t.Fatalf("%s is not in the registry", key)
	return jobs.RegisteredJob{}
}

func TestScheduler_WorkingDaysJobWithPollRunsEveryPollAndKeepsItsSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newPollHarness(t, jobs.SingleLeader{})
		var cycles atomic.Int32
		h.sched.Register(jobs.Job{Key: pollWorkingDays, Runner: jobs.Periodic{Poll: time.Minute, Do: func(_ context.Context, cycle jobs.Cycle) jobs.Outcome {
			require.True(t, cycle.At.IsZero(), "a polled job has no occurrence")
			cycles.Add(1)
			return jobs.Outcome{Skipped: true}
		}}})

		j := h.registered(t, pollWorkingDays)
		require.True(t, j.Started)
		require.Equal(t, jobs.WorkingDays{Hour: 15, Zone: berlinZone}, j.Definition.Schedule,
			"the admin still sees the send time, not the poll")

		h.start(t)
		synctest.Wait()
		require.Zero(t, cycles.Load(), "without RunAtStart the first cycle waits one poll")
		time.Sleep(time.Minute)
		settled(t, func() bool { return cycles.Load() == 1 })
		synctest.Wait()
		time.Sleep(time.Minute)
		settled(t, func() bool { return cycles.Load() == 2 })
	})
}

func TestScheduler_PerTenantJobWithPollIsAccepted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newPollHarness(t, jobs.SingleLeader{})
		require.NotPanics(t, func() {
			h.sched.Register(jobs.Job{Key: pollPerTenant, Runner: jobs.Periodic{Poll: 5 * time.Second, Do: func(context.Context, jobs.Cycle) jobs.Outcome {
				return jobs.Outcome{}
			}}})
		})
		require.True(t, h.registered(t, pollPerTenant).Started)
	})
}

func TestScheduler_WorkingDaysAndPerTenantStillNeedAPoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newPollHarness(t, jobs.SingleLeader{})
		noop := func(context.Context, jobs.Cycle) jobs.Outcome { return jobs.Outcome{} }
		require.Panics(t, func() { h.sched.Register(jobs.Job{Key: pollWorkingDays, Runner: jobs.Periodic{Do: noop}}) })
		require.Panics(t, func() { h.sched.Register(jobs.Job{Key: pollPerTenant, Runner: jobs.Periodic{Do: noop}}) })
		require.Panics(t, func() { h.sched.Register(jobs.Job{Key: pollDaily, Runner: jobs.Periodic{Poll: time.Minute, Do: noop}}) },
			"a calendar job fires at its occurrence, not on a poll")
	})
}

func TestScheduler_MaxSilenceOverridesTheCatalog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newPollHarness(t, jobs.SingleLeader{})
		configured := jobs.Interval{Every: 30 * time.Second}
		h.sched.Register(jobs.Job{Key: pollInterval, Schedule: configured, MaxSilence: 3*30*time.Second + 2*time.Minute, Runner: jobs.Periodic{Do: func(context.Context, jobs.Cycle) jobs.Outcome { return jobs.Outcome{} }}})

		j := h.registered(t, pollInterval)
		require.Equal(t, configured, j.Definition.Schedule)
		require.Equal(t, 3*30*time.Second+2*time.Minute, j.Definition.MaxSilence)
	})
}

func TestScheduler_MaxSilenceAloneKeepsTheCatalogSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newPollHarness(t, jobs.SingleLeader{})
		h.sched.Register(jobs.Job{Key: pollWorkingDays, MaxSilence: 7 * time.Minute, Runner: jobs.Periodic{Poll: time.Minute, Do: func(context.Context, jobs.Cycle) jobs.Outcome { return jobs.Outcome{} }}})

		j := h.registered(t, pollWorkingDays)
		require.Equal(t, jobs.WorkingDays{Hour: 15, Zone: berlinZone}, j.Definition.Schedule)
		require.Equal(t, 7*time.Minute, j.Definition.MaxSilence)
	})
}

func TestScheduler_NegativeMaxSilenceIsRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newPollHarness(t, jobs.SingleLeader{})
		require.Panics(t, func() {
			h.sched.Register(jobs.Job{Key: pollInterval, MaxSilence: -time.Minute, Runner: jobs.Periodic{Do: func(context.Context, jobs.Cycle) jobs.Outcome {
				return jobs.Outcome{}
			}}})
		})
	})
}

func TestScheduler_OnStartRunsAgainInEveryLeadershipTerm(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newPollHarness(t, termLeaders{terms: 3})
		var starts atomic.Int32
		h.sched.Register(jobs.Job{Key: pollPerTenant, Runner: jobs.Periodic{Poll: 5 * time.Second, OnStart: func(context.Context) { starts.Add(1) }, Do: func(context.Context, jobs.Cycle) jobs.Outcome { return jobs.Outcome{} }}})
		h.start(t)
		time.Sleep(time.Second)

		settled(t, func() bool { return starts.Load() == 3 },
			"state a job resets in OnStart must not survive a lost lease")
	})
}
