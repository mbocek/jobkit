package jobs_test

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/edumeal/edumeal-api/pkg/jobs"
)

const (
	pollShift  jobs.Key = "poll_working_days"
	pollTenant jobs.Key = "poll_per_tenant"
	pollDaily  jobs.Key = "poll_daily"
)

func pollDefinitions() []jobs.Definition {
	return []jobs.Definition{
		{Key: pollShift, Kind: jobs.KindRun, LeaderElected: true, Schedule: selfPaced{Hour: 15}, MaxSilence: 5 * time.Minute},
		{Key: pollTenant, Kind: jobs.KindPoller, LeaderElected: true, Schedule: selfPaced{}, MaxSilence: 35 * time.Minute},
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
	h.sched = jobs.NewScheduler(h.reg, h.store, leaders, slog.New(slog.DiscardHandler))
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

func TestScheduler_SelfPacedJobWithPollRunsEveryPollAndKeepsItsSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newPollHarness(t, jobs.SingleLeader{})
		var cycles atomic.Int32
		h.sched.Register(jobs.Job{Key: pollShift, Runner: jobs.Polled{Every: time.Minute, Do: func(_ context.Context, cycle jobs.Cycle) error {
			require.True(t, cycle.At.IsZero(), "a polled job has no occurrence")
			cycles.Add(1)
			return jobs.ErrNothingDue
		}}})

		j := h.registered(t, pollShift)
		require.True(t, j.Started)
		require.Equal(t, selfPaced{Hour: 15}, j.Definition.Schedule,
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

func TestScheduler_SelfPacedPollerIsAccepted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newPollHarness(t, jobs.SingleLeader{})
		require.NotPanics(t, func() {
			h.sched.Register(jobs.Job{Key: pollTenant, Runner: jobs.Polled{Every: 5 * time.Second, Do: func(context.Context, jobs.Cycle) error {
				return nil
			}}})
		})
		require.True(t, h.registered(t, pollTenant).Started)
	})
}

func TestScheduler_SelfPacedJobsStillNeedAPoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newPollHarness(t, jobs.SingleLeader{})
		noop := func(context.Context, jobs.Cycle) error { return nil }
		require.Panics(t, func() { h.sched.Register(jobs.Job{Key: pollShift, Runner: jobs.Periodic{Do: noop}}) })
		require.Panics(t, func() { h.sched.Register(jobs.Job{Key: pollTenant, Runner: jobs.Periodic{Do: noop}}) })
		require.Panics(t, func() { h.sched.Register(jobs.Job{Key: pollDaily, Runner: jobs.Polled{Every: time.Minute, Do: noop}}) },
			"a calendar job fires at its occurrence, not on a poll")
	})
}

func TestScheduler_EveryLeadershipTermHasAFirstCycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newPollHarness(t, termLeaders{terms: 3})
		var firsts atomic.Int32
		h.sched.Register(jobs.Job{Key: pollTenant, Runner: jobs.Polled{Every: 5 * time.Second, RunAtStart: true, Do: func(_ context.Context, cycle jobs.Cycle) error {
			if cycle.First {
				firsts.Add(1)
			}
			return nil
		}}})
		h.start(t)
		time.Sleep(time.Second)

		settled(t, func() bool { return firsts.Load() == 3 },
			"state a job resets on its first cycle must not survive a lost lease")
	})
}

// selfPaced is a schedule of the application's own: the job decides itself when it is due.
type selfPaced struct{ Hour int }

func (s selfPaced) String() string { return fmt.Sprintf("self-paced at %02d:00", s.Hour) }
