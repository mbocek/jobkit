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
)

func livenessOf(t *testing.T, sched *jobkit.Scheduler, key jobkit.Key) jobkit.Liveness {
	t.Helper()
	for _, l := range sched.Liveness() {
		if l.Key == key {
			return l
		}
	}
	t.Fatalf("%s is not live", key)
	return jobkit.Liveness{}
}

func TestLiveness_NothingBeforeRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		h.sched.Register(jobkit.Job{Key: schedPoller, Runner: jobkit.Periodic{Do: func(context.Context, jobkit.Cycle) error { return nil }}})

		require.Empty(t, h.sched.Liveness())
	})
}

func TestLiveness_AJobThatNeverBeatsCountsFromTheStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC)
		h := newHarness(t, start)
		h.sched.Register(jobkit.Job{Key: schedShift, Runner: jobkit.RunnerFunc(func(ctx context.Context, _ jobkit.Handle) { <-ctx.Done() })})
		h.start(t)
		synctest.Wait()
		time.Sleep(time.Hour)

		require.WithinDuration(t, start, livenessOf(t, h.sched, schedShift).LastSeenAt, 0)
	})
}

func TestLiveness_FollowsEveryBeatEvenUnwrittenOnes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		h.sched.Register(jobkit.Job{Key: schedPoller, Runner: jobkit.Periodic{Do: func(context.Context, jobkit.Cycle) error { return nil }}})
		h.start(t)

		time.Sleep(40 * time.Second) // two cycles, one beat written: the second is throttled
		synctest.Wait()

		require.WithinDuration(t, time.Now(), livenessOf(t, h.sched, schedPoller).LastSeenAt, 0)
		beats, _ := h.store.snapshot()
		require.Len(t, beats, 1)
	})
}

func TestLiveness_CarriesTheStretchedSilenceAndThePause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		h.store.pause(schedLeader)
		h.sched.Register(jobkit.Job{Key: schedLeader, Runner: jobkit.Periodic{Do: func(context.Context, jobkit.Cycle) error { return nil }}})
		h.start(t)
		synctest.Wait()

		l := livenessOf(t, h.sched, schedLeader)
		require.True(t, l.Paused)
		require.True(t, l.LeaderElected)
		require.Equal(t, 5*time.Minute, l.MaxSilence)
	})
}

func TestOnRun_HearsARunTheStoreRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		travelTo(time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		heard := make(chan jobkit.Run, 1)
		sched := jobkit.New(jobkit.Config{
			Catalog: schedulerDefinitions(),
			Store:   refusingRunStore{},
			Log:     slog.New(slog.DiscardHandler),
			OnRun:   func(r jobkit.Run) { heard <- r },
		})
		sched.Register(jobkit.Job{Key: schedRun, Runner: jobkit.Periodic{RunAtStart: true, Do: func(context.Context, jobkit.Cycle) error {
			return errors.New("boom")
		}}})
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { sched.Run(ctx); close(done) }()

		run := received(t, heard)
		require.Equal(t, schedRun, run.Job)
		require.Equal(t, jobkit.RunFailed, run.Status)
		cancel()
		<-done
	})
}

type refusingRunStore struct{ nopStore }

func (refusingRunStore) WriteRun(context.Context, jobkit.Run, time.Duration) error {
	return errStoreDown
}
