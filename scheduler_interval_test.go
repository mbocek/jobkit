package jobs_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"edumeal-api/pkg/jobs"
)

func TestScheduler_RegisterRefusesAnIntervalThatWouldSpin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		noop := func(context.Context, jobs.Cycle) error { return nil }
		zero := jobs.Interval{Every: 0}

		require.Panics(t, func() { h.sched.Register(jobs.Job{Key: schedPoller, Schedule: zero, Runner: jobs.Periodic{Do: noop}}) })
		require.Panics(t, func() {
			h.sched.Register(jobs.Job{Key: schedPoller, Runner: jobs.Polled{Every: -time.Second, Do: noop}})
		})
		require.NotPanics(t, func() {
			h.sched.Register(jobs.Job{Key: schedPoller, Schedule: zero, Runner: jobs.Polled{Every: time.Second, Do: noop}})
		})
	})
}
