package jobkit_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/mbocek/jobkit"
)

func TestScheduler_RegisterRefusesAPollThatWouldSpin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		noop := func(context.Context, jobkit.Cycle) error { return nil }
		require.Panics(t, func() {
			h.sched.Register(jobkit.Job{Key: schedPoller, Runner: jobkit.Polled{Every: -time.Second, Do: noop}})
		})
		require.NotPanics(t, func() {
			h.sched.Register(jobkit.Job{Key: schedPoller, Runner: jobkit.Polled{Every: time.Second, Do: noop}})
		})
	})
}

func TestScheduler_RegisterRefusesAJobRegisteredAlready(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		noop := func(context.Context, jobkit.Cycle) error { return nil }
		h.sched.Register(jobkit.Job{Key: schedPoller, Runner: jobkit.Periodic{Do: noop}})

		require.Panics(t, func() { h.sched.Register(jobkit.Job{Key: schedPoller, Runner: jobkit.Periodic{Do: noop}}) },
			"two runners of one job would record under one key and contend for one lease")
	})
}
