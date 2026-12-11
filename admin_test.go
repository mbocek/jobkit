package jobkit_test

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/mbocek/jobkit"
	"github.com/mbocek/jobkit/memstore"
)

type adminHarness struct {
	sched    *jobkit.Scheduler
	rec      *jobkit.Recorder
	settings *jobkit.SettingsCache
}

func newAdminHarness(t *testing.T) *adminHarness {
	t.Helper()
	travelTo(time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC))
	sched := jobkit.New(jobkit.Config{
		Catalog: testDefinitions(),
		Store:   memstore.New(),
		Host:    "test",
		Log:     slog.New(slog.DiscardHandler),
	})
	return &adminHarness{sched: sched, rec: sched.Recorder(), settings: sched.Settings()}
}

func (h *adminHarness) register(key jobkit.Key) {
	h.sched.Register(jobkit.Job{Key: key, Runner: jobkit.RunnerFunc(func(context.Context, jobkit.Handle) {})})
}

func (h *adminHarness) view(t *testing.T, key jobkit.Key) jobkit.JobView {
	t.Helper()
	views, err := h.sched.Overview(t.Context(), 10)
	require.NoError(t, err)
	for _, v := range views {
		if v.Definition.Key == key {
			return v
		}
	}
	t.Fatalf("%s is not in the overview", key)
	return jobkit.JobView{}
}

func TestScheduler_RefusesAJobOutsideTheCatalog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAdminHarness(t)
		ctx := t.Context()
		unknown := jobkit.Key("nope")

		_, err := h.sched.Pause(ctx, unknown, "maintenance", "")
		require.ErrorIs(t, err, jobkit.ErrUnknownJob)
		_, err = h.sched.Resume(ctx, unknown)
		require.ErrorIs(t, err, jobkit.ErrUnknownJob)
		_, err = h.sched.SetSchedule(ctx, unknown, jobkit.ScheduleChange{Every: time.Minute}, "")
		require.ErrorIs(t, err, jobkit.ErrUnknownJob)
		_, err = h.sched.ResetSchedule(ctx, unknown)
		require.ErrorIs(t, err, jobkit.ErrUnknownJob)
	})
}

func TestScheduler_PauseTakesEffectOnThisReplicaAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAdminHarness(t)
		by := uuid.NewString()

		reason, err := h.sched.Pause(t.Context(), testInterval, "  bank outage  ", by)

		require.NoError(t, err)
		require.Equal(t, "bank outage", reason, "the reason comes back as it was stored")
		require.True(t, h.settings.Paused(testInterval), "without waiting for the settings refresh")
		pause := h.view(t, testInterval).Pause
		require.NotNil(t, pause)
		require.Equal(t, by, pause.PausedBy)
	})
}

func TestScheduler_PauseRefusesAnUnusableReasonAndChangesNothing(t *testing.T) {
	cases := map[string]struct {
		reason string
		want   error
	}{
		"blank":             {"   ", jobkit.ErrReasonRequired},
		"too long":          {strings.Repeat("č", jobkit.MaxPauseReasonLen+1), jobkit.ErrReasonTooLong},
		"control character": {"bad\x00reason", jobkit.ErrReasonInvalid},
		"invalid UTF-8":     {"bad\xffreason", jobkit.ErrReasonInvalid},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newAdminHarness(t)

				_, err := h.sched.Pause(t.Context(), testInterval, tc.reason, "")

				require.ErrorIs(t, err, tc.want)
				require.False(t, h.settings.Paused(testInterval))
				require.Nil(t, h.view(t, testInterval).Pause)
			})
		})
	}
}

func TestScheduler_RefusesAnUnprintableActorAndChangesNothing(t *testing.T) {
	for name, by := range map[string]string{
		"invalid UTF-8":     "admin\xff",
		"control character": "admin\x00",
		"too long":          strings.Repeat("a", 201),
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newAdminHarness(t)

				_, pauseErr := h.sched.Pause(t.Context(), testInterval, "maintenance", by)
				_, scheduleErr := h.sched.SetSchedule(t.Context(), testInterval, jobkit.ScheduleChange{Every: 10 * time.Minute}, by)

				require.ErrorIs(t, pauseErr, jobkit.ErrActorInvalid)
				require.ErrorIs(t, scheduleErr, jobkit.ErrActorInvalid)
				view := h.view(t, testInterval)
				require.Nil(t, view.Pause)
				require.False(t, view.ScheduleOverridden)
			})
		})
	}
}

func TestScheduler_ResumeReportsWhetherTheJobWasPaused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAdminHarness(t)
		ctx := t.Context()
		_, err := h.sched.Pause(ctx, testInterval, "maintenance", "")
		require.NoError(t, err)

		wasPaused, err := h.sched.Resume(ctx, testInterval)
		require.NoError(t, err)
		require.True(t, wasPaused)
		require.False(t, h.settings.Paused(testInterval))

		wasPaused, err = h.sched.Resume(ctx, testInterval)
		require.NoError(t, err)
		require.False(t, wasPaused)
	})
}

func TestScheduler_SetScheduleStoresTheValidatedOverrideAndAppliesIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAdminHarness(t)

		stored, err := h.sched.SetSchedule(t.Context(), testDaily, jobkit.ScheduleChange{Hour: 5, Minute: 15}, "")

		require.NoError(t, err)
		require.Equal(t, jobkit.Daily{Hour: 5, Minute: 15, Zone: berlinZone}, stored, "the zone stays the job's own")
		require.Equal(t, stored, h.settings.ScheduleFor(testDefinition(testDaily)))
		view := h.view(t, testDaily)
		require.True(t, view.ScheduleOverridden)
		require.Equal(t, stored, view.Schedule)
		require.Equal(t, jobkit.Daily{Hour: 4, Zone: berlinZone}, view.Definition.Schedule, "the default stays readable")
	})
}

func TestScheduler_SetScheduleOutOfRangeChangesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAdminHarness(t)

		_, err := h.sched.SetSchedule(t.Context(), testInterval, jobkit.ScheduleChange{Every: 2 * time.Hour}, "")

		require.ErrorIs(t, err, jobkit.ErrScheduleInvalid)
		require.False(t, h.view(t, testInterval).ScheduleOverridden)
	})
}

func TestScheduler_ResetScheduleReturnsTheJobToItsDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAdminHarness(t)
		ctx := t.Context()
		_, err := h.sched.SetSchedule(ctx, testInterval, jobkit.ScheduleChange{Every: 10 * time.Minute}, "")
		require.NoError(t, err)

		removed, err := h.sched.ResetSchedule(ctx, testInterval)

		require.NoError(t, err)
		require.True(t, removed)
		require.Equal(t, testDefinition(testInterval).Schedule, h.settings.ScheduleFor(testDefinition(testInterval)))
		require.False(t, h.view(t, testInterval).ScheduleOverridden)
	})
}

func TestScheduler_OverviewListsTheCatalogInOrderStartedOrNot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAdminHarness(t)
		h.register(testInterval)

		views, err := h.sched.Overview(t.Context(), 10)

		require.NoError(t, err)
		require.Len(t, views, 2)
		require.Equal(t, testDaily, views[0].Definition.Key)
		require.False(t, views[0].Started)
		require.Equal(t, jobkit.HealthNotStarted, views[0].Health)
		require.Equal(t, testInterval, views[1].Definition.Key)
		require.Equal(t, jobkit.HealthNever, views[1].Health)
	})
}

func TestScheduler_OverviewOverrideStretchesTheSilenceBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAdminHarness(t)
		h.register(testInterval)
		_, err := h.sched.SetSchedule(t.Context(), testInterval, jobkit.ScheduleChange{Every: 10 * time.Minute}, "")
		require.NoError(t, err)
		h.rec.Beat(t.Context(), testInterval, nil)

		time.Sleep(20 * time.Minute)
		view := h.view(t, testInterval)

		require.Equal(t, 50*time.Minute, view.MaxSilence, "10x the interval, 10x the 5 min budget")
		require.Equal(t, jobkit.HealthOK, view.Health, "silent for 20 min is within the stretched budget")
	})
}

func TestScheduler_OverviewKeepsThePolledJobsBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAdminHarness(t)
		h.sched.Register(jobkit.Job{Key: testInterval, Runner: jobkit.Polled{Every: time.Minute, Do: func(context.Context, jobkit.Cycle) error { return nil }}})
		_, err := h.sched.SetSchedule(t.Context(), testInterval, jobkit.ScheduleChange{Every: 10 * time.Minute}, "")
		require.NoError(t, err)

		require.Equal(t, 5*time.Minute, h.view(t, testInterval).MaxSilence,
			"a polled job beats every poll, whatever interval the admin set")
	})
}

func TestScheduler_OverviewPausedOverridesStale(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAdminHarness(t)
		h.register(testInterval)
		h.rec.Beat(t.Context(), testInterval, nil)
		_, err := h.sched.Pause(t.Context(), testInterval, "maintenance", "")
		require.NoError(t, err)

		time.Sleep(time.Hour)

		require.Equal(t, jobkit.HealthPaused, h.view(t, testInterval).Health, "a paused job is silent on purpose")
	})
}

func TestScheduler_OverviewNotStartedWinsOverPaused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAdminHarness(t)
		_, err := h.sched.Pause(t.Context(), testInterval, "maintenance", "")
		require.NoError(t, err)

		view := h.view(t, testInterval)

		require.NotNil(t, view.Pause)
		require.Equal(t, jobkit.HealthNotStarted, view.Health, "this replica does not run the job at all")
	})
}

func TestScheduler_OverviewCarriesStatusRunsAndHealthOfAFailedRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAdminHarness(t)
		h.register(testDaily)
		h.rec.RecordRun(t.Context(), testDaily, time.Now(), context.DeadlineExceeded)

		view := h.view(t, testDaily)

		require.NotNil(t, view.Status)
		require.Len(t, view.Runs, 1)
		require.Equal(t, jobkit.RunFailed, view.Runs[0].Status)
		require.Equal(t, jobkit.HealthFailing, view.Health)
	})
}

func TestScheduler_RunReceivesTheScheduleInForce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newAdminHarness(t)
		_, err := h.sched.SetSchedule(t.Context(), testInterval, jobkit.ScheduleChange{Every: 10 * time.Minute}, "")
		require.NoError(t, err)
		got := make(chan jobkit.Schedule, 1)
		h.sched.Register(jobkit.Job{Key: testInterval, Runner: jobkit.Polled{Every: time.Minute, RunAtStart: true, Do: func(_ context.Context, cycle jobkit.Cycle) error {
			select {
			case got <- cycle.Schedule:
			default:
			}
			return nil
		}}})

		ctx, cancel := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		wg.Go(func() { h.sched.Run(ctx) })
		t.Cleanup(func() { cancel(); wg.Wait() })

		require.Equal(t, jobkit.Interval{Every: 10 * time.Minute}, <-got, "a polled job decides what is due from the admin's interval")
	})
}
