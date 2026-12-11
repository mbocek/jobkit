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

// startCatchUpJob starts key at `at` with lastRun on record and returns the occurrences it fires
// for.
func startCatchUpJob(t *testing.T, key jobkit.Key, at, lastRun time.Time, lastRunErr error) (h *harness, fired <-chan time.Time) {
	t.Helper()
	h = newHarness(t, at)
	h.store.lastRun, h.store.lastRunErr = lastRun, lastRunErr
	occurrences := make(chan time.Time, 4)
	h.sched.Register(jobkit.Job{Key: key, Runner: jobkit.Periodic{Do: func(_ context.Context, cycle jobkit.Cycle) error {
		occurrences <- cycle.At
		return nil
	}}})
	h.start(t)
	return h, occurrences
}

func TestCatchUp_AnOccurrenceMissedByARestartRunsAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loc := berlin(t)
		yesterday := time.Date(2026, 10, 28, 4, 0, 1, 0, loc)
		h, fired := startCatchUpJob(t, schedCatch, time.Date(2026, 10, 29, 4, 0, 20, 0, loc), yesterday, nil)

		require.WithinDuration(t, time.Date(2026, 10, 29, 4, 0, 0, 0, loc), received(t, fired), 0,
			"the cycle is for the missed occurrence, not for the moment it caught up")
		settled(t, func() bool { _, runs := h.store.snapshot(); return len(runs) == 1 })

		time.Sleep(time.Hour)
		synctest.Wait()
		require.Empty(t, fired, "the caught-up occurrence does not fire a second time")
	})
}

func TestCatchUp_AMonthlyOccurrenceMissedByADeployRunsAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lastMonth := time.Date(2026, 10, 2, 1, 0, 0, 0, pragueZone)
		_, fired := startCatchUpJob(t, schedMonth, time.Date(2026, 11, 2, 1, 0, 15, 0, pragueZone), lastMonth, nil)

		require.WithinDuration(t, time.Date(2026, 11, 2, 1, 0, 0, 0, pragueZone), received(t, fired), 0)
	})
}

func TestCatchUp_ATimeMovedLaterAfterTheCatchUpDoesNotRunTheDayAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loc := berlin(t)
		yesterday := time.Date(2026, 10, 28, 4, 0, 1, 0, loc)
		h, fired := startCatchUpJob(t, schedCatch, time.Date(2026, 10, 29, 4, 0, 20, 0, loc), yesterday, nil)
		received(t, fired)

		_, err := h.sched.SetSchedule(t.Context(), schedCatch, jobkit.ScheduleChange{Hour: 5}, "admin")
		require.NoError(t, err)
		time.Sleep(2 * time.Hour)
		synctest.Wait()
		require.Empty(t, fired)
	})
}

func TestCatchUp_NothingRunsTwiceInOnePeriod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loc := berlin(t)
		today := time.Date(2026, 10, 29, 4, 0, 1, 0, loc)
		_, fired := startCatchUpJob(t, schedCatch, time.Date(2026, 10, 29, 4, 30, 0, 0, loc), today, nil)

		synctest.Wait()
		require.Empty(t, fired)
	})
}

func TestCatchUp_AnOccurrenceOlderThanTheWindowWaitsForTheNext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loc := berlin(t)
		yesterday := time.Date(2026, 10, 28, 4, 0, 1, 0, loc)
		_, fired := startCatchUpJob(t, schedCatch, time.Date(2026, 10, 29, 6, 0, 1, 0, loc), yesterday, nil)

		synctest.Wait()
		require.Empty(t, fired)
	})
}

func TestCatchUp_BeforeTodaysOccurrenceNothingIsMissed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loc := berlin(t)
		yesterday := time.Date(2026, 10, 28, 4, 0, 1, 0, loc)
		_, fired := startCatchUpJob(t, schedCatch, time.Date(2026, 10, 29, 3, 0, 0, 0, loc), yesterday, nil)

		synctest.Wait()
		require.Empty(t, fired, "yesterday's run is on record and today's occurrence is still ahead")
	})
}

func TestCatchUp_AnUnreadableRecordCatchesNothingUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loc := berlin(t)
		_, fired := startCatchUpJob(t, schedCatch, time.Date(2026, 10, 29, 4, 0, 20, 0, loc), time.Time{}, errors.New("db gone"))

		synctest.Wait()
		require.Empty(t, fired, "the occurrence may have run on the other replica")
	})
}

func TestCatchUp_WithoutCatchUpAMissedOccurrenceWaitsForTheNext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loc := berlin(t)
		yesterday := time.Date(2026, 10, 28, 4, 0, 1, 0, loc)
		_, fired := startCatchUpJob(t, schedDaily, time.Date(2026, 10, 29, 4, 0, 20, 0, loc), yesterday, nil)

		synctest.Wait()
		require.Empty(t, fired)
	})
}

func TestCatchUp_APausedJobSkipsTheMissedOccurrence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loc := berlin(t)
		h := newHarness(t, time.Date(2026, 10, 29, 4, 0, 20, 0, loc))
		h.store.lastRun = time.Date(2026, 10, 28, 4, 0, 1, 0, loc)
		h.store.pause(schedCatch)
		fired := make(chan time.Time, 1)
		h.sched.Register(jobkit.Job{Key: schedCatch, Runner: jobkit.Periodic{Do: func(_ context.Context, cycle jobkit.Cycle) error {
			fired <- cycle.At
			return nil
		}}})
		h.start(t)

		synctest.Wait()
		require.Empty(t, fired)
	})
}

func TestCatchUp_ALaterLeadershipTermFindsTheCaughtUpRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loc := berlin(t)
		travelTo(time.Date(2026, 10, 29, 4, 0, 20, 0, loc))
		h := &harness{store: &recordingStore{lastRun: time.Date(2026, 10, 28, 4, 0, 1, 0, loc)}}
		defs := schedulerDefinitions()
		for i := range defs {
			defs[i].LeaderElected = true
		}
		h.reg = jobkit.NewRegistry(defs)
		h.sched = jobkit.NewScheduler(h.reg, h.store, termLeaders{terms: 2}, slog.New(slog.DiscardHandler))
		fired := make(chan time.Time, 4)
		h.sched.Register(jobkit.Job{Key: schedCatch, Runner: jobkit.Periodic{Do: func(_ context.Context, cycle jobkit.Cycle) error {
			fired <- cycle.At
			return nil
		}}})
		h.start(t)

		require.WithinDuration(t, time.Date(2026, 10, 29, 4, 0, 0, 0, loc), received(t, fired), 0)
		time.Sleep(time.Second)
		synctest.Wait()
		require.Empty(t, fired, "the second term finds the first term's run on record")
	})
}

func TestHealthOf_AnInterruptedCalendarRunIsFailing(t *testing.T) {
	def := runDef()
	def.Schedule = jobkit.Daily{Hour: 4}
	status := &jobkit.Status{LastBeatAt: *ago(time.Minute), LastOKAt: ago(time.Minute)}
	interrupted := &jobkit.Run{Status: jobkit.RunInterrupted, StartedAt: *ago(2 * time.Hour), FinishedAt: *ago(2 * time.Hour)}

	require.Equal(t, jobkit.HealthFailing, jobkit.HealthOf(def, true, status, interrupted, healthNow),
		"the day's work waits for tomorrow's occurrence")
}

func TestCatchUp_AResumeWithinTheWindowRunsTheOccurrenceSkippedWhilePaused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loc := berlin(t)
		h := newHarness(t, time.Date(2026, 10, 29, 3, 59, 0, 0, loc))
		h.store.lastRun = time.Date(2026, 10, 28, 4, 0, 1, 0, loc)
		h.store.pause(schedCatch)
		fired := make(chan time.Time, 2)
		h.sched.Register(jobkit.Job{Key: schedCatch, Runner: jobkit.Periodic{Do: func(_ context.Context, cycle jobkit.Cycle) error {
			fired <- cycle.At
			return nil
		}}})
		h.start(t)

		time.Sleep(10 * time.Minute)
		synctest.Wait()
		require.Empty(t, fired, "paused at 04:00")
		_, err := h.sched.Resume(t.Context(), schedCatch)
		require.NoError(t, err)

		require.WithinDuration(t, time.Date(2026, 10, 29, 4, 0, 0, 0, loc), received(t, fired), 0)
		time.Sleep(time.Hour)
		synctest.Wait()
		require.Empty(t, fired, "the caught-up occurrence does not fire a second time")
	})
}

func TestCatchUp_AResumeAfterTheWindowWaitsForTheNextOccurrence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loc := berlin(t)
		h := newHarness(t, time.Date(2026, 10, 29, 3, 59, 0, 0, loc))
		h.store.lastRun = time.Date(2026, 10, 28, 4, 0, 1, 0, loc)
		h.store.pause(schedCatch)
		fired := make(chan time.Time, 2)
		h.sched.Register(jobkit.Job{Key: schedCatch, Runner: jobkit.Periodic{Do: func(_ context.Context, cycle jobkit.Cycle) error {
			fired <- cycle.At
			return nil
		}}})
		h.start(t)

		time.Sleep(3 * time.Hour)
		_, err := h.sched.Resume(t.Context(), schedCatch)
		require.NoError(t, err)
		synctest.Wait()
		require.Empty(t, fired, "04:00 is more than the 2 h window ago")

		time.Sleep(22 * time.Hour)
		require.WithinDuration(t, time.Date(2026, 10, 30, 4, 0, 0, 0, loc), received(t, fired), 0)
	})
}

func TestCatchUp_AJobPausedAtStartRunsTheMissedOccurrenceOnResume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loc := berlin(t)
		h := newHarness(t, time.Date(2026, 10, 29, 4, 0, 20, 0, loc))
		h.store.lastRun = time.Date(2026, 10, 28, 4, 0, 1, 0, loc)
		h.store.pause(schedCatch)
		fired := make(chan time.Time, 2)
		h.sched.Register(jobkit.Job{Key: schedCatch, Runner: jobkit.Periodic{Do: func(_ context.Context, cycle jobkit.Cycle) error {
			fired <- cycle.At
			return nil
		}}})
		h.start(t)
		time.Sleep(10 * time.Minute)

		_, err := h.sched.Resume(t.Context(), schedCatch)
		require.NoError(t, err)

		require.WithinDuration(t, time.Date(2026, 10, 29, 4, 0, 0, 0, loc), received(t, fired), 0)
	})
}

func TestCatchUp_AJobPausedOverItsOccurrenceRunsItOnResume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loc := berlin(t)
		h, fired := startCatchUpJob(t, schedCatch, time.Date(2026, 10, 29, 3, 50, 0, 0, loc), time.Date(2026, 10, 28, 4, 0, 1, 0, loc), nil)
		time.Sleep(5 * time.Minute)
		_, err := h.sched.Pause(t.Context(), schedCatch, "maintenance", "")
		require.NoError(t, err)

		time.Sleep(10 * time.Minute)
		synctest.Wait()
		require.Empty(t, fired, "paused at 04:00")
		_, err = h.sched.Resume(t.Context(), schedCatch)
		require.NoError(t, err)

		require.WithinDuration(t, time.Date(2026, 10, 29, 4, 0, 0, 0, loc), received(t, fired), 0)
	})
}
