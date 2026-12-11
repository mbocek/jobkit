package jobkit_test

import (
	"context"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/mbocek/jobkit"
)

// travelTo moves a synctest bubble's clock, which starts at midnight UTC on 1 January 2000, to at.
func travelTo(at time.Time) {
	time.Sleep(time.Until(at))
}

// received waits for the bubble to settle and fails when nothing was sent on ch by then.
func received[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	synctest.Wait()
	select {
	case v := <-ch:
		return v
	default:
		t.Fatal("nothing was received")
		var zero T
		return zero
	}
}

// nopStore satisfies jobkit.Store without a database.
type nopStore struct{}

func (nopStore) WriteBeat(context.Context, jobkit.Beat) error              { return nil }
func (nopStore) WriteRun(context.Context, jobkit.Run, time.Duration) error { return nil }
func (nopStore) LastRunAt(context.Context, jobkit.Key) (time.Time, error)  { return time.Time{}, nil }
func (nopStore) Settings(context.Context) (jobkit.Settings, error) {
	return jobkit.Settings{Paused: map[jobkit.Key]bool{}, Schedules: map[jobkit.Key]jobkit.ScheduleChange{}}, nil
}
func (nopStore) Snapshot(context.Context, int) (jobkit.Snapshot, error) {
	return jobkit.Snapshot{}, nil
}
func (nopStore) SetPause(context.Context, jobkit.Key, *jobkit.Pause) (bool, error) { return false, nil }
func (nopStore) SetSchedule(context.Context, jobkit.Key, *jobkit.Override) (bool, error) {
	return false, nil
}

var _ jobkit.Store = nopStore{}

var (
	berlinZone = mustLoadLocation("Europe/Berlin")
	pragueZone = mustLoadLocation("Europe/Prague")
)

func mustLoadLocation(name string) *time.Location {
	loc, err := time.LoadLocation(name)
	if err != nil {
		panic(err)
	}
	return loc
}

func berlin(*testing.T) *time.Location { return berlinZone }

func dailyHandle(settings *jobkit.SettingsCache) jobkit.Handle {
	return jobkit.NewHandle(jobkit.Definition{Key: testDaily, Schedule: jobkit.Daily{Hour: 4, Zone: berlinZone}, Editable: true}, nil, settings)
}

func TestWaitForOccurrence_ReturnsTheOccurrenceNotTheLateWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loc := berlin(t)
		travelTo(time.Date(2026, 10, 29, 3, 59, 50, 0, loc))
		job := dailyHandle(nil)

		fired := make(chan time.Time, 1)
		go func() {
			at, _ := jobkit.WaitForOccurrence(t.Context(), job, time.Time{}, nil)
			fired <- at
		}()
		synctest.Wait()
		time.Sleep(25 * time.Second) // wakes at 04:00:15, a quarter minute late

		require.WithinDuration(t, time.Date(2026, 10, 29, 4, 0, 0, 0, loc), received(t, fired), 0)
	})
}

func TestWaitForOccurrence_PicksUpAnOverrideWhileWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loc := berlin(t)
		travelTo(time.Date(2026, 10, 29, 1, 0, 0, 0, loc))
		settings := jobkit.NewSettingsCache(nopStore{}, slog.New(slog.DiscardHandler))
		job := dailyHandle(settings)

		fired := make(chan time.Time, 1)
		go func() {
			at, _ := jobkit.WaitForOccurrence(t.Context(), job, time.Time{}, nil)
			fired <- at
		}()
		synctest.Wait()
		settings.SetSchedule(testDaily, jobkit.ScheduleChange{Hour: 1, Minute: 1})
		time.Sleep(time.Minute)

		require.WithinDuration(t, time.Date(2026, 10, 29, 1, 1, 0, 0, loc), received(t, fired), 0)
	})
}

func TestWaitForInterval_ReturnsOnceTheIntervalPassed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		job := jobkit.NewHandle(jobkit.Definition{Key: testInterval, Schedule: jobkit.Interval{Every: 20 * time.Second}}, nil, nil)
		since := time.Now()

		done := make(chan bool, 1)
		go func() { done <- jobkit.WaitForInterval(t.Context(), job, since) }()
		synctest.Wait()
		require.Empty(t, done)
		time.Sleep(20 * time.Second)

		require.True(t, received(t, done))
		require.Equal(t, 20*time.Second, time.Since(since))
	})
}
