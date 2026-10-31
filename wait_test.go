package jobs_test

import (
	"context"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"edumeal-api/pkg/jobs"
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

// nopStore satisfies jobs.Store without a database.
type nopStore struct{}

func (nopStore) WriteBeat(context.Context, jobs.Beat) error              { return nil }
func (nopStore) WriteRun(context.Context, jobs.Run, time.Duration) error { return nil }
func (nopStore) LastRunAt(context.Context, jobs.Key) (time.Time, error)  { return time.Time{}, nil }
func (nopStore) PausedKeys(context.Context) (map[jobs.Key]bool, error) {
	return map[jobs.Key]bool{}, nil
}
func (nopStore) Schedules(context.Context) (map[jobs.Key]jobs.Schedule, error) {
	return map[jobs.Key]jobs.Schedule{}, nil
}
func (nopStore) Overview(context.Context, int) (jobs.Overview, error)                  { return jobs.Overview{}, nil }
func (nopStore) Pause(context.Context, jobs.Key, string, uuid.UUID) error              { return nil }
func (nopStore) Resume(context.Context, jobs.Key) (bool, error)                        { return false, nil }
func (nopStore) SetSchedule(context.Context, jobs.Key, jobs.Schedule, uuid.UUID) error { return nil }
func (nopStore) ResetSchedule(context.Context, jobs.Key) (bool, error)                 { return false, nil }

var _ jobs.Store = nopStore{}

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

func TestWaitForCalendarRun_ReturnsTheOccurrenceNotTheLateWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loc := berlin(t)
		travelTo(time.Date(2026, 10, 29, 3, 59, 50, 0, loc))
		rec := jobs.NewRecorder(nopStore{}, "test", slog.New(slog.DiscardHandler))

		fired := make(chan time.Time, 1)
		go func() {
			at, _ := rec.WaitForCalendarRun(t.Context(), testDaily, jobs.Daily{Hour: 4, Zone: berlinZone}, time.Time{})
			fired <- at
		}()
		synctest.Wait()
		time.Sleep(25 * time.Second) // wakes at 04:00:15, a quarter minute late

		require.WithinDuration(t, time.Date(2026, 10, 29, 4, 0, 0, 0, loc), received(t, fired), 0)
	})
}

func TestWaitForCalendarRun_PicksUpAnOverrideWhileWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loc := berlin(t)
		travelTo(time.Date(2026, 10, 29, 1, 0, 0, 0, loc))
		rec := jobs.NewRecorder(nopStore{}, "test", slog.New(slog.DiscardHandler))

		fired := make(chan time.Time, 1)
		go func() {
			at, _ := rec.WaitForCalendarRun(t.Context(), testDaily, jobs.Daily{Hour: 4, Zone: berlinZone}, time.Time{})
			fired <- at
		}()
		synctest.Wait()
		earlier := jobs.Daily{Hour: 1, Minute: 1, Zone: berlinZone}
		rec.SetSchedule(testDaily, earlier)
		time.Sleep(time.Minute)

		require.WithinDuration(t, time.Date(2026, 10, 29, 1, 1, 0, 0, loc), received(t, fired), 0)
	})
}

func TestWaitForInterval_ReturnsOnceTheIntervalPassed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := jobs.NewRecorder(nopStore{}, "test", slog.New(slog.DiscardHandler))
		since := time.Now()

		done := make(chan bool, 1)
		go func() { done <- rec.WaitForInterval(t.Context(), testInterval, 20*time.Second, since) }()
		synctest.Wait()
		require.Empty(t, done)
		time.Sleep(20 * time.Second)

		require.True(t, received(t, done))
		require.Equal(t, 20*time.Second, time.Since(since))
	})
}
