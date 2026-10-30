package jobs_test

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"edumeal-api/pkg/jobs"
)

type fakeWaiter struct {
	at time.Time
	ch chan time.Time
}

// fakeClock fires an After channel only when Advance moves past its deadline.
type fakeClock struct {
	mu      sync.Mutex
	now     time.Time
	waiters []fakeWaiter
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan time.Time, 1)
	c.waiters = append(c.waiters, fakeWaiter{at: c.now.Add(d), ch: ch})
	return ch
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	kept := c.waiters[:0]
	for _, w := range c.waiters {
		if !w.at.After(c.now) {
			w.ch <- c.now
			continue
		}
		kept = append(kept, w)
	}
	c.waiters = kept
}

// awaitSleeper blocks until the job under test is waiting on the clock, so Advance is never lost.
func (c *fakeClock) awaitSleeper(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return len(c.waiters) > 0
	}, 2*time.Second, time.Millisecond)
}

// nopStore satisfies jobs.Store without a database.
type nopStore struct{}

func (nopStore) WriteBeat(context.Context, jobs.Beat) error                    { return nil }
func (nopStore) WriteRun(context.Context, jobs.RunRecord, time.Duration) error { return nil }
func (nopStore) LastRunAt(context.Context, jobs.Key) (time.Time, error)        { return time.Time{}, nil }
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

func berlin(t *testing.T) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation("Europe/Berlin")
	require.NoError(t, err)
	return loc
}

func TestWaitForCalendarRun_ReturnsTheOccurrenceNotTheLateWake(t *testing.T) {
	loc := berlin(t)
	clock := &fakeClock{now: time.Date(2026, 10, 29, 3, 59, 50, 0, loc)}
	rec := jobs.NewRecorder(nopStore{}, "test", slog.New(slog.DiscardHandler), jobs.WithClock(clock))

	type result struct {
		fired time.Time
		ok    bool
	}
	done := make(chan result, 1)
	go func() {
		fired, ok := rec.WaitForCalendarRun(context.Background(), testDaily, jobs.Daily(4, 0, "Europe/Berlin"), time.Time{})
		done <- result{fired, ok}
	}()

	clock.awaitSleeper(t)
	clock.Advance(25 * time.Second) // wakes at 04:00:15, a quarter minute late

	select {
	case got := <-done:
		require.True(t, got.ok)
		require.Equal(t, time.Date(2026, 10, 29, 4, 0, 0, 0, loc), got.fired)
	case <-time.After(2 * time.Second):
		t.Fatal("WaitForCalendarRun did not return after the occurrence passed")
	}
}

func TestWaitForCalendarRun_PicksUpAnOverrideWhileWaiting(t *testing.T) {
	loc := berlin(t)
	clock := &fakeClock{now: time.Date(2026, 10, 29, 1, 0, 0, 0, loc)}
	rec := jobs.NewRecorder(nopStore{}, "test", slog.New(slog.DiscardHandler), jobs.WithClock(clock))
	def := jobs.Daily(4, 0, "Europe/Berlin")

	done := make(chan time.Time, 1)
	go func() {
		fired, _ := rec.WaitForCalendarRun(context.Background(), testDaily, def, time.Time{})
		done <- fired
	}()

	clock.awaitSleeper(t)
	earlier := jobs.Daily(1, 1, "Europe/Berlin")
	rec.SetSchedule(testDaily, &earlier)
	clock.Advance(30 * time.Second) // the chunk ends, the override is re-read
	clock.awaitSleeper(t)
	clock.Advance(30 * time.Second)

	select {
	case fired := <-done:
		require.Equal(t, time.Date(2026, 10, 29, 1, 1, 0, 0, loc), fired)
	case <-time.After(2 * time.Second):
		t.Fatal("the override set mid-wait was not honoured")
	}
}

func TestWaitForInterval_UsesTheInjectedClock(t *testing.T) {
	start := time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC)
	clock := &fakeClock{now: start}
	rec := jobs.NewRecorder(nopStore{}, "test", slog.New(slog.DiscardHandler), jobs.WithClock(clock))

	done := make(chan bool, 1)
	go func() { done <- rec.WaitForInterval(context.Background(), testInterval, 20*time.Second, start) }()

	clock.awaitSleeper(t)
	clock.Advance(20 * time.Second)

	select {
	case ok := <-done:
		require.True(t, ok)
	case <-time.After(2 * time.Second):
		t.Fatal("WaitForInterval waited on the wall clock, not the injected one")
	}
}
