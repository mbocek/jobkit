package jobs_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"edumeal-api/pkg/jobs"
)

const (
	schedPoller jobs.Key = "sched_poller"
	schedRun    jobs.Key = "sched_run"
	schedDaily  jobs.Key = "sched_daily"
	schedLeader jobs.Key = "sched_leader"
	schedShift  jobs.Key = "sched_shift"
	schedZero   jobs.Key = "sched_zero"
	schedPtr    jobs.Key = "sched_pointer"
	schedNever  jobs.Key = "sched_exhausted"
	schedCatch  jobs.Key = "sched_catch_up"
	schedMonth  jobs.Key = "sched_monthly_catch_up"
)

func schedulerDefinitions() []jobs.Definition {
	return []jobs.Definition{
		{Key: schedPoller, Kind: jobs.KindPoller, Schedule: jobs.Interval{Every: 20 * time.Second}, MaxSilence: 5 * time.Minute},
		{Key: schedRun, Kind: jobs.KindRun, Schedule: jobs.Interval{Every: time.Hour}, MaxSilence: 3 * time.Hour},
		{Key: schedDaily, Kind: jobs.KindRun, Schedule: jobs.Daily{Hour: 4, Zone: berlinZone}, MaxSilence: 26 * time.Hour},
		{Key: schedLeader, Kind: jobs.KindPoller, LeaderElected: true, Schedule: jobs.Interval{Every: 20 * time.Second}, MaxSilence: 5 * time.Minute},
		{Key: schedShift, Kind: jobs.KindPoller, Schedule: selfPaced{Hour: 15}, MaxSilence: 5 * time.Minute},
		{Key: schedZero, Kind: jobs.KindPoller, Schedule: jobs.Interval{}, MaxSilence: 5 * time.Minute},
		{Key: schedPtr, Kind: jobs.KindPoller, Schedule: &jobs.Interval{Every: time.Minute}, MaxSilence: 5 * time.Minute},
		{Key: schedNever, Kind: jobs.KindRun, Schedule: exhausted{}, MaxSilence: 26 * time.Hour},
		{Key: schedCatch, Kind: jobs.KindRun, Schedule: jobs.Daily{Hour: 4, Zone: berlinZone}, MaxSilence: 26 * time.Hour, Editable: true, CatchUp: 2 * time.Hour},
		{Key: schedMonth, Kind: jobs.KindRun, Schedule: jobs.Monthly{Day: 2, Hour: 1, Zone: pragueZone}, MaxSilence: 26 * time.Hour, CatchUp: 6 * time.Hour},
	}
}

// recordingStore keeps what the Recorder writes so a test can see whether a cycle was recorded as
// a heartbeat or as a run.
type recordingStore struct {
	nopStore
	mu         sync.Mutex
	beats      []jobs.Beat
	runs       []jobs.Run
	paused     map[jobs.Key]bool
	schedules  map[jobs.Key]jobs.ScheduleChange
	lastRun    time.Time
	lastRunErr error
}

func (s *recordingStore) LastRunAt(context.Context, jobs.Key) (time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastRun, s.lastRunErr
}

func (s *recordingStore) WriteBeat(_ context.Context, b jobs.Beat) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.beats = append(s.beats, b)
	return nil
}

func (s *recordingStore) WriteRun(_ context.Context, run jobs.Run, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.runs = append(s.runs, run)
	if run.Status != jobs.RunInterrupted {
		s.lastRun = run.StartedAt
	}
	return nil
}

func (s *recordingStore) pause(key jobs.Key) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.paused = map[jobs.Key]bool{key: true}
}

func (s *recordingStore) Settings(context.Context) (jobs.Settings, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return jobs.Settings{Paused: s.paused, Schedules: maps.Clone(s.schedules)}, nil
}

func (s *recordingStore) SetSchedule(_ context.Context, key jobs.Key, o *jobs.Override) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.schedules == nil {
		s.schedules = map[jobs.Key]jobs.ScheduleChange{}
	}
	_, had := s.schedules[key]
	if o == nil {
		delete(s.schedules, key)
		return had, nil
	}
	s.schedules[key] = o.Change
	return !had, nil
}

func (s *recordingStore) SetPause(_ context.Context, key jobs.Key, p *jobs.Pause) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	wasPaused := s.paused[key]
	if p == nil {
		delete(s.paused, key)
		return wasPaused, nil
	}
	s.paused[key] = true
	return !wasPaused, nil
}

func (s *recordingStore) snapshot() ([]jobs.Beat, []jobs.Run) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]jobs.Beat(nil), s.beats...), append([]jobs.Run(nil), s.runs...)
}

// settled waits for the bubble to settle, then asserts cond.
func settled(t *testing.T, cond func() bool, msgAndArgs ...any) {
	t.Helper()
	synctest.Wait()
	require.True(t, cond(), msgAndArgs...)
}

type recordingLeaders struct {
	mu   sync.Mutex
	keys []jobs.Key
}

func (p *recordingLeaders) Run(ctx context.Context, key jobs.Key, fn func(context.Context)) {
	p.mu.Lock()
	p.keys = append(p.keys, key)
	p.mu.Unlock()
	fn(ctx)
}

func (p *recordingLeaders) led() []jobs.Key {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]jobs.Key(nil), p.keys...)
}

type harness struct {
	store   *recordingStore
	leaders *recordingLeaders
	reg     *jobs.Registry
	sched   *jobs.Scheduler
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

func newHarness(t *testing.T, start time.Time) *harness {
	t.Helper()
	travelTo(start)
	h := &harness{store: &recordingStore{}, leaders: &recordingLeaders{}}
	h.reg = jobs.NewRegistry(schedulerDefinitions())
	h.sched = jobs.NewScheduler(h.reg, h.store, h.leaders, slog.New(slog.DiscardHandler))
	return h
}

func (h *harness) start(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	h.wg.Go(func() { h.sched.Run(ctx) })
	t.Cleanup(h.stop)
}

func (h *harness) stop() {
	h.cancel()
	h.wg.Wait()
}

func TestScheduler_IntervalJobRunsAtStartThenEveryInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		var cycles atomic.Int32
		h.sched.Register(jobs.Job{Key: schedPoller, Runner: jobs.Periodic{RunAtStart: true, Do: func(_ context.Context, cycle jobs.Cycle) error {
			require.True(t, cycle.At.IsZero(), "an interval job has no occurrence")
			cycles.Add(1)
			return nil
		}}})
		h.start(t)

		settled(t, func() bool { return cycles.Load() == 1 })
		synctest.Wait()
		time.Sleep(20 * time.Second)
		settled(t, func() bool { return cycles.Load() == 2 })
	})
}

func TestScheduler_WithoutRunAtStartTheFirstCycleWaitsAnInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		var cycles atomic.Int32
		h.sched.Register(jobs.Job{Key: schedPoller, Runner: jobs.Periodic{Do: func(context.Context, jobs.Cycle) error {
			cycles.Add(1)
			return nil
		}}})
		h.start(t)

		synctest.Wait()
		require.Zero(t, cycles.Load())
		time.Sleep(20 * time.Second)
		settled(t, func() bool { return cycles.Load() == 1 })
	})
}

func TestScheduler_PollerOutcomeIsRecordedAsAHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		h.sched.Register(jobs.Job{Key: schedPoller, Runner: jobs.Periodic{RunAtStart: true, Do: func(context.Context, jobs.Cycle) error {
			return errors.New("db gone")
		}}})
		h.start(t)

		settled(t, func() bool {
			beats, runs := h.store.snapshot()
			return len(beats) == 1 && len(runs) == 0
		})
		beats, _ := h.store.snapshot()
		require.Equal(t, schedPoller, beats[0].Job)
		require.True(t, beats[0].Failed)
		require.Equal(t, "db gone", beats[0].Error)
	})
}

func TestScheduler_NothingDueIsAHealthyHeartbeatForAPoller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		h.sched.Register(jobs.Job{Key: schedPoller, Runner: jobs.Periodic{RunAtStart: true, Do: func(context.Context, jobs.Cycle) error {
			return fmt.Errorf("queue empty: %w", jobs.ErrNothingDue)
		}}})
		h.start(t)

		settled(t, func() bool { beats, _ := h.store.snapshot(); return len(beats) == 1 })
		beats, _ := h.store.snapshot()
		require.False(t, beats[0].Failed, "nothing due is not a failure, wrapped or not")
	})
}

func TestScheduler_RunJobRecordsARunWithItemsAndASkipAsAHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		var cycle atomic.Int32
		h.sched.Register(jobs.Job{Key: schedRun, Runner: jobs.Periodic{RunAtStart: true, Do: func(_ context.Context, c jobs.Cycle) error {
			if cycle.Add(1) == 1 {
				c.Count(7)
				return nil
			}
			return jobs.ErrNothingDue
		}}})
		h.start(t)

		settled(t, func() bool { _, runs := h.store.snapshot(); return len(runs) == 1 })
		_, runs := h.store.snapshot()
		require.Equal(t, schedRun, runs[0].Job)
		require.Equal(t, jobs.RunOK, runs[0].Status)
		require.NotNil(t, runs[0].Items)
		require.Equal(t, 7, *runs[0].Items)

		time.Sleep(time.Hour) // past the heartbeat throttle too
		settled(t, func() bool { return cycle.Load() == 2 })
		settled(t, func() bool { beats, _ := h.store.snapshot(); return len(beats) == 1 })
		_, runs = h.store.snapshot()
		require.Len(t, runs, 1, "a skipped cycle is not a run")
	})
}

func TestScheduler_JobPausedBeforeARestartSkipsItsFirstCycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		h.store.pause(schedPoller)
		var cycles atomic.Int32
		h.sched.Register(jobs.Job{Key: schedPoller, Runner: jobs.Periodic{RunAtStart: true, Do: func(context.Context, jobs.Cycle) error {
			cycles.Add(1)
			return nil
		}}})
		h.start(t)

		synctest.Wait()
		time.Sleep(20 * time.Second)
		synctest.Wait()
		require.Zero(t, cycles.Load())
		beats, runs := h.store.snapshot()
		require.Len(t, beats, 1, "a paused job beats, or it reads as stale once resumed")
		require.False(t, beats[0].Failed)
		require.Empty(t, runs)

		_, err := h.sched.Resume(t.Context(), schedPoller)
		require.NoError(t, err)
		time.Sleep(20 * time.Second)
		settled(t, func() bool { return cycles.Load() == 1 })
	})
}

func TestScheduler_CalendarJobRunsForTheOccurrence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loc := berlin(t)
		h := newHarness(t, time.Date(2026, 10, 29, 3, 59, 50, 0, loc))
		got := make(chan time.Time, 1)
		h.sched.Register(jobs.Job{Key: schedDaily, Runner: jobs.Periodic{Do: func(_ context.Context, cycle jobs.Cycle) error {
			got <- cycle.At
			return nil
		}}})
		h.start(t)

		synctest.Wait()
		time.Sleep(15 * time.Second)

		require.WithinDuration(t, time.Date(2026, 10, 29, 4, 0, 0, 0, loc), received(t, got), 0)
		settled(t, func() bool { _, runs := h.store.snapshot(); return len(runs) == 1 })
	})
}

func TestScheduler_PollOverridesTheScheduleIntervalAsTheLoopPeriod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		var cycles atomic.Int32
		h.sched.Register(jobs.Job{Key: schedRun, Runner: jobs.Polled{Every: 5 * time.Second, Do: func(context.Context, jobs.Cycle) error {
			cycles.Add(1)
			return jobs.ErrNothingDue
		}}})
		h.start(t)

		synctest.Wait()
		time.Sleep(5 * time.Second)
		settled(t, func() bool { return cycles.Load() == 1 },
			"the hour in the schedule must not apply when Poll is set")
	})
}

func TestScheduler_OnlyTheFirstCycleOfATermIsFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		var firsts []bool
		var mu sync.Mutex
		h.sched.Register(jobs.Job{Key: schedRun, Runner: jobs.Polled{Every: time.Second, RunAtStart: true, Do: func(_ context.Context, cycle jobs.Cycle) error {
			mu.Lock()
			defer mu.Unlock()
			firsts = append(firsts, cycle.First)
			return nil
		}}})
		h.start(t)
		time.Sleep(time.Second)

		settled(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(firsts) == 2 })
		mu.Lock()
		defer mu.Unlock()
		require.Equal(t, []bool{true, false}, firsts)
	})
}

func TestScheduler_LeaderElectedJobRunsThroughTheProvider(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		h.sched.Register(jobs.Job{Key: schedLeader, Runner: jobs.Periodic{RunAtStart: true, Do: func(context.Context, jobs.Cycle) error {
			return nil
		}}})
		h.sched.Register(jobs.Job{Key: schedPoller, Runner: jobs.Periodic{RunAtStart: true, Do: func(context.Context, jobs.Cycle) error {
			return nil
		}}})
		h.start(t)

		settled(t, func() bool { return len(h.leaders.led()) == 1 })
		require.Equal(t, []jobs.Key{schedLeader}, h.leaders.led(), "a job without a leader never asks for one")
	})
}

func TestScheduler_RegisterMarksTheJobStartedWithItsCatalogDefinition(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		h.sched.Register(jobs.Job{Key: schedDaily, Runner: jobs.Periodic{Do: func(context.Context, jobs.Cycle) error {
			return nil
		}}})

		for _, j := range h.reg.Jobs() {
			switch j.Definition.Key {
			case schedDaily:
				require.True(t, j.Started)
				require.Equal(t, jobs.Daily{Hour: 4, Zone: berlinZone}, j.Definition.Schedule)
				require.Equal(t, 26*time.Hour, j.Definition.MaxSilence)
			case schedPoller:
				require.False(t, j.Started)
			}
		}
	})
}

func TestScheduler_RegisterRefusesUnknownKeysAndUnsupportedSchedules(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		noop := func(context.Context, jobs.Cycle) error { return nil }

		require.Panics(t, func() { h.sched.Register(jobs.Job{Key: jobs.Key("nope"), Runner: jobs.Periodic{Do: noop}}) })
		require.Panics(t, func() { h.sched.Register(jobs.Job{Key: schedShift, Runner: jobs.Periodic{Do: noop}}) },
			"a working-days job without a Poll")
		require.Panics(t, func() { h.sched.Register(jobs.Job{Key: schedPoller}) }, "no Runner")
		require.Panics(t, func() { h.sched.Register(jobs.Job{Key: schedPoller, Runner: jobs.Periodic{RunAtStart: true}}) }, "Periodic without Do")
		require.Panics(t, func() { h.sched.Register(jobs.Job{Key: schedPtr, Runner: jobs.Periodic{Do: noop}}) },
			"a pointer satisfies Schedule but is no schedule Periodic runs")
		require.NotPanics(t, func() {
			h.sched.Register(jobs.Job{Key: schedPtr, Runner: jobs.RunnerFunc(func(context.Context, jobs.Handle) {})})
		}, "a runner of its own decides itself which schedules it runs")
	})
}

func TestScheduler_RegisterRefusesAJobOnceRunHasStarted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		h.start(t)
		synctest.Wait()

		require.Panics(t, func() {
			h.sched.Register(jobs.Job{Key: schedPoller, Runner: jobs.RunnerFunc(func(context.Context, jobs.Handle) {})})
		}, "Run has already started the registered jobs and would never start this one")
	})
}

func TestScheduler_OwnLoopRunsAfterTheSettingsLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		h.store.pause(schedShift)
		pausedAtStart := make(chan bool, 1)
		h.sched.Register(jobs.Job{Key: schedShift, Runner: jobs.RunnerFunc(func(_ context.Context, job jobs.Handle) {
			pausedAtStart <- job.Paused()
		})})
		h.start(t)

		require.True(t, <-pausedAtStart, "the loop reads the stored pause from its very first iteration")
	})
}

func TestScheduler_OwnLoopBeatsUnderItsKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		h.sched.Register(jobs.Job{Key: schedShift, Runner: jobs.RunnerFunc(func(ctx context.Context, job jobs.Handle) {
			job.Beat(ctx, nil)
		})})
		h.start(t)

		settled(t, func() bool { beats, _ := h.store.snapshot(); return len(beats) == 1 })
		beats, _ := h.store.snapshot()
		require.Equal(t, schedShift, beats[0].Job)
	})
}

func TestHandle_ZeroValueRecordsNothingAndIsNeverPaused(t *testing.T) {
	var job jobs.Handle

	job.Beat(t.Context(), nil)
	job.Record(t.Context(), time.Now(), nil, errors.New("recorded nowhere"))
	last, err := job.LastRun(t.Context())

	require.NoError(t, err)
	require.True(t, last.IsZero())
	require.False(t, job.Paused())
	require.Nil(t, job.Schedule())
	require.Nil(t, job.Changed())
	job.Log().Info("discarded")
}

func TestScheduler_StopsWhenTheContextEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		h.sched.Register(jobs.Job{Key: schedPoller, Runner: jobs.Periodic{Do: func(context.Context, jobs.Cycle) error { return nil }}})
		h.sched.Register(jobs.Job{Key: schedDaily, Runner: jobs.Periodic{Do: func(context.Context, jobs.Cycle) error { return nil }}})
		h.start(t)
		synctest.Wait()

		h.stop() // a job that ignored the context would leave the bubble deadlocked here
	})
}

// exhausted is a Calendar of another package whose occurrences have all passed.
type exhausted struct{}

func (exhausted) String() string           { return "exhausted" }
func (exhausted) Next(time.Time) time.Time { return time.Time{} }

func TestScheduler_ACalendarWithNoNextOccurrenceNeverFiresAndKeepsBeating(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		var cycles atomic.Int32
		h.sched.Register(jobs.Job{Key: schedNever, Runner: jobs.Periodic{Do: func(context.Context, jobs.Cycle) error {
			cycles.Add(1)
			return nil
		}}})
		h.start(t)

		time.Sleep(time.Hour)
		synctest.Wait()

		require.Zero(t, cycles.Load())
		beats, _ := h.store.snapshot()
		require.Greater(t, len(beats), 1, "a job with nothing ahead of it is idle, not stale")
	})
}

// strictRunner is a runner of another package that runs only on an hourly interval.
type strictRunner struct{}

func (strictRunner) Run(context.Context, jobs.Handle) {}

func (strictRunner) ValidateSchedule(s jobs.Schedule) error {
	if s != (jobs.Interval{Every: time.Hour}) {
		return errors.New("strictRunner runs hourly only")
	}
	return nil
}

func TestScheduler_RegisterAsksARunnerOfAnotherPackageAboutItsSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))

		require.Panics(t, func() { h.sched.Register(jobs.Job{Key: schedPoller, Runner: strictRunner{}}) })
		require.NotPanics(t, func() { h.sched.Register(jobs.Job{Key: schedRun, Runner: strictRunner{}}) })
	})
}
