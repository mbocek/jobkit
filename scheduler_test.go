package jobkit_test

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

	"github.com/mbocek/jobkit"
)

const (
	schedPoller jobkit.Key = "sched_poller"
	schedRun    jobkit.Key = "sched_run"
	schedDaily  jobkit.Key = "sched_daily"
	schedLeader jobkit.Key = "sched_leader"
	schedShift  jobkit.Key = "sched_shift"
	schedPtr    jobkit.Key = "sched_pointer"
	schedNever  jobkit.Key = "sched_exhausted"
	schedCatch  jobkit.Key = "sched_catch_up"
	schedMonth  jobkit.Key = "sched_monthly_catch_up"
)

func schedulerDefinitions() []jobkit.Definition {
	return []jobkit.Definition{
		{Key: schedPoller, Kind: jobkit.KindPoller, Schedule: jobkit.Interval{Every: 20 * time.Second}, MaxSilence: 5 * time.Minute},
		{Key: schedRun, Kind: jobkit.KindRun, Schedule: jobkit.Interval{Every: time.Hour}, MaxSilence: 3 * time.Hour},
		{Key: schedDaily, Kind: jobkit.KindRun, Schedule: jobkit.Daily{Hour: 4, Zone: berlinZone}, MaxSilence: 26 * time.Hour},
		{Key: schedLeader, Kind: jobkit.KindPoller, LeaderElected: true, Schedule: jobkit.Interval{Every: 20 * time.Second}, MaxSilence: 5 * time.Minute},
		{Key: schedShift, Kind: jobkit.KindPoller, Schedule: selfPaced{Hour: 15}, MaxSilence: 5 * time.Minute},
		{Key: schedPtr, Kind: jobkit.KindPoller, Schedule: &jobkit.Interval{Every: time.Minute}, MaxSilence: 5 * time.Minute},
		{Key: schedNever, Kind: jobkit.KindRun, Schedule: exhausted{}, MaxSilence: 26 * time.Hour},
		{Key: schedCatch, Kind: jobkit.KindRun, Schedule: jobkit.Daily{Hour: 4, Zone: berlinZone}, MaxSilence: 26 * time.Hour, Editable: true, CatchUp: 2 * time.Hour},
		{Key: schedMonth, Kind: jobkit.KindRun, Schedule: jobkit.Monthly{Day: 2, Hour: 1, Zone: pragueZone}, MaxSilence: 26 * time.Hour, CatchUp: 6 * time.Hour},
	}
}

// recordingStore keeps what the Recorder writes so a test can see whether a cycle was recorded as
// a heartbeat or as a run.
type recordingStore struct {
	nopStore
	mu         sync.Mutex
	beats      []jobkit.Beat
	runs       []jobkit.Run
	paused     map[jobkit.Key]bool
	schedules  map[jobkit.Key]jobkit.ScheduleChange
	lastRun    time.Time
	lastRunErr error
}

func (s *recordingStore) LastRunAt(context.Context, jobkit.Key) (time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastRun, s.lastRunErr
}

func (s *recordingStore) WriteBeat(_ context.Context, b jobkit.Beat) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.beats = append(s.beats, b)
	return nil
}

func (s *recordingStore) WriteRun(_ context.Context, run jobkit.Run, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.runs = append(s.runs, run)
	if run.Status != jobkit.RunInterrupted {
		s.lastRun = run.StartedAt
	}
	return nil
}

func (s *recordingStore) pause(key jobkit.Key) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.paused = map[jobkit.Key]bool{key: true}
}

func (s *recordingStore) Settings(context.Context) (jobkit.Settings, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return jobkit.Settings{Paused: maps.Clone(s.paused), Schedules: maps.Clone(s.schedules)}, nil
}

func (s *recordingStore) SetSchedule(_ context.Context, key jobkit.Key, o *jobkit.Override) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.schedules == nil {
		s.schedules = map[jobkit.Key]jobkit.ScheduleChange{}
	}
	_, had := s.schedules[key]
	if o == nil {
		delete(s.schedules, key)
		return had, nil
	}
	s.schedules[key] = o.Change
	return !had, nil
}

func (s *recordingStore) SetPause(_ context.Context, key jobkit.Key, p *jobkit.Pause) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	wasPaused := s.paused[key]
	if p == nil {
		delete(s.paused, key)
		return wasPaused, nil
	}
	if s.paused == nil {
		s.paused = map[jobkit.Key]bool{}
	}
	s.paused[key] = true
	return !wasPaused, nil
}

func (s *recordingStore) snapshot() ([]jobkit.Beat, []jobkit.Run) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]jobkit.Beat(nil), s.beats...), append([]jobkit.Run(nil), s.runs...)
}

// settled waits for the bubble to settle, then asserts cond.
func settled(t *testing.T, cond func() bool, msgAndArgs ...any) {
	t.Helper()
	synctest.Wait()
	require.True(t, cond(), msgAndArgs...)
}

type recordingLeaders struct {
	mu   sync.Mutex
	keys []jobkit.Key
}

func (p *recordingLeaders) Run(ctx context.Context, key jobkit.Key, fn func(context.Context)) {
	p.mu.Lock()
	p.keys = append(p.keys, key)
	p.mu.Unlock()
	fn(ctx)
}

func (p *recordingLeaders) led() []jobkit.Key {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]jobkit.Key(nil), p.keys...)
}

type harness struct {
	store   *recordingStore
	leaders *recordingLeaders
	reg     *jobkit.Registry
	sched   *jobkit.Scheduler
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

func newHarness(t *testing.T, start time.Time) *harness {
	t.Helper()
	travelTo(start)
	h := &harness{store: &recordingStore{}, leaders: &recordingLeaders{}}
	h.reg = jobkit.NewRegistry(schedulerDefinitions())
	h.sched = jobkit.NewScheduler(h.reg, h.store, h.leaders, slog.New(slog.DiscardHandler))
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
		h.sched.Register(jobkit.Job{Key: schedPoller, Runner: jobkit.Periodic{RunAtStart: true, Do: func(_ context.Context, cycle jobkit.Cycle) error {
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
		h.sched.Register(jobkit.Job{Key: schedPoller, Runner: jobkit.Periodic{Do: func(context.Context, jobkit.Cycle) error {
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
		h.sched.Register(jobkit.Job{Key: schedPoller, Runner: jobkit.Periodic{RunAtStart: true, Do: func(context.Context, jobkit.Cycle) error {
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
		h.sched.Register(jobkit.Job{Key: schedPoller, Runner: jobkit.Periodic{RunAtStart: true, Do: func(context.Context, jobkit.Cycle) error {
			return fmt.Errorf("queue empty: %w", jobkit.ErrNothingDue)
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
		h.sched.Register(jobkit.Job{Key: schedRun, Runner: jobkit.Periodic{RunAtStart: true, Do: func(_ context.Context, c jobkit.Cycle) error {
			if cycle.Add(1) == 1 {
				c.Count(7)
				return nil
			}
			return jobkit.ErrNothingDue
		}}})
		h.start(t)

		settled(t, func() bool { _, runs := h.store.snapshot(); return len(runs) == 1 })
		_, runs := h.store.snapshot()
		require.Equal(t, schedRun, runs[0].Job)
		require.Equal(t, jobkit.RunOK, runs[0].Status)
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
		h.sched.Register(jobkit.Job{Key: schedPoller, Runner: jobkit.Periodic{RunAtStart: true, Do: func(context.Context, jobkit.Cycle) error {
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
		h.sched.Register(jobkit.Job{Key: schedDaily, Runner: jobkit.Periodic{Do: func(_ context.Context, cycle jobkit.Cycle) error {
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
		h.sched.Register(jobkit.Job{Key: schedRun, Runner: jobkit.Polled{Every: 5 * time.Second, Do: func(context.Context, jobkit.Cycle) error {
			cycles.Add(1)
			return jobkit.ErrNothingDue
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
		h.sched.Register(jobkit.Job{Key: schedRun, Runner: jobkit.Polled{Every: time.Second, RunAtStart: true, Do: func(_ context.Context, cycle jobkit.Cycle) error {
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
		h.sched.Register(jobkit.Job{Key: schedLeader, Runner: jobkit.Periodic{RunAtStart: true, Do: func(context.Context, jobkit.Cycle) error {
			return nil
		}}})
		h.sched.Register(jobkit.Job{Key: schedPoller, Runner: jobkit.Periodic{RunAtStart: true, Do: func(context.Context, jobkit.Cycle) error {
			return nil
		}}})
		h.start(t)

		settled(t, func() bool { return len(h.leaders.led()) == 1 })
		require.Equal(t, []jobkit.Key{schedLeader}, h.leaders.led(), "a job without a leader never asks for one")
	})
}

func TestScheduler_RegisterMarksTheJobStartedWithItsCatalogDefinition(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		h.sched.Register(jobkit.Job{Key: schedDaily, Runner: jobkit.Periodic{Do: func(context.Context, jobkit.Cycle) error {
			return nil
		}}})

		for _, j := range h.reg.Jobs() {
			switch j.Definition.Key {
			case schedDaily:
				require.True(t, j.Started)
				require.Equal(t, jobkit.Daily{Hour: 4, Zone: berlinZone}, j.Definition.Schedule)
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
		noop := func(context.Context, jobkit.Cycle) error { return nil }

		require.Panics(t, func() { h.sched.Register(jobkit.Job{Key: jobkit.Key("nope"), Runner: jobkit.Periodic{Do: noop}}) })
		require.Panics(t, func() { h.sched.Register(jobkit.Job{Key: schedShift, Runner: jobkit.Periodic{Do: noop}}) },
			"a working-days job without a Poll")
		require.Panics(t, func() { h.sched.Register(jobkit.Job{Key: schedPoller}) }, "no Runner")
		require.Panics(t, func() { h.sched.Register(jobkit.Job{Key: schedPoller, Runner: jobkit.Periodic{RunAtStart: true}}) }, "Periodic without Do")
		require.Panics(t, func() { h.sched.Register(jobkit.Job{Key: schedPtr, Runner: jobkit.Periodic{Do: noop}}) },
			"a pointer satisfies Schedule but is no schedule Periodic runs")
		require.NotPanics(t, func() {
			h.sched.Register(jobkit.Job{Key: schedPtr, Runner: jobkit.RunnerFunc(func(context.Context, jobkit.Handle) {})})
		}, "a runner of its own decides itself which schedules it runs")
	})
}

func TestScheduler_RegisterRefusesAJobOnceRunHasStarted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		h.start(t)
		synctest.Wait()

		require.Panics(t, func() {
			h.sched.Register(jobkit.Job{Key: schedPoller, Runner: jobkit.RunnerFunc(func(context.Context, jobkit.Handle) {})})
		}, "Run has already started the registered jobs and would never start this one")
	})
}

func TestScheduler_OwnLoopRunsAfterTheSettingsLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		h.store.pause(schedShift)
		pausedAtStart := make(chan bool, 1)
		h.sched.Register(jobkit.Job{Key: schedShift, Runner: jobkit.RunnerFunc(func(_ context.Context, job jobkit.Handle) {
			pausedAtStart <- job.Paused()
		})})
		h.start(t)

		require.True(t, <-pausedAtStart, "the loop reads the stored pause from its very first iteration")
	})
}

func TestScheduler_OwnLoopBeatsUnderItsKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))
		h.sched.Register(jobkit.Job{Key: schedShift, Runner: jobkit.RunnerFunc(func(ctx context.Context, job jobkit.Handle) {
			job.Beat(ctx, nil)
		})})
		h.start(t)

		settled(t, func() bool { beats, _ := h.store.snapshot(); return len(beats) == 1 })
		beats, _ := h.store.snapshot()
		require.Equal(t, schedShift, beats[0].Job)
	})
}

func TestHandle_ZeroValueRecordsNothingAndIsNeverPaused(t *testing.T) {
	var job jobkit.Handle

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
		h.sched.Register(jobkit.Job{Key: schedPoller, Runner: jobkit.Periodic{Do: func(context.Context, jobkit.Cycle) error { return nil }}})
		h.sched.Register(jobkit.Job{Key: schedDaily, Runner: jobkit.Periodic{Do: func(context.Context, jobkit.Cycle) error { return nil }}})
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
		h.sched.Register(jobkit.Job{Key: schedNever, Runner: jobkit.Periodic{Do: func(context.Context, jobkit.Cycle) error {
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

func (strictRunner) Run(context.Context, jobkit.Handle) {}

func (strictRunner) ValidateSchedule(s jobkit.Schedule) error {
	if s != (jobkit.Interval{Every: time.Hour}) {
		return errors.New("strictRunner runs hourly only")
	}
	return nil
}

func TestScheduler_RegisterAsksARunnerOfAnotherPackageAboutItsSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC))

		require.Panics(t, func() { h.sched.Register(jobkit.Job{Key: schedPoller, Runner: strictRunner{}}) })
		require.NotPanics(t, func() { h.sched.Register(jobkit.Job{Key: schedRun, Runner: strictRunner{}}) })
	})
}
