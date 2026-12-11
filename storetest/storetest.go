// Package storetest is the behaviour every jobkit.Store must share, so an implementation is checked
// against the same contract the scheduler and the admin overview were built on.
package storetest

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/mbocek/jobkit"
)

const (
	KeyInterval jobkit.Key = "contract_interval"
	KeyDaily    jobkit.Key = "contract_daily"
	KeyMonthly  jobkit.Key = "contract_monthly"
	KeyShift    jobkit.Key = "contract_shift"
)

// NewStore returns an empty store; each call must not see another call's writes.
type NewStore func(t *testing.T) jobkit.Store

func Run(t *testing.T, newStore NewStore) {
	t.Helper()
	tests := map[string]func(*testing.T, jobkit.Store){
		"an empty store has an empty overview":        emptyOverview,
		"a beat records the status":                   beatRecordsStatus,
		"a run is listed newest first":                runsNewestFirst,
		"a run updates the status":                    runUpdatesStatus,
		"runs past retention are dropped":             retentionDropsOldRuns,
		"the overview lists at most runsPerJob runs":  overviewCapsRuns,
		"last run ignores an interrupted run":         lastRunIgnoresInterrupted,
		"a pause is replaced":                         pauseReplaced,
		"resume reports whether the job was paused":   resumeReportsPaused,
		"an override round-trips":                     overrideRoundTrips,
		"reset reports whether there was an override": resetReportsOverride,
		"concurrent beats are safe":                   concurrentBeats,
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) { test(t, newStore(t)) })
	}
}

var base = time.Date(2026, 10, 29, 10, 0, 0, 0, time.UTC)

func snapshot(t *testing.T, s jobkit.Store, runsPerJob int) jobkit.Snapshot {
	t.Helper()
	ov, err := s.Snapshot(context.Background(), runsPerJob)
	require.NoError(t, err)
	return ov
}

func settings(t *testing.T, s jobkit.Store) jobkit.Settings {
	t.Helper()
	got, err := s.Settings(context.Background())
	require.NoError(t, err)
	return got
}

func run(key jobkit.Key, started time.Time, status jobkit.RunStatus, items *int, errText string) jobkit.Run {
	return jobkit.Run{Job: key, StartedAt: started, FinishedAt: started.Add(time.Minute), Status: status, Items: items, Error: errText, Host: "h"}
}

func emptyOverview(t *testing.T, s jobkit.Store) {
	ov := snapshot(t, s, 10)
	require.NotNil(t, ov.Statuses)
	require.NotNil(t, ov.Runs)
	require.NotNil(t, ov.Leases)
	require.NotNil(t, ov.Pauses)
	require.NotNil(t, ov.Overrides)
	require.Empty(t, ov.Statuses)
	require.Empty(t, ov.Runs)
	require.Empty(t, ov.Pauses)
	require.Empty(t, ov.Overrides)
}

func beatRecordsStatus(t *testing.T, s jobkit.Store) {
	ctx := context.Background()
	require.NoError(t, s.WriteBeat(ctx, jobkit.Beat{Job: KeyInterval, At: base, Host: "a"}))
	require.NoError(t, s.WriteBeat(ctx, jobkit.Beat{Job: KeyInterval, At: base.Add(time.Minute), Host: "b", Failed: true, Error: "boom"}))

	st := snapshot(t, s, 10).Statuses[KeyInterval]
	require.True(t, st.LastBeatAt.Equal(base.Add(time.Minute)))
	require.NotNil(t, st.LastOKAt)
	require.True(t, st.LastOKAt.Equal(base), "a failed beat keeps the last good one")
	require.NotNil(t, st.LastErrorAt)
	require.True(t, st.LastErrorAt.Equal(base.Add(time.Minute)))
	require.Equal(t, "boom", st.LastError)
	require.Equal(t, "b", st.LastHost)

	require.NoError(t, s.WriteBeat(ctx, jobkit.Beat{Job: KeyInterval, At: base.Add(2 * time.Minute), Host: "a"}))
	st = snapshot(t, s, 10).Statuses[KeyInterval]
	require.True(t, st.LastOKAt.Equal(base.Add(2*time.Minute)))
	require.Equal(t, "boom", st.LastError, "a later good beat keeps the last error for the overview")
}

func runsNewestFirst(t *testing.T, s jobkit.Store) {
	ctx := context.Background()
	seven := 7
	require.NoError(t, s.WriteRun(ctx, run(KeyDaily, base, jobkit.RunOK, &seven, ""), 90*24*time.Hour))
	require.NoError(t, s.WriteRun(ctx, run(KeyDaily, base.Add(time.Hour), jobkit.RunFailed, nil, "bad"), 90*24*time.Hour))

	runs := snapshot(t, s, 10).Runs[KeyDaily]
	require.Len(t, runs, 2)
	require.True(t, runs[0].StartedAt.Equal(base.Add(time.Hour)))
	require.Equal(t, jobkit.RunFailed, runs[0].Status)
	require.Nil(t, runs[0].Items)
	require.Equal(t, "bad", runs[0].Error)
	require.True(t, runs[1].StartedAt.Equal(base))
	require.True(t, runs[1].FinishedAt.Equal(base.Add(time.Minute)))
	require.NotNil(t, runs[1].Items)
	require.Equal(t, 7, *runs[1].Items)
	require.Equal(t, "h", runs[1].Host)
	require.Equal(t, KeyDaily, runs[1].Job)
	require.NotZero(t, runs[0].ID)
	require.NotEqual(t, runs[0].ID, runs[1].ID)
}

func runUpdatesStatus(t *testing.T, s jobkit.Store) {
	ctx := context.Background()
	require.NoError(t, s.WriteRun(ctx, run(KeyDaily, base, jobkit.RunFailed, nil, "bad"), 90*24*time.Hour))
	st := snapshot(t, s, 10).Statuses[KeyDaily]
	require.True(t, st.LastBeatAt.Equal(base.Add(time.Minute)), "the status takes the run's finish")
	require.Nil(t, st.LastOKAt)
	require.NotNil(t, st.LastErrorAt)
	require.Equal(t, "bad", st.LastError)

	require.NoError(t, s.WriteRun(ctx, run(KeyDaily, base.Add(time.Hour), jobkit.RunInterrupted, nil, "context canceled"), 90*24*time.Hour))
	st = snapshot(t, s, 10).Statuses[KeyDaily]
	require.NotNil(t, st.LastOKAt, "an interrupted run is not a failure of the job")
	require.True(t, st.LastOKAt.Equal(base.Add(time.Hour+time.Minute)))
}

func retentionDropsOldRuns(t *testing.T, s jobkit.Store) {
	ctx := context.Background()
	require.NoError(t, s.WriteRun(ctx, run(KeyInterval, base, jobkit.RunOK, nil, ""), 90*24*time.Hour))
	require.NoError(t, s.WriteRun(ctx, run(KeyInterval, base.Add(30*time.Hour), jobkit.RunOK, nil, ""), 90*24*time.Hour))
	require.NoError(t, s.WriteRun(ctx, run(KeyDaily, base, jobkit.RunOK, nil, ""), 90*24*time.Hour))
	require.NoError(t, s.WriteRun(ctx, run(KeyInterval, base.Add(48*time.Hour), jobkit.RunOK, nil, ""), 24*time.Hour))

	ov := snapshot(t, s, 10)
	require.Len(t, ov.Runs[KeyInterval], 2, "the run started 48 h before is gone, the one 18 h before stays")
	require.True(t, ov.Runs[KeyInterval][1].StartedAt.Equal(base.Add(30*time.Hour)))
	require.Len(t, ov.Runs[KeyDaily], 1, "retention is per job")
}

func overviewCapsRuns(t *testing.T, s jobkit.Store) {
	ctx := context.Background()
	for i := range 3 {
		require.NoError(t, s.WriteRun(ctx, run(KeyInterval, base.Add(time.Duration(i)*time.Hour), jobkit.RunOK, nil, ""), 90*24*time.Hour))
	}
	runs := snapshot(t, s, 2).Runs[KeyInterval]
	require.Len(t, runs, 2)
	require.True(t, runs[0].StartedAt.Equal(base.Add(2*time.Hour)))
	require.True(t, runs[1].StartedAt.Equal(base.Add(time.Hour)))
}

func lastRunIgnoresInterrupted(t *testing.T, s jobkit.Store) {
	ctx := context.Background()
	last, err := s.LastRunAt(ctx, KeyDaily)
	require.NoError(t, err)
	require.True(t, last.IsZero())

	require.NoError(t, s.WriteRun(ctx, run(KeyDaily, base, jobkit.RunFailed, nil, "bad"), 90*24*time.Hour))
	require.NoError(t, s.WriteRun(ctx, run(KeyDaily, base.Add(time.Hour), jobkit.RunInterrupted, nil, "context canceled"), 90*24*time.Hour))
	last, err = s.LastRunAt(ctx, KeyDaily)
	require.NoError(t, err)
	require.True(t, last.Equal(base), "a failed run counts, an interrupted one did not do the work")
}

// The actor is whatever the application calls its users: a UUID here, an e-mail address there.
func pauseReplaced(t *testing.T, s jobkit.Store) {
	ctx := context.Background()
	first, second := uuid.NewString(), "admin@example.com"
	changed, err := s.SetPause(ctx, KeyInterval, &jobkit.Pause{Reason: "SMTP provider down", PausedBy: first})
	require.NoError(t, err)
	require.True(t, changed)

	require.Equal(t, map[jobkit.Key]bool{KeyInterval: true}, settings(t, s).Paused)
	p := snapshot(t, s, 10).Pauses[KeyInterval]
	require.Equal(t, "SMTP provider down", p.Reason)
	require.Equal(t, first, p.PausedBy)
	require.False(t, p.PausedAt.IsZero())

	changed, err = s.SetPause(ctx, KeyInterval, &jobkit.Pause{Reason: "second", PausedBy: second})
	require.NoError(t, err)
	require.False(t, changed, "a new reason on a paused job does not flip it")
	p = snapshot(t, s, 10).Pauses[KeyInterval]
	require.Equal(t, "second", p.Reason)
	require.Equal(t, second, p.PausedBy)

	_, err = s.SetPause(ctx, KeyDaily, &jobkit.Pause{Reason: "nobody"})
	require.NoError(t, err)
	require.Empty(t, snapshot(t, s, 10).Pauses[KeyDaily].PausedBy)
}

func resumeReportsPaused(t *testing.T, s jobkit.Store) {
	ctx := context.Background()
	_, err := s.SetPause(ctx, KeyInterval, &jobkit.Pause{Reason: "maintenance"})
	require.NoError(t, err)
	was, err := s.SetPause(ctx, KeyInterval, nil)
	require.NoError(t, err)
	require.True(t, was)
	was, err = s.SetPause(ctx, KeyInterval, nil)
	require.NoError(t, err)
	require.False(t, was)
	require.Empty(t, settings(t, s).Paused)
}

// A store keeps the change as it is given; what it means is the core's to decide on reading.
func overrideRoundTrips(t *testing.T, s jobkit.Store) {
	ctx := context.Background()
	want := map[jobkit.Key]jobkit.ScheduleChange{
		KeyInterval: {Every: 30 * time.Minute},
		KeyDaily:    {Hour: 5, Minute: 30},
		KeyMonthly:  {Day: 5, Hour: 2, Minute: 15},
		KeyShift:    {Hour: 15},
	}
	by := uuid.NewString()
	for key, change := range want {
		changed, err := s.SetSchedule(ctx, key, &jobkit.Override{Change: change, ChangedBy: by})
		require.NoError(t, err)
		require.True(t, changed)
	}

	require.Equal(t, want, settings(t, s).Schedules)
	stored := snapshot(t, s, 10).Overrides
	require.Len(t, stored, len(want))
	for key, change := range want {
		require.Equal(t, change, stored[key].Change, key)
		require.Equal(t, by, stored[key].ChangedBy, key)
		require.False(t, stored[key].ChangedAt.IsZero(), key)
	}

	changed, err := s.SetSchedule(ctx, KeyDaily, &jobkit.Override{Change: jobkit.ScheduleChange{Hour: 6}})
	require.NoError(t, err)
	require.False(t, changed, "a second change replaces the first")
	require.Equal(t, jobkit.ScheduleChange{Hour: 6}, settings(t, s).Schedules[KeyDaily])
	require.Empty(t, snapshot(t, s, 10).Overrides[KeyDaily].ChangedBy)
}

func resetReportsOverride(t *testing.T, s jobkit.Store) {
	ctx := context.Background()
	_, err := s.SetSchedule(ctx, KeyInterval, &jobkit.Override{Change: jobkit.ScheduleChange{Every: 30 * time.Minute}})
	require.NoError(t, err)
	was, err := s.SetSchedule(ctx, KeyInterval, nil)
	require.NoError(t, err)
	require.True(t, was)
	was, err = s.SetSchedule(ctx, KeyInterval, nil)
	require.NoError(t, err)
	require.False(t, was)
	require.Empty(t, settings(t, s).Schedules)
}

func concurrentBeats(t *testing.T, s jobkit.Store) {
	ctx := context.Background()
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			key := KeyInterval
			if i%2 == 0 {
				key = KeyDaily
			}
			if err := s.WriteBeat(ctx, jobkit.Beat{Job: key, At: base.Add(time.Duration(i) * time.Second), Host: "h"}); err != nil {
				t.Error(err)
			}
			if _, err := s.Snapshot(ctx, 5); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	require.Len(t, snapshot(t, s, 10).Statuses, 2)
}
