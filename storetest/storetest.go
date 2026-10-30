// Package storetest is the behaviour every jobs.Store must share, so an implementation is checked
// against the same contract the scheduler and the admin overview were built on.
package storetest

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"edumeal-api/pkg/jobs"
)

const (
	KeyInterval jobs.Key = "contract_interval"
	KeyDaily    jobs.Key = "contract_daily"
	KeyMonthly  jobs.Key = "contract_monthly"
	keyUnknown  jobs.Key = "contract_not_in_catalog"
	zone                 = "Europe/Prague"
)

// Definitions are the catalog every store under test is built with.
func Definitions() []jobs.Definition {
	return []jobs.Definition{
		{Key: KeyInterval, Kind: jobs.KindRun, Schedule: jobs.Every(time.Hour), MaxSilence: 3 * time.Hour, Editable: true},
		{Key: KeyDaily, Kind: jobs.KindRun, Schedule: jobs.Daily(3, 0, zone), MaxSilence: 26 * time.Hour, Editable: true},
		{Key: KeyMonthly, Kind: jobs.KindRun, Schedule: jobs.Monthly(2, 1, 0, zone), MaxSilence: 26 * time.Hour, Editable: true},
	}
}

// NewStore returns an empty store built with defs; each call must not see another call's writes.
type NewStore func(t *testing.T, defs []jobs.Definition) jobs.Store

func Run(t *testing.T, newStore NewStore) {
	t.Helper()
	tests := map[string]func(*testing.T, jobs.Store){
		"an empty store has an empty overview":         emptyOverview,
		"a beat records the status":                    beatRecordsStatus,
		"a run is listed newest first":                 runsNewestFirst,
		"a run updates the status":                     runUpdatesStatus,
		"runs past retention are dropped":              retentionDropsOldRuns,
		"the overview lists at most runsPerJob runs":   overviewCapsRuns,
		"last run ignores an interrupted run":          lastRunIgnoresInterrupted,
		"a pause is normalized and replaced":           pauseNormalizedAndReplaced,
		"a pause needs a reason":                       pauseNeedsReason,
		"resume reports whether the job was paused":    resumeReportsPaused,
		"a schedule round-trips per its definition":    scheduleRoundTrips,
		"a schedule outside its definition is ignored": scheduleOutsideDefinitionIgnored,
		"reset reports whether there was an override":  resetReportsOverride,
		"concurrent beats are safe":                    concurrentBeats,
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) { test(t, newStore(t, Definitions())) })
	}
}

var base = time.Date(2026, 10, 29, 10, 0, 0, 0, time.UTC)

func overview(t *testing.T, s jobs.Store, runsPerJob int) jobs.Overview {
	t.Helper()
	ov, err := s.Overview(context.Background(), runsPerJob)
	require.NoError(t, err)
	return ov
}

func run(key jobs.Key, started time.Time, status jobs.RunStatus, items *int, errText string) jobs.RunRecord {
	return jobs.RunRecord{Job: key, StartedAt: started, FinishedAt: started.Add(time.Minute), Status: status, Items: items, Error: errText, Host: "h"}
}

func emptyOverview(t *testing.T, s jobs.Store) {
	ov := overview(t, s, 10)
	require.NotNil(t, ov.Statuses)
	require.NotNil(t, ov.Runs)
	require.NotNil(t, ov.Leases)
	require.NotNil(t, ov.Pauses)
	require.NotNil(t, ov.Schedules)
	require.Empty(t, ov.Statuses)
	require.Empty(t, ov.Runs)
	require.Empty(t, ov.Pauses)
	require.Empty(t, ov.Schedules)
}

func beatRecordsStatus(t *testing.T, s jobs.Store) {
	ctx := context.Background()
	require.NoError(t, s.WriteBeat(ctx, jobs.Beat{Job: KeyInterval, At: base, Host: "a"}))
	require.NoError(t, s.WriteBeat(ctx, jobs.Beat{Job: KeyInterval, At: base.Add(time.Minute), Host: "b", Failed: true, Error: "boom"}))

	st := overview(t, s, 10).Statuses[KeyInterval]
	require.True(t, st.LastBeatAt.Equal(base.Add(time.Minute)))
	require.NotNil(t, st.LastOKAt)
	require.True(t, st.LastOKAt.Equal(base), "a failed beat keeps the last good one")
	require.NotNil(t, st.LastErrorAt)
	require.True(t, st.LastErrorAt.Equal(base.Add(time.Minute)))
	require.Equal(t, "boom", st.LastError)
	require.Equal(t, "b", st.LastHost)

	require.NoError(t, s.WriteBeat(ctx, jobs.Beat{Job: KeyInterval, At: base.Add(2 * time.Minute), Host: "a"}))
	st = overview(t, s, 10).Statuses[KeyInterval]
	require.True(t, st.LastOKAt.Equal(base.Add(2*time.Minute)))
	require.Equal(t, "boom", st.LastError, "a later good beat keeps the last error for the overview")
}

func runsNewestFirst(t *testing.T, s jobs.Store) {
	ctx := context.Background()
	seven := 7
	require.NoError(t, s.WriteRun(ctx, run(KeyDaily, base, jobs.RunOK, &seven, ""), 90*24*time.Hour))
	require.NoError(t, s.WriteRun(ctx, run(KeyDaily, base.Add(time.Hour), jobs.RunFailed, nil, "bad"), 90*24*time.Hour))

	runs := overview(t, s, 10).Runs[KeyDaily]
	require.Len(t, runs, 2)
	require.True(t, runs[0].StartedAt.Equal(base.Add(time.Hour)))
	require.Equal(t, jobs.RunFailed, runs[0].Status)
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

func runUpdatesStatus(t *testing.T, s jobs.Store) {
	ctx := context.Background()
	require.NoError(t, s.WriteRun(ctx, run(KeyDaily, base, jobs.RunFailed, nil, "bad"), 90*24*time.Hour))
	st := overview(t, s, 10).Statuses[KeyDaily]
	require.True(t, st.LastBeatAt.Equal(base.Add(time.Minute)), "the status takes the run's finish")
	require.Nil(t, st.LastOKAt)
	require.NotNil(t, st.LastErrorAt)
	require.Equal(t, "bad", st.LastError)

	require.NoError(t, s.WriteRun(ctx, run(KeyDaily, base.Add(time.Hour), jobs.RunInterrupted, nil, "context canceled"), 90*24*time.Hour))
	st = overview(t, s, 10).Statuses[KeyDaily]
	require.NotNil(t, st.LastOKAt, "an interrupted run is not a failure of the job")
	require.True(t, st.LastOKAt.Equal(base.Add(time.Hour+time.Minute)))
}

func retentionDropsOldRuns(t *testing.T, s jobs.Store) {
	ctx := context.Background()
	require.NoError(t, s.WriteRun(ctx, run(KeyInterval, base, jobs.RunOK, nil, ""), 90*24*time.Hour))
	require.NoError(t, s.WriteRun(ctx, run(KeyInterval, base.Add(30*time.Hour), jobs.RunOK, nil, ""), 90*24*time.Hour))
	require.NoError(t, s.WriteRun(ctx, run(KeyDaily, base, jobs.RunOK, nil, ""), 90*24*time.Hour))
	require.NoError(t, s.WriteRun(ctx, run(KeyInterval, base.Add(48*time.Hour), jobs.RunOK, nil, ""), 24*time.Hour))

	ov := overview(t, s, 10)
	require.Len(t, ov.Runs[KeyInterval], 2, "the run started 48 h before is gone, the one 18 h before stays")
	require.True(t, ov.Runs[KeyInterval][1].StartedAt.Equal(base.Add(30*time.Hour)))
	require.Len(t, ov.Runs[KeyDaily], 1, "retention is per job")
}

func overviewCapsRuns(t *testing.T, s jobs.Store) {
	ctx := context.Background()
	for i := range 3 {
		require.NoError(t, s.WriteRun(ctx, run(KeyInterval, base.Add(time.Duration(i)*time.Hour), jobs.RunOK, nil, ""), 90*24*time.Hour))
	}
	runs := overview(t, s, 2).Runs[KeyInterval]
	require.Len(t, runs, 2)
	require.True(t, runs[0].StartedAt.Equal(base.Add(2*time.Hour)))
	require.True(t, runs[1].StartedAt.Equal(base.Add(time.Hour)))
}

func lastRunIgnoresInterrupted(t *testing.T, s jobs.Store) {
	ctx := context.Background()
	last, err := s.LastRunAt(ctx, KeyDaily)
	require.NoError(t, err)
	require.True(t, last.IsZero())

	require.NoError(t, s.WriteRun(ctx, run(KeyDaily, base, jobs.RunFailed, nil, "bad"), 90*24*time.Hour))
	require.NoError(t, s.WriteRun(ctx, run(KeyDaily, base.Add(time.Hour), jobs.RunInterrupted, nil, "context canceled"), 90*24*time.Hour))
	last, err = s.LastRunAt(ctx, KeyDaily)
	require.NoError(t, err)
	require.True(t, last.Equal(base), "a failed run counts, an interrupted one did not do the work")
}

func pauseNormalizedAndReplaced(t *testing.T, s jobs.Store) {
	ctx := context.Background()
	first, second := uuid.New(), uuid.New()
	require.NoError(t, s.Pause(ctx, KeyInterval, "  SMTP provider down  ", first))

	paused, err := s.PausedKeys(ctx)
	require.NoError(t, err)
	require.Equal(t, map[jobs.Key]bool{KeyInterval: true}, paused)
	p := overview(t, s, 10).Pauses[KeyInterval]
	require.Equal(t, "SMTP provider down", p.Reason)
	require.Equal(t, first, p.PausedBy)
	require.False(t, p.PausedAt.IsZero())

	require.NoError(t, s.Pause(ctx, KeyInterval, "second", second))
	p = overview(t, s, 10).Pauses[KeyInterval]
	require.Equal(t, "second", p.Reason)
	require.Equal(t, second, p.PausedBy)

	require.NoError(t, s.Pause(ctx, KeyDaily, "nobody", uuid.Nil))
	require.Equal(t, uuid.Nil, overview(t, s, 10).Pauses[KeyDaily].PausedBy)
}

func pauseNeedsReason(t *testing.T, s jobs.Store) {
	require.ErrorIs(t, s.Pause(context.Background(), KeyInterval, "   ", uuid.Nil), jobs.ErrReasonRequired)
	require.Empty(t, overview(t, s, 10).Pauses)
}

func resumeReportsPaused(t *testing.T, s jobs.Store) {
	ctx := context.Background()
	require.NoError(t, s.Pause(ctx, KeyInterval, "maintenance", uuid.Nil))
	was, err := s.Resume(ctx, KeyInterval)
	require.NoError(t, err)
	require.True(t, was)
	was, err = s.Resume(ctx, KeyInterval)
	require.NoError(t, err)
	require.False(t, was)
	paused, err := s.PausedKeys(ctx)
	require.NoError(t, err)
	require.Empty(t, paused)
}

func scheduleRoundTrips(t *testing.T, s jobs.Store) {
	ctx := context.Background()
	require.NoError(t, s.SetSchedule(ctx, KeyInterval, jobs.Every(30*time.Minute), uuid.New()))
	require.NoError(t, s.SetSchedule(ctx, KeyDaily, jobs.Daily(5, 30, zone), uuid.Nil))
	require.NoError(t, s.SetSchedule(ctx, KeyMonthly, jobs.Monthly(5, 2, 15, zone), uuid.Nil))

	want := map[jobs.Key]jobs.Schedule{
		KeyInterval: jobs.Every(30 * time.Minute),
		KeyDaily:    jobs.Daily(5, 30, zone),
		KeyMonthly:  jobs.Monthly(5, 2, 15, zone),
	}
	got, err := s.Schedules(ctx)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Equal(t, want, overview(t, s, 10).Schedules)

	require.NoError(t, s.SetSchedule(ctx, KeyDaily, jobs.Daily(6, 0, zone), uuid.Nil))
	got, err = s.Schedules(ctx)
	require.NoError(t, err)
	require.Equal(t, jobs.Daily(6, 0, zone), got[KeyDaily], "a second change replaces the first")
}

func scheduleOutsideDefinitionIgnored(t *testing.T, s jobs.Store) {
	ctx := context.Background()
	require.NoError(t, s.SetSchedule(ctx, keyUnknown, jobs.Every(time.Minute), uuid.Nil))
	require.NoError(t, s.SetSchedule(ctx, KeyInterval, jobs.Daily(4, 0, zone), uuid.Nil))

	got, err := s.Schedules(ctx)
	require.NoError(t, err)
	require.Empty(t, got, "a job outside the catalog, or a schedule its definition cannot read, is no override")
}

func resetReportsOverride(t *testing.T, s jobs.Store) {
	ctx := context.Background()
	require.NoError(t, s.SetSchedule(ctx, KeyInterval, jobs.Every(30*time.Minute), uuid.Nil))
	was, err := s.ResetSchedule(ctx, KeyInterval)
	require.NoError(t, err)
	require.True(t, was)
	was, err = s.ResetSchedule(ctx, KeyInterval)
	require.NoError(t, err)
	require.False(t, was)
	got, err := s.Schedules(ctx)
	require.NoError(t, err)
	require.Empty(t, got)
}

func concurrentBeats(t *testing.T, s jobs.Store) {
	ctx := context.Background()
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			key := KeyInterval
			if i%2 == 0 {
				key = KeyDaily
			}
			if err := s.WriteBeat(ctx, jobs.Beat{Job: key, At: base.Add(time.Duration(i) * time.Second), Host: "h"}); err != nil {
				t.Error(err)
			}
			if _, err := s.Overview(ctx, 5); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	require.Len(t, overview(t, s, 10).Statuses, 2)
}
