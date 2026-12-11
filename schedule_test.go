package jobkit_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/mbocek/jobkit"
)

func prague(*testing.T) *time.Location { return pragueZone }

func TestNextOccurrence_DailyLaterTodayOrTomorrow(t *testing.T) {
	loc := prague(t)
	s := jobkit.Daily{Hour: 3, Zone: pragueZone}

	at2 := time.Date(2026, 10, 29, 2, 0, 0, 0, loc)
	require.Equal(t, time.Date(2026, 10, 29, 3, 0, 0, 0, loc), jobkit.NextOccurrence(s, at2, time.Time{}))

	at3 := time.Date(2026, 10, 29, 3, 0, 0, 0, loc)
	require.Equal(t, time.Date(2026, 10, 30, 3, 0, 0, 0, loc), jobkit.NextOccurrence(s, at3, time.Time{}),
		"exactly at the time is already past: the anchor itself never fires")
}

func TestNextOccurrence_MovingTheTimeLaterTodaySkipsToTomorrow(t *testing.T) {
	loc := prague(t)
	firedAt := time.Date(2026, 10, 29, 3, 0, 5, 0, loc)
	moved := jobkit.Daily{Hour: 5, Zone: pragueZone}

	next := jobkit.NextOccurrence(moved, time.Date(2026, 10, 29, 4, 0, 0, 0, loc), firedAt)

	require.Equal(t, time.Date(2026, 10, 30, 5, 0, 0, 0, loc), next)
}

func TestNextOccurrence_KeepsPragueWallClockAcrossDST(t *testing.T) {
	loc := prague(t)
	s := jobkit.Daily{Hour: 3, Zone: pragueZone}

	// The night of 25 October 2026 the clocks go back; 03:00 must stay 03:00 Prague.
	next := jobkit.NextOccurrence(s, time.Date(2026, 10, 24, 12, 0, 0, 0, loc), time.Time{})
	require.Equal(t, time.Date(2026, 10, 25, 3, 0, 0, 0, loc), next)
	require.Equal(t, 2, next.UTC().Hour())
}

func TestNextOccurrence_MonthlySkipsTheMonthItAlreadyFiredIn(t *testing.T) {
	loc := prague(t)
	s := jobkit.Monthly{Day: 2, Hour: 1, Zone: pragueZone}

	require.Equal(t, time.Date(2026, 11, 2, 1, 0, 0, 0, loc),
		jobkit.NextOccurrence(s, time.Date(2026, 10, 29, 12, 0, 0, 0, loc), time.Time{}))

	firedOct := time.Date(2026, 10, 2, 1, 0, 0, 0, loc)
	movedTo15th := jobkit.Monthly{Day: 15, Hour: 1, Zone: pragueZone}
	require.Equal(t, time.Date(2026, 11, 15, 1, 0, 0, 0, loc),
		jobkit.NextOccurrence(movedTo15th, time.Date(2026, 10, 10, 0, 0, 0, 0, loc), firedOct))
}

func TestNextOccurrence_MonthlyRollsOverTheYear(t *testing.T) {
	loc := prague(t)
	s := jobkit.Monthly{Day: 2, Hour: 1, Zone: pragueZone}

	require.Equal(t, time.Date(2027, 1, 2, 1, 0, 0, 0, loc),
		jobkit.NextOccurrence(s, time.Date(2026, 12, 3, 0, 0, 0, 0, loc), time.Time{}))
}

func TestNextOccurrence_LateWakeKeepsTheOccurrenceItWokeFor(t *testing.T) {
	loc := prague(t)
	s := jobkit.Daily{Hour: 23, Minute: 59, Zone: pragueZone}
	occurrence := time.Date(2026, 10, 29, 23, 59, 0, 0, loc)

	// The caller stores the occurrence, not the late wake at 00:00:30, so the next day still runs.
	next := jobkit.NextOccurrence(s, time.Date(2026, 10, 30, 0, 0, 30, 0, loc), occurrence)
	require.Equal(t, time.Date(2026, 10, 30, 23, 59, 0, 0, loc), next)
}

func TestIntervalEdit_KeepsTheOverrideInsideItsBounds(t *testing.T) {
	bounded := jobkit.Interval{Every: time.Hour, Min: 10 * time.Minute, Max: 24 * time.Hour, Step: 10 * time.Minute}
	unbounded := jobkit.Interval{Every: time.Hour}

	for _, tc := range []struct {
		name  string
		def   jobkit.Interval
		every time.Duration
		valid bool
	}{
		{"within bounds on the step", bounded, 30 * time.Minute, true},
		{"at the minimum", bounded, 10 * time.Minute, true},
		{"at the maximum", bounded, 24 * time.Hour, true},
		{"below the minimum", bounded, 5 * time.Minute, false},
		{"above the maximum", bounded, 25 * time.Hour, false},
		{"off the step", bounded, 15 * time.Minute, false},
		{"zero never passes", unbounded, 0, false},
		{"negative never passes", unbounded, -time.Minute, false},
		{"no maximum accepts a week", unbounded, 7 * 24 * time.Hour, true},
		{"no minimum still refuses below a second", unbounded, time.Nanosecond, false},
		{"no step still refuses a fraction of a second", unbounded, 1500 * time.Millisecond, false},
		{"no minimum accepts a second", unbounded, time.Second, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.def.Edit(jobkit.ScheduleChange{Every: tc.every})
			if !tc.valid {
				require.ErrorIs(t, err, jobkit.ErrScheduleInvalid)
				return
			}
			require.NoError(t, err)
			require.Equal(t, jobkit.Interval{Every: tc.every}, got, "an override carries only Every")
		})
	}
}

func TestMaxSilenceFor_StretchesADayLongBudgetToAWeek(t *testing.T) {
	def := jobkit.Definition{
		Schedule:   jobkit.Interval{Every: 24 * time.Hour, Min: time.Hour, Max: 7 * 24 * time.Hour},
		MaxSilence: 26 * time.Hour,
	}

	got := jobkit.MaxSilenceFor(def, jobkit.Interval{Every: 7 * 24 * time.Hour})

	require.Equal(t, 7*26*time.Hour, got, "seven times the interval, seven times the budget")
}
