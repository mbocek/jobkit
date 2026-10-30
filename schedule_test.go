package jobs_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"edumeal-api/pkg/jobs"
)

func prague(t *testing.T) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation("Europe/Prague")
	require.NoError(t, err)
	return loc
}

func TestNextCalendarRun_DailyLaterTodayOrTomorrow(t *testing.T) {
	loc := prague(t)
	s := jobs.Daily(3, 0, "Europe/Prague")

	at2 := time.Date(2026, 10, 29, 2, 0, 0, 0, loc)
	require.Equal(t, time.Date(2026, 10, 29, 3, 0, 0, 0, loc), jobs.NextCalendarRun(s, at2, time.Time{}))

	at3 := time.Date(2026, 10, 29, 3, 0, 0, 0, loc)
	require.Equal(t, time.Date(2026, 10, 30, 3, 0, 0, 0, loc), jobs.NextCalendarRun(s, at3, time.Time{}),
		"exactly at the time is already past: the anchor itself never fires")
}

func TestNextCalendarRun_MovingTheTimeLaterTodaySkipsToTomorrow(t *testing.T) {
	loc := prague(t)
	firedAt := time.Date(2026, 10, 29, 3, 0, 5, 0, loc)
	moved := jobs.Daily(5, 0, "Europe/Prague")

	next := jobs.NextCalendarRun(moved, time.Date(2026, 10, 29, 4, 0, 0, 0, loc), firedAt)

	require.Equal(t, time.Date(2026, 10, 30, 5, 0, 0, 0, loc), next)
}

func TestNextCalendarRun_KeepsPragueWallClockAcrossDST(t *testing.T) {
	loc := prague(t)
	s := jobs.Daily(3, 0, "Europe/Prague")

	// The night of 25 October 2026 the clocks go back; 03:00 must stay 03:00 Prague.
	next := jobs.NextCalendarRun(s, time.Date(2026, 10, 24, 12, 0, 0, 0, loc), time.Time{})
	require.Equal(t, time.Date(2026, 10, 25, 3, 0, 0, 0, loc), next)
	require.Equal(t, 2, next.UTC().Hour())
}

func TestNextCalendarRun_MonthlySkipsTheMonthItAlreadyFiredIn(t *testing.T) {
	loc := prague(t)
	s := jobs.Monthly(2, 1, 0, "Europe/Prague")

	require.Equal(t, time.Date(2026, 11, 2, 1, 0, 0, 0, loc),
		jobs.NextCalendarRun(s, time.Date(2026, 10, 29, 12, 0, 0, 0, loc), time.Time{}))

	firedOct := time.Date(2026, 10, 2, 1, 0, 0, 0, loc)
	movedTo15th := jobs.Monthly(15, 1, 0, "Europe/Prague")
	require.Equal(t, time.Date(2026, 11, 15, 1, 0, 0, 0, loc),
		jobs.NextCalendarRun(movedTo15th, time.Date(2026, 10, 10, 0, 0, 0, 0, loc), firedOct))
}

func TestNextCalendarRun_MonthlyRollsOverTheYear(t *testing.T) {
	loc := prague(t)
	s := jobs.Monthly(2, 1, 0, "Europe/Prague")

	require.Equal(t, time.Date(2027, 1, 2, 1, 0, 0, 0, loc),
		jobs.NextCalendarRun(s, time.Date(2026, 12, 3, 0, 0, 0, 0, loc), time.Time{}))
}

func TestNextCalendarRun_LateWakeKeepsTheOccurrenceItWokeFor(t *testing.T) {
	loc := prague(t)
	s := jobs.Daily(23, 59, "Europe/Prague")
	occurrence := time.Date(2026, 10, 29, 23, 59, 0, 0, loc)

	// The caller stores the occurrence, not the late wake at 00:00:30, so the next day still runs.
	next := jobs.NextCalendarRun(s, time.Date(2026, 10, 30, 0, 0, 30, 0, loc), occurrence)
	require.Equal(t, time.Date(2026, 10, 30, 23, 59, 0, 0, loc), next)
}
