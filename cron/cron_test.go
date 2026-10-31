package cron_test

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"edumeal-api/pkg/jobs"
	"edumeal-api/pkg/jobs/cron"
	"edumeal-api/pkg/jobs/memstore"
)

var prague = mustLoadLocation("Europe/Prague")

func mustLoadLocation(name string) *time.Location {
	loc, err := time.LoadLocation(name)
	if err != nil {
		panic(err)
	}
	return loc
}

func at(year int, month time.Month, day, hour, minute int) time.Time {
	return time.Date(year, month, day, hour, minute, 0, 0, prague)
}

func TestParse_RefusesWhatCannotBeAnExpression(t *testing.T) {
	for _, expr := range []string{
		"",
		"* * * *",
		"* * * * * *",
		"60 * * * *",
		"* 24 * * *",
		"* * 0 * *",
		"* * 32 * *",
		"* * * 13 *",
		"* * * * 8",
		"5-1 * * * *",
		"*/0 * * * *",
		"*/x * * * *",
		"-5 * * * *",
		"1,,2 * * * *",
		"* * * JAN *",
		"* * * * MON",
	} {
		_, err := cron.Parse(expr, prague)
		require.Error(t, err, expr)
	}
}

func TestParse_RefusesADayNoMonthHas(t *testing.T) {
	for _, expr := range []string{"0 0 30 2 *", "0 0 31 4,6,9,11 *", "0 0 31 2-4/2 *"} {
		_, err := cron.Parse(expr, prague)
		require.ErrorContains(t, err, "never fires", expr)
	}
	_, err := cron.Parse("0 0 30 2 1", prague)
	require.NoError(t, err, "with a weekday as well, every Monday of February fires")
}

func TestNext(t *testing.T) {
	cases := []struct {
		name string
		expr string
		from time.Time
		want time.Time
	}{
		{"working days skip the weekend", "30 4 * * 1-5", at(2026, 10, 30, 16, 0), at(2026, 11, 2, 4, 30)},
		{"a step across the hour", "*/15 * * * *", at(2026, 10, 30, 12, 7), at(2026, 10, 30, 12, 15)},
		{"a step from a start runs to the maximum", "5/20 * * * *", at(2026, 10, 30, 10, 30), at(2026, 10, 30, 10, 45)},
		{"strictly after", "30 4 * * *", at(2026, 10, 30, 4, 30), at(2026, 10, 31, 4, 30)},
		{"7 is Sunday", "0 9 * * 7", at(2026, 10, 30, 16, 0), at(2026, 11, 1, 9, 0)},
		{"either day field when both are set: the 1st", "0 12 1 * 1", at(2026, 10, 30, 12, 0), at(2026, 11, 1, 12, 0)},
		{"either day field when both are set: a Monday", "0 12 1 * 1", at(2026, 11, 1, 12, 0), at(2026, 11, 2, 12, 0)},
		{"both day fields when one is a star: an odd day that is a Monday", "0 12 */2 * 1", at(2026, 10, 30, 12, 0), at(2026, 11, 9, 12, 0)},
		{"29 February", "0 0 29 2 *", at(2026, 3, 1, 0, 0), at(2028, 2, 29, 0, 0)},
		{"over the year end", "0 6 1 1 *", at(2026, 12, 31, 23, 0), at(2027, 1, 1, 6, 0)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.want, cron.MustParse(c.expr, prague).Next(c.from))
		})
	}
}

func TestNext_ATimeTheClockSkipsFiresAfterTheJump(t *testing.T) {
	s := cron.MustParse("30 2 * * *", prague)

	first := s.Next(at(2026, 3, 29, 0, 0))

	require.Equal(t, time.Date(2026, 3, 29, 1, 30, 0, 0, time.UTC), first.UTC(), "02:30 does not exist; the clock reads 03:30")
	require.Equal(t, at(2026, 3, 30, 2, 30), s.Next(first))
}

func TestNext_ATimeTheClockPassesTwiceFiresOnce(t *testing.T) {
	s := cron.MustParse("30 2 * * *", prague)

	first := s.Next(at(2026, 10, 25, 0, 0))

	require.Equal(t, 2, first.Hour())
	require.Equal(t, 25, first.Day())
	require.Equal(t, at(2026, 10, 26, 2, 30), s.Next(first))
}

func TestNext_KeepsTheWallClockAcrossDST(t *testing.T) {
	s := cron.MustParse("0 3 * * *", prague)

	before := s.Next(at(2026, 10, 23, 12, 0))
	after := s.Next(before)

	require.Equal(t, 1, before.UTC().Hour())
	require.Equal(t, 2, after.UTC().Hour(), "03:00 stays 03:00 Prague after the clocks go back")
}

func TestParse_NilZoneIsUTC(t *testing.T) {
	s := cron.MustParse("0 3 * * *", nil)

	require.Equal(t, time.UTC, s.Zone())
	require.Equal(t, time.Date(2026, 10, 31, 3, 0, 0, 0, time.UTC), s.Next(time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)))
}

func TestSchedule_StringIsTheExpressionWithSingleSpaces(t *testing.T) {
	require.Equal(t, "0 3 * * 1-5", cron.MustParse("  0  3 *\t* 1-5 ", prague).String())
}

func TestSchedule_ZeroValueNeverFires(t *testing.T) {
	require.True(t, cron.Schedule{}.Next(time.Now()).IsZero())
}

func TestSchedule_IsComparable(t *testing.T) {
	a, b := cron.MustParse("0 3 * * *", prague), cron.MustParse("0 3 * * *", prague)
	var x, y jobs.Schedule = a, b

	require.True(t, x == y, "a schedule in a map compared with == must not panic")
}

func TestMustParse_PanicsOnABadExpression(t *testing.T) {
	require.Panics(t, func() { cron.MustParse("not cron", prague) })
}

const reportKey jobs.Key = "report"

func newScheduler(editable bool) *jobs.Scheduler {
	return jobs.New(jobs.Config{
		Catalog: []jobs.Definition{{
			Key: reportKey, Kind: jobs.KindRun, Schedule: cron.MustParse("30 4 * * 1-5", prague),
			MaxSilence: 4 * 24 * time.Hour, Editable: editable,
		}},
		Store: memstore.New(),
		Host:  "test",
		Log:   slog.New(slog.DiscardHandler),
	})
}

func TestScheduler_RunsAPeriodicJobAtEachCronOccurrence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(time.Until(at(2026, 10, 30, 16, 0)))
		scheduler := newScheduler(false)
		fired := make(chan time.Time, 2)
		scheduler.Register(jobs.Job{Key: reportKey, Runner: jobs.Periodic{Do: func(_ context.Context, cycle jobs.Cycle) error {
			fired <- cycle.At
			return nil
		}}})
		ctx, cancel := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		wg.Go(func() { scheduler.Run(ctx) })
		t.Cleanup(func() { cancel(); wg.Wait() })

		time.Sleep(time.Until(at(2026, 11, 3, 5, 0)))
		synctest.Wait()

		require.Equal(t, at(2026, 11, 2, 4, 30), <-fired, "the weekend is skipped")
		require.Equal(t, at(2026, 11, 3, 4, 30), <-fired)
	})
}

func TestScheduler_RefusesACronJobOnAPoll(t *testing.T) {
	scheduler := newScheduler(false)

	require.Panics(t, func() {
		scheduler.Register(jobs.Job{Key: reportKey, Runner: jobs.Polled{Every: time.Minute, Do: func(context.Context, jobs.Cycle) error {
			return nil
		}}})
	})
}

func TestScheduler_ACronScheduleIsNotEditableByAnAdmin(t *testing.T) {
	_, err := newScheduler(false).SetSchedule(t.Context(), reportKey, jobs.ScheduleChange{Hour: 5}, "")

	require.ErrorIs(t, err, jobs.ErrScheduleNotEditable)
	require.Panics(t, func() { newScheduler(true) }, "the admin page would offer an edit the API refuses")
}

func TestScheduler_RefusesACronScheduleInPlaceOfAnEditableOne(t *testing.T) {
	scheduler := jobs.New(jobs.Config{
		Catalog: []jobs.Definition{{Key: reportKey, Kind: jobs.KindRun, Schedule: jobs.Daily{Hour: 4, Zone: prague}, MaxSilence: 26 * time.Hour, Editable: true}},
		Store:   memstore.New(),
		Log:     slog.New(slog.DiscardHandler),
	})
	noop := jobs.Periodic{Do: func(context.Context, jobs.Cycle) error { return nil }}

	require.Panics(t, func() {
		scheduler.Register(jobs.Job{Key: reportKey, Schedule: cron.MustParse("0 4 * * *", prague), Runner: noop})
	}, "the admin would save a daily override the job never reads")
	require.NotPanics(t, func() {
		scheduler.Register(jobs.Job{Key: reportKey, Schedule: jobs.Daily{Hour: 6, Zone: prague}, Runner: noop})
	})
}

func ExampleParse() {
	weekdays, err := cron.Parse("30 4 * * 1-5", prague)
	if err != nil {
		panic(err)
	}
	fmt.Println(weekdays.Next(at(2026, 10, 30, 16, 0)))
	// Output: 2026-11-02 04:30:00 +0100 CET
}
