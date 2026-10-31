// Package cron is a jobs.Calendar written as a standard five-field cron expression; the syntax
// and its behaviour across a DST change are in the jobs README, section "Cron".
package cron

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Schedule is comparable, so it can sit in a map of schedules like the jobs package's own.
type Schedule struct {
	expr                                   string
	zone                                   *time.Location
	minutes, hours, days, months, weekdays bits
	// When both day fields are restricted, a day matching either one fires, as in Vixie cron.
	dayOrWeekday bool
}

// bits has bit n set when the value n matches.
type bits uint64

func (b bits) has(n int) bool { return b&(1<<n) != 0 }

type field struct {
	name     string
	min, max int
}

var (
	minuteField  = field{"minute", 0, 59}
	hourField    = field{"hour", 0, 23}
	dayField     = field{"day of month", 1, 31}
	monthField   = field{"month", 1, 12}
	weekdayField = field{"day of week", 0, 7}
)

// daysInMonth allows 29 February, which comes round at least every eight years.
var daysInMonth = [13]int{0, 31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}

// Parse refuses an expression that can never fire, such as 30 February. A nil zone is UTC.
func Parse(expr string, zone *time.Location) (Schedule, error) {
	fields := strings.Fields(expr)
	if len(fields) != 5 {
		return Schedule{}, fmt.Errorf("cron: %q has %d fields, want 5", expr, len(fields))
	}
	if zone == nil {
		zone = time.UTC
	}
	s := Schedule{expr: strings.Join(fields, " "), zone: zone}
	var err error
	parsers := []struct {
		into *bits
		text string
		f    field
	}{
		{&s.minutes, fields[0], minuteField},
		{&s.hours, fields[1], hourField},
		{&s.days, fields[2], dayField},
		{&s.months, fields[3], monthField},
		{&s.weekdays, fields[4], weekdayField},
	}
	for _, p := range parsers {
		if *p.into, err = p.f.parse(p.text); err != nil {
			return Schedule{}, fmt.Errorf("cron: %q: %w", expr, err)
		}
	}
	if s.weekdays.has(7) {
		s.weekdays |= 1
	}
	dayStar, weekdayStar := strings.HasPrefix(fields[2], "*"), strings.HasPrefix(fields[4], "*")
	s.dayOrWeekday = !dayStar && !weekdayStar
	if weekdayStar && !s.someMonthHasADay() {
		return Schedule{}, fmt.Errorf("cron: %q never fires: no month has that day", expr)
	}
	return s, nil
}

func MustParse(expr string, zone *time.Location) Schedule {
	s, err := Parse(expr, zone)
	if err != nil {
		panic(err)
	}
	return s
}

func (s Schedule) String() string { return s.expr }

// Zone is the zone the expression is read in.
func (s Schedule) Zone() *time.Location { return s.zone }

// noon exists on every day of every zone: no DST change happens there.
const noon = 12

// searchDays covers the longest gap between two occurrences: 29 February, eight years apart
// across a century that is not a leap year.
const searchDays = 9 * 366

// Next is the first occurrence strictly after t, in the schedule's zone; zero for the zero Schedule.
func (s Schedule) Next(t time.Time) time.Time {
	if s.zone == nil {
		return time.Time{}
	}
	year, month, day := t.In(s.zone).Date()
	for i := range searchDays {
		date := time.Date(year, month, day+i, noon, 0, 0, 0, s.zone)
		if !s.firesOn(date) {
			continue
		}
		if next, ok := s.nextOnDay(date, t); ok {
			return next
		}
	}
	return time.Time{}
}

// nextOnDay walks the day's times in wall-clock order. A skipped time lands, normalised, on the
// same instant as a real one later that day, so the first one after t is the earliest.
func (s Schedule) nextOnDay(date, t time.Time) (time.Time, bool) {
	for hour := range 24 {
		if !s.hours.has(hour) {
			continue
		}
		for minute := range 60 {
			if !s.minutes.has(minute) {
				continue
			}
			c := time.Date(date.Year(), date.Month(), date.Day(), hour, minute, 0, 0, s.zone)
			if c.After(t) {
				return c, true
			}
		}
	}
	return time.Time{}, false
}

func (s Schedule) firesOn(date time.Time) bool {
	if !s.months.has(int(date.Month())) {
		return false
	}
	day, weekday := s.days.has(date.Day()), s.weekdays.has(int(date.Weekday()))
	if s.dayOrWeekday {
		return day || weekday
	}
	return day && weekday
}

func (s Schedule) someMonthHasADay() bool {
	for month := 1; month <= 12; month++ {
		if !s.months.has(month) {
			continue
		}
		for day := 1; day <= daysInMonth[month]; day++ {
			if s.days.has(day) {
				return true
			}
		}
	}
	return false
}

func (f field) parse(text string) (bits, error) {
	var set bits
	for item := range strings.SplitSeq(text, ",") {
		from, to, step, err := f.parseItem(item)
		if err != nil {
			return 0, err
		}
		for n := from; n <= to; n += step {
			set |= 1 << n
		}
	}
	return set, nil
}

// parseItem reads *, a, a-b, each optionally /step; a/step runs from a to the field's maximum.
func (f field) parseItem(item string) (from, to, step int, err error) {
	rangeText, stepText, stepped := strings.Cut(item, "/")
	step = 1
	if stepped {
		if step, err = strconv.Atoi(stepText); err != nil || step < 1 {
			return 0, 0, 0, fmt.Errorf("%s step %q is not a positive number", f.name, stepText)
		}
	}
	if rangeText == "*" {
		return f.min, f.max, step, nil
	}
	fromText, toText, isRange := strings.Cut(rangeText, "-")
	if from, err = f.parseValue(fromText); err != nil {
		return 0, 0, 0, err
	}
	switch {
	case isRange:
		if to, err = f.parseValue(toText); err != nil {
			return 0, 0, 0, err
		}
	case stepped:
		to = f.max
	default:
		to = from
	}
	if to < from {
		return 0, 0, 0, fmt.Errorf("%s range %q runs backwards", f.name, rangeText)
	}
	return from, to, step, nil
}

func (f field) parseValue(text string) (int, error) {
	n, err := strconv.Atoi(text)
	if err != nil {
		return 0, fmt.Errorf("%s %q is not a number", f.name, text)
	}
	if n < f.min || n > f.max {
		return 0, fmt.Errorf("%s %d is outside %d-%d", f.name, n, f.min, f.max)
	}
	return n, nil
}
