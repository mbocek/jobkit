package jobs

import (
	"context"
	"time"
)

// The black-box tests in jobs_test reach the scheduler's own machinery through these.

var NextCalendarRun = nextCalendarRun

func (r *Recorder) WaitForInterval(ctx context.Context, key Key, def time.Duration, since time.Time) bool {
	return r.waitForInterval(ctx, key, def, since)
}

func (r *Recorder) WaitForCalendarRun(ctx context.Context, key Key, def Schedule, lastFired time.Time) (time.Time, bool) {
	return r.waitForCalendarRun(ctx, key, def, lastFired)
}

func (r *Recorder) LastRunAt(ctx context.Context, key Key) time.Time {
	return r.lastRunAt(ctx, key)
}

func (r *Recorder) RefreshSettings(ctx context.Context) error {
	return r.refreshSettings(ctx)
}

func (r *Recorder) RecordRun(ctx context.Context, key Key, startedAt time.Time, err error) {
	r.recordRun(ctx, key, startedAt, err)
}

func (r *Recorder) RecordRunItems(ctx context.Context, key Key, startedAt time.Time, items int, err error) {
	r.recordRunItems(ctx, key, startedAt, items, err)
}
