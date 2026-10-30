package jobs

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

type RunStatus string

const (
	RunOK          RunStatus = "ok"
	RunFailed      RunStatus = "failed"
	RunInterrupted RunStatus = "interrupted"
)

const (
	beatWriteEvery  = time.Minute
	runWriteTimeout = 5 * time.Second
	runRetention    = 90 * 24 * time.Hour
	maxErrorLen     = 2000
)

type beatMark struct {
	at     time.Time
	failed bool
}

// A nil recorder records nothing and is never paused.
type recorder struct {
	store Store
	host  string
	log   *slog.Logger
	clock clock

	mu    sync.Mutex
	marks map[Key]beatMark

	settingsMu      sync.RWMutex
	paused          map[Key]bool
	schedules       map[Key]Schedule
	settingsVersion uint64
}

func newRecorder(store Store, host string, log *slog.Logger, c clock) *recorder {
	return &recorder{
		store:     store,
		host:      host,
		log:       log.With("component", "job_recorder"),
		clock:     c,
		marks:     map[Key]beatMark{},
		paused:    map[Key]bool{},
		schedules: map[Key]Schedule{},
	}
}

func (r *recorder) Beat(ctx context.Context, key Key, err error) {
	if r == nil {
		return
	}
	if ctx.Err() != nil {
		return
	}
	now := r.clock.Now()
	failed := err != nil
	if !r.beatDue(key, now, failed) {
		return
	}
	beat := Beat{Job: key, At: now, Host: r.host, Failed: failed, Error: truncateError(err)}
	if writeErr := r.store.WriteBeat(ctx, beat); writeErr != nil {
		r.log.Warn("failed to record job heartbeat", "error", writeErr, "job", string(key))
		return
	}
	r.rememberBeat(key, now, failed)
}

func (r *recorder) recordRun(ctx context.Context, key Key, startedAt time.Time, err error) {
	r.writeRun(ctx, key, startedAt, nil, err)
}

func (r *recorder) recordRunItems(ctx context.Context, key Key, startedAt time.Time, items int, err error) {
	r.writeRun(ctx, key, startedAt, &items, err)
}

func (r *recorder) writeRun(ctx context.Context, key Key, startedAt time.Time, items *int, err error) {
	if r == nil {
		return
	}
	status := runStatusOf(ctx, err)
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), runWriteTimeout)
	defer cancel()
	now := r.clock.Now()
	run := Run{
		Job:        key,
		StartedAt:  startedAt,
		FinishedAt: now,
		Status:     status,
		Items:      items,
		Error:      truncateError(err),
		Host:       r.host,
	}
	if writeErr := r.store.WriteRun(wctx, run, runRetention); writeErr != nil {
		r.log.Warn("failed to record job run", "error", writeErr, "job", string(key))
		return
	}
	r.rememberBeat(key, now, status == RunFailed)
}

func runStatusOf(ctx context.Context, err error) RunStatus {
	if err == nil {
		return RunOK
	}
	if ctx.Err() != nil {
		return RunInterrupted
	}
	return RunFailed
}

func (r *recorder) beatDue(key Key, now time.Time, failed bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	mark, ok := r.marks[key]
	return !ok || now.Sub(mark.at) >= beatWriteEvery || mark.failed != failed
}

func (r *recorder) rememberBeat(key Key, now time.Time, failed bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.marks[key] = beatMark{at: now, failed: failed}
}

func truncateError(err error) string {
	if err == nil {
		return ""
	}
	// Postgres TEXT rejects invalid UTF-8 and NUL.
	s := strings.ToValidUTF8(err.Error(), "\uFFFD")
	s = strings.ReplaceAll(s, "\x00", "")
	if len(s) <= maxErrorLen {
		return s
	}
	i := maxErrorLen
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return s[:i]
}
