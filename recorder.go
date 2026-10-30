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

// A nil Recorder records nothing; tests pass nil.
type Recorder struct {
	store Store
	host  string
	log   *slog.Logger
	clock Clock

	mu    sync.Mutex
	marks map[Key]beatMark

	settingsMu      sync.RWMutex
	paused          map[Key]bool
	schedules       map[Key]Schedule
	settingsVersion uint64
}

type Option func(*Recorder)

func WithClock(c Clock) Option {
	return func(r *Recorder) { r.clock = c }
}

func NewRecorder(store Store, host string, log *slog.Logger, opts ...Option) *Recorder {
	r := &Recorder{
		store:     store,
		host:      host,
		log:       log.With("component", "job_recorder"),
		clock:     SystemClock(),
		marks:     map[Key]beatMark{},
		paused:    map[Key]bool{},
		schedules: map[Key]Schedule{},
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

func (r *Recorder) Beat(ctx context.Context, key Key, err error) {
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

func (r *Recorder) RecordRun(ctx context.Context, key Key, startedAt time.Time, err error) {
	r.recordRun(ctx, key, startedAt, nil, err)
}

func (r *Recorder) RecordRunItems(ctx context.Context, key Key, startedAt time.Time, items int, err error) {
	r.recordRun(ctx, key, startedAt, &items, err)
}

func (r *Recorder) recordRun(ctx context.Context, key Key, startedAt time.Time, items *int, err error) {
	if r == nil {
		return
	}
	status := runStatusOf(ctx, err)
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), runWriteTimeout)
	defer cancel()
	now := r.clock.Now()
	run := RunRecord{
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

func (r *Recorder) beatDue(key Key, now time.Time, failed bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	mark, ok := r.marks[key]
	return !ok || now.Sub(mark.at) >= beatWriteEvery || mark.failed != failed
}

func (r *Recorder) rememberBeat(key Key, now time.Time, failed bool) {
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
