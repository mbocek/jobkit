package jobkit

import (
	"cmp"
	"context"
	"log/slog"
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
	// beatWriteTimeout keeps a job that beats from parking on a saturated pool: a missed beat costs
	// nothing the next one does not repair, a job stuck in it stops working.
	beatWriteTimeout    = 2 * time.Second
	defaultRunRetention = 90 * 24 * time.Hour
	maxErrorLen         = 2000
)

type beatMark struct {
	at     time.Time
	failed bool
}

// recorder writes every job's heartbeats and runs to the store.
type recorder struct {
	store     Store
	host      string
	log       *slog.Logger
	onRun     func(Run)
	retention time.Duration

	mu    sync.Mutex
	marks map[Key]beatMark
	// lastSeen is when each job last beat or finished a run in this process, written or not.
	lastSeen map[Key]time.Time
}

func newRecorder(store Store, host string, log *slog.Logger, onRun func(Run), retention time.Duration) *recorder {
	return &recorder{
		store:     store,
		host:      host,
		log:       log.With("component", "job_recorder"),
		onRun:     onRun,
		retention: cmp.Or(retention, defaultRunRetention),
		marks:     map[Key]beatMark{},
		lastSeen:  map[Key]time.Time{},
	}
}

func (r *recorder) beat(ctx context.Context, key Key, err error) {
	if ctx.Err() != nil {
		return
	}
	now := time.Now()
	r.markSeen(key, now)
	failed := err != nil
	if !r.beatDue(key, now, failed) {
		return
	}
	beat := Beat{Job: key, At: now, Host: r.host, Failed: failed, Error: truncateError(err)}
	wctx, cancel := context.WithTimeout(ctx, beatWriteTimeout)
	defer cancel()
	if writeErr := r.store.WriteBeat(wctx, beat); writeErr != nil {
		r.log.Warn("failed to record job heartbeat", "error", writeErr, "job", string(key))
		return
	}
	r.rememberBeat(key, now, failed)
}

// run is written even after ctx ended: the work it records already happened.
func (r *recorder) run(ctx context.Context, key Key, startedAt time.Time, items *int, err error) {
	status := runStatusOf(ctx, err)
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), runWriteTimeout)
	defer cancel()
	now := time.Now()
	run := Run{
		Job:        key,
		StartedAt:  startedAt,
		FinishedAt: now,
		Status:     status,
		Items:      items,
		Error:      truncateError(err),
		Host:       r.host,
	}
	r.markSeen(key, now)
	if r.onRun != nil {
		r.onRun(run)
	}
	if writeErr := r.store.WriteRun(wctx, run, r.retention); writeErr != nil {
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

func (r *recorder) markSeen(key Key, at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lastSeen[key] = at
}

func (r *recorder) lastSeenOf(key Key) (time.Time, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	at, ok := r.lastSeen[key]
	return at, ok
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
	s := err.Error()
	if len(s) <= maxErrorLen {
		return s
	}
	i := maxErrorLen
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return s[:i]
}
