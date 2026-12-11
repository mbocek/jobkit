package jobkit

import (
	"context"
	"log/slog"
	"maps"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// settingsRefreshEvery is how long a pause or schedule set on the other replica takes to
	// reach the jobs here.
	settingsRefreshEvery = 30 * time.Second
	startupRefreshTries  = 5
	startupRefreshPause  = time.Second
)

// settings is one snapshot of the pauses and schedule overrides; it is replaced, never edited, so a
// reader holding it needs no lock.
type settings struct {
	paused    map[Key]bool
	schedules map[Key]ScheduleChange
	// unknown pauses every job: the stored pauses could not be read at startup.
	unknown  bool
	replaced chan struct{} // closed when a newer snapshot takes this one's place
}

func newSettings(paused map[Key]bool, schedules map[Key]ScheduleChange) *settings {
	return &settings{paused: paused, schedules: schedules, replaced: make(chan struct{})}
}

// with is the snapshot after a change made on this replica, still unknown when this one is: one
// local edit says nothing about the pauses the store holds.
func (s *settings) with(paused map[Key]bool, schedules map[Key]ScheduleChange) *settings {
	next := newSettings(paused, schedules)
	next.unknown = s.unknown
	return next
}

// settingsCache holds the admin's pauses and schedule overrides in memory, so every job cycle can
// read them without asking the store.
type settingsCache struct {
	store Store
	log   *slog.Logger

	mu      sync.Mutex // serializes replacing the snapshot; readers only Load it
	current atomic.Pointer[settings]
}

func newSettingsCache(store Store, log *slog.Logger) *settingsCache {
	c := &settingsCache{store: store, log: log.With("component", "job_settings")}
	c.current.Store(newSettings(nil, nil))
	return c
}

func (c *settingsCache) paused(key Key) bool {
	current := c.current.Load()
	return current.unknown || current.paused[key]
}

// scheduleFor is the schedule in force for def: the admin's override, or def's own.
func (c *settingsCache) scheduleFor(def Definition) Schedule {
	if change, ok := c.current.Load().schedules[def.Key]; ok {
		if s, ok := overrideOf(def, change); ok {
			return s
		}
	}
	return def.Schedule
}

// changes is closed by the next change of a pause or a schedule.
func (c *settingsCache) changes() <-chan struct{} {
	return c.current.Load().replaced
}

// setPaused applies a pause on this replica at once, without waiting for the next refresh.
func (c *settingsCache) setPaused(key Key, paused bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	current := c.current.Load()
	next := make(map[Key]bool, len(current.paused)+1)
	maps.Copy(next, current.paused)
	if paused {
		next[key] = true
	} else {
		delete(next, key)
	}
	c.replaceLocked(current.with(next, current.schedules))
}

// setSchedule applies a schedule override on this replica at once.
func (c *settingsCache) setSchedule(key Key, change ScheduleChange) {
	c.replaceSchedules(func(next map[Key]ScheduleChange) { next[key] = change })
}

// resetSchedule returns the job to its default on this replica at once.
func (c *settingsCache) resetSchedule(key Key) {
	c.replaceSchedules(func(next map[Key]ScheduleChange) { delete(next, key) })
}

func (c *settingsCache) replaceSchedules(edit func(next map[Key]ScheduleChange)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	current := c.current.Load()
	next := make(map[Key]ScheduleChange, len(current.schedules)+1)
	maps.Copy(next, current.schedules)
	edit(next)
	c.replaceLocked(current.with(current.paused, next))
}

func (c *settingsCache) replaceLocked(next *settings) {
	close(c.current.Swap(next).replaced)
}

// refresh keeps the last known pauses and schedules when the read fails: an unreachable database
// must not resume every paused job.
func (c *settingsCache) refresh(ctx context.Context) error {
	seen := c.current.Load()
	stored, err := c.store.Settings(ctx)
	if err != nil {
		return err
	}

	c.mu.Lock()
	current := c.current.Load()
	// A setPaused or setSchedule that landed during the read is newer than what was read; the next
	// refresh picks the whole set up again.
	changedHereMeanwhile := current != seen
	sameAsStored := !current.unknown && maps.Equal(current.paused, stored.Paused) && maps.Equal(current.schedules, stored.Schedules)
	if changedHereMeanwhile || sameAsStored {
		c.mu.Unlock()
		return nil
	}
	c.replaceLocked(newSettings(stored.Paused, stored.Schedules))
	c.mu.Unlock()
	c.logPauseChanges(current.paused, stored.Paused)
	return nil
}

// loadAtStartup retries because what it loads is what every job reads before its first cycle. When
// it still fails every job counts as paused until a refresh succeeds: an empty set would let a
// paused job run.
func (c *settingsCache) loadAtStartup(ctx context.Context) {
	var err error
	for range startupRefreshTries {
		if err = c.refresh(ctx); err == nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(startupRefreshPause):
		}
	}
	if ctx.Err() != nil {
		return
	}
	c.mu.Lock()
	unknown := newSettings(nil, nil)
	unknown.unknown = true
	c.replaceLocked(unknown)
	c.mu.Unlock()
	c.log.Error("could not load job pauses and schedules at startup; every job waits for the next refresh", "error", err)
}

func (c *settingsCache) runRefresh(ctx context.Context) {
	ticker := time.NewTicker(settingsRefreshEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := c.refresh(ctx); err != nil && ctx.Err() == nil {
				c.log.Warn("failed to refresh job pauses and schedules", "error", err)
			}
		}
	}
}

func (c *settingsCache) logPauseChanges(previous, current map[Key]bool) {
	for key := range current {
		if !previous[key] {
			c.log.Info("background job paused", "job", string(key))
		}
	}
	for key := range previous {
		if !current[key] {
			c.log.Info("background job resumed", "job", string(key))
		}
	}
}
