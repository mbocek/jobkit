package jobs

import (
	"context"
	"maps"
	"time"
)

const (
	// settingsRefreshEvery is how long a pause or schedule set on the other replica takes to
	// reach the jobs here.
	settingsRefreshEvery = 30 * time.Second
	startupRefreshTries  = 5
	startupRefreshPause  = time.Second
)

// Paused is read at the top of every job cycle, so it answers from memory, never the database.
func (r *recorder) Paused(key Key) bool {
	if r == nil {
		return false
	}
	r.settingsMu.RLock()
	defer r.settingsMu.RUnlock()
	return r.paused[key]
}

// setPaused applies a pause on this replica at once, without waiting for the next refresh.
func (r *recorder) setPaused(key Key, paused bool) {
	if r == nil {
		return
	}
	r.settingsMu.Lock()
	defer r.settingsMu.Unlock()
	next := make(map[Key]bool, len(r.paused)+1)
	for k := range r.paused {
		next[k] = true
	}
	if paused {
		next[key] = true
	} else {
		delete(next, key)
	}
	r.paused = next
	r.settingsVersion++
	r.announceSettingsLocked()
}

// setSchedule applies a schedule override on this replica at once; nil returns the job to its
// default.
func (r *recorder) setSchedule(key Key, s Schedule) {
	if r == nil {
		return
	}
	r.settingsMu.Lock()
	defer r.settingsMu.Unlock()
	next := make(map[Key]Schedule, len(r.schedules)+1)
	maps.Copy(next, r.schedules)
	if s != nil {
		next[key] = s
	} else {
		delete(next, key)
	}
	r.schedules = next
	r.settingsVersion++
	r.announceSettingsLocked()
}

func (r *recorder) announceSettingsLocked() {
	close(r.settingsChanged)
	r.settingsChanged = make(chan struct{})
}

// changes is closed by the next change of a pause or a schedule; nil, which never fires, for a nil
// recorder.
func (r *recorder) changes() <-chan struct{} {
	if r == nil {
		return nil
	}
	r.settingsMu.RLock()
	defer r.settingsMu.RUnlock()
	return r.settingsChanged
}

// refreshSettings keeps the last known pauses and schedules when the read fails: an unreachable
// database must not resume every paused job.
func (r *recorder) refreshSettings(ctx context.Context) error {
	if r == nil {
		return nil
	}
	r.settingsMu.RLock()
	version := r.settingsVersion
	r.settingsMu.RUnlock()

	paused, err := r.store.PausedKeys(ctx)
	if err != nil {
		return err
	}
	schedules, err := r.store.Schedules(ctx)
	if err != nil {
		return err
	}

	r.settingsMu.Lock()
	// A setPaused or setSchedule that landed during the read is newer than this snapshot; the next refresh
	// picks the whole set up again.
	if r.settingsVersion != version {
		r.settingsMu.Unlock()
		return nil
	}
	previous := r.paused
	if !maps.Equal(previous, paused) || !maps.Equal(r.schedules, schedules) {
		r.announceSettingsLocked()
	}
	r.paused = paused
	r.schedules = schedules
	r.settingsMu.Unlock()
	r.logPauseChanges(previous, paused)
	return nil
}

// loadSettingsAtStartup retries because what it loads is what every job reads before its first
// cycle, and an empty set would let a paused job run until the next refresh.
func (r *recorder) loadSettingsAtStartup(ctx context.Context) {
	if r == nil {
		return
	}
	var err error
	for range startupRefreshTries {
		if err = r.refreshSettings(ctx); err == nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(startupRefreshPause):
		}
	}
	r.log.Error("could not load job pauses and schedules at startup; defaults apply until the next refresh", "error", err)
}

func (r *recorder) runSettingsRefresh(ctx context.Context) {
	if r == nil {
		return
	}
	ticker := time.NewTicker(settingsRefreshEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := r.refreshSettings(ctx); err != nil && ctx.Err() == nil {
				r.log.Warn("failed to refresh job pauses and schedules", "error", err)
			}
		}
	}
}

// The maps handed in are never written again: setPaused replaces the map instead of editing it.
func (r *recorder) logPauseChanges(previous, current map[Key]bool) {
	for key := range current {
		if !previous[key] {
			r.log.Info("background job paused", "job", string(key))
		}
	}
	for key := range previous {
		if !current[key] {
			r.log.Info("background job resumed", "job", string(key))
		}
	}
}
