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

// settings is one snapshot of the pauses and schedule overrides; it is replaced, never edited, so a
// reader holding it needs no lock.
type settings struct {
	paused    map[Key]bool
	schedules map[Key]Schedule
	replaced  chan struct{} // closed when a newer snapshot takes this one's place
}

func newSettings(paused map[Key]bool, schedules map[Key]Schedule) *settings {
	return &settings{paused: paused, schedules: schedules, replaced: make(chan struct{})}
}

// Paused is read at the top of every job cycle, so it answers from memory, never the database.
func (r *recorder) Paused(key Key) bool {
	if r == nil {
		return false
	}
	return r.settings.Load().paused[key]
}

// changes is closed by the next change of a pause or a schedule; nil, which never fires, for a nil
// recorder.
func (r *recorder) changes() <-chan struct{} {
	if r == nil {
		return nil
	}
	return r.settings.Load().replaced
}

// setPaused applies a pause on this replica at once, without waiting for the next refresh.
func (r *recorder) setPaused(key Key, paused bool) {
	if r == nil {
		return
	}
	r.settingsMu.Lock()
	defer r.settingsMu.Unlock()
	current := r.settings.Load()
	next := make(map[Key]bool, len(current.paused)+1)
	maps.Copy(next, current.paused)
	if paused {
		next[key] = true
	} else {
		delete(next, key)
	}
	r.replaceSettingsLocked(newSettings(next, current.schedules))
}

// setSchedule applies a schedule override on this replica at once; nil returns the job to its
// default.
func (r *recorder) setSchedule(key Key, s Schedule) {
	if r == nil {
		return
	}
	r.settingsMu.Lock()
	defer r.settingsMu.Unlock()
	current := r.settings.Load()
	next := make(map[Key]Schedule, len(current.schedules)+1)
	maps.Copy(next, current.schedules)
	if s != nil {
		next[key] = s
	} else {
		delete(next, key)
	}
	r.replaceSettingsLocked(newSettings(current.paused, next))
}

func (r *recorder) replaceSettingsLocked(next *settings) {
	close(r.settings.Swap(next).replaced)
}

// refreshSettings keeps the last known pauses and schedules when the read fails: an unreachable
// database must not resume every paused job.
func (r *recorder) refreshSettings(ctx context.Context) error {
	if r == nil {
		return nil
	}
	seen := r.settings.Load()
	stored, err := r.store.Settings(ctx)
	if err != nil {
		return err
	}

	r.settingsMu.Lock()
	current := r.settings.Load()
	// A setPaused or setSchedule that landed during the read is newer than this snapshot; the next
	// refresh picks the whole set up again.
	unchanged := maps.Equal(current.paused, stored.Paused) && maps.Equal(current.schedules, stored.Schedules)
	if current != seen || unchanged {
		r.settingsMu.Unlock()
		return nil
	}
	r.replaceSettingsLocked(newSettings(stored.Paused, stored.Schedules))
	r.settingsMu.Unlock()
	r.logPauseChanges(current.paused, stored.Paused)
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
