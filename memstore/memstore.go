// Package memstore is a jobkit.Store that keeps everything in memory, for tests and for programs
// that need no durability.
package memstore

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/mbocek/jobkit"
)

type Store struct {
	mu        sync.Mutex
	statuses  map[jobkit.Key]jobkit.Status
	runs      map[jobkit.Key][]jobkit.Run // oldest first
	nextID    int64
	pauses    map[jobkit.Key]jobkit.Pause
	schedules map[jobkit.Key]jobkit.Override
}

func New() *Store {
	return &Store{
		statuses:  map[jobkit.Key]jobkit.Status{},
		runs:      map[jobkit.Key][]jobkit.Run{},
		pauses:    map[jobkit.Key]jobkit.Pause{},
		schedules: map[jobkit.Key]jobkit.Override{},
	}
}

func (s *Store) WriteBeat(_ context.Context, b jobkit.Beat) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writeStatusLocked(b)
	return nil
}

func (s *Store) WriteRun(_ context.Context, run jobkit.Run, retention time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextID++
	var items *int
	if run.Items != nil {
		count := *run.Items
		items = &count
	}
	s.runs[run.Job] = append(s.runs[run.Job], jobkit.Run{
		ID:         s.nextID,
		Job:        run.Job,
		StartedAt:  run.StartedAt,
		FinishedAt: run.FinishedAt,
		Status:     run.Status,
		Items:      items,
		Error:      run.Error,
		Host:       run.Host,
	})
	s.writeStatusLocked(jobkit.Beat{
		Job:    run.Job,
		At:     run.FinishedAt,
		Host:   run.Host,
		Failed: run.Status == jobkit.RunFailed,
		Error:  run.Error,
	})
	cutoff := run.FinishedAt.Add(-retention)
	s.runs[run.Job] = slices.DeleteFunc(s.runs[run.Job], func(r jobkit.Run) bool {
		return r.StartedAt.Before(cutoff)
	})
	if len(s.runs[run.Job]) == 0 {
		delete(s.runs, run.Job)
	}
	return nil
}

func (s *Store) writeStatusLocked(b jobkit.Beat) {
	status, ok := s.statuses[b.Job]
	if !ok {
		status = jobkit.Status{Job: b.Job}
	}
	at := b.At
	status.LastBeatAt = at
	status.LastHost = b.Host
	if b.Failed {
		status.LastErrorAt = &at
		status.LastError = b.Error
	} else {
		status.LastOKAt = &at
	}
	s.statuses[b.Job] = status
}

func (s *Store) LastRunAt(_ context.Context, key jobkit.Key) (time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var latest time.Time
	for _, r := range s.runs[key] {
		if r.Status != jobkit.RunInterrupted && r.StartedAt.After(latest) {
			latest = r.StartedAt
		}
	}
	return latest, nil
}

func (s *Store) Snapshot(_ context.Context, runsPerJob int) (jobkit.Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	snapshot := jobkit.Snapshot{
		Statuses:  maps.Clone(s.statuses),
		Runs:      make(map[jobkit.Key][]jobkit.Run, len(s.runs)),
		Leases:    map[jobkit.Key]jobkit.Lease{},
		Pauses:    maps.Clone(s.pauses),
		Overrides: maps.Clone(s.schedules),
	}
	for key, runs := range s.runs {
		newestFirst := slices.Clone(runs)
		slices.SortFunc(newestFirst, func(a, b jobkit.Run) int {
			if byStart := b.StartedAt.Compare(a.StartedAt); byStart != 0 {
				return byStart
			}
			return cmp.Compare(b.ID, a.ID)
		})
		if len(newestFirst) > runsPerJob {
			newestFirst = newestFirst[:max(runsPerJob, 0)]
		}
		if len(newestFirst) > 0 {
			snapshot.Runs[key] = newestFirst
		}
	}
	return snapshot, nil
}

func (s *Store) SetPause(_ context.Context, key jobkit.Key, p *jobkit.Pause) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, wasPaused := s.pauses[key]
	if p == nil {
		delete(s.pauses, key)
		return wasPaused, nil
	}
	s.pauses[key] = jobkit.Pause{Reason: p.Reason, PausedBy: p.PausedBy, PausedAt: time.Now()}
	return !wasPaused, nil
}

func (s *Store) Settings(_ context.Context) (jobkit.Settings, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	paused := make(map[jobkit.Key]bool, len(s.pauses))
	for key := range s.pauses {
		paused[key] = true
	}
	schedules := make(map[jobkit.Key]jobkit.ScheduleChange, len(s.schedules))
	for key, o := range s.schedules {
		schedules[key] = o.Change
	}
	return jobkit.Settings{Paused: paused, Schedules: schedules}, nil
}

func (s *Store) SetSchedule(_ context.Context, key jobkit.Key, o *jobkit.Override) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, wasOverridden := s.schedules[key]
	if o == nil {
		delete(s.schedules, key)
		return wasOverridden, nil
	}
	s.schedules[key] = jobkit.Override{Change: o.Change, ChangedBy: o.ChangedBy, ChangedAt: time.Now()}
	return !wasOverridden, nil
}
