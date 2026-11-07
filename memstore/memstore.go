// Package memstore is a jobs.Store that keeps everything in memory, for tests and for programs
// that need no durability.
package memstore

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/edumeal/edumeal-api/pkg/jobs"
)

type Store struct {
	mu        sync.Mutex
	statuses  map[jobs.Key]jobs.Status
	runs      map[jobs.Key][]jobs.Run // oldest first
	nextID    int64
	pauses    map[jobs.Key]jobs.Pause
	schedules map[jobs.Key]jobs.Override
}

func New() *Store {
	return &Store{
		statuses:  map[jobs.Key]jobs.Status{},
		runs:      map[jobs.Key][]jobs.Run{},
		pauses:    map[jobs.Key]jobs.Pause{},
		schedules: map[jobs.Key]jobs.Override{},
	}
}

func (s *Store) WriteBeat(_ context.Context, b jobs.Beat) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writeStatusLocked(b)
	return nil
}

func (s *Store) WriteRun(_ context.Context, run jobs.Run, retention time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextID++
	var items *int
	if run.Items != nil {
		count := *run.Items
		items = &count
	}
	s.runs[run.Job] = append(s.runs[run.Job], jobs.Run{
		ID:         s.nextID,
		Job:        run.Job,
		StartedAt:  run.StartedAt,
		FinishedAt: run.FinishedAt,
		Status:     run.Status,
		Items:      items,
		Error:      run.Error,
		Host:       run.Host,
	})
	s.writeStatusLocked(jobs.Beat{
		Job:    run.Job,
		At:     run.FinishedAt,
		Host:   run.Host,
		Failed: run.Status == jobs.RunFailed,
		Error:  run.Error,
	})
	cutoff := run.FinishedAt.Add(-retention)
	s.runs[run.Job] = slices.DeleteFunc(s.runs[run.Job], func(r jobs.Run) bool {
		return r.StartedAt.Before(cutoff)
	})
	if len(s.runs[run.Job]) == 0 {
		delete(s.runs, run.Job)
	}
	return nil
}

func (s *Store) writeStatusLocked(b jobs.Beat) {
	status, ok := s.statuses[b.Job]
	if !ok {
		status = jobs.Status{Job: b.Job}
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

func (s *Store) LastRunAt(_ context.Context, key jobs.Key) (time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var latest time.Time
	for _, r := range s.runs[key] {
		if r.Status != jobs.RunInterrupted && r.StartedAt.After(latest) {
			latest = r.StartedAt
		}
	}
	return latest, nil
}

func (s *Store) Snapshot(_ context.Context, runsPerJob int) (jobs.Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	snapshot := jobs.Snapshot{
		Statuses:  maps.Clone(s.statuses),
		Runs:      make(map[jobs.Key][]jobs.Run, len(s.runs)),
		Leases:    map[jobs.Key]jobs.Lease{},
		Pauses:    maps.Clone(s.pauses),
		Overrides: maps.Clone(s.schedules),
	}
	for key, runs := range s.runs {
		newestFirst := slices.Clone(runs)
		slices.SortFunc(newestFirst, func(a, b jobs.Run) int {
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

func (s *Store) SetPause(_ context.Context, key jobs.Key, p *jobs.Pause) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, wasPaused := s.pauses[key]
	if p == nil {
		delete(s.pauses, key)
		return wasPaused, nil
	}
	s.pauses[key] = jobs.Pause{Reason: p.Reason, PausedBy: p.PausedBy, PausedAt: time.Now()}
	return !wasPaused, nil
}

func (s *Store) Settings(_ context.Context) (jobs.Settings, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	paused := make(map[jobs.Key]bool, len(s.pauses))
	for key := range s.pauses {
		paused[key] = true
	}
	schedules := make(map[jobs.Key]jobs.ScheduleChange, len(s.schedules))
	for key, o := range s.schedules {
		schedules[key] = o.Change
	}
	return jobs.Settings{Paused: paused, Schedules: schedules}, nil
}

func (s *Store) SetSchedule(_ context.Context, key jobs.Key, o *jobs.Override) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, wasOverridden := s.schedules[key]
	if o == nil {
		delete(s.schedules, key)
		return wasOverridden, nil
	}
	s.schedules[key] = jobs.Override{Change: o.Change, ChangedBy: o.ChangedBy, ChangedAt: time.Now()}
	return !wasOverridden, nil
}
