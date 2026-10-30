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

	"github.com/google/uuid"

	"edumeal-api/pkg/jobs"
)

type Store struct {
	mu        sync.Mutex
	defs      map[jobs.Key]jobs.Definition
	statuses  map[jobs.Key]jobs.Status
	runs      map[jobs.Key][]jobs.Run // oldest first
	nextID    int64
	pauses    map[jobs.Key]jobs.Pause
	schedules map[jobs.Key]jobs.Schedule
}

func New(defs []jobs.Definition) *Store {
	byKey := make(map[jobs.Key]jobs.Definition, len(defs))
	for _, def := range defs {
		byKey[def.Key] = def
	}
	return &Store{
		defs:      byKey,
		statuses:  map[jobs.Key]jobs.Status{},
		runs:      map[jobs.Key][]jobs.Run{},
		pauses:    map[jobs.Key]jobs.Pause{},
		schedules: map[jobs.Key]jobs.Schedule{},
	}
}

func (s *Store) WriteBeat(_ context.Context, b jobs.Beat) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writeStatusLocked(b)
	return nil
}

func (s *Store) WriteRun(_ context.Context, run jobs.RunRecord, retention time.Duration) error {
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

func (s *Store) Overview(_ context.Context, runsPerJob int) (jobs.Overview, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	overview := jobs.Overview{
		Statuses:  maps.Clone(s.statuses),
		Runs:      make(map[jobs.Key][]jobs.Run, len(s.runs)),
		Leases:    map[jobs.Key]jobs.Lease{},
		Pauses:    maps.Clone(s.pauses),
		Schedules: s.schedulesLocked(),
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
			overview.Runs[key] = newestFirst
		}
	}
	return overview, nil
}

func (s *Store) Pause(_ context.Context, key jobs.Key, reason string, by uuid.UUID) error {
	reason, err := jobs.NormalizePauseReason(reason)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pauses[key] = jobs.Pause{Reason: reason, PausedBy: by, PausedAt: time.Now()}
	return nil
}

func (s *Store) Resume(_ context.Context, key jobs.Key) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, existed := s.pauses[key]
	delete(s.pauses, key)
	return existed, nil
}

func (s *Store) PausedKeys(_ context.Context) (map[jobs.Key]bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	paused := make(map[jobs.Key]bool, len(s.pauses))
	for key := range s.pauses {
		paused[key] = true
	}
	return paused, nil
}

func (s *Store) SetSchedule(_ context.Context, key jobs.Key, schedule jobs.Schedule, _ uuid.UUID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.schedules[key] = schedule
	return nil
}

func (s *Store) ResetSchedule(_ context.Context, key jobs.Key) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, existed := s.schedules[key]
	delete(s.schedules, key)
	return existed, nil
}

func (s *Store) Schedules(_ context.Context) (map[jobs.Key]jobs.Schedule, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.schedulesLocked(), nil
}

// The definition decides how a schedule reads, so one stored under another type is no override.
func (s *Store) schedulesLocked() map[jobs.Key]jobs.Schedule {
	out := map[jobs.Key]jobs.Schedule{}
	for key, stored := range s.schedules {
		def, ok := s.defs[key]
		if !ok || stored.Type != def.Schedule.Type {
			continue
		}
		stored.Zone = def.Schedule.Zone
		out[key] = stored
	}
	return out
}
