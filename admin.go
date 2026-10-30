package jobs

import (
	"context"
	"time"

	"github.com/google/uuid"
)

type JobView struct {
	// Definition is the job as it started, its default Schedule and MaxSilence included.
	Definition         Definition
	Started            bool
	Schedule           Schedule
	ScheduleOverridden bool
	MaxSilence         time.Duration
	Status             *Status // nil until the job first records anything
	Runs               []Run   // newest first
	Lease              *Lease  // nil for a job without leader election or before its first term
	Pause              *Pause
	Health             Health
}

// Pause, Resume, SetSchedule and ResetSchedule store the change and apply it on this replica at
// once; the other replicas pick it up on their next settings refresh. Pause returns the reason as
// it was stored.
func (s *Scheduler) Pause(ctx context.Context, key Key, reason string, by uuid.UUID) (string, error) {
	if _, ok := s.reg.definitionOf(key); !ok {
		return "", ErrUnknownJob
	}
	reason, err := normalizePauseReason(reason)
	if err != nil {
		return "", err
	}
	if err := s.store.Pause(ctx, key, reason, by); err != nil {
		return "", err
	}
	s.rec.setPaused(key, true)
	return reason, nil
}

// Resume reports whether the job was paused at all.
func (s *Scheduler) Resume(ctx context.Context, key Key) (bool, error) {
	if _, ok := s.reg.definitionOf(key); !ok {
		return false, ErrUnknownJob
	}
	wasPaused, err := s.store.Resume(ctx, key)
	if err != nil {
		return false, err
	}
	s.rec.setPaused(key, false)
	return wasPaused, nil
}

// SetSchedule returns the override as it was stored: the job's own schedule type, calendar times in
// the zone of its default, every field outside that type zeroed.
func (s *Scheduler) SetSchedule(ctx context.Context, key Key, in Schedule, by uuid.UUID) (Schedule, error) {
	def, ok := s.reg.definitionOf(key)
	if !ok {
		return Schedule{}, ErrUnknownJob
	}
	sched, err := validateSchedule(def, in)
	if err != nil {
		return Schedule{}, err
	}
	if err := s.store.SetSchedule(ctx, key, sched, by); err != nil {
		return Schedule{}, err
	}
	s.rec.setSchedule(key, &sched)
	return sched, nil
}

// ResetSchedule reports whether the job had an override to remove.
func (s *Scheduler) ResetSchedule(ctx context.Context, key Key) (bool, error) {
	if _, ok := s.reg.definitionOf(key); !ok {
		return false, ErrUnknownJob
	}
	removed, err := s.store.ResetSchedule(ctx, key)
	if err != nil {
		return false, err
	}
	s.rec.setSchedule(key, nil)
	return removed, nil
}

// Overview lists every job of the catalog in its order, started or not.
func (s *Scheduler) Overview(ctx context.Context, runsPerJob int) ([]JobView, error) {
	overview, err := s.store.Overview(ctx, runsPerJob)
	if err != nil {
		return nil, err
	}
	now := s.rec.clockOrSystem().Now()
	registered := s.reg.jobs()
	views := make([]JobView, 0, len(registered))
	for _, job := range registered {
		views = append(views, viewOf(job, overview, now))
	}
	return views, nil
}

func viewOf(job registeredJob, overview Overview, now time.Time) JobView {
	def := job.Definition
	view := JobView{
		Definition: def,
		Started:    job.Started,
		Schedule:   def.Schedule,
		MaxSilence: def.MaxSilence,
		Runs:       overview.Runs[def.Key],
	}
	if override, ok := overview.Schedules[def.Key]; ok && override.Type == def.Schedule.Type {
		view.Schedule = override
		view.ScheduleOverridden = true
		view.MaxSilence = maxSilenceFor(def, override)
	}
	if status, ok := overview.Statuses[def.Key]; ok {
		view.Status = &status
	}
	if lease, ok := overview.Leases[def.Key]; ok {
		view.Lease = &lease
	}
	if pause, ok := overview.Pauses[def.Key]; ok {
		view.Pause = &pause
	}
	view.Health = healthOfView(view, now)
	return view
}

func healthOfView(view JobView, now time.Time) Health {
	if view.Started && view.Pause != nil {
		return HealthPaused
	}
	var lastRun *Run
	if len(view.Runs) > 0 {
		lastRun = &view.Runs[0]
	}
	effective := view.Definition
	effective.MaxSilence = view.MaxSilence
	return healthOf(effective, view.Started, view.Status, lastRun, now)
}
