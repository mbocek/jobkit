package jobkit

import (
	"context"
	"time"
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
// it was stored. by names who made the change, in the application's own terms; empty records nobody.
func (s *Scheduler) Pause(ctx context.Context, key Key, reason, by string) (string, error) {
	if _, ok := s.reg.definitionOf(key); !ok {
		return "", ErrUnknownJob
	}
	reason, err := normalizePauseReason(reason)
	if err != nil {
		return "", err
	}
	if err := validateActor(by); err != nil {
		return "", err
	}
	if _, err := s.store.SetPause(ctx, key, &Pause{Reason: reason, PausedBy: by}); err != nil {
		return "", err
	}
	s.settings.setPaused(key, true)
	return reason, nil
}

// Resume reports whether the job was paused at all.
func (s *Scheduler) Resume(ctx context.Context, key Key) (bool, error) {
	if _, ok := s.reg.definitionOf(key); !ok {
		return false, ErrUnknownJob
	}
	wasPaused, err := s.store.SetPause(ctx, key, nil)
	if err != nil {
		return false, err
	}
	s.settings.setPaused(key, false)
	return wasPaused, nil
}

// SetSchedule returns the override in force: the job's own schedule type, calendar times in the
// zone of its default.
func (s *Scheduler) SetSchedule(ctx context.Context, key Key, in ScheduleChange, by string) (Schedule, error) {
	def, ok := s.reg.definitionOf(key)
	if !ok {
		return nil, ErrUnknownJob
	}
	sched, err := validateSchedule(def, in)
	if err != nil {
		return nil, err
	}
	if err := validateActor(by); err != nil {
		return nil, err
	}
	if _, err := s.store.SetSchedule(ctx, key, &Override{Change: in, ChangedBy: by}); err != nil {
		return nil, err
	}
	s.settings.setSchedule(key, in)
	return sched, nil
}

// ResetSchedule reports whether the job had an override to remove.
func (s *Scheduler) ResetSchedule(ctx context.Context, key Key) (bool, error) {
	if _, ok := s.reg.definitionOf(key); !ok {
		return false, ErrUnknownJob
	}
	removed, err := s.store.SetSchedule(ctx, key, nil)
	if err != nil {
		return false, err
	}
	s.settings.resetSchedule(key)
	return removed, nil
}

// Overview lists every job of the catalog in its order, started or not.
func (s *Scheduler) Overview(ctx context.Context, runsPerJob int) ([]JobView, error) {
	snapshot, err := s.store.Snapshot(ctx, runsPerJob)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	registered := s.reg.jobs()
	views := make([]JobView, 0, len(registered))
	for _, job := range registered {
		views = append(views, viewOf(job, snapshot, now))
	}
	return views, nil
}

func viewOf(job registeredJob, snapshot Snapshot, now time.Time) JobView {
	def := job.Definition
	view := JobView{
		Definition: def,
		Started:    job.Started,
		Schedule:   def.Schedule,
		MaxSilence: def.MaxSilence,
		Runs:       snapshot.Runs[def.Key],
	}
	if o, ok := snapshot.Overrides[def.Key]; ok {
		if override, ok := overrideOf(def, o.Change); ok {
			view.Schedule = override
			view.ScheduleOverridden = true
			view.MaxSilence = maxSilenceFor(def, override)
		}
	}
	if status, ok := snapshot.Statuses[def.Key]; ok {
		view.Status = &status
	}
	if lease, ok := snapshot.Leases[def.Key]; ok {
		view.Lease = &lease
	}
	if pause, ok := snapshot.Pauses[def.Key]; ok {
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
