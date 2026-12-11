package jobkit

import "time"

type Health string

const (
	HealthOK         Health = "ok"
	HealthFailing    Health = "failing"
	HealthStale      Health = "stale"
	HealthNever      Health = "never"
	HealthNotStarted Health = "not_started"
	HealthPaused     Health = "paused"
)

func healthOf(def Definition, started bool, status *Status, lastRun *Run, now time.Time) Health {
	if !started {
		return HealthNotStarted
	}
	if status == nil {
		return HealthNever
	}
	if now.Sub(status.LastBeatAt) > def.MaxSilence {
		return HealthStale
	}
	if isFailing(def, status, lastRun) {
		return HealthFailing
	}
	return HealthOK
}

func isFailing(def Definition, status *Status, lastRun *Run) bool {
	if def.Kind == KindRun {
		return lastRun != nil && (lastRun.Status == RunFailed || unfinishedOccurrence(def, lastRun))
	}
	if status.LastErrorAt == nil {
		return false
	}
	return status.LastOKAt == nil || status.LastErrorAt.After(*status.LastOKAt)
}

// unfinishedOccurrence is a calendar job's run cut short: unlike an interval job's, its work waits
// a whole day or month for the next occurrence, unless CatchUp reruns it first.
func unfinishedOccurrence(def Definition, run *Run) bool {
	_, calendar := def.Schedule.(Calendar)
	return calendar && run.Status == RunInterrupted
}
