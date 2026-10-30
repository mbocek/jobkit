package jobs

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
	if isFailing(def.Kind, status, lastRun) {
		return HealthFailing
	}
	return HealthOK
}

func isFailing(kind Kind, status *Status, lastRun *Run) bool {
	if kind == KindRun {
		return lastRun != nil && lastRun.Status == RunFailed
	}
	if status.LastErrorAt == nil {
		return false
	}
	return status.LastOKAt == nil || status.LastErrorAt.After(*status.LastOKAt)
}
