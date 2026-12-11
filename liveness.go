package jobkit

import "time"

// Liveness is what an alert needs to tell a job this process runs from a dead one, read from
// memory, without the store.
type Liveness struct {
	Key           Key
	LeaderElected bool
	// LastSeenAt is the job's last heartbeat or finished run in this process, or when Run started
	// until it gives one: a job that never beats goes stale too.
	LastSeenAt time.Time
	MaxSilence time.Duration // stretched by an interval override, as on the overview
	Paused     bool
}

// Liveness lists the jobs registered in this process, none before Run. A leader-elected job beats
// only on the replica leading it, so only the freshest LastSeenAt across replicas says it is alive.
func (s *Scheduler) Liveness() []Liveness {
	startedAt := s.started.Load()
	if startedAt == nil {
		return nil
	}
	started := *startedAt
	out := make([]Liveness, 0, len(s.jobs))
	for _, sj := range s.jobs {
		def := sj.def
		last, ok := s.rec.lastSeenOf(def.Key)
		if !ok {
			last = started
		}
		out = append(out, Liveness{
			Key:           def.Key,
			LeaderElected: def.LeaderElected,
			LastSeenAt:    last,
			MaxSilence:    maxSilenceFor(def, s.settings.scheduleFor(def)),
			Paused:        s.settings.paused(def.Key),
		})
	}
	return out
}
