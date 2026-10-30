package jobs

import (
	"fmt"
	"slices"
	"sync"
	"time"
)

type Registry struct {
	defs  []Definition
	byKey map[Key]Definition

	mu      sync.Mutex
	started map[Key]Definition
}

type RegisteredJob struct {
	Definition Definition
	Started    bool
}

func NewRegistry(defs []Definition) *Registry {
	r := &Registry{
		defs:    slices.Clone(defs),
		byKey:   make(map[Key]Definition, len(defs)),
		started: map[Key]Definition{},
	}
	for _, def := range r.defs {
		r.byKey[def.Key] = def
	}
	return r
}

func (r *Registry) MarkStarted(key Key) {
	r.mark(key, nil, 0)
}

func (r *Registry) MarkStartedWith(key Key, s Schedule, maxSilence time.Duration) {
	r.mark(key, &s, maxSilence)
}

func (r *Registry) mark(key Key, schedule *Schedule, maxSilence time.Duration) {
	def, ok := r.byKey[key]
	if !ok {
		panic(fmt.Sprintf("jobs: %q is not in the catalog", key))
	}
	if schedule != nil {
		def.Schedule = *schedule
		def.MaxSilence = maxSilence
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.started[key] = def
}

func (r *Registry) Jobs() []RegisteredJob {
	r.mu.Lock()
	defer r.mu.Unlock()
	listed := make([]RegisteredJob, 0, len(r.defs))
	for _, def := range r.defs {
		if started, ok := r.started[def.Key]; ok {
			listed = append(listed, RegisteredJob{Definition: started, Started: true})
			continue
		}
		listed = append(listed, RegisteredJob{Definition: def})
	}
	return listed
}

func (r *Registry) Known(key Key) bool {
	_, ok := r.byKey[key]
	return ok
}

func (r *Registry) DefinitionOf(key Key) (Definition, bool) {
	def, ok := r.byKey[key]
	return def, ok
}
