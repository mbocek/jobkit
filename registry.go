package jobkit

import (
	"slices"
	"sync"
)

type registry struct {
	defs  []Definition
	byKey map[Key]Definition

	mu      sync.Mutex
	started map[Key]Definition
}

type registeredJob struct {
	Definition Definition
	Started    bool
}

func newRegistry(defs []Definition) *registry {
	r := &registry{
		defs:    slices.Clone(defs),
		byKey:   make(map[Key]Definition, len(defs)),
		started: map[Key]Definition{},
	}
	for _, def := range r.defs {
		r.byKey[def.Key] = def
	}
	return r
}

// markStarted takes def with what its runner told Register.
func (r *registry) markStarted(def Definition) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.started[def.Key] = def
}

func (r *registry) jobs() []registeredJob {
	r.mu.Lock()
	defer r.mu.Unlock()
	listed := make([]registeredJob, 0, len(r.defs))
	for _, def := range r.defs {
		if started, ok := r.started[def.Key]; ok {
			listed = append(listed, registeredJob{Definition: started, Started: true})
			continue
		}
		listed = append(listed, registeredJob{Definition: def})
	}
	return listed
}

func (r *registry) definitionOf(key Key) (Definition, bool) {
	def, ok := r.byKey[key]
	return def, ok
}
