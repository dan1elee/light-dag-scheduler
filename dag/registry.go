package dag

import (
	"errors"
	"maps"
	"sync"
)

// ErrNilArtifactRegistry reports a missing registry in Build or Register.
var ErrNilArtifactRegistry = errors.New("nil artifact registry")

// ArtifactRegistry holds the artifact IDs allowed in a workflow. Its zero
// value is usable; registrations are safe for concurrent callers.
type ArtifactRegistry struct {
	mu  sync.RWMutex
	ids map[ArtifactID]struct{}
}

// NewArtifactRegistry creates an empty workflow-scoped registry.
func NewArtifactRegistry() *ArtifactRegistry { return &ArtifactRegistry{} }

// Register validates and records a name, returning its artifact ID.
// Registering the same name more than once returns the same ID.
func (r *ArtifactRegistry) Register(name string) (ArtifactID, error) {
	if r == nil {
		return "", ErrNilArtifactRegistry
	}
	id, err := NewArtifactID(name)
	if err != nil {
		return "", err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ids == nil {
		r.ids = make(map[ArtifactID]struct{})
	}
	r.ids[id] = struct{}{}
	return id, nil
}

// Contains reports whether id was registered.
func (r *ArtifactRegistry) Contains(id ArtifactID) bool {
	if r == nil {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, ok := r.ids[id]
	return ok
}

func (r *ArtifactRegistry) snapshot() map[ArtifactID]struct{} {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return maps.Clone(r.ids)
}
