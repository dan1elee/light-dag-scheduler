package scheduler_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/dan1elee/light-dag-scheduler/dag"
	"github.com/dan1elee/light-dag-scheduler/scheduler"
)

type customStore struct {
	mu      sync.Mutex
	entries map[string]customEntry
	reads   int
	writes  int
	ttl     time.Duration
}

type customEntry struct {
	values  scheduler.ArtifactValues
	expires time.Time
}

var _ scheduler.CacheStore = (*customStore)(nil)

func (s *customStore) Get(_ context.Context, key string) (scheduler.ArtifactValues, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads++
	entry, ok := s.entries[key]
	if !ok || !time.Now().Before(entry.expires) {
		return nil, false
	}
	return entry.values, true
}

func (s *customStore) Set(_ context.Context, key string, values scheduler.ArtifactValues, ttl time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries == nil {
		s.entries = make(map[string]customEntry)
	}
	s.entries[key] = customEntry{values: values, expires: time.Now().Add(ttl)}
	s.ttl = ttl
	s.writes++
}

type customDoer struct{ calls *int }

func (d customDoer) Do(_ context.Context, in scheduler.ArtifactValues) (scheduler.ArtifactValues, error) {
	(*d.calls)++
	return scheduler.ArtifactValues{"out": in["in"]}, nil
}

func TestExternalCacheStore(t *testing.T) {
	registry := dag.NewArtifactRegistry()
	for _, name := range []string{"in", "out"} {
		if _, err := registry.Register(name); err != nil {
			t.Fatal(err)
		}
	}
	graph, err := dag.Build(registry, []dag.Unit{{
		ID: "unit", Inputs: []dag.ArtifactID{"in"}, Outputs: []dag.ArtifactID{"out"},
	}}, dag.Options{})
	if err != nil {
		t.Fatal(err)
	}
	store := &customStore{}
	var calls int
	opts := scheduler.RunOptions{Cache: &scheduler.CacheOptions{
		Enabled: true, Store: store, Units: []string{"unit"},
	}}
	run := func() *scheduler.RunResult {
		t.Helper()
		result, err := scheduler.Run(context.Background(), graph,
			map[string]scheduler.UnitDoer{"unit": customDoer{calls: &calls}},
			scheduler.ArtifactValues{"in": 7}, opts)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	first := run()
	first.Artifacts["out"] = -1
	second := run()
	if second.Artifacts["out"] != 7 || calls != 1 || store.reads != 2 ||
		store.writes != 1 || store.ttl != 5*time.Minute {
		t.Fatalf("custom store: result=%v calls=%d reads=%d writes=%d ttl=%s",
			second.Artifacts, calls, store.reads, store.writes, store.ttl)
	}
	// A custom backend may return a corrupt entry. Ignore it rather than
	// exposing undeclared outputs or unlocking dependents with missing data.
	for key, entry := range store.entries {
		entry.values = scheduler.ArtifactValues{"wrong": 1}
		store.entries[key] = entry
	}
	third := run()
	if third.Artifacts["out"] != 7 || calls != 2 || store.writes != 2 {
		t.Fatalf("invalid entry: result=%v calls=%d writes=%d", third.Artifacts, calls, store.writes)
	}
}
