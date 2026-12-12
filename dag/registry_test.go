package dag

import (
	"errors"
	"fmt"
	"sync"
	"testing"
)

func TestArtifactRegistry(t *testing.T) {
	registry := NewArtifactRegistry()
	id, err := registry.Register("输入")
	if err != nil || id != "输入" || !registry.Contains(id) {
		t.Fatalf("Register() = (%q, %v), Contains = %v", id, err, registry.Contains(id))
	}
	again, err := registry.Register("输入")
	if err != nil || again != id {
		t.Errorf("duplicate Register() = (%q, %v), want %q", again, err, id)
	}
	for _, invalid := range []string{"", string([]byte{0xff})} {
		if _, err := registry.Register(invalid); !errors.Is(err, ErrInvalidArtifactID) {
			t.Errorf("Register(%q) error = %v, want invalid artifact ID", invalid, err)
		}
	}
	if registry.Contains("") || registry.Contains("missing") {
		t.Error("unregistered IDs should not be contained")
	}
	var zero ArtifactRegistry
	if _, err := zero.Register("zero"); err != nil || !zero.Contains("zero") {
		t.Errorf("zero-value registry: %v", err)
	}
	var nilRegistry *ArtifactRegistry
	if _, err := nilRegistry.Register("x"); !errors.Is(err, ErrNilArtifactRegistry) ||
		nilRegistry.Contains("x") {
		t.Errorf("nil registry: %v", err)
	}
}

func TestArtifactRegistryConcurrentRegistration(t *testing.T) {
	registry := NewArtifactRegistry()
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id, err := registry.Register(fmt.Sprintf("artifact-%d", i))
			if err != nil || !registry.Contains(id) {
				t.Errorf("Register(%d) = (%q, %v)", i, id, err)
			}
		}()
	}
	wg.Wait()
	for i := range 32 {
		if !registry.Contains(ArtifactID(fmt.Sprintf("artifact-%d", i))) {
			t.Errorf("artifact-%d was not registered", i)
		}
	}
}

func TestBuildRejectsUnregisteredArtifacts(t *testing.T) {
	registry := NewArtifactRegistry()
	seed, err := registry.Register("seed")
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name     string
		units    []Unit
		artifact ArtifactID
	}{
		{"input", []Unit{{ID: "a", Inputs: []ArtifactID{"missing"}}}, "missing"},
		{"output", []Unit{{ID: "a", Outputs: []ArtifactID{"missing"}}}, "missing"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			g, err := Build(registry, tt.units, Options{})
			if g != nil || !errors.Is(err, ErrUnregisteredArtifact) {
				t.Fatalf("Build() = (%v, %v), want unregistered artifact", g, err)
			}
			var detail *BuildError
			if !errors.As(err, &detail) || detail.UnitID != "a" || detail.Artifact != tt.artifact {
				t.Errorf("BuildError = %v, want unit a and artifact %q", detail, tt.artifact)
			}
		})
	}
	// A registered input may still be external; the two validations are distinct.
	g, err := Build(registry, []Unit{{ID: "a", Inputs: []ArtifactID{seed}}}, Options{})
	if err != nil || !g.IsBuilt() {
		t.Fatalf("registered external input: (%v, %v)", g, err)
	}
	_, err = Build(registry, []Unit{{ID: "a", Inputs: []ArtifactID{seed}}},
		Options{RejectExternalInputs: true})
	if !errors.Is(err, ErrExternalInput) {
		t.Errorf("strict mode error = %v, want external input", err)
	}
}

func TestBuildRequiresRegistryAndSnapshotsIt(t *testing.T) {
	if g, err := Build(nil, nil, Options{}); g != nil || !errors.Is(err, ErrNilArtifactRegistry) {
		t.Errorf("Build(nil) = (%v, %v)", g, err)
	}
	registry := NewArtifactRegistry()
	id, err := registry.Register("x")
	if err != nil {
		t.Fatal(err)
	}
	g, err := Build(registry, []Unit{{ID: "a", Outputs: []ArtifactID{id}}}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := registry.Register("later"); err != nil {
		t.Fatal(err)
	}
	if len(g.TerminalOutputs()) != 1 || g.TerminalOutputs()[0] != id {
		t.Errorf("graph changed after registration: %v", g.TerminalOutputs())
	}
	other := NewArtifactRegistry()
	if _, err := Build(other, []Unit{{ID: "a", Outputs: []ArtifactID{id}}}, Options{}); !errors.Is(err, ErrUnregisteredArtifact) {
		t.Errorf("other registry unexpectedly accepted %q: %v", id, err)
	}
}

func TestBuildRegistrationErrorPriority(t *testing.T) {
	registry := NewArtifactRegistry()
	if _, err := registry.Register("x"); err != nil {
		t.Fatal(err)
	}
	_, err := Build(registry, []Unit{
		{ID: "a", Inputs: []ArtifactID{""}},
		{ID: "b", Outputs: []ArtifactID{"unregistered"}},
	}, Options{})
	if !errors.Is(err, ErrInvalidUnit) {
		t.Errorf("declaration error should precede registration error: %v", err)
	}
	_, err = Build(registry, []Unit{
		{ID: "a", Inputs: []ArtifactID{"unregistered"}, Outputs: []ArtifactID{"x"}},
		{ID: "b", Outputs: []ArtifactID{"x"}},
	}, Options{RejectExternalInputs: true})
	if !errors.Is(err, ErrUnregisteredArtifact) {
		t.Errorf("registration error should precede duplicate output and external input: %v", err)
	}
}
