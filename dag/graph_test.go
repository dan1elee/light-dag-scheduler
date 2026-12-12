package dag

import (
	"errors"
	"reflect"
	"slices"
	"testing"
)

func TestBuildDiamond(t *testing.T) {
	units := []Unit{
		{ID: "join", Inputs: []ArtifactID{"right", "left"}, Outputs: []ArtifactID{"done"}},
		{ID: "right", Inputs: []ArtifactID{"b"}, Outputs: []ArtifactID{"right"}},
		{ID: "source", Inputs: []ArtifactID{"seed"}, Outputs: []ArtifactID{"b", "a"}},
		{ID: "left", Inputs: []ArtifactID{"a"}, Outputs: []ArtifactID{"left"}},
	}
	g := mustBuild(t, units, Options{})
	wantLayers := [][]string{{"source"}, {"left", "right"}, {"join"}}
	if got := g.Layers(); !reflect.DeepEqual(got, wantLayers) {
		t.Errorf("Layers() = %v, want %v", got, wantLayers)
	}
	wantEdges := []Edge{
		{From: "left", To: "join", Outputs: []ArtifactID{"left"}},
		{From: "right", To: "join", Outputs: []ArtifactID{"right"}},
		{From: "source", To: "left", Outputs: []ArtifactID{"a"}},
		{From: "source", To: "right", Outputs: []ArtifactID{"b"}},
	}
	if got := g.Edges(); !reflect.DeepEqual(got, wantEdges) {
		t.Errorf("Edges() = %#v, want %#v", got, wantEdges)
	}
	if got := g.ExternalInputs(); !reflect.DeepEqual(got, []ArtifactID{"seed"}) {
		t.Errorf("ExternalInputs() = %v, want [seed]", got)
	}
	if got := g.TerminalOutputs(); !reflect.DeepEqual(got, []ArtifactID{"done"}) {
		t.Errorf("TerminalOutputs() = %v, want [done]", got)
	}
	if got, ok := g.Predecessors("join"); !ok || !reflect.DeepEqual(got, []string{"left", "right"}) {
		t.Errorf("Predecessors(join) = %v, %v", got, ok)
	}
	if got, ok := g.Successors("source"); !ok || !reflect.DeepEqual(got, []string{"left", "right"}) {
		t.Errorf("Successors(source) = %v, %v", got, ok)
	}
	if _, ok := g.Predecessors("missing"); ok {
		t.Error("Predecessors(missing) should report an unknown unit")
	}
	if _, ok := g.Successors("missing"); ok {
		t.Error("Successors(missing) should report an unknown unit")
	}
	if _, ok := g.Unit("missing"); ok {
		t.Error("Unit(missing) should report an unknown unit")
	}
}

func TestMultipleArtifactsOnOneEdge(t *testing.T) {
	g := mustBuild(t, []Unit{
		{ID: "producer", Outputs: []ArtifactID{"b", "a", "unused"}},
		{ID: "consumer", Inputs: []ArtifactID{"b", "a"}, Outputs: []ArtifactID{"result"}},
	}, Options{})
	want := []Edge{{From: "producer", To: "consumer", Outputs: []ArtifactID{"a", "b"}}}
	if got := g.Edges(); !reflect.DeepEqual(got, want) {
		t.Errorf("Edges() = %#v, want %#v", got, want)
	}
	if got := g.TerminalOutputs(); !reflect.DeepEqual(got, []ArtifactID{"result", "unused"}) {
		t.Errorf("TerminalOutputs() = %v", got)
	}
}

func TestDirectEdgesAreNotReduced(t *testing.T) {
	g := mustBuild(t, []Unit{
		{ID: "a", Outputs: []ArtifactID{"x"}},
		{ID: "b", Inputs: []ArtifactID{"x"}, Outputs: []ArtifactID{"y"}},
		{ID: "c", Inputs: []ArtifactID{"x", "y"}},
	}, Options{})
	want := []Edge{
		{From: "a", To: "b", Outputs: []ArtifactID{"x"}},
		{From: "a", To: "c", Outputs: []ArtifactID{"x"}},
		{From: "b", To: "c", Outputs: []ArtifactID{"y"}},
	}
	if got := g.Edges(); !reflect.DeepEqual(got, want) {
		t.Errorf("Edges() = %#v, want %#v", got, want)
	}
	if got := g.Layers(); !reflect.DeepEqual(got, [][]string{{"a"}, {"b"}, {"c"}}) {
		t.Errorf("Layers() = %v", got)
	}
}

func TestExternalInputsAreDistinct(t *testing.T) {
	g := mustBuild(t, []Unit{
		{ID: "b", Inputs: []ArtifactID{"z", "x"}},
		{ID: "a", Inputs: []ArtifactID{"x"}},
	}, Options{})
	if got := g.ExternalInputs(); !reflect.DeepEqual(got, []ArtifactID{"x", "z"}) {
		t.Errorf("ExternalInputs() = %v", got)
	}
	if got := g.Layers(); !reflect.DeepEqual(got, [][]string{{"a", "b"}}) {
		t.Errorf("Layers() = %v", got)
	}
}

func TestEmptyGraphAndIsolatedUnit(t *testing.T) {
	empty := mustBuild(t, nil, Options{RejectExternalInputs: true})
	if !empty.IsBuilt() || (&Graph{}).IsBuilt() || (*Graph)(nil).IsBuilt() {
		t.Error("IsBuilt should distinguish Build's empty graph from a zero-value graph")
	}
	if len(empty.Units()) != 0 || len(empty.Edges()) != 0 || len(empty.Layers()) != 0 {
		t.Errorf("empty graph has unexpected content: %q", empty.Text())
	}
	g := mustBuild(t, []Unit{{ID: "alone"}}, Options{})
	if got := g.Layers(); !reflect.DeepEqual(got, [][]string{{"alone"}}) {
		t.Errorf("Layers() = %v", got)
	}
	if got, ok := g.Predecessors("alone"); !ok || len(got) != 0 {
		t.Errorf("Predecessors(alone) = %v, %v", got, ok)
	}
}

func TestBuildErrors(t *testing.T) {
	tests := []struct {
		name     string
		units    []Unit
		opts     Options
		kind     error
		unitID   string
		artifact ArtifactID
	}{
		{"empty ID", []Unit{{Outputs: []ArtifactID{"x"}}}, Options{}, ErrInvalidUnit, "", ""},
		{"duplicate ID", []Unit{{ID: "a"}, {ID: "a"}}, Options{}, ErrInvalidUnit, "a", ""},
		{"invalid ID encoding", []Unit{{ID: string([]byte{0xff})}}, Options{}, ErrInvalidUnit, string([]byte{0xff}), ""},
		{"empty input", []Unit{{ID: "a", Inputs: []ArtifactID{""}}}, Options{}, ErrInvalidUnit, "a", ""},
		{"empty output", []Unit{{ID: "a", Outputs: []ArtifactID{""}}}, Options{}, ErrInvalidUnit, "a", ""},
		{"invalid input encoding", []Unit{{ID: "a", Inputs: []ArtifactID{ArtifactID(string([]byte{0xff}))}}}, Options{}, ErrInvalidUnit, "a", ""},
		{"invalid output encoding", []Unit{{ID: "a", Outputs: []ArtifactID{ArtifactID(string([]byte{0xff}))}}}, Options{}, ErrInvalidUnit, "a", ""},
		{"duplicate input", []Unit{{ID: "a", Inputs: []ArtifactID{"x", "x"}}}, Options{}, ErrInvalidUnit, "a", "x"},
		{"duplicate output in unit", []Unit{{ID: "a", Outputs: []ArtifactID{"x", "x"}}}, Options{}, ErrInvalidUnit, "a", "x"},
		{"duplicate producer", []Unit{{ID: "b", Outputs: []ArtifactID{"x"}}, {ID: "a", Outputs: []ArtifactID{"x"}}}, Options{}, ErrDuplicateOutput, "b", "x"},
		{"external input", []Unit{{ID: "a", Inputs: []ArtifactID{"missing"}}}, Options{RejectExternalInputs: true}, ErrExternalInput, "a", "missing"},
		{"self cycle", []Unit{{ID: "a", Inputs: []ArtifactID{"x"}, Outputs: []ArtifactID{"x"}}}, Options{}, ErrCycle, "", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g, err := buildWithRegisteredIDs(tt.units, tt.opts)
			if g != nil || !errors.Is(err, tt.kind) {
				t.Fatalf("Build() = (%v, %v), want (nil, %v)", g, err, tt.kind)
			}
			var detail *BuildError
			if !errors.As(err, &detail) {
				t.Fatalf("error %T is not *BuildError", err)
			}
			if detail.UnitID != tt.unitID || detail.Artifact != tt.artifact {
				t.Errorf("error detail = %#v, want unit %q and artifact %q", detail, tt.unitID, tt.artifact)
			}
			if err.Error() == "" {
				t.Error("empty error message")
			}
		})
	}
}

func TestErrorPhasePriority(t *testing.T) {
	_, err := buildWithRegisteredIDs([]Unit{
		{ID: "a", Outputs: []ArtifactID{"x"}},
		{ID: "b", Outputs: []ArtifactID{"x"}, Inputs: []ArtifactID{""}},
	}, Options{RejectExternalInputs: true})
	if !errors.Is(err, ErrInvalidUnit) {
		t.Errorf("invalid declaration should precede duplicate output: %v", err)
	}

	_, err = buildWithRegisteredIDs([]Unit{
		{ID: "a", Outputs: []ArtifactID{"x"}, Inputs: []ArtifactID{"outside"}},
		{ID: "b", Outputs: []ArtifactID{"x"}},
	}, Options{RejectExternalInputs: true})
	if !errors.Is(err, ErrDuplicateOutput) {
		t.Errorf("duplicate output should precede external input: %v", err)
	}

	_, err = buildWithRegisteredIDs([]Unit{
		{ID: "a", Inputs: []ArtifactID{"x", "outside"}, Outputs: []ArtifactID{"x"}},
	}, Options{RejectExternalInputs: true})
	if !errors.Is(err, ErrExternalInput) {
		t.Errorf("external input should precede cycle: %v", err)
	}
}

func TestDuplicateIDErrorDoesNotDependOnDeclarationOrder(t *testing.T) {
	first := []Unit{{ID: "a", Inputs: []ArtifactID{""}}, {ID: "a"}}
	_, err1 := buildWithRegisteredIDs(first, Options{})
	slices.Reverse(first)
	_, err2 := buildWithRegisteredIDs(first, Options{})
	if err1 == nil || err2 == nil || err1.Error() != err2.Error() ||
		err1.Error() != `invalid unit declaration: unit "a": duplicate ID` {
		t.Errorf("duplicate ID errors differ: %v, %v", err1, err2)
	}
}

func TestCyclesAreClosedAndDeterministic(t *testing.T) {
	for _, units := range [][]Unit{
		{{ID: "b", Outputs: []ArtifactID{"y"}, Inputs: []ArtifactID{"x"}},
			{ID: "a", Outputs: []ArtifactID{"x"}, Inputs: []ArtifactID{"y"}}},
		{{ID: "a", Outputs: []ArtifactID{"x"}, Inputs: []ArtifactID{"y"}},
			{ID: "b", Outputs: []ArtifactID{"y"}, Inputs: []ArtifactID{"x"}}},
	} {
		g, err := buildWithRegisteredIDs(units, Options{})
		if g != nil || !errors.Is(err, ErrCycle) {
			t.Fatalf("Build() = (%v, %v), want cycle error", g, err)
		}
		var detail *BuildError
		if !errors.As(err, &detail) {
			t.Fatalf("error %T is not *BuildError", err)
		}
		if !reflect.DeepEqual(detail.Cycle, []string{"a", "b", "a"}) {
			t.Errorf("cycle = %v, want [a b a]", detail.Cycle)
		}
	}
	_, err := buildWithRegisteredIDs([]Unit{{ID: "self", Inputs: []ArtifactID{"x"}, Outputs: []ArtifactID{"x"}}}, Options{})
	var detail *BuildError
	if !errors.As(err, &detail) {
		t.Fatalf("error %T is not *BuildError", err)
	}
	if !reflect.DeepEqual(detail.Cycle, []string{"self", "self"}) {
		t.Errorf("self cycle = %v", detail.Cycle)
	}
}

func TestDeclarationOrderDoesNotChangeGraph(t *testing.T) {
	units := []Unit{
		{ID: "b", Inputs: []ArtifactID{"y", "x"}, Outputs: []ArtifactID{"z"}},
		{ID: "a", Inputs: []ArtifactID{"external"}, Outputs: []ArtifactID{"y", "x"}},
	}
	first := mustBuild(t, units, Options{})
	second := mustBuild(t, []Unit{
		{ID: "a", Outputs: []ArtifactID{"x", "y"}, Inputs: []ArtifactID{"external"}},
		{ID: "b", Outputs: []ArtifactID{"z"}, Inputs: []ArtifactID{"x", "y"}},
	}, Options{})
	if first.Text() != second.Text() || first.DOT() != second.DOT() || first.Mermaid() != second.Mermaid() {
		t.Errorf("reordering declarations changed output:\n%s\n%s", first.Text(), second.Text())
	}
}

func TestGraphIsIndependentOfCallerAndReturnedSlices(t *testing.T) {
	units := []Unit{
		{ID: "a", Inputs: []ArtifactID{"seed"}, Outputs: []ArtifactID{"x", "unused"}},
		{ID: "b", Inputs: []ArtifactID{"x"}, Outputs: []ArtifactID{"result"}},
	}
	g := mustBuild(t, units, Options{})
	want := g.Text()
	units[0].ID = "changed"
	units[0].Inputs[0] = "changed"
	units[0].Outputs[0] = "changed"
	g.Units()[0].Inputs[0] = "changed"
	unit, ok := g.Unit("a")
	if !ok {
		t.Fatal("Unit(a) not found")
	}
	unit.Outputs[0] = "changed"
	g.Edges()[0].Outputs[0] = "changed"
	g.Layers()[0][0] = "changed"
	predecessors, _ := g.Predecessors("b")
	predecessors[0] = "changed"
	successors, _ := g.Successors("a")
	successors[0] = "changed"
	g.ExternalInputs()[0] = "changed"
	g.TerminalOutputs()[0] = "changed"
	if got := g.Text(); got != want {
		t.Errorf("graph mutated through external slices:\ngot: %s\nwant: %s", got, want)
	}
	if !slices.Equal(g.ExternalInputs(), []ArtifactID{"seed"}) {
		t.Error("external inputs were modified")
	}
}

func mustBuild(t *testing.T, units []Unit, opts Options) *Graph {
	t.Helper()
	g, err := buildWithRegisteredIDs(units, opts)
	if err != nil {
		t.Fatalf("Build() error: %v", err)
	}
	return g
}

func buildWithRegisteredIDs(units []Unit, opts Options) (*Graph, error) {
	registry := NewArtifactRegistry()
	for _, unit := range units {
		for _, id := range append(slices.Clone(unit.Inputs), unit.Outputs...) {
			// Invalid names must still reach Build's declaration validation.
			_, _ = registry.Register(id.String())
		}
	}
	return Build(registry, units, opts)
}
