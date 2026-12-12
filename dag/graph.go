// Package dag builds and renders unit dependency graphs from declared input
// and output artifacts. Execution is provided by the scheduler package.
package dag

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/dan1elee/light-dag-scheduler/internal/graphalg"
)

// Unit declares the artifacts consumed and produced by a step.
// The unit ID is a string; inputs and outputs are logical artifact IDs.
type Unit struct {
	ID      string
	Inputs  []ArtifactID
	Outputs []ArtifactID
}

// Options controls validation of inputs without a producer in the graph.
type Options struct {
	RejectExternalInputs bool
}

// Edge is a direct dependency from one unit to another. Outputs lists the
// artifacts produced by From and consumed by To.
type Edge struct {
	From    string
	To      string
	Outputs []ArtifactID
}

var (
	ErrInvalidUnit          = errors.New("invalid unit declaration")
	ErrUnregisteredArtifact = errors.New("unregistered artifact")
	ErrDuplicateOutput      = errors.New("duplicate output producer")
	ErrExternalInput        = errors.New("external input")
	ErrCycle                = errors.New("dependency cycle")
)

// BuildError describes a failed build. For a cycle, Cycle contains the closed
// path of unit IDs; for other errors, UnitID, OtherUnitID, Artifact, and Detail
// provide the relevant context. Use errors.Is to inspect Kind.
type BuildError struct {
	Kind        error
	UnitID      string
	OtherUnitID string
	Artifact    ArtifactID
	Detail      string
	Cycle       []string
}

func (e *BuildError) Error() string {
	switch e.Kind {
	case ErrInvalidUnit:
		return fmt.Sprintf("%s: unit %q: %s", e.Kind, e.UnitID, e.Detail)
	case ErrUnregisteredArtifact:
		return fmt.Sprintf("%s: unit %q uses artifact %q", e.Kind, e.UnitID, e.Artifact)
	case ErrDuplicateOutput:
		return fmt.Sprintf("%s: artifact %q produced by units %q and %q",
			e.Kind, e.Artifact, e.OtherUnitID, e.UnitID)
	case ErrExternalInput:
		return fmt.Sprintf("%s: unit %q requires artifact %q", e.Kind, e.UnitID, e.Artifact)
	case ErrCycle:
		return fmt.Sprintf("%s: %s", e.Kind, strings.Join(e.Cycle, " -> "))
	default:
		return "DAG build error"
	}
}

func (e *BuildError) Unwrap() error { return e.Kind }

// Graph is an immutable snapshot. Its methods return copies of mutable data.
type Graph struct {
	units           []Unit
	byID            map[string]int
	edges           []Edge
	predecessors    map[string][]string
	successors      map[string][]string
	layers          [][]string
	externalInputs  []ArtifactID
	terminalOutputs []ArtifactID
}

// Build validates registered artifacts and derives direct unit dependencies.
// It returns no graph on error. Later registrations do not affect this build.
func Build(registry *ArtifactRegistry, units []Unit, opts Options) (*Graph, error) {
	if registry == nil {
		return nil, ErrNilArtifactRegistry
	}
	registered := registry.snapshot()
	ordered := make([]Unit, len(units))
	for i, unit := range units {
		ordered[i] = cloneUnit(unit)
		slices.Sort(ordered[i].Inputs)
		slices.Sort(ordered[i].Outputs)
	}
	slices.SortFunc(ordered, func(a, b Unit) int { return strings.Compare(a.ID, b.ID) })

	byID := make(map[string]int, len(ordered))
	for i, unit := range ordered {
		if unit.ID == "" {
			return nil, &BuildError{Kind: ErrInvalidUnit, Detail: "empty ID"}
		}
		if !utf8.ValidString(unit.ID) {
			return nil, &BuildError{Kind: ErrInvalidUnit, UnitID: unit.ID, Detail: "invalid UTF-8 in ID"}
		}
		if i+1 < len(ordered) && ordered[i+1].ID == unit.ID {
			return nil, &BuildError{Kind: ErrInvalidUnit, UnitID: unit.ID, Detail: "duplicate ID"}
		}
		byID[unit.ID] = i
		for _, entries := range []struct {
			names []ArtifactID
			field string
		}{
			{unit.Inputs, "input"},
			{unit.Outputs, "output"},
		} {
			for j, name := range entries.names {
				if err := validateArtifactID(name); err != nil {
					return nil, &BuildError{
						Kind: ErrInvalidUnit, UnitID: unit.ID, Detail: entries.field + ": " + err.Error(),
					}
				}
				if j > 0 && name == entries.names[j-1] {
					return nil, &BuildError{
						Kind: ErrInvalidUnit, UnitID: unit.ID, Artifact: name,
						Detail: fmt.Sprintf("duplicate %s %q", entries.field, name),
					}
				}
			}
		}
	}

	for _, unit := range ordered {
		for _, ids := range [][]ArtifactID{unit.Inputs, unit.Outputs} {
			for _, id := range ids {
				if _, ok := registered[id]; !ok {
					return nil, &BuildError{
						Kind: ErrUnregisteredArtifact, UnitID: unit.ID, Artifact: id,
					}
				}
			}
		}
	}

	producers := make(map[ArtifactID]string)
	for _, unit := range ordered {
		for _, output := range unit.Outputs {
			if previous, exists := producers[output]; exists {
				return nil, &BuildError{
					Kind: ErrDuplicateOutput, UnitID: unit.ID,
					OtherUnitID: previous, Artifact: output,
				}
			}
			producers[output] = unit.ID
		}
	}

	type pair struct{ from, to string }
	edgeOutputs := make(map[pair][]ArtifactID)
	externals := make(map[ArtifactID]struct{})
	consumed := make(map[ArtifactID]struct{})
	for _, unit := range ordered {
		for _, input := range unit.Inputs {
			producer, exists := producers[input]
			if !exists {
				if opts.RejectExternalInputs {
					return nil, &BuildError{
						Kind: ErrExternalInput, UnitID: unit.ID, Artifact: input,
					}
				}
				externals[input] = struct{}{}
				continue
			}
			consumed[input] = struct{}{}
			key := pair{producer, unit.ID}
			edgeOutputs[key] = append(edgeOutputs[key], input)
		}
	}

	g := &Graph{
		units:        ordered,
		byID:         byID,
		predecessors: make(map[string][]string, len(ordered)),
		successors:   make(map[string][]string, len(ordered)),
	}
	for key, outputs := range edgeOutputs {
		slices.Sort(outputs)
		g.edges = append(g.edges, Edge{From: key.from, To: key.to, Outputs: outputs})
	}
	slices.SortFunc(g.edges, func(a, b Edge) int {
		if c := strings.Compare(a.From, b.From); c != 0 {
			return c
		}
		return strings.Compare(a.To, b.To)
	})
	for _, edge := range g.edges {
		g.predecessors[edge.To] = append(g.predecessors[edge.To], edge.From)
		g.successors[edge.From] = append(g.successors[edge.From], edge.To)
	}
	for _, unit := range ordered {
		slices.Sort(g.predecessors[unit.ID])
		slices.Sort(g.successors[unit.ID])
	}
	for input := range externals {
		g.externalInputs = append(g.externalInputs, input)
	}
	slices.Sort(g.externalInputs)
	for output := range producers {
		if _, used := consumed[output]; !used {
			g.terminalOutputs = append(g.terminalOutputs, output)
		}
	}
	slices.Sort(g.terminalOutputs)

	indegree := make(map[string]int, len(ordered))
	var ready []string
	for _, unit := range ordered {
		indegree[unit.ID] = len(g.predecessors[unit.ID])
		if indegree[unit.ID] == 0 {
			ready = append(ready, unit.ID)
		}
	}
	processed := 0
	for len(ready) > 0 {
		g.layers = append(g.layers, ready)
		processed += len(ready)
		var next []string
		for _, id := range ready {
			for _, successor := range g.successors[id] {
				indegree[successor]--
				if indegree[successor] == 0 {
					next = append(next, successor)
				}
			}
		}
		slices.Sort(next)
		ready = next
	}
	if processed != len(ordered) {
		ids := make([]string, len(ordered))
		for i, unit := range ordered {
			ids[i] = unit.ID
		}
		return nil, &BuildError{Kind: ErrCycle, Cycle: graphalg.FindCycle(ids, g.successors, indegree)}
	}
	return g, nil
}

func cloneUnit(unit Unit) Unit {
	unit.Inputs = slices.Clone(unit.Inputs)
	unit.Outputs = slices.Clone(unit.Outputs)
	return unit
}

// IsBuilt reports whether the graph was initialized by Build. A zero-value
// Graph cannot be run, though Build accepts an empty unit list.
func (g *Graph) IsBuilt() bool { return g != nil && g.byID != nil }

// Units returns all declarations sorted by ID.
func (g *Graph) Units() []Unit {
	result := make([]Unit, len(g.units))
	for i, unit := range g.units {
		result[i] = cloneUnit(unit)
	}
	return result
}

// Unit looks up a declaration by ID.
func (g *Graph) Unit(id string) (Unit, bool) {
	i, ok := g.byID[id]
	if !ok {
		return Unit{}, false
	}
	return cloneUnit(g.units[i]), true
}

// Edges returns direct dependencies, sorted by producer then consumer.
func (g *Graph) Edges() []Edge {
	result := make([]Edge, len(g.edges))
	for i, edge := range g.edges {
		edge.Outputs = slices.Clone(edge.Outputs)
		result[i] = edge
	}
	return result
}

// Predecessors returns the immediate producers of id, sorted by ID.
func (g *Graph) Predecessors(id string) ([]string, bool) {
	if _, ok := g.byID[id]; !ok {
		return nil, false
	}
	return slices.Clone(g.predecessors[id]), true
}

// Successors returns the immediate consumers of id, sorted by ID.
func (g *Graph) Successors(id string) ([]string, bool) {
	if _, ok := g.byID[id]; !ok {
		return nil, false
	}
	return slices.Clone(g.successors[id]), true
}

// Layers returns earliest-start layers. Units in one layer have no dependency
// on each other; this does not itself execute or schedule them.
func (g *Graph) Layers() [][]string {
	result := make([][]string, len(g.layers))
	for i, layer := range g.layers {
		result[i] = slices.Clone(layer)
	}
	return result
}

// ExternalInputs returns distinct inputs without a producer in the graph.
func (g *Graph) ExternalInputs() []ArtifactID { return slices.Clone(g.externalInputs) }

// TerminalOutputs returns produced artifacts that no unit consumes.
func (g *Graph) TerminalOutputs() []ArtifactID { return slices.Clone(g.terminalOutputs) }
