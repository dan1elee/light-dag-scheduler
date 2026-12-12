package scheduler

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"sync"

	"github.com/dan1elee/light-dag-scheduler/dag"
)

// CaseError identifies a failed input set in RunBatch. Index is zero-based.
type CaseError struct {
	Index int
	Err   error
}

func (e *CaseError) Error() string { return fmt.Sprintf("case %d: %v", e.Index, e.Err) }
func (e *CaseError) Unwrap() error { return e.Err }

// RunBatch executes the same graph for multiple sets of varying external
// inputs. Units independent of every varying input run once and their outputs
// are shared. Results are ordered like cases; no partial results are returned.
//
// The same UnitDoer may run concurrently for different cases and must be safe
// to reenter. Artifact values are only shallow-copied between cases.
func RunBatch(
	ctx context.Context,
	graph *dag.Graph,
	doers map[string]UnitDoer,
	shared ArtifactValues,
	cases []ArtifactValues,
	opts RunOptions,
) ([]*RunResult, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: nil context", ErrInvalidRunConfig)
	}
	if !graph.IsBuilt() {
		return nil, fmt.Errorf("%w: graph must come from dag.Build", ErrInvalidRunConfig)
	}
	if opts.MaxParallel < 0 {
		return nil, fmt.Errorf("%w: negative MaxParallel", ErrInvalidRunConfig)
	}
	if len(cases) == 0 {
		return nil, fmt.Errorf("%w: at least one case is required", ErrInvalidRunConfig)
	}

	units := graph.Units()
	cache, err := prepareCache(opts.Cache, units)
	if err != nil {
		return nil, err
	}
	bound := make(map[string]UnitDoer, len(units))
	for _, unit := range units {
		doer, ok := doers[unit.ID]
		if !ok {
			return nil, fmt.Errorf("%w: missing Do for unit %q", ErrInvalidRunConfig, unit.ID)
		}
		if nilDoer(doer) {
			return nil, fmt.Errorf("%w: nil Do for unit %q", ErrInvalidRunConfig, unit.ID)
		}
		bound[unit.ID] = doer
	}
	var extraUnits []string
	for id := range doers {
		if _, ok := bound[id]; !ok {
			extraUnits = append(extraUnits, id)
		}
	}
	if len(extraUnits) != 0 {
		slices.Sort(extraUnits)
		return nil, fmt.Errorf("%w: unrecognized Do for unit %q", ErrInvalidRunConfig, extraUnits[0])
	}

	externalIDs := graph.ExternalInputs()
	expected := make(map[dag.ArtifactID]struct{}, len(externalIDs))
	varying := make(map[dag.ArtifactID]struct{})
	for _, id := range externalIDs {
		expected[id] = struct{}{}
		if _, fixed := shared[id]; !fixed {
			varying[id] = struct{}{}
		}
	}
	var extra []dag.ArtifactID
	for id := range shared {
		if _, ok := expected[id]; !ok {
			extra = append(extra, id)
		}
	}
	if len(extra) != 0 {
		slices.Sort(extra)
		return nil, fmt.Errorf("%w: unrecognized shared input %q", ErrInvalidRunConfig, extra[0])
	}
	for index, values := range cases {
		for _, id := range externalIDs {
			_, present := values[id]
			_, isVarying := varying[id]
			if isVarying && !present {
				return nil, fmt.Errorf("%w: case %d missing input %q", ErrInvalidRunConfig, index, id)
			}
			if !isVarying && present {
				return nil, fmt.Errorf("%w: case %d repeats shared input %q", ErrInvalidRunConfig, index, id)
			}
		}
		extra = extra[:0]
		for id := range values {
			if _, ok := expected[id]; !ok {
				extra = append(extra, id)
			}
		}
		if len(extra) != 0 {
			slices.Sort(extra)
			return nil, fmt.Errorf("%w: case %d has unrecognized input %q", ErrInvalidRunConfig, index, extra[0])
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Own the input maps before the shared phase, which may take longer than
	// the individual case runs. Values themselves remain shallowly shared.
	shared = maps.Clone(shared)
	copiedCases := make([]ArtifactValues, len(cases))
	for i, values := range cases {
		copiedCases[i] = maps.Clone(values)
	}
	cases = copiedCases

	// Any unit downstream of a varying external input must be run per case.
	byID := make(map[string]dag.Unit, len(units))
	for _, unit := range units {
		byID[unit.ID] = unit
	}
	isVarying := make(map[string]bool, len(units))
	for _, layer := range graph.Layers() {
		for _, id := range layer {
			unit := byID[id]
			for _, input := range unit.Inputs {
				if _, ok := varying[input]; ok {
					isVarying[id] = true
					break
				}
			}
			if isVarying[id] {
				continue
			}
			predecessors, _ := graph.Predecessors(id)
			for _, predecessor := range predecessors {
				if isVarying[predecessor] {
					isVarying[id] = true
					break
				}
			}
		}
	}

	var sharedUnits, caseUnits []dag.Unit
	sharedDoers := make(map[string]UnitDoer)
	caseDoers := make(map[string]UnitDoer)
	for _, unit := range units {
		if isVarying[unit.ID] {
			caseUnits = append(caseUnits, unit)
			caseDoers[unit.ID] = bound[unit.ID]
		} else {
			sharedUnits = append(sharedUnits, unit)
			sharedDoers[unit.ID] = bound[unit.ID]
		}
	}
	sharedGraph, err := subgraph(sharedUnits)
	if err != nil {
		return nil, err
	}
	caseGraph, err := subgraph(caseUnits)
	if err != nil {
		return nil, err
	}

	sharedExternal := make(ArtifactValues)
	for _, id := range sharedGraph.ExternalInputs() {
		value, ok := shared[id]
		if !ok {
			return nil, fmt.Errorf("scheduler: missing shared input %q in partition", id)
		}
		sharedExternal[id] = value
	}
	sharedResult, err := Run(ctx, sharedGraph, sharedDoers, sharedExternal, partitionCache(opts, sharedUnits, cache))
	if err != nil {
		return nil, err
	}
	sharedArtifacts := maps.Clone(shared)
	if sharedArtifacts == nil {
		sharedArtifacts = make(ArtifactValues)
	}
	maps.Copy(sharedArtifacts, sharedResult.Artifacts)
	if len(caseUnits) == 0 {
		results := make([]*RunResult, len(cases))
		for i := range results {
			results[i] = &RunResult{Artifacts: maps.Clone(sharedArtifacts)}
		}
		return results, nil
	}

	maxParallel := opts.MaxParallel
	if maxParallel == 0 {
		maxParallel = runtime.GOMAXPROCS(0)
	}
	if len(cases) <= maxParallel/len(caseUnits) {
		maxParallel = len(cases) * len(caseUnits)
	}
	slots := make(chan struct{}, maxParallel)
	for id, doer := range caseDoers {
		caseDoers[id] = limitedDoer{doer: doer, slots: slots}
	}
	caseExternalIDs := caseGraph.ExternalInputs()
	batchCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	type outcome struct {
		index  int
		result *RunResult
		err    error
	}
	workerCount := min(maxParallel, len(cases))
	jobs := make(chan int)
	outcomes := make(chan outcome, len(cases))
	var workers sync.WaitGroup
	workers.Add(workerCount)
	for range workerCount {
		go func() {
			defer workers.Done()
			for index := range jobs {
				if batchCtx.Err() != nil {
					continue
				}
				external := make(ArtifactValues, len(caseExternalIDs))
				for _, id := range caseExternalIDs {
					if value, ok := sharedArtifacts[id]; ok {
						external[id] = value
					} else {
						external[id] = cases[index][id]
					}
				}
				result, err := Run(batchCtx, caseGraph, caseDoers, external, partitionCache(opts, caseUnits, cache))
				outcomes <- outcome{index: index, result: result, err: err}
				if err != nil && !contextOnly(err) {
					cancel()
				}
			}
		}()
	}
dispatch:
	for index := range cases {
		select {
		case <-batchCtx.Done():
			break dispatch
		case jobs <- index:
		}
	}
	close(jobs)
	workers.Wait()
	close(outcomes)

	results := make([]*RunResult, len(cases))
	caseErrors := make(map[int]error)
	for completed := range outcomes {
		if completed.err != nil {
			if !contextOnly(completed.err) {
				caseErrors[completed.index] = completed.err
			}
			continue
		}
		artifacts := maps.Clone(sharedArtifacts)
		maps.Copy(artifacts, completed.result.Artifacts)
		results[completed.index] = &RunResult{Artifacts: artifacts}
	}
	var all []error
	if err := ctx.Err(); err != nil {
		all = append(all, err)
	}
	for index := range cases {
		if err, ok := caseErrors[index]; ok {
			all = append(all, &CaseError{Index: index, Err: err})
		}
	}
	if len(all) != 0 {
		return nil, errors.Join(all...)
	}
	if batchCtx.Err() != nil {
		return nil, batchCtx.Err()
	}
	for index, result := range results {
		if result == nil {
			return nil, fmt.Errorf("scheduler: case %d did not complete", index)
		}
	}
	return results, nil
}

func subgraph(units []dag.Unit) (*dag.Graph, error) {
	registry := dag.NewArtifactRegistry()
	for _, unit := range units {
		for _, id := range unit.Inputs {
			if _, err := registry.Register(id.String()); err != nil {
				return nil, err
			}
		}
		for _, id := range unit.Outputs {
			if _, err := registry.Register(id.String()); err != nil {
				return nil, err
			}
		}
	}
	return dag.Build(registry, units, dag.Options{})
}

type limitedDoer struct {
	doer  UnitDoer
	slots chan struct{}
}

func (d limitedDoer) Do(ctx context.Context, inputs ArtifactValues) (ArtifactValues, error) {
	select {
	case d.slots <- struct{}{}:
		defer func() { <-d.slots }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return d.doer.Do(ctx, inputs)
}

func contextOnly(err error) bool {
	if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var unitErr *UnitError
	return !errors.As(err, &unitErr)
}
