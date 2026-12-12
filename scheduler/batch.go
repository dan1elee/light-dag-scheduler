package scheduler

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"sync"
	"time"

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
// are shared. Results are ordered like cases.
//
// Cases are isolated from one another: a failure or early exit in one case
// does not cancel or affect other cases. When some cases fail (without parent
// context cancellation), RunBatch still returns the full results slice—with
// Err set on failed cases and Artifacts populated on succeeded or early-stopped
// cases—alongside a joined error containing each CaseError. Configuration
// errors, shared-phase failures, and parent context cancellation return nil
// results and an error.
//
// If EarlyExit stops the shared phase, the per-case phase is skipped and every
// case receives the early-stopped result.
//
// The same UnitDoer (and EarlyExit callback) may run concurrently for different
// cases and must be safe to reenter. Artifact values are only shallow-copied
// between cases.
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

	var allowedEarlyOutputs map[dag.ArtifactID]struct{}
	if opts.EarlyExit != nil {
		allowedEarlyOutputs = declaredOutputs(units)
	}
	sharedExternal := make(ArtifactValues)
	for _, id := range sharedGraph.ExternalInputs() {
		value, ok := shared[id]
		if !ok {
			return nil, fmt.Errorf("scheduler: missing shared input %q in partition", id)
		}
		sharedExternal[id] = value
	}
	sharedOpts := opts
	sharedOpts.Cache = nil
	sharedCache := partitionPreparedCache(cache, sharedUnits)
	sharedResult, err := run(ctx, sharedGraph, sharedDoers, sharedExternal, sharedOpts, allowedEarlyOutputs, sharedCache, runScope{
		phase:     RunPhaseShared,
		caseIndex: -1,
	})
	if err != nil {
		return nil, err
	}
	sharedArtifacts := maps.Clone(shared)
	if sharedArtifacts == nil {
		sharedArtifacts = make(ArtifactValues)
	}
	maps.Copy(sharedArtifacts, sharedResult.Artifacts)
	if sharedResult.EarlyStopped || len(caseUnits) == 0 {
		results := make([]*RunResult, len(cases))
		for i := range results {
			if sharedResult.EarlyStopped && len(caseUnits) > 0 && opts.Hooks != nil {
				caseHookCtx := opts.Hooks.runStart(ctx, RunStartEvent{
					Phase:     RunPhaseCase,
					CaseIndex: i,
					UnitCount: len(caseUnits),
				})
				if opts.Hooks.OnUnitEnd != nil {
					for _, unit := range caseUnits {
						opts.Hooks.unitEnd(caseHookCtx, UnitEndEvent{
							Phase:     RunPhaseCase,
							CaseIndex: i,
							UnitID:    unit.ID,
							Status:    UnitStatusSkipped,
							Skipped:   true,
						})
					}
				}
				opts.Hooks.runEnd(caseHookCtx, RunEndEvent{
					Phase:        RunPhaseCase,
					CaseIndex:    i,
					EarlyStopped: true,
					StoppedBy:    sharedResult.StoppedBy,
				})
			}
			artifacts := maps.Clone(cases[i])
			if artifacts == nil {
				artifacts = make(ArtifactValues, len(sharedArtifacts))
			}
			maps.Copy(artifacts, sharedArtifacts)
			results[i] = &RunResult{
				Artifacts:    artifacts,
				EarlyStopped: sharedResult.EarlyStopped,
				StoppedBy:    sharedResult.StoppedBy,
			}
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
	caseOpts := opts
	caseOpts.Cache = nil
	caseCache := partitionPreparedCache(cache, caseUnits)
	if opts.EarlyExit != nil {
		baseEarlyExit := opts.EarlyExit
		caseOpts.EarlyExit = func(unitID string, outputs ArtifactValues, store ArtifactValues) (ArtifactValues, bool) {
			merged := make(ArtifactValues, len(sharedArtifacts)+len(store))
			maps.Copy(merged, sharedArtifacts)
			maps.Copy(merged, store)
			return baseEarlyExit(unitID, outputs, merged)
		}
	}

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
				if ctx.Err() != nil {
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
				result, err := run(ctx, caseGraph, caseDoers, external, caseOpts, allowedEarlyOutputs, caseCache, runScope{
					phase:     RunPhaseCase,
					caseIndex: index,
				})
				outcomes <- outcome{index: index, result: result, err: err}
			}
		}()
	}
dispatch:
	for index := range cases {
		select {
		case <-ctx.Done():
			break dispatch
		case jobs <- index:
		}
	}
	close(jobs)
	workers.Wait()
	close(outcomes)

	results := make([]*RunResult, len(cases))
	caseErrors := make(map[int]error)
	parentErr := ctx.Err()
	for completed := range outcomes {
		if completed.err != nil {
			if parentErr == nil || !contextOnly(completed.err) {
				caseErrors[completed.index] = completed.err
				results[completed.index] = &RunResult{Err: completed.err}
			}
			continue
		}
		artifacts := maps.Clone(sharedArtifacts)
		maps.Copy(artifacts, completed.result.Artifacts)
		results[completed.index] = &RunResult{
			Artifacts:    artifacts,
			EarlyStopped: completed.result.EarlyStopped,
			StoppedBy:    completed.result.StoppedBy,
		}
	}
	var all []error
	if parentErr != nil {
		all = append(all, parentErr)
	}
	for index := range cases {
		if err, ok := caseErrors[index]; ok {
			all = append(all, &CaseError{Index: index, Err: err})
		}
	}
	if parentErr != nil {
		return nil, errors.Join(all...)
	}
	for index, result := range results {
		if result == nil {
			return nil, fmt.Errorf("scheduler: case %d did not complete", index)
		}
	}
	if len(all) != 0 {
		return results, errors.Join(all...)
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
	outputs, _, _, err := d.doTimed(ctx, inputs)
	return outputs, err
}

func (d limitedDoer) doTimed(ctx context.Context, inputs ArtifactValues) (ArtifactValues, time.Time, time.Time, error) {
	select {
	case d.slots <- struct{}{}:
		defer func() { <-d.slots }()
	case <-ctx.Done():
		now := time.Now()
		return nil, now, now, ctx.Err()
	}
	start := time.Now()
	if err := ctx.Err(); err != nil {
		return nil, start, start, err
	}
	outputs, err := d.doer.Do(ctx, inputs)
	return outputs, start, time.Now(), err
}

func contextOnly(err error) bool {
	if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var unitErr *UnitError
	return !errors.As(err, &unitErr)
}
