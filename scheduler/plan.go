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

// CompileOptions configures a compiled Plan. When Cache is enabled, its
// allowlist and per-unit SHA-256 key prefixes are validated and precomputed
// once during Compile instead of on every Run.
type CompileOptions struct {
	Cache *CacheOptions
}

type compiledUnit struct {
	unit            dag.Unit
	doer            UnitDoer
	successors      []int
	expectedOutputs map[dag.ArtifactID]struct{}
}

// Plan is an immutable, concurrency-safe compiled execution plan for a built
// DAG and its bound UnitDoers. Reusing a Plan across requests avoids per-call
// graph cloning, reflection checks, output-schema map allocations, and cache
// prefix preparation.
type Plan struct {
	compiled         bool
	units            []compiledUnit
	rawUnits         []dag.Unit
	initRemaining    []int
	initialReady     []int
	topoOrder        []int
	externalIDs      []dag.ArtifactID
	expectedExternal map[dag.ArtifactID]struct{}
	declaredOutputs  map[dag.ArtifactID]struct{}
	compiledCache    *preparedCache
}

// Compile validates graph, doers, and optional cache configuration once and
// returns an immutable Plan ready for concurrent reuse.
func Compile(graph *dag.Graph, doers map[string]UnitDoer, opts CompileOptions) (*Plan, error) {
	if !graph.IsBuilt() {
		return nil, fmt.Errorf("%w: graph must come from dag.Build", ErrInvalidRunConfig)
	}
	rawUnits := graph.Units()
	n := len(rawUnits)

	cache, err := prepareCache(opts.Cache, rawUnits)
	if err != nil {
		return nil, err
	}

	indexByID := make(map[string]int, n)
	compiled := make([]compiledUnit, n)
	for i, unit := range rawUnits {
		doer, ok := doers[unit.ID]
		if !ok {
			return nil, fmt.Errorf("%w: missing Do for unit %q", ErrInvalidRunConfig, unit.ID)
		}
		if nilDoer(doer) {
			return nil, fmt.Errorf("%w: nil Do for unit %q", ErrInvalidRunConfig, unit.ID)
		}
		indexByID[unit.ID] = i
		var expectedOutputs map[dag.ArtifactID]struct{}
		if len(unit.Outputs) > 0 {
			expectedOutputs = make(map[dag.ArtifactID]struct{}, len(unit.Outputs))
			for _, id := range unit.Outputs {
				expectedOutputs[id] = struct{}{}
			}
		}
		compiled[i] = compiledUnit{
			unit:            unit,
			doer:            doer,
			expectedOutputs: expectedOutputs,
		}
	}
	if len(doers) != n {
		var extraUnits []string
		for id := range doers {
			if _, ok := indexByID[id]; !ok {
				extraUnits = append(extraUnits, id)
			}
		}
		if len(extraUnits) != 0 {
			slices.Sort(extraUnits)
			return nil, fmt.Errorf("%w: unrecognized Do for unit %q", ErrInvalidRunConfig, extraUnits[0])
		}
	}

	initRemaining := make([]int, n)
	initialReady := make([]int, 0, n)
	for i, unit := range rawUnits {
		predecessors, _ := graph.Predecessors(unit.ID)
		initRemaining[i] = len(predecessors)
		if initRemaining[i] == 0 {
			initialReady = append(initialReady, i)
		}
		succIDs, _ := graph.Successors(unit.ID)
		if len(succIDs) > 0 {
			succs := make([]int, len(succIDs))
			for j, sid := range succIDs {
				succs[j] = indexByID[sid]
			}
			compiled[i].successors = succs
		}
	}

	layers := graph.Layers()
	topoOrder := make([]int, 0, n)
	for _, layer := range layers {
		for _, id := range layer {
			topoOrder = append(topoOrder, indexByID[id])
		}
	}

	externalIDs := graph.ExternalInputs()
	expectedExternal := make(map[dag.ArtifactID]struct{}, len(externalIDs))
	for _, id := range externalIDs {
		expectedExternal[id] = struct{}{}
	}

	return &Plan{
		compiled:         true,
		units:            compiled,
		rawUnits:         rawUnits,
		initRemaining:    initRemaining,
		initialReady:     initialReady,
		topoOrder:        topoOrder,
		externalIDs:      externalIDs,
		expectedExternal: expectedExternal,
		declaredOutputs:  declaredOutputs(rawUnits),
		compiledCache:    cache,
	}, nil
}

// Run executes the compiled plan for a single set of external inputs.
//
// If opts.Cache is nil, the cache compiled into the Plan (if any) is reused
// without re-preparing prefixes. Setting opts.Cache overrides the compiled
// cache for this call (including disabling it with Enabled: false).
func (p *Plan) Run(ctx context.Context, external ArtifactValues, opts RunOptions) (*RunResult, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: nil context", ErrInvalidRunConfig)
	}
	if p == nil || !p.compiled {
		return nil, fmt.Errorf("%w: plan must come from Compile", ErrInvalidRunConfig)
	}
	if opts.MaxParallel < 0 {
		return nil, fmt.Errorf("%w: negative MaxParallel", ErrInvalidRunConfig)
	}
	cache, err := p.resolveCache(opts.Cache)
	if err != nil {
		return nil, err
	}
	if err := p.validateExternal(external); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return p.execute(ctx, external, opts, p.declaredOutputs, cache, singleRunScope, nil)
}

func (p *Plan) resolveCache(override *CacheOptions) (*preparedCache, error) {
	if override == nil {
		return p.compiledCache, nil
	}
	if !override.Enabled {
		return nil, nil
	}
	return prepareCache(override, p.rawUnits)
}

func (p *Plan) validateExternal(external ArtifactValues) error {
	for _, id := range p.externalIDs {
		if _, ok := external[id]; !ok {
			return fmt.Errorf("%w: missing external input %q", ErrInvalidRunConfig, id)
		}
	}
	if len(external) != len(p.externalIDs) {
		var extraInputs []dag.ArtifactID
		for id := range external {
			if _, ok := p.expectedExternal[id]; !ok {
				extraInputs = append(extraInputs, id)
			}
		}
		if len(extraInputs) != 0 {
			slices.Sort(extraInputs)
			return fmt.Errorf("%w: unrecognized external input %q", ErrInvalidRunConfig, extraInputs[0])
		}
	}
	return nil
}

// BatchPlan is an immutable, concurrency-safe compiled batch execution plan for
// a fixed set of shared external input IDs. Both the shared and per-case
// subplans are partitioned once during CompileBatch, avoiding per-request
// subgraph construction, reflection, and cache prefix preparation.
type BatchPlan struct {
	compiled           bool
	fullPlan           *Plan
	sharedIDs          []dag.ArtifactID
	sharedSet          map[dag.ArtifactID]struct{}
	varyingIDs         []dag.ArtifactID
	varyingSet         map[dag.ArtifactID]struct{}
	sharedPlan         *Plan
	casePlan           *Plan
	caseExternalShared []bool
}

// CompileBatch partitions a compiled Plan into shared and per-case subplans
// for the given fixed shared external input IDs. Every remaining external input
// of the plan is treated as a per-case varying input.
func (p *Plan) CompileBatch(sharedKeys []dag.ArtifactID) (*BatchPlan, error) {
	if p == nil || !p.compiled {
		return nil, fmt.Errorf("%w: plan must come from Compile", ErrInvalidRunConfig)
	}
	sharedSet := make(map[dag.ArtifactID]struct{}, len(sharedKeys))
	for _, id := range sharedKeys {
		if _, ok := p.expectedExternal[id]; !ok {
			return nil, fmt.Errorf("%w: unrecognized shared input %q", ErrInvalidRunConfig, id)
		}
		if _, dup := sharedSet[id]; dup {
			return nil, fmt.Errorf("%w: duplicate shared input %q", ErrInvalidRunConfig, id)
		}
		sharedSet[id] = struct{}{}
	}
	sharedIDs := make([]dag.ArtifactID, 0, len(sharedSet))
	varyingIDs := make([]dag.ArtifactID, 0, len(p.externalIDs)-len(sharedSet))
	varyingSet := make(map[dag.ArtifactID]struct{}, len(p.externalIDs)-len(sharedSet))
	for _, id := range p.externalIDs {
		if _, isShared := sharedSet[id]; isShared {
			sharedIDs = append(sharedIDs, id)
		} else {
			varyingIDs = append(varyingIDs, id)
			varyingSet[id] = struct{}{}
		}
	}

	n := len(p.units)
	isVarying := make([]bool, n)
	for i := range p.units {
		for _, input := range p.units[i].unit.Inputs {
			if _, ok := varyingSet[input]; ok {
				isVarying[i] = true
				break
			}
		}
	}
	for _, idx := range p.topoOrder {
		if !isVarying[idx] {
			continue
		}
		for _, succ := range p.units[idx].successors {
			isVarying[succ] = true
		}
	}

	isSharedUnit := make([]bool, n)
	for i := range n {
		isSharedUnit[i] = !isVarying[i]
	}
	sharedPlan := p.compileSubplan(isSharedUnit)
	casePlan := p.compileSubplan(isVarying)

	caseExternalShared := make([]bool, len(casePlan.externalIDs))
	for i, id := range casePlan.externalIDs {
		_, isVar := varyingSet[id]
		caseExternalShared[i] = !isVar
	}

	return &BatchPlan{
		compiled:           true,
		fullPlan:           p,
		sharedIDs:          sharedIDs,
		sharedSet:          sharedSet,
		varyingIDs:         varyingIDs,
		varyingSet:         varyingSet,
		sharedPlan:         sharedPlan,
		casePlan:           casePlan,
		caseExternalShared: caseExternalShared,
	}, nil
}

func (p *Plan) compileSubplan(selected []bool) *Plan {
	oldToNew := make([]int, len(p.units))
	count := 0
	for i, keep := range selected {
		if keep {
			oldToNew[i] = count
			count++
		} else {
			oldToNew[i] = -1
		}
	}

	units := make([]compiledUnit, count)
	rawUnits := make([]dag.Unit, count)
	declared := make(map[dag.ArtifactID]struct{})
	for oldIdx, newIdx := range oldToNew {
		if newIdx < 0 {
			continue
		}
		src := p.units[oldIdx]
		units[newIdx] = compiledUnit{
			unit:            src.unit,
			doer:            src.doer,
			expectedOutputs: src.expectedOutputs,
		}
		rawUnits[newIdx] = src.unit
		for _, id := range src.unit.Outputs {
			declared[id] = struct{}{}
		}
	}

	initRemaining := make([]int, count)
	for oldIdx, newIdx := range oldToNew {
		if newIdx < 0 {
			continue
		}
		for _, oldSucc := range p.units[oldIdx].successors {
			if newSucc := oldToNew[oldSucc]; newSucc >= 0 {
				units[newIdx].successors = append(units[newIdx].successors, newSucc)
				initRemaining[newSucc]++
			}
		}
	}

	initialReady := make([]int, 0, count)
	for i := range count {
		if initRemaining[i] == 0 {
			initialReady = append(initialReady, i)
		}
	}

	topoOrder := make([]int, 0, count)
	for _, oldIdx := range p.topoOrder {
		if newIdx := oldToNew[oldIdx]; newIdx >= 0 {
			topoOrder = append(topoOrder, newIdx)
		}
	}

	expectedExternal := make(map[dag.ArtifactID]struct{})
	for _, unit := range rawUnits {
		for _, id := range unit.Inputs {
			if _, produced := declared[id]; !produced {
				expectedExternal[id] = struct{}{}
			}
		}
	}
	externalIDs := make([]dag.ArtifactID, 0, len(expectedExternal))
	for id := range expectedExternal {
		externalIDs = append(externalIDs, id)
	}
	slices.Sort(externalIDs)

	return &Plan{
		compiled:         true,
		units:            units,
		rawUnits:         rawUnits,
		initRemaining:    initRemaining,
		initialReady:     initialReady,
		topoOrder:        topoOrder,
		externalIDs:      externalIDs,
		expectedExternal: expectedExternal,
		declaredOutputs:  declared,
		compiledCache:    partitionPreparedCache(p.compiledCache, rawUnits),
	}
}

// Run executes the compiled batch plan for the given shared and per-case
// external inputs. Semantics match RunBatch: cases are isolated from one
// another's failures and early exits, and a shared-phase EarlyExit skips all
// cases.
//
// If opts.Cache is nil, the pre-partitioned caches compiled into the BatchPlan
// are reused without per-call cache preparation.
func (bp *BatchPlan) Run(
	ctx context.Context,
	shared ArtifactValues,
	cases []ArtifactValues,
	opts RunOptions,
) ([]*RunResult, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: nil context", ErrInvalidRunConfig)
	}
	if bp == nil || !bp.compiled {
		return nil, fmt.Errorf("%w: batch plan must come from CompileBatch", ErrInvalidRunConfig)
	}
	if opts.MaxParallel < 0 {
		return nil, fmt.Errorf("%w: negative MaxParallel", ErrInvalidRunConfig)
	}
	if len(cases) == 0 {
		return nil, fmt.Errorf("%w: at least one case is required", ErrInvalidRunConfig)
	}

	var sharedCache, caseCache *preparedCache
	if opts.Cache == nil {
		sharedCache = bp.sharedPlan.compiledCache
		caseCache = bp.casePlan.compiledCache
	} else if opts.Cache.Enabled {
		fullCache, err := prepareCache(opts.Cache, bp.fullPlan.rawUnits)
		if err != nil {
			return nil, err
		}
		sharedCache = partitionPreparedCache(fullCache, bp.sharedPlan.rawUnits)
		caseCache = partitionPreparedCache(fullCache, bp.casePlan.rawUnits)
	}

	// Validate shared inputs match bp.sharedIDs exactly.
	for _, id := range bp.sharedIDs {
		if _, ok := shared[id]; !ok {
			return nil, fmt.Errorf("%w: missing shared input %q", ErrInvalidRunConfig, id)
		}
	}
	if len(shared) != len(bp.sharedIDs) {
		var extra []dag.ArtifactID
		for id := range shared {
			if _, ok := bp.sharedSet[id]; !ok {
				extra = append(extra, id)
			}
		}
		if len(extra) != 0 {
			slices.Sort(extra)
			return nil, fmt.Errorf("%w: unrecognized shared input %q", ErrInvalidRunConfig, extra[0])
		}
	}

	// Validate each case matches bp.varyingIDs exactly.
	var extra []dag.ArtifactID
	for index, values := range cases {
		for _, id := range bp.varyingIDs {
			if _, ok := values[id]; !ok {
				return nil, fmt.Errorf("%w: case %d missing input %q", ErrInvalidRunConfig, index, id)
			}
		}
		if len(values) != len(bp.varyingIDs) {
			extra = extra[:0]
			for id := range values {
				if _, isShared := bp.sharedSet[id]; isShared {
					return nil, fmt.Errorf("%w: case %d repeats shared input %q", ErrInvalidRunConfig, index, id)
				}
				if _, isVarying := bp.varyingSet[id]; !isVarying {
					extra = append(extra, id)
				}
			}
			if len(extra) != 0 {
				slices.Sort(extra)
				return nil, fmt.Errorf("%w: case %d has unrecognized input %q", ErrInvalidRunConfig, index, extra[0])
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Snapshot caller-owned input maps before starting any Do method.
	shared = maps.Clone(shared)
	copiedCases := make([]ArtifactValues, len(cases))
	for i, values := range cases {
		copiedCases[i] = maps.Clone(values)
	}
	cases = copiedCases

	sharedExternal := make(ArtifactValues, len(bp.sharedPlan.externalIDs))
	for _, id := range bp.sharedPlan.externalIDs {
		value, ok := shared[id]
		if !ok {
			return nil, fmt.Errorf("scheduler: missing shared input %q in partition", id)
		}
		sharedExternal[id] = value
	}

	sharedOpts := opts
	sharedOpts.Cache = nil
	sharedResult, err := bp.sharedPlan.execute(
		ctx,
		sharedExternal,
		sharedOpts,
		bp.fullPlan.declaredOutputs,
		sharedCache,
		runScope{phase: RunPhaseShared, caseIndex: -1},
		nil,
	)
	if err != nil {
		return nil, err
	}

	sharedArtifacts := maps.Clone(shared)
	if sharedArtifacts == nil {
		sharedArtifacts = make(ArtifactValues)
	}
	maps.Copy(sharedArtifacts, sharedResult.Artifacts)

	caseUnitCount := len(bp.casePlan.units)
	if sharedResult.EarlyStopped || caseUnitCount == 0 {
		results := make([]*RunResult, len(cases))
		for i := range results {
			if sharedResult.EarlyStopped && caseUnitCount > 0 && opts.Hooks != nil {
				caseHookCtx := opts.Hooks.runStart(ctx, RunStartEvent{
					Phase:     RunPhaseCase,
					CaseIndex: i,
					UnitCount: caseUnitCount,
				})
				if opts.Hooks.OnUnitEnd != nil {
					for _, unit := range bp.casePlan.rawUnits {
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
	if len(cases) <= maxParallel/caseUnitCount {
		maxParallel = len(cases) * caseUnitCount
	}
	slots := make(chan struct{}, maxParallel)

	caseOpts := opts
	caseOpts.Cache = nil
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
	caseExternalIDs := bp.casePlan.externalIDs
	for range workerCount {
		go func() {
			defer workers.Done()
			for index := range jobs {
				if ctx.Err() != nil {
					continue
				}
				external := make(ArtifactValues, len(caseExternalIDs))
				for j, id := range caseExternalIDs {
					if bp.caseExternalShared[j] {
						external[id] = sharedArtifacts[id]
					} else {
						external[id] = cases[index][id]
					}
				}
				result, err := bp.casePlan.execute(
					ctx,
					external,
					caseOpts,
					bp.fullPlan.declaredOutputs,
					caseCache,
					runScope{phase: RunPhaseCase, caseIndex: index},
					slots,
				)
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
