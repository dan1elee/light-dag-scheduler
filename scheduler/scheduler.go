// Package scheduler executes graphs built by the dag package.
package scheduler

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"runtime"
	"runtime/debug"
	"slices"

	"github.com/dan1elee/light-dag-scheduler/dag"
	"github.com/dan1elee/light-dag-scheduler/internal/readyqueue"
)

// ArtifactValues associates artifact IDs with their runtime values. Copies of
// this map are shallow: mutable values must be safe to share between units.
type ArtifactValues map[dag.ArtifactID]any

// UnitDoer implements the work for one unit. Inputs contain only the unit's
// declared artifacts; successful outputs must match its declaration exactly.
type UnitDoer interface {
	Do(ctx context.Context, inputs ArtifactValues) (outputs ArtifactValues, err error)
}

// RunOptions controls execution. MaxParallel defaults to runtime.GOMAXPROCS(0);
// a negative value is invalid. Cache is disabled unless explicitly enabled.
type RunOptions struct {
	MaxParallel int
	Cache       *CacheOptions
}

// RunResult contains external inputs and every produced artifact, not only
// terminal outputs. The map is a shallow snapshot of the completed run.
type RunResult struct {
	Artifacts ArtifactValues
}

var (
	ErrInvalidRunConfig = errors.New("invalid run configuration")
	ErrInvalidOutput    = errors.New("invalid unit output")
)

// UnitError identifies the unit whose Do method failed or returned invalid
// outputs. It unwraps the underlying error for errors.Is and errors.As.
type UnitError struct {
	UnitID string
	Err    error
}

func (e *UnitError) Error() string {
	return fmt.Sprintf("unit %q failed: %v", e.UnitID, e.Err)
}

func (e *UnitError) Unwrap() error { return e.Err }

// UnitPanicError reports a panic recovered at a Do boundary. Stack is captured
// in the worker goroutine; its Value is the original recovered value.
type UnitPanicError struct {
	Value any
	Stack string
}

func (e *UnitPanicError) Error() string {
	return fmt.Sprintf("unit panicked: %v", e.Value)
}

// Run executes every unit in a graph produced by dag.Build. It returns no
// partial result on failure. Running Do methods must cooperate with
// cancellation: Run waits for all started units before returning.
func Run(
	ctx context.Context,
	graph *dag.Graph,
	doers map[string]UnitDoer,
	external ArtifactValues,
	opts RunOptions,
) (*RunResult, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: nil context", ErrInvalidRunConfig)
	}
	if !graph.IsBuilt() {
		return nil, fmt.Errorf("%w: graph must come from dag.Build", ErrInvalidRunConfig)
	}
	if opts.MaxParallel < 0 {
		return nil, fmt.Errorf("%w: negative MaxParallel", ErrInvalidRunConfig)
	}

	// Copy the graph's declarations and adjacency once. The graph exposes only
	// snapshots, so runtime state stays entirely inside this package.
	units := graph.Units()
	byID := make(map[string]dag.Unit, len(units))
	remaining := make(map[string]int, len(units))
	successors := make(map[string][]string, len(units))
	for _, unit := range units {
		byID[unit.ID] = unit
		predecessors, _ := graph.Predecessors(unit.ID)
		remaining[unit.ID] = len(predecessors)
		successors[unit.ID], _ = graph.Successors(unit.ID)
	}
	externalIDs := graph.ExternalInputs()
	cache, err := prepareCache(opts.Cache, units)
	if err != nil {
		return nil, err
	}

	// Snapshot caller-owned maps before starting any Do method.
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
		if _, ok := byID[id]; !ok {
			extraUnits = append(extraUnits, id)
		}
	}
	if len(extraUnits) != 0 {
		slices.Sort(extraUnits)
		return nil, fmt.Errorf("%w: unrecognized Do for unit %q", ErrInvalidRunConfig, extraUnits[0])
	}
	expectedExternal := make(map[dag.ArtifactID]struct{}, len(externalIDs))
	for _, id := range externalIDs {
		expectedExternal[id] = struct{}{}
		if _, ok := external[id]; !ok {
			return nil, fmt.Errorf("%w: missing external input %q", ErrInvalidRunConfig, id)
		}
	}
	var extraInputs []dag.ArtifactID
	for id := range external {
		if _, ok := expectedExternal[id]; !ok {
			extraInputs = append(extraInputs, id)
		}
	}
	if len(extraInputs) != 0 {
		slices.Sort(extraInputs)
		return nil, fmt.Errorf("%w: unrecognized external input %q", ErrInvalidRunConfig, extraInputs[0])
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	store := maps.Clone(external)
	if store == nil {
		store = make(ArtifactValues)
	}
	if len(units) == 0 {
		return &RunResult{Artifacts: store}, nil
	}

	maxParallel := opts.MaxParallel
	if maxParallel == 0 {
		maxParallel = runtime.GOMAXPROCS(0)
	}
	if maxParallel > len(units) {
		maxParallel = len(units)
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	ready := make(readyqueue.IDs, 0, len(units))
	for _, unit := range units {
		if remaining[unit.ID] == 0 {
			ready = append(ready, unit.ID)
		}
	}
	heap.Init(&ready)

	type completion struct {
		id      string
		outputs ArtifactValues
		err     error
		key     string
	}
	completions := make(chan completion, maxParallel)
	failures := make(map[string]error)
	running, completed := 0, 0
	stopped := false
	parentDone := ctx.Done()
	stop := func() {
		stopped = true
		cancel()
	}

	for {
		// Check cancellation before dispatch and before committing a completion,
		// even if a ready channel wins a select at the same instant.
		if parentDone != nil && ctx.Err() != nil {
			parentDone = nil
			stop()
		}
		for !stopped && running < maxParallel && ready.Len() > 0 {
			id := heap.Pop(&ready).(string)
			unit := byID[id]
			inputs := make(ArtifactValues, len(unit.Inputs))
			for _, artifact := range unit.Inputs {
				value, ok := store[artifact]
				if !ok {
					failures[id] = fmt.Errorf("artifact %q unavailable after dependencies completed", artifact)
					stop()
					break
				}
				inputs[artifact] = value
			}
			if stopped {
				break
			}
			key := ""
			if cache != nil && cache.enabled(id) {
				candidate, ok, err := cache.key(unit, inputs)
				if err != nil {
					failures[id] = err
					stop()
					break
				}
				if ctx.Err() != nil {
					parentDone = nil
					stop()
					break
				}
				if ok {
					key = candidate
					outputs, hit, err := cache.load(runCtx, unit, key)
					if err != nil {
						failures[id] = err
						stop()
						break
					}
					if ctx.Err() != nil {
						parentDone = nil
						stop()
						break
					}
					if hit {
						// The entry was validated on read. Keep the usual
						// commit/unlock path for dependent units.
						for artifact, value := range outputs {
							store[artifact] = value
						}
						completed++
						for _, successor := range successors[id] {
							remaining[successor]--
							if remaining[successor] == 0 {
								heap.Push(&ready, successor)
							}
						}
						continue
					}
				}
			}
			running++
			go func(id string, doer UnitDoer, inputs ArtifactValues, key string) {
				outputs, err := callDo(runCtx, doer, inputs)
				completions <- completion{id: id, outputs: outputs, err: err, key: key}
			}(id, bound[id], inputs, key)
			if parentDone != nil && ctx.Err() != nil {
				parentDone = nil
				stop()
			}
		}

		if running == 0 {
			if stopped {
				return nil, runError(ctx.Err(), failures)
			}
			if completed == len(units) {
				return &RunResult{Artifacts: maps.Clone(store)}, nil
			}
			return nil, fmt.Errorf("scheduler: no runnable units with %d unfinished", len(units)-completed)
		}

		select {
		case result := <-completions:
			running--
			if parentDone != nil && ctx.Err() != nil {
				parentDone = nil
				stop()
			}
			if result.err != nil {
				// Cancellation caused by an earlier failure is not an
				// independent failure of another unit.
				if !stopped || (!errors.Is(result.err, context.Canceled) &&
					(ctx.Err() == nil || !errors.Is(result.err, ctx.Err()))) {
					failures[result.id] = result.err
				}
				stop()
			}
			if stopped {
				continue
			}
			unit := byID[result.id]
			if err := validateOutputs(unit, result.outputs); err != nil {
				failures[result.id] = err
				stop()
				continue
			}
			if result.key != "" {
				if err := cache.save(runCtx, result.key, result.outputs); err != nil {
					failures[result.id] = err
					stop()
					continue
				}
				if ctx.Err() != nil {
					parentDone = nil
					stop()
					continue
				}
			}
			for artifact, value := range result.outputs {
				store[artifact] = value
			}
			completed++
			for _, successor := range successors[result.id] {
				remaining[successor]--
				if remaining[successor] == 0 {
					heap.Push(&ready, successor)
				}
			}
		case <-parentDone:
			parentDone = nil
			stop()
		}
	}
}

func nilDoer(doer UnitDoer) bool {
	return nilInterface(doer)
}

func nilInterface(value any) bool {
	if value == nil {
		return true
	}
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

func callDo(ctx context.Context, doer UnitDoer, inputs ArtifactValues) (outputs ArtifactValues, err error) {
	defer func() {
		if value := recover(); value != nil {
			outputs = nil
			err = &UnitPanicError{Value: value, Stack: string(debug.Stack())}
		}
	}()
	outputs, err = doer.Do(ctx, inputs)
	if err != nil {
		return nil, err
	}
	return maps.Clone(outputs), nil
}

func validateOutputs(unit dag.Unit, outputs ArtifactValues) error {
	expected := make(map[dag.ArtifactID]struct{}, len(unit.Outputs))
	for _, id := range unit.Outputs {
		expected[id] = struct{}{}
		if _, ok := outputs[id]; !ok {
			return fmt.Errorf("%w: unit %q missing output %q", ErrInvalidOutput, unit.ID, id)
		}
	}
	if len(outputs) != len(unit.Outputs) {
		var extra []dag.ArtifactID
		for id := range outputs {
			if _, ok := expected[id]; !ok {
				extra = append(extra, id)
			}
		}
		slices.Sort(extra)
		return fmt.Errorf("%w: unit %q returned undeclared output %q", ErrInvalidOutput, unit.ID, extra[0])
	}
	return nil
}

func runError(parentErr error, failures map[string]error) error {
	var all []error
	if parentErr != nil {
		all = append(all, parentErr)
	}
	ids := make([]string, 0, len(failures))
	for id := range failures {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		all = append(all, &UnitError{UnitID: id, Err: failures[id]})
	}
	if len(all) == 0 {
		return errors.New("scheduler: run stopped without a reported cause")
	}
	return errors.Join(all...)
}
