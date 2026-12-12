// Package scheduler executes graphs built by the dag package.
package scheduler

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"runtime"
	"runtime/debug"
	"slices"
	"time"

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

// EarlyExitFunc is called after a unit commits its outputs (whether computed
// by Do or loaded from Cache). Returning stop=true stops dispatching remaining
// units, cancels in-flight units of the current run, merges finalOutputs into
// the run's artifacts, and returns an early-stopped RunResult with a nil error.
//
// Keys in finalOutputs must be declared outputs of units in the graph; returning
// nil or an empty finalOutputs map is allowed. The outputs and store maps are
// shallow snapshots; mutable artifact values remain shallowly shared. In
// RunBatch, EarlyExitFunc may be called concurrently across cases and must be
// safe to reenter.
type EarlyExitFunc func(unitID string, outputs ArtifactValues, store ArtifactValues) (finalOutputs ArtifactValues, stop bool)

// RunOptions controls execution. MaxParallel defaults to runtime.GOMAXPROCS(0);
// a negative value is invalid. Cache is disabled unless explicitly enabled.
type RunOptions struct {
	MaxParallel int
	Cache       *CacheOptions
	EarlyExit   EarlyExitFunc
	Hooks       *Hooks
}

// RunResult contains external inputs and produced artifacts (including any
// final outputs synthesized by EarlyExit). The map is a shallow snapshot of
// the completed run.
//
// In RunBatch, a per-case failure sets Err on that case's RunResult (leaving
// Artifacts nil) without affecting other cases.
type RunResult struct {
	Artifacts    ArtifactValues
	EarlyStopped bool
	StoppedBy    string
	Err          error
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

// Run executes a graph produced by dag.Build. It stops early when EarlyExit
// reports a final decision, and returns no partial result on failure. Running
// Do methods must cooperate with cancellation: Run waits for all started units
// before returning.
//
// For repeated executions of the same graph and doers, prefer Compile and
// (*Plan).Run to avoid per-call graph copying, reflection, and cache setup.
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
	if opts.MaxParallel < 0 {
		return nil, fmt.Errorf("%w: negative MaxParallel", ErrInvalidRunConfig)
	}
	plan, err := Compile(graph, doers, CompileOptions{Cache: opts.Cache})
	if err != nil {
		return nil, err
	}
	runOpts := opts
	runOpts.Cache = nil
	return plan.Run(ctx, external, runOpts)
}

func (p *Plan) execute(
	ctx context.Context,
	external ArtifactValues,
	opts RunOptions,
	allowedEarlyOutputs map[dag.ArtifactID]struct{},
	cache *preparedCache,
	scope runScope,
	slots chan struct{},
) (*RunResult, error) {
	n := len(p.units)
	hooks := opts.Hooks
	var runStart time.Time
	var hookCtx context.Context
	if hooks != nil {
		runStart = time.Now()
		hookCtx = hooks.runStart(ctx, RunStartEvent{
			Phase:     scope.phase,
			CaseIndex: scope.caseIndex,
			UnitCount: n,
		})
	} else {
		hookCtx = ctx
	}

	store := maps.Clone(external)
	if store == nil {
		store = make(ArtifactValues)
	}
	if n == 0 {
		if hooks != nil {
			hooks.runEnd(hookCtx, RunEndEvent{
				Phase:     scope.phase,
				CaseIndex: scope.caseIndex,
				Duration:  time.Since(runStart),
			})
		}
		return &RunResult{Artifacts: store}, nil
	}

	maxParallel := opts.MaxParallel
	if maxParallel == 0 {
		maxParallel = runtime.GOMAXPROCS(0)
	}
	if maxParallel > n {
		maxParallel = n
	}
	runCtx, cancel := context.WithCancel(hookCtx)
	defer cancel()

	remaining := make([]int, n)
	copy(remaining, p.initRemaining)

	ready := make(readyqueue.Ints, len(p.initialReady), n)
	copy(ready, p.initialReady)

	var readyAt []time.Time
	var started []bool
	if hooks != nil {
		readyAt = make([]time.Time, n)
		started = make([]bool, n)
		for _, idx := range p.initialReady {
			readyAt[idx] = runStart
		}
	}

	type completion struct {
		idx           int
		unitCtx       context.Context
		outputs       ArtifactValues
		err           error
		key           string
		queueDuration time.Duration
		duration      time.Duration
	}
	completions := make(chan completion, maxParallel)
	var failures map[string]error
	recordFailure := func(id string, err error) {
		if failures == nil {
			failures = make(map[string]error)
		}
		failures[id] = err
	}
	running, completed := 0, 0
	stopped := false
	earlyStopped := false
	stoppedBy := ""
	parentDone := ctx.Done()
	stop := func() {
		stopped = true
		cancel()
	}
	emitUnitEnd := func(
		uCtx context.Context,
		unitID string,
		status UnitStatus,
		queueDur, dur time.Duration,
		cacheHit, didEarlyStop bool,
		err error,
	) {
		if hooks == nil || hooks.OnUnitEnd == nil {
			return
		}
		hooks.unitEnd(uCtx, UnitEndEvent{
			Phase:         scope.phase,
			CaseIndex:     scope.caseIndex,
			UnitID:        unitID,
			Status:        status,
			QueueDuration: queueDur,
			Duration:      dur,
			CacheHit:      cacheHit,
			EarlyStopped:  didEarlyStop,
			Err:           err,
		})
	}
	finishRun := func(res *RunResult, err error) (*RunResult, error) {
		if hooks != nil {
			if hooks.OnUnitEnd != nil {
				for idx := range p.units {
					if !started[idx] {
						hooks.unitEnd(hookCtx, UnitEndEvent{
							Phase:     scope.phase,
							CaseIndex: scope.caseIndex,
							UnitID:    p.units[idx].unit.ID,
							Status:    UnitStatusSkipped,
							Skipped:   true,
						})
					}
				}
			}
			var runEarlyStopped bool
			var runStoppedBy string
			if res != nil {
				runEarlyStopped = res.EarlyStopped
				runStoppedBy = res.StoppedBy
			}
			hooks.runEnd(hookCtx, RunEndEvent{
				Phase:        scope.phase,
				CaseIndex:    scope.caseIndex,
				Duration:     time.Since(runStart),
				EarlyStopped: runEarlyStopped,
				StoppedBy:    runStoppedBy,
				Err:          err,
			})
		}
		return res, err
	}
	applyEarlyExit := func(id string, outputs ArtifactValues) (bool, error) {
		if opts.EarlyExit == nil {
			return false, nil
		}
		finalOutputs, shouldStop, err := callEarlyExit(opts.EarlyExit, id, outputs, store)
		if err != nil {
			return false, err
		}
		if ctx.Err() != nil {
			parentDone = nil
			stop()
			return false, nil
		}
		if !shouldStop {
			return false, nil
		}
		if err := validateEarlyExitOutputs(id, finalOutputs, allowedEarlyOutputs); err != nil {
			return false, err
		}
		for artifact, value := range finalOutputs {
			store[artifact] = value
		}
		earlyStopped = true
		stoppedBy = id
		stop()
		return true, nil
	}

	for {
		// Check cancellation before dispatch and before committing a completion,
		// even if a ready channel wins a select at the same instant.
		if parentDone != nil && ctx.Err() != nil {
			parentDone = nil
			stop()
		}
		for !stopped && running < maxParallel && len(ready) > 0 {
			idx := ready.Pop()
			cu := &p.units[idx]
			id := cu.unit.ID
			var dispatchTime time.Time
			var queueDur time.Duration
			unitCtx := runCtx
			if hooks != nil {
				started[idx] = true
				dispatchTime = time.Now()
				queueDur = dispatchTime.Sub(readyAt[idx])
				unitCtx = hooks.unitStart(runCtx, UnitStartEvent{
					Phase:         scope.phase,
					CaseIndex:     scope.caseIndex,
					UnitID:        id,
					QueueDuration: queueDur,
				})
			}
			inputs := make(ArtifactValues, len(cu.unit.Inputs))
			for _, artifact := range cu.unit.Inputs {
				value, ok := store[artifact]
				if !ok {
					err := fmt.Errorf("artifact %q unavailable after dependencies completed", artifact)
					recordFailure(id, err)
					emitUnitEnd(unitCtx, id, UnitStatusFailed, queueDur, time.Since(dispatchTime), false, false, &UnitError{UnitID: id, Err: err})
					stop()
					break
				}
				inputs[artifact] = value
			}
			if stopped {
				break
			}
			key := ""
			if meta := cache.metaAt(idx); meta != nil {
				candidate, ok, err := cache.keyWithMeta(meta, cu.unit, inputs)
				if err != nil {
					recordFailure(id, err)
					emitUnitEnd(unitCtx, id, UnitStatusFailed, queueDur, time.Since(dispatchTime), false, false, &UnitError{UnitID: id, Err: err})
					stop()
					break
				}
				if ctx.Err() != nil {
					emitUnitEnd(unitCtx, id, UnitStatusCanceled, queueDur, time.Since(dispatchTime), false, false, ctx.Err())
					parentDone = nil
					stop()
					break
				}
				if ok {
					key = candidate
					outputs, hit, err := cache.load(unitCtx, cu.unit, key)
					if err != nil {
						recordFailure(id, err)
						emitUnitEnd(unitCtx, id, UnitStatusFailed, queueDur, time.Since(dispatchTime), false, false, &UnitError{UnitID: id, Err: err})
						stop()
						break
					}
					if ctx.Err() != nil {
						emitUnitEnd(unitCtx, id, UnitStatusCanceled, queueDur, time.Since(dispatchTime), false, false, ctx.Err())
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
						didEarlyStop, err := applyEarlyExit(id, outputs)
						if err != nil {
							recordFailure(id, err)
							emitUnitEnd(unitCtx, id, UnitStatusFailed, queueDur, time.Since(dispatchTime), true, false, &UnitError{UnitID: id, Err: err})
							stop()
							break
						}
						if stopped && !didEarlyStop {
							emitUnitEnd(unitCtx, id, UnitStatusCanceled, queueDur, time.Since(dispatchTime), true, false, ctx.Err())
							break
						}
						emitUnitEnd(unitCtx, id, UnitStatusCached, queueDur, time.Since(dispatchTime), true, didEarlyStop, nil)
						if didEarlyStop {
							break
						}
						for _, succIdx := range cu.successors {
							remaining[succIdx]--
							if remaining[succIdx] == 0 {
								if readyAt != nil {
									readyAt[succIdx] = time.Now()
								}
								ready.Push(succIdx)
							}
						}
						continue
					}
				}
			}
			running++
			var unitReadyAt time.Time
			if readyAt != nil {
				unitReadyAt = readyAt[idx]
			}
			go func(idx int, unitCtx context.Context, doer UnitDoer, inputs ArtifactValues, key string, readyTime time.Time) {
				if hooks != nil {
					outputs, execStart, execEnd, err := callDoTimed(unitCtx, doer, inputs, slots)
					completions <- completion{
						idx:           idx,
						unitCtx:       unitCtx,
						outputs:       outputs,
						err:           err,
						key:           key,
						queueDuration: execStart.Sub(readyTime),
						duration:      execEnd.Sub(execStart),
					}
					return
				}
				outputs, err := callDo(unitCtx, doer, inputs, slots)
				completions <- completion{idx: idx, unitCtx: unitCtx, outputs: outputs, err: err, key: key}
			}(idx, unitCtx, cu.doer, inputs, key, unitReadyAt)
			if parentDone != nil && ctx.Err() != nil {
				parentDone = nil
				stop()
			}
		}

		if running == 0 {
			if earlyStopped {
				return finishRun(&RunResult{
					Artifacts:    maps.Clone(store),
					EarlyStopped: true,
					StoppedBy:    stoppedBy,
				}, nil)
			}
			if stopped {
				return finishRun(nil, runError(ctx.Err(), failures))
			}
			if completed == n {
				return finishRun(&RunResult{Artifacts: maps.Clone(store)}, nil)
			}
			return finishRun(nil, fmt.Errorf("scheduler: no runnable units with %d unfinished", n-completed))
		}

		select {
		case result := <-completions:
			running--
			cu := &p.units[result.idx]
			id := cu.unit.ID
			if parentDone != nil && ctx.Err() != nil {
				parentDone = nil
				stop()
			}
			if result.err != nil {
				// Cancellation caused by an earlier failure is not an
				// independent failure of another unit. Once early exit has
				// decided the run, in-flight errors are ignored while draining.
				recordedFailure := !earlyStopped && (!stopped || (!errors.Is(result.err, context.Canceled) &&
					(ctx.Err() == nil || !errors.Is(result.err, ctx.Err()))))
				if recordedFailure {
					recordFailure(id, result.err)
					emitUnitEnd(result.unitCtx, id, UnitStatusFailed, result.queueDuration, result.duration, false, false, &UnitError{UnitID: id, Err: result.err})
				} else {
					emitUnitEnd(result.unitCtx, id, UnitStatusCanceled, result.queueDuration, result.duration, false, false, result.err)
				}
				stop()
				continue
			}
			if stopped {
				emitUnitEnd(result.unitCtx, id, UnitStatusCanceled, result.queueDuration, result.duration, false, false, runCtx.Err())
				continue
			}
			if err := validateCompiledOutputs(cu, result.outputs); err != nil {
				recordFailure(id, err)
				emitUnitEnd(result.unitCtx, id, UnitStatusFailed, result.queueDuration, result.duration, false, false, &UnitError{UnitID: id, Err: err})
				stop()
				continue
			}
			if result.key != "" {
				if err := cache.save(result.unitCtx, result.key, result.outputs); err != nil {
					recordFailure(id, err)
					emitUnitEnd(result.unitCtx, id, UnitStatusFailed, result.queueDuration, result.duration, false, false, &UnitError{UnitID: id, Err: err})
					stop()
					continue
				}
				if ctx.Err() != nil {
					emitUnitEnd(result.unitCtx, id, UnitStatusCanceled, result.queueDuration, result.duration, false, false, ctx.Err())
					parentDone = nil
					stop()
					continue
				}
			}
			for artifact, value := range result.outputs {
				store[artifact] = value
			}
			completed++
			didEarlyStop, err := applyEarlyExit(id, result.outputs)
			if err != nil {
				recordFailure(id, err)
				emitUnitEnd(result.unitCtx, id, UnitStatusFailed, result.queueDuration, result.duration, false, false, &UnitError{UnitID: id, Err: err})
				stop()
				continue
			}
			if stopped && !didEarlyStop {
				emitUnitEnd(result.unitCtx, id, UnitStatusCanceled, result.queueDuration, result.duration, false, false, ctx.Err())
				continue
			}
			emitUnitEnd(result.unitCtx, id, UnitStatusSucceeded, result.queueDuration, result.duration, false, didEarlyStop, nil)
			if didEarlyStop {
				continue
			}
			for _, succIdx := range cu.successors {
				remaining[succIdx]--
				if remaining[succIdx] == 0 {
					if readyAt != nil {
						readyAt[succIdx] = time.Now()
					}
					ready.Push(succIdx)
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

func callDo(ctx context.Context, doer UnitDoer, inputs ArtifactValues, slots chan struct{}) (outputs ArtifactValues, err error) {
	if slots != nil {
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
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

func callDoTimed(ctx context.Context, doer UnitDoer, inputs ArtifactValues, slots chan struct{}) (outputs ArtifactValues, start, end time.Time, err error) {
	if slots != nil {
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		case <-ctx.Done():
			now := time.Now()
			return nil, now, now, ctx.Err()
		}
		start = time.Now()
		if err := ctx.Err(); err != nil {
			return nil, start, start, err
		}
	} else {
		start = time.Now()
	}
	defer func() {
		if value := recover(); value != nil {
			outputs = nil
			end = time.Now()
			err = &UnitPanicError{Value: value, Stack: string(debug.Stack())}
		}
	}()
	outputs, err = doer.Do(ctx, inputs)
	end = time.Now()
	if err != nil {
		return nil, start, end, err
	}
	return maps.Clone(outputs), start, end, nil
}

func declaredOutputs(units []dag.Unit) map[dag.ArtifactID]struct{} {
	outputs := make(map[dag.ArtifactID]struct{})
	for _, unit := range units {
		for _, id := range unit.Outputs {
			outputs[id] = struct{}{}
		}
	}
	return outputs
}

func callEarlyExit(
	fn EarlyExitFunc,
	unitID string,
	outputs ArtifactValues,
	store ArtifactValues,
) (finalOutputs ArtifactValues, stop bool, err error) {
	defer func() {
		if value := recover(); value != nil {
			finalOutputs, stop = nil, false
			err = &UnitPanicError{Value: value, Stack: string(debug.Stack())}
		}
	}()
	finalOutputs, stop = fn(unitID, maps.Clone(outputs), maps.Clone(store))
	if !stop {
		return nil, false, nil
	}
	return maps.Clone(finalOutputs), true, nil
}

func validateEarlyExitOutputs(unitID string, outputs ArtifactValues, allowed map[dag.ArtifactID]struct{}) error {
	var extra []dag.ArtifactID
	for id := range outputs {
		if _, ok := allowed[id]; !ok {
			extra = append(extra, id)
		}
	}
	if len(extra) != 0 {
		slices.Sort(extra)
		return fmt.Errorf("%w: early exit by unit %q returned undeclared output %q", ErrInvalidOutput, unitID, extra[0])
	}
	return nil
}

func validateCompiledOutputs(cu *compiledUnit, outputs ArtifactValues) error {
	for _, id := range cu.unit.Outputs {
		if _, ok := outputs[id]; !ok {
			return fmt.Errorf("%w: unit %q missing output %q", ErrInvalidOutput, cu.unit.ID, id)
		}
	}
	if len(outputs) != len(cu.unit.Outputs) {
		var extra []dag.ArtifactID
		for id := range outputs {
			if _, ok := cu.expectedOutputs[id]; !ok {
				extra = append(extra, id)
			}
		}
		slices.Sort(extra)
		return fmt.Errorf("%w: unit %q returned undeclared output %q", ErrInvalidOutput, cu.unit.ID, extra[0])
	}
	return nil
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
