package scheduler

import (
	"context"
	"time"
)

// RunPhase identifies the execution phase reported to Hooks.
type RunPhase string

const (
	RunPhaseSingle RunPhase = "single"
	RunPhaseShared RunPhase = "shared"
	RunPhaseCase   RunPhase = "case"
)

// UnitStatus describes the final outcome of a unit within a run.
type UnitStatus string

const (
	UnitStatusSucceeded UnitStatus = "succeeded"
	UnitStatusCached    UnitStatus = "cached"
	UnitStatusSkipped   UnitStatus = "skipped"
	UnitStatusFailed    UnitStatus = "failed"
	UnitStatusCanceled  UnitStatus = "canceled"
)

// RunStartEvent describes the beginning of a graph or partition execution.
// CaseIndex is -1 for RunPhaseSingle and RunPhaseShared, and 0-based for RunPhaseCase.
type RunStartEvent struct {
	Phase     RunPhase
	CaseIndex int
	UnitCount int
}

// RunEndEvent describes the completion of a graph or partition execution.
type RunEndEvent struct {
	Phase        RunPhase
	CaseIndex    int
	Duration     time.Duration
	EarlyStopped bool
	StoppedBy    string
	Err          error
}

// UnitStartEvent describes a unit transitioning from the ready queue to execution
// (including cache lookup). QueueDuration is the time spent waiting after all
// dependencies were satisfied.
type UnitStartEvent struct {
	Phase         RunPhase
	CaseIndex     int
	UnitID        string
	QueueDuration time.Duration
}

// UnitEndEvent describes the final outcome of a unit in a run.
//
// Every unit in the graph produces exactly one OnUnitEnd event:
//   - Started units (Status succeeded, cached, failed, or canceled) first emit
//     OnUnitStart and then OnUnitEnd with the derived context from OnUnitStart.
//   - Unstarted units (Status skipped, Skipped=true) emit only OnUnitEnd when
//     the run ends due to early exit, an earlier failure, or cancellation.
//
// QueueDuration measures total scheduling wait from readiness to actual Do
// execution (including global MaxParallel slot waits in RunBatch); Duration
// measures actual execution or cache lookup time.
type UnitEndEvent struct {
	Phase         RunPhase
	CaseIndex     int
	UnitID        string
	Status        UnitStatus
	QueueDuration time.Duration
	Duration      time.Duration
	CacheHit      bool
	Skipped       bool
	EarlyStopped  bool
	Err           error
}

// Hooks observes run and unit lifecycle events for metrics, tracing, and
// diagnostics. Any nil callback is ignored.
//
// OnRunStart and OnUnitStart may return a derived context (for example, carrying
// a tracing span); returning nil preserves the incoming context. The context
// returned by OnUnitStart is passed to UnitDoer.Do and to the matching OnUnitEnd.
//
// Within a single Run, callbacks are invoked sequentially from the coordinator
// loop. In RunBatch, callbacks for different cases may be invoked concurrently
// and must be safe to reenter. Panics inside hooks are recovered so observability
// code cannot crash execution.
type Hooks struct {
	OnRunStart  func(ctx context.Context, event RunStartEvent) context.Context
	OnRunEnd    func(ctx context.Context, event RunEndEvent)
	OnUnitStart func(ctx context.Context, event UnitStartEvent) context.Context
	OnUnitEnd   func(ctx context.Context, event UnitEndEvent)
}

type runScope struct {
	phase     RunPhase
	caseIndex int
}

var singleRunScope = runScope{phase: RunPhaseSingle, caseIndex: -1}

func (h *Hooks) runStart(ctx context.Context, event RunStartEvent) context.Context {
	if h == nil || h.OnRunStart == nil {
		return ctx
	}
	return callContextHook(ctx, func() context.Context {
		return h.OnRunStart(ctx, event)
	})
}

func (h *Hooks) runEnd(ctx context.Context, event RunEndEvent) {
	if h == nil || h.OnRunEnd == nil {
		return
	}
	callVoidHook(func() {
		h.OnRunEnd(ctx, event)
	})
}

func (h *Hooks) unitStart(ctx context.Context, event UnitStartEvent) context.Context {
	if h == nil || h.OnUnitStart == nil {
		return ctx
	}
	return callContextHook(ctx, func() context.Context {
		return h.OnUnitStart(ctx, event)
	})
}

func (h *Hooks) unitEnd(ctx context.Context, event UnitEndEvent) {
	if h == nil || h.OnUnitEnd == nil {
		return
	}
	callVoidHook(func() {
		h.OnUnitEnd(ctx, event)
	})
}

func callContextHook(fallback context.Context, fn func() context.Context) (result context.Context) {
	result = fallback
	defer func() {
		if recover() != nil {
			result = fallback
		}
	}()
	if next := fn(); next != nil {
		return next
	}
	return fallback
}

func callVoidHook(fn func()) {
	defer func() {
		_ = recover()
	}()
	fn()
}
