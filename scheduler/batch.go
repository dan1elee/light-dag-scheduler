package scheduler

import (
	"context"
	"errors"
	"fmt"
	"slices"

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
// For repeated batch executions over the same graph and fixed shared keys,
// prefer Compile + (*Plan).CompileBatch + (*BatchPlan).Run to eliminate
// per-request partitioning, reflection, and cache setup.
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
	if opts.MaxParallel < 0 {
		return nil, fmt.Errorf("%w: negative MaxParallel", ErrInvalidRunConfig)
	}
	if len(cases) == 0 {
		return nil, fmt.Errorf("%w: at least one case is required", ErrInvalidRunConfig)
	}
	plan, err := Compile(graph, doers, CompileOptions{Cache: opts.Cache})
	if err != nil {
		return nil, err
	}
	sharedKeys := make([]dag.ArtifactID, 0, len(shared))
	for id := range shared {
		sharedKeys = append(sharedKeys, id)
	}
	slices.Sort(sharedKeys)
	bp, err := plan.CompileBatch(sharedKeys)
	if err != nil {
		return nil, err
	}
	runOpts := opts
	runOpts.Cache = nil
	return bp.Run(ctx, shared, cases, runOpts)
}

func contextOnly(err error) bool {
	if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var unitErr *UnitError
	return !errors.As(err, &unitErr)
}
