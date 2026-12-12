package scheduler

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dan1elee/light-dag-scheduler/dag"
)

func TestRunBatchSharesOnlyInvariantUnits(t *testing.T) {
	graph := mustBuild(t, []dag.Unit{
		{ID: "source", Inputs: []dag.ArtifactID{"seed"}, Outputs: []dag.ArtifactID{"raw"}},
		{ID: "double", Inputs: []dag.ArtifactID{"raw"}, Outputs: []dag.ArtifactID{"left"}},
		{ID: "increment", Inputs: []dag.ArtifactID{"raw"}, Outputs: []dag.ArtifactID{"right"}},
		{ID: "factor", Inputs: []dag.ArtifactID{"factorSeed"}, Outputs: []dag.ArtifactID{"factor"}},
		{ID: "bonus", Outputs: []dag.ArtifactID{"bonus"}},
		{ID: "sum", Inputs: []dag.ArtifactID{"left", "right", "factor", "bonus"}, Outputs: []dag.ArtifactID{"result"}},
	})
	counts := make(map[string]*atomic.Int32)
	doers := make(map[string]UnitDoer)
	for _, unit := range graph.Units() {
		id := unit.ID
		counts[id] = new(atomic.Int32)
		doers[id] = doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			counts[id].Add(1)
			switch id {
			case "source":
				return ArtifactValues{"raw": in["seed"].(int)}, nil
			case "double":
				return ArtifactValues{"left": in["raw"].(int) * 2}, nil
			case "increment":
				return ArtifactValues{"right": in["raw"].(int) + 3}, nil
			case "factor":
				return ArtifactValues{"factor": in["factorSeed"].(int)}, nil
			case "bonus":
				return ArtifactValues{"bonus": 5}, nil
			case "sum":
				return ArtifactValues{"result": (in["left"].(int)+in["right"].(int))*in["factor"].(int) + in["bonus"].(int)}, nil
			default:
				t.Errorf("unexpected unit %q", id)
				return nil, nil
			}
		})
	}
	results, err := RunBatch(context.Background(), graph, doers,
		ArtifactValues{"factorSeed": 3},
		[]ArtifactValues{{"seed": 7}, {"seed": 8}, {"seed": 9}},
		RunOptions{MaxParallel: 3})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 3 {
		t.Fatalf("got %d results, want 3", len(results))
	}
	for i, want := range []int{77, 86, 95} {
		got := results[i].Artifacts
		if got["result"] != want || got["seed"] != i+7 || got["factorSeed"] != 3 ||
			got["bonus"] != 5 || got["factor"] != 3 {
			t.Errorf("case %d artifacts = %v, want result %d", i, got, want)
		}
	}
	for id, want := range map[string]int32{
		"bonus": 1, "factor": 1, "source": 3, "double": 3, "increment": 3, "sum": 3,
	} {
		if got := counts[id].Load(); got != want {
			t.Errorf("%s ran %d times, want %d", id, got, want)
		}
	}
	results[0].Artifacts["bonus"] = 100
	if results[1].Artifacts["bonus"] != 5 {
		t.Error("per-case result maps should be independent")
	}
}

func TestRunBatchDoesNotCompareValuesForDeduplication(t *testing.T) {
	graph := mustBuild(t, []dag.Unit{
		{ID: "varying", Inputs: []dag.ArtifactID{"seed"}, Outputs: []dag.ArtifactID{"out"}},
	})
	var calls atomic.Int32
	doers := map[string]UnitDoer{
		"varying": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			calls.Add(1)
			return ArtifactValues{"out": in["seed"]}, nil
		}),
	}
	results, err := RunBatch(context.Background(), graph, doers, nil,
		[]ArtifactValues{{"seed": []int{1}}, {"seed": []int{1}}}, RunOptions{MaxParallel: 2})
	if err != nil || len(results) != 2 || calls.Load() != 2 {
		t.Errorf("RunBatch() = (%v, %v), calls = %d", results, err, calls.Load())
	}
}

func TestRunBatchSuppliesFixedInputsUsedOnlyByVariantUnits(t *testing.T) {
	graph := mustBuild(t, []dag.Unit{
		{ID: "mix", Inputs: []dag.ArtifactID{"seed", "fixed"}, Outputs: []dag.ArtifactID{"result"}},
	})
	doers := map[string]UnitDoer{
		"mix": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			if len(in) != 2 {
				t.Errorf("mix inputs = %v", in)
			}
			return ArtifactValues{"result": in["seed"].(int) + in["fixed"].(int)}, nil
		}),
	}
	results, err := RunBatch(context.Background(), graph, doers, ArtifactValues{"fixed": 10},
		[]ArtifactValues{{"seed": 1}, {"seed": 2}}, RunOptions{})
	if err != nil || len(results) != 2 || results[0].Artifacts["result"] != 11 ||
		results[1].Artifacts["result"] != 12 {
		t.Errorf("RunBatch() = (%v, %v)", results, err)
	}
}

func TestRunBatchSnapshotsInputMapsBeforeWork(t *testing.T) {
	graph := mustBuild(t, []dag.Unit{
		{ID: "shared", Inputs: []dag.ArtifactID{"fixed"}, Outputs: []dag.ArtifactID{"base"}},
		{ID: "case", Inputs: []dag.ArtifactID{"seed", "base"}, Outputs: []dag.ArtifactID{"result"}},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := make(chan struct{})
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	doers := map[string]UnitDoer{
		"shared": doFunc(func(ctx context.Context, in ArtifactValues) (ArtifactValues, error) {
			close(started)
			select {
			case <-release:
				return ArtifactValues{"base": in["fixed"]}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}),
		"case": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			return ArtifactValues{"result": in["seed"].(int) + in["base"].(int)}, nil
		}),
	}
	shared := ArtifactValues{"fixed": 10}
	cases := []ArtifactValues{{"seed": 1}}
	done := make(chan struct {
		results []*RunResult
		err     error
	}, 1)
	go func() {
		results, err := RunBatch(ctx, graph, doers, shared, cases, RunOptions{})
		done <- struct {
			results []*RunResult
			err     error
		}{results, err}
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("timed out waiting for shared unit")
	}
	shared["fixed"] = 100
	cases[0]["seed"] = 100
	close(release)
	select {
	case outcome := <-done:
		if outcome.err != nil || len(outcome.results) != 1 || outcome.results[0] == nil ||
			outcome.results[0].Artifacts["result"] != 11 ||
			outcome.results[0].Artifacts["fixed"] != 10 ||
			outcome.results[0].Artifacts["seed"] != 1 {
			t.Errorf("RunBatch() = (%v, %v), want original input values", outcome.results, outcome.err)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for batch")
	}
}

func TestRunBatchAllSharedAndEmptyGraph(t *testing.T) {
	graph := mustBuild(t, []dag.Unit{
		{ID: "fixed", Inputs: []dag.ArtifactID{"value"}, Outputs: []dag.ArtifactID{"out"}},
	})
	var calls atomic.Int32
	results, err := RunBatch(context.Background(), graph, map[string]UnitDoer{
		"fixed": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			calls.Add(1)
			return ArtifactValues{"out": in["value"]}, nil
		}),
	}, ArtifactValues{"value": nil}, []ArtifactValues{nil, nil}, RunOptions{})
	if err != nil || len(results) != 2 || calls.Load() != 1 {
		t.Fatalf("RunBatch() = (%v, %v), calls = %d", results, err, calls.Load())
	}
	for _, result := range results {
		if value, ok := result.Artifacts["out"]; !ok || value != nil {
			t.Errorf("nil value lost: %v", result.Artifacts)
		}
	}
	results[0].Artifacts["out"] = 99
	if results[1].Artifacts["out"] != nil {
		t.Error("shared result maps should be independent")
	}
	empty := mustBuild(t, nil)
	results, err = RunBatch(context.Background(), empty, nil, nil, []ArtifactValues{nil, nil}, RunOptions{})
	if err != nil || len(results) != 2 || results[0].Artifacts == nil ||
		len(results[0].Artifacts) != 0 || results[1].Artifacts == nil {
		t.Errorf("empty RunBatch() = (%v, %v)", results, err)
	}
}

func TestRunBatchRejectsInvalidInputsBeforeDo(t *testing.T) {
	graph := mustBuild(t, []dag.Unit{
		{ID: "a", Inputs: []dag.ArtifactID{"seed", "fixed"}},
	})
	var called atomic.Bool
	doers := map[string]UnitDoer{
		"a": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			called.Store(true)
			return nil, nil
		}),
	}
	for _, tt := range []struct {
		name   string
		shared ArtifactValues
		cases  []ArtifactValues
	}{
		{"no cases", ArtifactValues{"fixed": 1}, nil},
		{"missing per-case value", ArtifactValues{"fixed": 1}, []ArtifactValues{{"seed": 1}, nil}},
		{"extra per-case value", ArtifactValues{"fixed": 1}, []ArtifactValues{{"seed": 1, "extra": 2}}},
		{"overlap", ArtifactValues{"fixed": 1}, []ArtifactValues{{"seed": 1, "fixed": 1}}},
		{"extra shared value", ArtifactValues{"fixed": 1, "extra": 2}, []ArtifactValues{{"seed": 1}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			result, err := RunBatch(context.Background(), graph, doers, tt.shared, tt.cases, RunOptions{})
			if result != nil || !errors.Is(err, ErrInvalidRunConfig) || called.Load() {
				t.Errorf("RunBatch() = (%v, %v), called = %v", result, err, called.Load())
			}
		})
	}
	for _, tt := range []struct {
		name  string
		ctx   context.Context
		graph *dag.Graph
		doers map[string]UnitDoer
		opts  RunOptions
	}{
		{"nil context", nil, graph, doers, RunOptions{}},
		{"nil graph", context.Background(), nil, doers, RunOptions{}},
		{"unbuilt graph", context.Background(), &dag.Graph{}, doers, RunOptions{}},
		{"missing Do", context.Background(), graph, nil, RunOptions{}},
		{"negative concurrency", context.Background(), graph, doers, RunOptions{MaxParallel: -1}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			result, err := RunBatch(tt.ctx, tt.graph, tt.doers, ArtifactValues{"fixed": 1},
				[]ArtifactValues{{"seed": 1}}, tt.opts)
			if result != nil || !errors.Is(err, ErrInvalidRunConfig) || called.Load() {
				t.Errorf("RunBatch() = (%v, %v), called = %v", result, err, called.Load())
			}
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	result, err := RunBatch(ctx, graph, doers, ArtifactValues{"fixed": 1},
		[]ArtifactValues{{"seed": 1}}, RunOptions{})
	if result != nil || !errors.Is(err, context.Canceled) || called.Load() {
		t.Errorf("pre-canceled RunBatch() = (%v, %v), called = %v", result, err, called.Load())
	}
}

func TestRunBatchIsolatesCaseFailureAndKeepsOtherCases(t *testing.T) {
	graph := mustBuild(t, []dag.Unit{
		{ID: "shared", Outputs: []dag.ArtifactID{"constant"}},
		{ID: "varying", Inputs: []dag.ArtifactID{"seed", "constant"}, Outputs: []dag.ArtifactID{"out"}},
	})
	cause := errors.New("bad seed")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	failedReturned := make(chan struct{})
	var sharedCalls atomic.Int32
	doers := map[string]UnitDoer{
		"shared": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			sharedCalls.Add(1)
			return ArtifactValues{"constant": 1}, nil
		}),
		"varying": doFunc(func(ctx context.Context, in ArtifactValues) (ArtifactValues, error) {
			if in["seed"] == 2 {
				close(failedReturned)
				return nil, cause
			}
			// Wait until case 1 has already failed to verify other cases are not canceled.
			select {
			case <-failedReturned:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return ArtifactValues{"out": in["seed"]}, nil
		}),
	}
	results, err := RunBatch(ctx, graph, doers, nil,
		[]ArtifactValues{{"seed": 1}, {"seed": 2}, {"seed": 3}}, RunOptions{MaxParallel: 3})
	var caseErr *CaseError
	if len(results) != 3 || !errors.Is(err, cause) || !errors.As(err, &caseErr) ||
		caseErr.Index != 1 || sharedCalls.Load() != 1 {
		t.Fatalf("RunBatch() = (%v, %v), case = %v, shared calls = %d",
			results, err, caseErr, sharedCalls.Load())
	}
	if results[0] == nil || results[0].Err != nil || results[0].Artifacts["out"] != 1 {
		t.Errorf("case 0 result = %+v, want out=1", results[0])
	}
	if results[1] == nil || !errors.Is(results[1].Err, cause) || results[1].Artifacts != nil {
		t.Errorf("case 1 result = %+v, want Err=%v and nil Artifacts", results[1], cause)
	}
	if results[2] == nil || results[2].Err != nil || results[2].Artifacts["out"] != 3 {
		t.Errorf("case 2 result = %+v, want out=3", results[2])
	}
	doers["shared"] = doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
		return nil, cause
	})
	results, err = RunBatch(context.Background(), graph, doers, nil,
		[]ArtifactValues{{"seed": 1}}, RunOptions{})
	if results != nil || !errors.Is(err, cause) || errors.As(err, &caseErr) {
		t.Errorf("shared failure = (%v, %v), should not have a case index", results, err)
	}
}

func TestRunBatchIsolatesMultipleCaseFailuresInIndexOrder(t *testing.T) {
	graph := mustBuild(t, []dag.Unit{
		{ID: "varying", Inputs: []dag.ArtifactID{"seed"}, Outputs: []dag.ArtifactID{"out"}},
	})
	errZero, errTwo := errors.New("case0 failed"), errors.New("case2 failed")
	doers := map[string]UnitDoer{
		"varying": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			switch in["seed"] {
			case 0:
				return nil, errZero
			case 2:
				return nil, errTwo
			default:
				return ArtifactValues{"out": in["seed"]}, nil
			}
		}),
	}
	results, err := RunBatch(context.Background(), graph, doers, nil,
		[]ArtifactValues{{"seed": 0}, {"seed": 1}, {"seed": 2}}, RunOptions{MaxParallel: 3})
	if len(results) != 3 || !errors.Is(err, errZero) || !errors.Is(err, errTwo) {
		t.Fatalf("RunBatch() = (%+v, %v)", results, err)
	}
	if !errors.Is(results[0].Err, errZero) || results[0].Artifacts != nil {
		t.Errorf("case 0 = %+v", results[0])
	}
	if results[1].Err != nil || results[1].Artifacts["out"] != 1 {
		t.Errorf("case 1 = %+v", results[1])
	}
	if !errors.Is(results[2].Err, errTwo) || results[2].Artifacts != nil {
		t.Errorf("case 2 = %+v", results[2])
	}
}

func TestRunBatchGlobalConcurrencyLimit(t *testing.T) {
	graph := mustBuild(t, []dag.Unit{
		{ID: "a", Inputs: []dag.ArtifactID{"seed"}, Outputs: []dag.ArtifactID{"a"}},
		{ID: "b", Inputs: []dag.ArtifactID{"seed"}, Outputs: []dag.ArtifactID{"b"}},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := make(chan struct{}, 6)
	release := make(chan struct{})
	var active, maximum atomic.Int32
	do := doFunc(func(ctx context.Context, in ArtifactValues) (ArtifactValues, error) {
		count := active.Add(1)
		for {
			maximumSeen := maximum.Load()
			if count <= maximumSeen || maximum.CompareAndSwap(maximumSeen, count) {
				break
			}
		}
		started <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
			active.Add(-1)
			return nil, ctx.Err()
		}
		active.Add(-1)
		if _, ok := in["seed"]; !ok {
			t.Error("missing seed")
		}
		return ArtifactValues{"a": 1}, nil
	})
	doers := map[string]UnitDoer{
		"a": do,
		"b": doFunc(func(ctx context.Context, in ArtifactValues) (ArtifactValues, error) {
			// Share the synchronization but return b's declared output.
			_, err := do.Do(ctx, in)
			return ArtifactValues{"b": 2}, err
		}),
	}
	done := make(chan error, 1)
	go func() {
		_, err := RunBatch(ctx, graph, doers, nil,
			[]ArtifactValues{{"seed": 1}, {"seed": 2}, {"seed": 3}}, RunOptions{MaxParallel: 2})
		done <- err
	}()
	for range 2 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("timed out waiting for two concurrent Do calls")
		}
	}
	for range 2 {
		release <- struct{}{}
	}
	for range 4 {
		select {
		case <-started:
			release <- struct{}{}
		case <-ctx.Done():
			t.Fatal("timed out waiting for remaining batch work")
		}
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for RunBatch")
	}
	if got := maximum.Load(); got != 2 {
		t.Errorf("max concurrent Do calls = %d, want 2", got)
	}
}

func TestRunBatchParentCancellation(t *testing.T) {
	graph := mustBuild(t, []dag.Unit{
		{ID: "varying", Inputs: []dag.ArtifactID{"seed"}, Outputs: []dag.ArtifactID{"out"}},
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	waitCtx, stopWaiting := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopWaiting()
	started := make(chan struct{})
	doers := map[string]UnitDoer{
		"varying": doFunc(func(ctx context.Context, _ ArtifactValues) (ArtifactValues, error) {
			select {
			case started <- struct{}{}:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}),
	}
	done := make(chan error, 1)
	go func() {
		_, err := RunBatch(ctx, graph, doers, nil,
			[]ArtifactValues{{"seed": 1}, {"seed": 2}}, RunOptions{MaxParallel: 2})
		done <- err
	}()
	select {
	case <-started:
		cancel()
	case <-waitCtx.Done():
		t.Fatal("timed out waiting for case to start")
	}
	select {
	case err := <-done:
		var caseErr *CaseError
		if !errors.Is(err, context.Canceled) || errors.As(err, &caseErr) {
			t.Errorf("RunBatch error = %v, want parent cancellation only", err)
		}
	case <-waitCtx.Done():
		t.Fatal("timed out waiting for canceled batch")
	}
}

func TestRunBatchCapsLargeParallelLimit(t *testing.T) {
	graph := mustBuild(t, []dag.Unit{
		{ID: "a", Inputs: []dag.ArtifactID{"seed"}},
	})
	results, err := RunBatch(context.Background(), graph, map[string]UnitDoer{
		"a": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			return nil, nil
		}),
	}, nil, []ArtifactValues{{"seed": 1}}, RunOptions{MaxParallel: 1 << 30})
	if err != nil || len(results) != 1 {
		t.Errorf("RunBatch() = (%v, %v)", results, err)
	}
}
