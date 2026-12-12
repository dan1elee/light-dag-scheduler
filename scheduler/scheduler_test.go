package scheduler

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dan1elee/light-dag-scheduler/dag"
)

type doFunc func(context.Context, ArtifactValues) (ArtifactValues, error)

func (f doFunc) Do(ctx context.Context, inputs ArtifactValues) (ArtifactValues, error) {
	return f(ctx, inputs)
}

type pointerDoer struct{}

func (*pointerDoer) Do(context.Context, ArtifactValues) (ArtifactValues, error) {
	return nil, nil
}

func mustBuild(t *testing.T, units []dag.Unit) *dag.Graph {
	t.Helper()
	registry := dag.NewArtifactRegistry()
	for _, unit := range units {
		for _, id := range unit.Inputs {
			if _, err := registry.Register(id.String()); err != nil {
				t.Fatal(err)
			}
		}
		for _, id := range unit.Outputs {
			if _, err := registry.Register(id.String()); err != nil {
				t.Fatal(err)
			}
		}
	}
	graph, err := dag.Build(registry, units, dag.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return graph
}

type runOutcome struct {
	result *RunResult
	err    error
}

func runAsync(ctx context.Context, g *dag.Graph, doers map[string]UnitDoer, external ArtifactValues, opts RunOptions) <-chan runOutcome {
	done := make(chan runOutcome, 1)
	go func() {
		result, err := Run(ctx, g, doers, external, opts)
		done <- runOutcome{result, err}
	}()
	return done
}

func awaitStart(t *testing.T, ctx context.Context, started <-chan string) string {
	t.Helper()
	select {
	case id := <-started:
		return id
	case <-ctx.Done():
		t.Fatal("timed out waiting for a unit")
		return ""
	}
}

func awaitRun(t *testing.T, ctx context.Context, done <-chan runOutcome) runOutcome {
	t.Helper()
	select {
	case result := <-done:
		return result
	case <-ctx.Done():
		t.Fatal("timed out waiting for Run")
		return runOutcome{}
	}
}

func TestRunPassesDeclaredInputsAndAllArtifacts(t *testing.T) {
	g := mustBuild(t, []dag.Unit{
		{ID: "source", Inputs: []dag.ArtifactID{"seed"}, Outputs: []dag.ArtifactID{"a", "b"}},
		{ID: "left", Inputs: []dag.ArtifactID{"a"}, Outputs: []dag.ArtifactID{"l"}},
		{ID: "right", Inputs: []dag.ArtifactID{"b"}, Outputs: []dag.ArtifactID{"r"}},
		{ID: "join", Inputs: []dag.ArtifactID{"l", "r"}, Outputs: []dag.ArtifactID{"result"}},
	})
	external := ArtifactValues{"seed": 3}
	doers := map[string]UnitDoer{
		"source": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			if len(in) != 1 || in["seed"] != 3 {
				t.Errorf("source inputs = %v", in)
			}
			in["seed"] = -1
			return ArtifactValues{"a": 4, "b": 5}, nil
		}),
		"left": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			if len(in) != 1 || in["a"] != 4 {
				t.Errorf("left inputs = %v", in)
			}
			return ArtifactValues{"l": 8}, nil
		}),
		"right": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			if len(in) != 1 || in["b"] != 5 {
				t.Errorf("right inputs = %v", in)
			}
			return ArtifactValues{"r": 10}, nil
		}),
		"join": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			if len(in) != 2 || in["l"] != 8 || in["r"] != 10 {
				t.Errorf("join inputs = %v", in)
			}
			return ArtifactValues{"result": 18}, nil
		}),
	}
	result, err := Run(context.Background(), g, doers, external, RunOptions{MaxParallel: 2})
	if err != nil {
		t.Fatal(err)
	}
	want := ArtifactValues{"seed": 3, "a": 4, "b": 5, "l": 8, "r": 10, "result": 18}
	if !reflect.DeepEqual(result.Artifacts, want) {
		t.Errorf("Artifacts = %v, want %v", result.Artifacts, want)
	}
	result.Artifacts["seed"] = 99
	if external["seed"] != 3 {
		t.Error("RunResult mutated caller's map")
	}
}

func TestRunStartsDependentUnitBeforeUnrelatedWorkFinishes(t *testing.T) {
	g := mustBuild(t, []dag.Unit{
		{ID: "a", Outputs: []dag.ArtifactID{"x"}},
		{ID: "b"},
		{ID: "c", Inputs: []dag.ArtifactID{"x"}, Outputs: []dag.ArtifactID{"done"}},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := make(chan string, 3)
	releaseA, releaseB := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-releaseA:
		default:
			close(releaseA)
		}
		select {
		case <-releaseB:
		default:
			close(releaseB)
		}
	}()
	doers := map[string]UnitDoer{
		"a": doFunc(func(ctx context.Context, _ ArtifactValues) (ArtifactValues, error) {
			started <- "a"
			select {
			case <-releaseA:
				return ArtifactValues{"x": 1}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}),
		"b": doFunc(func(ctx context.Context, _ ArtifactValues) (ArtifactValues, error) {
			started <- "b"
			select {
			case <-releaseB:
				return nil, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}),
		"c": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			started <- "c"
			if in["x"] != 1 {
				t.Errorf("c inputs = %v", in)
			}
			return ArtifactValues{"done": true}, nil
		}),
	}
	done := runAsync(ctx, g, doers, nil, RunOptions{MaxParallel: 2})
	first, second := awaitStart(t, ctx, started), awaitStart(t, ctx, started)
	if (first != "a" || second != "b") && (first != "b" || second != "a") {
		t.Fatalf("initial units = %q, %q, want a and b", first, second)
	}
	close(releaseA)
	if id := awaitStart(t, ctx, started); id != "c" {
		t.Errorf("started = %q while b is running, want c", id)
	}
	select {
	case result := <-done:
		t.Fatalf("Run returned before b: %v", result.err)
	default:
	}
	close(releaseB)
	outcome := awaitRun(t, ctx, done)
	if outcome.err != nil || outcome.result == nil || outcome.result.Artifacts["done"] != true {
		t.Errorf("Run() = (%v, %v)", outcome.result, outcome.err)
	}
}

func TestRunConcurrencyLimitAndIDOrder(t *testing.T) {
	g := mustBuild(t, []dag.Unit{{ID: "c"}, {ID: "a"}, {ID: "b"}})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := make(chan string, 3)
	release := make(chan struct{})
	var active, maxActive atomic.Int32
	doers := make(map[string]UnitDoer)
	for _, unit := range g.Units() {
		id := unit.ID
		doers[id] = doFunc(func(ctx context.Context, _ ArtifactValues) (ArtifactValues, error) {
			n := active.Add(1)
			if n > maxActive.Load() {
				maxActive.Store(n)
			}
			started <- id
			select {
			case <-release:
				active.Add(-1)
				return nil, nil
			case <-ctx.Done():
				active.Add(-1)
				return nil, ctx.Err()
			}
		})
	}
	done := runAsync(ctx, g, doers, nil, RunOptions{MaxParallel: 1})
	for _, want := range []string{"a", "b", "c"} {
		if got := awaitStart(t, ctx, started); got != want {
			t.Errorf("started %q, want %q", got, want)
		}
		release <- struct{}{}
	}
	if outcome := awaitRun(t, ctx, done); outcome.err != nil {
		t.Fatal(outcome.err)
	}
	if got := maxActive.Load(); got != 1 {
		t.Errorf("maximum concurrency = %d, want 1", got)
	}
}

func TestRunPublishesAllOutputsTogether(t *testing.T) {
	g := mustBuild(t, []dag.Unit{
		{ID: "source", Outputs: []dag.ArtifactID{"x", "y"}},
		{ID: "consumer", Inputs: []dag.ArtifactID{"x", "y"}, Outputs: []dag.ArtifactID{"done"}},
	})
	called := 0
	doers := map[string]UnitDoer{
		"source": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			return ArtifactValues{"x": nil, "y": 2}, nil
		}),
		"consumer": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			called++
			value, ok := in["x"]
			if len(in) != 2 || !ok || value != nil || in["y"] != 2 {
				t.Errorf("consumer inputs = %v", in)
			}
			return ArtifactValues{"done": true}, nil
		}),
	}
	result, err := Run(context.Background(), g, doers, nil, RunOptions{})
	if err != nil || result == nil || result.Artifacts["done"] != true || called != 1 {
		t.Errorf("Run() = (%v, %v), consumer called %d times", result, err, called)
	}
	for _, tc := range []struct {
		name string
		out  ArtifactValues
	}{
		{"missing", ArtifactValues{"x": 1}},
		{"extra", ArtifactValues{"x": 1, "y": 2, "extra": 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doers["source"] = doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
				return tc.out, nil
			})
			result, err := Run(context.Background(), g, doers, nil, RunOptions{})
			var unitErr *UnitError
			if result != nil || !errors.Is(err, ErrInvalidOutput) ||
				!errors.As(err, &unitErr) || unitErr.UnitID != "source" || called != 1 {
				t.Errorf("Run() = (%v, %v), consumer called %d times", result, err, called)
			}
		})
	}
}

func TestRunValidatesConfigurationBeforeDo(t *testing.T) {
	g := mustBuild(t, []dag.Unit{{ID: "a", Inputs: []dag.ArtifactID{"seed"}}})
	calls := 0
	good := doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
		calls++
		return nil, nil
	})
	var typedNil *pointerDoer
	for _, tc := range []struct {
		name     string
		ctx      context.Context
		graph    *dag.Graph
		doers    map[string]UnitDoer
		external ArtifactValues
		opts     RunOptions
	}{
		{"nil context", nil, g, map[string]UnitDoer{"a": good}, ArtifactValues{"seed": 1}, RunOptions{}},
		{"nil graph", context.Background(), nil, nil, nil, RunOptions{}},
		{"unbuilt graph", context.Background(), &dag.Graph{}, nil, nil, RunOptions{}},
		{"negative concurrency", context.Background(), g, map[string]UnitDoer{"a": good}, ArtifactValues{"seed": 1}, RunOptions{MaxParallel: -1}},
		{"missing Do", context.Background(), g, nil, ArtifactValues{"seed": 1}, RunOptions{}},
		{"nil Do", context.Background(), g, map[string]UnitDoer{"a": nil}, ArtifactValues{"seed": 1}, RunOptions{}},
		{"typed nil Do", context.Background(), g, map[string]UnitDoer{"a": typedNil}, ArtifactValues{"seed": 1}, RunOptions{}},
		{"extra Do", context.Background(), g, map[string]UnitDoer{"a": good, "z": good}, ArtifactValues{"seed": 1}, RunOptions{}},
		{"missing external", context.Background(), g, map[string]UnitDoer{"a": good}, nil, RunOptions{}},
		{"extra external", context.Background(), g, map[string]UnitDoer{"a": good}, ArtifactValues{"seed": nil, "extra": 1}, RunOptions{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := Run(tc.ctx, tc.graph, tc.doers, tc.external, tc.opts)
			if result != nil || !errors.Is(err, ErrInvalidRunConfig) {
				t.Errorf("Run() = (%v, %v), want invalid configuration", result, err)
			}
		})
	}
	if calls != 0 {
		t.Errorf("invalid configuration invoked Do %d times", calls)
	}
}

func TestRunEmptyGraphAndAlreadyCanceled(t *testing.T) {
	g := mustBuild(t, nil)
	result, err := Run(context.Background(), g, nil, nil, RunOptions{})
	if err != nil || result == nil || result.Artifacts == nil || len(result.Artifacts) != 0 {
		t.Errorf("empty Run() = (%v, %v)", result, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called := false
	g = mustBuild(t, []dag.Unit{{ID: "a"}})
	result, err = Run(ctx, g, map[string]UnitDoer{
		"a": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			called = true
			return nil, nil
		}),
	}, nil, RunOptions{})
	if result != nil || !errors.Is(err, context.Canceled) || called {
		t.Errorf("canceled Run() = (%v, %v), called = %v", result, err, called)
	}
}

func TestRunFailureCancelsSiblingAndSkipsDescendants(t *testing.T) {
	g := mustBuild(t, []dag.Unit{
		{ID: "a", Outputs: []dag.ArtifactID{"x"}},
		{ID: "b"},
		{ID: "c", Inputs: []dag.ArtifactID{"x"}},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	bStarted, bCanceled := make(chan struct{}), make(chan struct{})
	var cCalled atomic.Bool
	cause := errors.New("a failed")
	doers := map[string]UnitDoer{
		"a": doFunc(func(ctx context.Context, _ ArtifactValues) (ArtifactValues, error) {
			select {
			case <-bStarted:
				return nil, cause
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}),
		"b": doFunc(func(ctx context.Context, _ ArtifactValues) (ArtifactValues, error) {
			close(bStarted)
			<-ctx.Done()
			close(bCanceled)
			return nil, ctx.Err()
		}),
		"c": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			cCalled.Store(true)
			return nil, nil
		}),
	}
	outcome := awaitRun(t, ctx, runAsync(ctx, g, doers, nil, RunOptions{MaxParallel: 2}))
	if outcome.result != nil || !errors.Is(outcome.err, cause) || cCalled.Load() {
		t.Errorf("Run() = (%v, %v), c called = %v", outcome.result, outcome.err, cCalled.Load())
	}
	select {
	case <-bCanceled:
	default:
		t.Error("Run returned before sibling exited")
	}
	if errors.Is(outcome.err, context.Canceled) {
		t.Errorf("internal cancellation incorrectly reported: %v", outcome.err)
	}
}

func TestRunParentCancellation(t *testing.T) {
	g := mustBuild(t, []dag.Unit{{ID: "a"}})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	waitCtx, stopWaiting := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopWaiting()
	started := make(chan string, 1)
	doers := map[string]UnitDoer{
		"a": doFunc(func(ctx context.Context, _ ArtifactValues) (ArtifactValues, error) {
			started <- "a"
			<-ctx.Done()
			return nil, ctx.Err()
		}),
	}
	done := runAsync(ctx, g, doers, nil, RunOptions{})
	awaitStart(t, waitCtx, started)
	cancel()
	outcome := awaitRun(t, waitCtx, done)
	var unitErr *UnitError
	if outcome.result != nil || !errors.Is(outcome.err, context.Canceled) ||
		errors.As(outcome.err, &unitErr) {
		t.Errorf("Run() = (%v, %v), want parent cancellation only", outcome.result, outcome.err)
	}
}

func TestRunRecoversPanic(t *testing.T) {
	g := mustBuild(t, []dag.Unit{{ID: "a"}})
	result, err := Run(context.Background(), g, map[string]UnitDoer{
		"a": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			panic("broken")
		}),
	}, nil, RunOptions{})
	var unitErr *UnitError
	var panicErr *UnitPanicError
	if result != nil || !errors.As(err, &unitErr) || unitErr.UnitID != "a" ||
		!errors.As(err, &panicErr) || panicErr.Value != "broken" ||
		!strings.Contains(panicErr.Stack, "TestRunRecoversPanic") {
		t.Errorf("Run() = (%v, %v), unit = %v, panic = %v", result, err, unitErr, panicErr)
	}
}

func TestRunJoinsIndependentFailuresInIDOrder(t *testing.T) {
	g := mustBuild(t, []dag.Unit{{ID: "b"}, {ID: "a"}})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := make(chan string, 2)
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	errA, errB := errors.New("A"), errors.New("B")
	doers := map[string]UnitDoer{
		"a": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			started <- "a"
			<-release
			return nil, errA
		}),
		"b": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			started <- "b"
			<-release
			return nil, errB
		}),
	}
	done := runAsync(ctx, g, doers, nil, RunOptions{MaxParallel: 2})
	awaitStart(t, ctx, started)
	awaitStart(t, ctx, started)
	close(release)
	outcome := awaitRun(t, ctx, done)
	if outcome.result != nil || !errors.Is(outcome.err, errA) || !errors.Is(outcome.err, errB) ||
		strings.Index(outcome.err.Error(), `unit "a"`) > strings.Index(outcome.err.Error(), `unit "b"`) {
		t.Errorf("Run() = (%v, %v), want both failures in unit ID order", outcome.result, outcome.err)
	}
}

func TestRunCanReuseGraphIndependently(t *testing.T) {
	g := mustBuild(t, []dag.Unit{
		{ID: "a", Inputs: []dag.ArtifactID{"in"}, Outputs: []dag.ArtifactID{"out"}},
	})
	doers := map[string]UnitDoer{
		"a": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			return ArtifactValues{"out": in["in"]}, nil
		}),
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	first := runAsync(ctx, g, doers, ArtifactValues{"in": 1}, RunOptions{})
	second := runAsync(ctx, g, doers, ArtifactValues{"in": 2}, RunOptions{})
	a, b := awaitRun(t, ctx, first), awaitRun(t, ctx, second)
	if a.err != nil || b.err != nil || a.result == nil || b.result == nil ||
		a.result.Artifacts["out"] != 1 || b.result.Artifacts["out"] != 2 {
		t.Errorf("runs = (%v, %v), (%v, %v)", a.result, a.err, b.result, b.err)
	}
}
