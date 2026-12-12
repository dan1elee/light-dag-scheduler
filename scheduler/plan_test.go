package scheduler

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/dan1elee/light-dag-scheduler/dag"
)

func TestCompileAndPlanConcurrentReuseAndCacheOverride(t *testing.T) {
	g := mustBuild(t, []dag.Unit{
		{ID: "source", Inputs: []dag.ArtifactID{"seed"}, Outputs: []dag.ArtifactID{"raw"}},
		{ID: "double", Inputs: []dag.ArtifactID{"raw"}, Outputs: []dag.ArtifactID{"left"}},
		{ID: "inc", Inputs: []dag.ArtifactID{"raw"}, Outputs: []dag.ArtifactID{"right"}},
		{ID: "sum", Inputs: []dag.ArtifactID{"left", "right"}, Outputs: []dag.ArtifactID{"result"}},
	})
	var sourceCalls atomic.Int32
	doers := map[string]UnitDoer{
		"source": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			sourceCalls.Add(1)
			return ArtifactValues{"raw": in["seed"].(int)}, nil
		}),
		"double": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			return ArtifactValues{"left": in["raw"].(int) * 2}, nil
		}),
		"inc": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			return ArtifactValues{"right": in["raw"].(int) + 3}, nil
		}),
		"sum": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			return ArtifactValues{"result": in["left"].(int) + in["right"].(int)}, nil
		}),
	}
	store := NewMemoryCache()
	plan, err := Compile(g, doers, CompileOptions{
		Cache: &CacheOptions{
			Enabled: true,
			Store:   store,
			Units:   []string{"source", "sum"},
			Version: "v1",
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for i := range 32 {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			seed := n % 4
			res, err := plan.Run(context.Background(), ArtifactValues{"seed": seed}, RunOptions{MaxParallel: 2})
			if err != nil {
				errs <- err
				return
			}
			want := seed*2 + (seed + 3)
			if res.Artifacts["result"] != want {
				errs <- fmt.Errorf("seed=%d: got %v, want %d", seed, res.Artifacts["result"], want)
				return
			}
			errs <- nil
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}

	// Explicitly disabling cache per run bypasses the compiled cache.
	before := sourceCalls.Load()
	res, err := plan.Run(context.Background(), ArtifactValues{"seed": 1}, RunOptions{
		Cache: &CacheOptions{Enabled: false},
	})
	if err != nil || res.Artifacts["result"] != 6 || sourceCalls.Load() != before+1 {
		t.Fatalf("cache override disable: res=%+v err=%v calls=%d->%d", res, err, before, sourceCalls.Load())
	}

	// Reusing compiled cache again hits without calling source.
	before = sourceCalls.Load()
	res, err = plan.Run(context.Background(), ArtifactValues{"seed": 1}, RunOptions{})
	if err != nil || res.Artifacts["result"] != 6 || sourceCalls.Load() != before {
		t.Fatalf("compiled cache hit: res=%+v err=%v calls=%d->%d", res, err, before, sourceCalls.Load())
	}
}

func TestPlanAndBatchPlanRejectInvalidConfigs(t *testing.T) {
	g := mustBuild(t, []dag.Unit{
		{ID: "a", Inputs: []dag.ArtifactID{"fixed", "seed"}, Outputs: []dag.ArtifactID{"out"}},
	})
	good := doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
		return ArtifactValues{"out": in["seed"]}, nil
	})
	doers := map[string]UnitDoer{"a": good}

	if _, err := Compile(nil, doers, CompileOptions{}); !errors.Is(err, ErrInvalidRunConfig) {
		t.Errorf("Compile(nil graph) = %v", err)
	}
	if _, err := Compile(&dag.Graph{}, doers, CompileOptions{}); !errors.Is(err, ErrInvalidRunConfig) {
		t.Errorf("Compile(unbuilt graph) = %v", err)
	}
	if _, err := Compile(g, nil, CompileOptions{}); !errors.Is(err, ErrInvalidRunConfig) {
		t.Errorf("Compile(missing doer) = %v", err)
	}
	if _, err := Compile(g, map[string]UnitDoer{"a": good, "extra": good}, CompileOptions{}); !errors.Is(err, ErrInvalidRunConfig) {
		t.Errorf("Compile(extra doer) = %v", err)
	}
	if _, err := Compile(g, doers, CompileOptions{Cache: &CacheOptions{Enabled: true}}); !errors.Is(err, ErrInvalidRunConfig) {
		t.Errorf("Compile(invalid cache) = %v", err)
	}

	var nilPlan *Plan
	var zeroPlan Plan
	if _, err := nilPlan.Run(context.Background(), nil, RunOptions{}); !errors.Is(err, ErrInvalidRunConfig) {
		t.Errorf("nilPlan.Run = %v", err)
	}
	if _, err := zeroPlan.Run(context.Background(), nil, RunOptions{}); !errors.Is(err, ErrInvalidRunConfig) {
		t.Errorf("zeroPlan.Run = %v", err)
	}
	if _, err := nilPlan.CompileBatch(nil); !errors.Is(err, ErrInvalidRunConfig) {
		t.Errorf("nilPlan.CompileBatch = %v", err)
	}
	if _, err := zeroPlan.CompileBatch(nil); !errors.Is(err, ErrInvalidRunConfig) {
		t.Errorf("zeroPlan.CompileBatch = %v", err)
	}

	plan, err := Compile(g, doers, CompileOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := plan.CompileBatch([]dag.ArtifactID{"unknown"}); !errors.Is(err, ErrInvalidRunConfig) {
		t.Errorf("CompileBatch(unknown) = %v", err)
	}
	if _, err := plan.CompileBatch([]dag.ArtifactID{"fixed", "fixed"}); !errors.Is(err, ErrInvalidRunConfig) {
		t.Errorf("CompileBatch(duplicate) = %v", err)
	}

	bp, err := plan.CompileBatch([]dag.ArtifactID{"fixed"})
	if err != nil {
		t.Fatal(err)
	}
	var nilBP *BatchPlan
	var zeroBP BatchPlan
	if _, err := nilBP.Run(context.Background(), ArtifactValues{"fixed": 1}, []ArtifactValues{{"seed": 1}}, RunOptions{}); !errors.Is(err, ErrInvalidRunConfig) {
		t.Errorf("nilBP.Run = %v", err)
	}
	if _, err := zeroBP.Run(context.Background(), ArtifactValues{"fixed": 1}, []ArtifactValues{{"seed": 1}}, RunOptions{}); !errors.Is(err, ErrInvalidRunConfig) {
		t.Errorf("zeroBP.Run = %v", err)
	}
	if _, err := bp.Run(context.Background(), nil, []ArtifactValues{{"seed": 1}}, RunOptions{}); !errors.Is(err, ErrInvalidRunConfig) {
		t.Errorf("bp.Run(missing shared) = %v", err)
	}
	if _, err := bp.Run(context.Background(), ArtifactValues{"fixed": 1, "extra": 2}, []ArtifactValues{{"seed": 1}}, RunOptions{}); !errors.Is(err, ErrInvalidRunConfig) {
		t.Errorf("bp.Run(extra shared) = %v", err)
	}
	if _, err := bp.Run(context.Background(), ArtifactValues{"fixed": 1}, []ArtifactValues{{"seed": 1, "fixed": 1}}, RunOptions{}); !errors.Is(err, ErrInvalidRunConfig) {
		t.Errorf("bp.Run(overlap case) = %v", err)
	}
	if _, err := bp.Run(context.Background(), ArtifactValues{"fixed": 1}, []ArtifactValues{{"seed": 1, "extra": 2}}, RunOptions{}); !errors.Is(err, ErrInvalidRunConfig) {
		t.Errorf("bp.Run(extra case) = %v", err)
	}
	if _, err := bp.Run(context.Background(), ArtifactValues{"fixed": 1}, nil, RunOptions{}); !errors.Is(err, ErrInvalidRunConfig) {
		t.Errorf("bp.Run(empty cases) = %v", err)
	}
}

func TestBatchPlanConcurrentReuseWithEarlyExitAndIsolation(t *testing.T) {
	g := mustBuild(t, []dag.Unit{
		{ID: "load_user", Inputs: []dag.ArtifactID{"user"}, Outputs: []dag.ArtifactID{"tier"}},
		{ID: "check_scene", Inputs: []dag.ArtifactID{"scene", "tier"}, Outputs: []dag.ArtifactID{"ok"}},
		{ID: "final", Inputs: []dag.ArtifactID{"ok"}, Outputs: []dag.ArtifactID{"result"}},
	})
	sysErr := errors.New("rpc failure")
	doers := map[string]UnitDoer{
		"load_user": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			return ArtifactValues{"tier": in["user"]}, nil
		}),
		"check_scene": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			switch in["scene"] {
			case "err":
				return nil, sysErr
			case "early":
				return ArtifactValues{"ok": false}, nil
			default:
				return ArtifactValues{"ok": true}, nil
			}
		}),
		"final": doFunc(func(_ context.Context, _ ArtifactValues) (ArtifactValues, error) {
			return ArtifactValues{"result": "pass"}, nil
		}),
	}
	plan, err := Compile(g, doers, CompileOptions{
		Cache: &CacheOptions{
			Enabled: true,
			Store:   NewMemoryCache(),
			Units:   []string{"load_user"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	bp, err := plan.CompileBatch([]dag.ArtifactID{"user"})
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for i := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			results, batchErr := bp.Run(
				context.Background(),
				ArtifactValues{"user": fmt.Sprintf("u%d", id%4)},
				[]ArtifactValues{{"scene": "ok"}, {"scene": "early"}, {"scene": "err"}},
				RunOptions{
					MaxParallel: 3,
					EarlyExit: func(unitID string, outputs, _ ArtifactValues) (ArtifactValues, bool) {
						if unitID == "check_scene" && outputs["ok"] == false {
							return ArtifactValues{"result": "rejected"}, true
						}
						return nil, false
					},
				},
			)
			if len(results) != 3 || !errors.Is(batchErr, sysErr) {
				errs <- fmt.Errorf("batch %d: (%+v, %v)", id, results, batchErr)
				return
			}
			if results[0].Err != nil || results[0].Artifacts["result"] != "pass" ||
				results[1].Err != nil || !results[1].EarlyStopped || results[1].Artifacts["result"] != "rejected" ||
				!errors.Is(results[2].Err, sysErr) || results[2].Artifacts != nil {
				errs <- fmt.Errorf("batch %d unexpected results: %+v %+v %+v", id, results[0], results[1], results[2])
				return
			}
			errs <- nil
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
}

func benchmarkGraphAndDoers(b *testing.B) (*dag.Graph, map[string]UnitDoer) {
	b.Helper()
	reg := dag.NewArtifactRegistry()
	for _, name := range []string{"seed", "raw", "left", "right", "factorSeed", "factor", "bonus", "result"} {
		if _, err := reg.Register(name); err != nil {
			b.Fatal(err)
		}
	}
	g, err := dag.Build(reg, []dag.Unit{
		{ID: "source", Inputs: []dag.ArtifactID{"seed"}, Outputs: []dag.ArtifactID{"raw"}},
		{ID: "double", Inputs: []dag.ArtifactID{"raw"}, Outputs: []dag.ArtifactID{"left"}},
		{ID: "increment", Inputs: []dag.ArtifactID{"raw"}, Outputs: []dag.ArtifactID{"right"}},
		{ID: "factor", Inputs: []dag.ArtifactID{"factorSeed"}, Outputs: []dag.ArtifactID{"factor"}},
		{ID: "bonus", Outputs: []dag.ArtifactID{"bonus"}},
		{ID: "sum", Inputs: []dag.ArtifactID{"left", "right", "factor", "bonus"}, Outputs: []dag.ArtifactID{"result"}},
	}, dag.Options{})
	if err != nil {
		b.Fatal(err)
	}
	doers := map[string]UnitDoer{
		"source": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			return ArtifactValues{"raw": in["seed"]}, nil
		}),
		"double": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			return ArtifactValues{"left": in["raw"].(int) * 2}, nil
		}),
		"increment": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			return ArtifactValues{"right": in["raw"].(int) + 3}, nil
		}),
		"factor": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			return ArtifactValues{"factor": in["factorSeed"]}, nil
		}),
		"bonus": doFunc(func(_ context.Context, _ ArtifactValues) (ArtifactValues, error) {
			return ArtifactValues{"bonus": 5}, nil
		}),
		"sum": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			return ArtifactValues{"result": (in["left"].(int)+in["right"].(int))*in["factor"].(int) + in["bonus"].(int)}, nil
		}),
	}
	return g, doers
}

func BenchmarkRun(b *testing.B) {
	g, doers := benchmarkGraphAndDoers(b)
	ext := ArtifactValues{"seed": 7, "factorSeed": 3}
	opts := RunOptions{MaxParallel: 4}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := Run(context.Background(), g, doers, ext, opts); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPlanRun(b *testing.B) {
	g, doers := benchmarkGraphAndDoers(b)
	plan, err := Compile(g, doers, CompileOptions{})
	if err != nil {
		b.Fatal(err)
	}
	ext := ArtifactValues{"seed": 7, "factorSeed": 3}
	opts := RunOptions{MaxParallel: 4}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := plan.Run(context.Background(), ext, opts); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRunBatchCached(b *testing.B) {
	g, doers := benchmarkGraphAndDoers(b)
	store := NewMemoryCache()
	opts := RunOptions{
		MaxParallel: 4,
		Cache: &CacheOptions{
			Enabled: true,
			Store:   store,
			Units:   []string{"source", "double", "increment", "factor", "bonus", "sum"},
			Version: "bench-v1",
		},
	}
	shared := ArtifactValues{"factorSeed": 3}
	cases := []ArtifactValues{{"seed": 1}, {"seed": 2}, {"seed": 3}, {"seed": 4}, {"seed": 5}}
	// Warm up cache.
	if _, err := RunBatch(context.Background(), g, doers, shared, cases, opts); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := RunBatch(context.Background(), g, doers, shared, cases, opts); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBatchPlanRunCached(b *testing.B) {
	g, doers := benchmarkGraphAndDoers(b)
	store := NewMemoryCache()
	plan, err := Compile(g, doers, CompileOptions{
		Cache: &CacheOptions{
			Enabled: true,
			Store:   store,
			Units:   []string{"source", "double", "increment", "factor", "bonus", "sum"},
			Version: "bench-v1",
		},
	})
	if err != nil {
		b.Fatal(err)
	}
	bp, err := plan.CompileBatch([]dag.ArtifactID{"factorSeed"})
	if err != nil {
		b.Fatal(err)
	}
	shared := ArtifactValues{"factorSeed": 3}
	cases := []ArtifactValues{{"seed": 1}, {"seed": 2}, {"seed": 3}, {"seed": 4}, {"seed": 5}}
	opts := RunOptions{MaxParallel: 4}
	// Warm up cache.
	if _, err := bp.Run(context.Background(), shared, cases, opts); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := bp.Run(context.Background(), shared, cases, opts); err != nil {
			b.Fatal(err)
		}
	}
}
