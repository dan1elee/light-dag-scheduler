package scheduler

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dan1elee/light-dag-scheduler/dag"
)

func TestCacheDefaultsOffAndReusesOnlyAllowedUnits(t *testing.T) {
	graph := mustBuild(t, []dag.Unit{
		{ID: "source", Inputs: []dag.ArtifactID{"seed"}, Outputs: []dag.ArtifactID{"value"}},
		{ID: "result", Inputs: []dag.ArtifactID{"value"}, Outputs: []dag.ArtifactID{"out"}},
	})
	var sourceCalls, resultCalls atomic.Int32
	doers := map[string]UnitDoer{
		"source": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			sourceCalls.Add(1)
			return ArtifactValues{"value": in["seed"]}, nil
		}),
		"result": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			resultCalls.Add(1)
			return ArtifactValues{"out": in["value"]}, nil
		}),
	}
	store := NewMemoryCache()
	run := func(seed any, cache *CacheOptions) *RunResult {
		t.Helper()
		result, err := Run(context.Background(), graph, doers, ArtifactValues{"seed": seed}, RunOptions{Cache: cache})
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	disabled := &CacheOptions{Store: store, Units: []string{"source"}}
	run(7, disabled)
	run(7, disabled)
	if sourceCalls.Load() != 2 || resultCalls.Load() != 2 {
		t.Fatal("disabled cache must not skip Do")
	}
	cache := &CacheOptions{Enabled: true, Store: store, Units: []string{"source"}}
	first := run(7, cache)
	first.Artifacts["value"] = -1
	second := run(7, cache)
	if second.Artifacts["value"] != 7 || second.Artifacts["out"] != 7 ||
		sourceCalls.Load() != 3 || resultCalls.Load() != 4 {
		t.Fatalf("cached run: %v, source=%d, result=%d", second.Artifacts, sourceCalls.Load(), resultCalls.Load())
	}
	run(8, cache)
	if sourceCalls.Load() != 4 || resultCalls.Load() != 5 {
		t.Fatal("changed input must miss cache")
	}
	cache.Version = "v2"
	run(7, cache)
	if sourceCalls.Load() != 5 {
		t.Fatal("changed implementation version must miss cache")
	}
}

func TestCacheTTLAndDefault(t *testing.T) {
	graph := mustBuild(t, []dag.Unit{{ID: "unit", Outputs: []dag.ArtifactID{"out"}}})
	now := time.Unix(100, 0)
	store := NewMemoryCache()
	store.now = func() time.Time { return now }
	var calls int
	doers := map[string]UnitDoer{
		"unit": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			calls++
			return ArtifactValues{"out": calls}, nil
		}),
	}
	cache := &CacheOptions{Enabled: true, Store: store, Units: []string{"unit"}}
	run := func() int {
		t.Helper()
		result, err := Run(context.Background(), graph, doers, nil, RunOptions{Cache: cache})
		if err != nil {
			t.Fatal(err)
		}
		return result.Artifacts["out"].(int)
	}
	if run() != 1 {
		t.Fatal("first run must execute")
	}
	now = now.Add(defaultCacheTTL - time.Nanosecond)
	if run() != 1 {
		t.Fatal("entry expired too early")
	}
	now = now.Add(time.Nanosecond)
	if run() != 2 {
		t.Fatal("default TTL must expire at five minutes from insertion, not last access")
	}
	cache.TTL = time.Second
	cache.Version = "short"
	if run() != 3 {
		t.Fatal("different version must miss")
	}
	now = now.Add(time.Second)
	if run() != 4 {
		t.Fatal("explicit TTL must expire at boundary")
	}
}

func TestCacheDefaultKeyTypesAndUnsupportedValues(t *testing.T) {
	graph := mustBuild(t, []dag.Unit{
		{ID: "unit", Inputs: []dag.ArtifactID{"in"}, Outputs: []dag.ArtifactID{"out"}},
	})
	var calls int
	doers := map[string]UnitDoer{
		"unit": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			calls++
			return ArtifactValues{"out": calls}, nil
		}),
	}
	cache := &CacheOptions{Enabled: true, Store: NewMemoryCache(), Units: []string{"unit"}}
	run := func(value any) int {
		t.Helper()
		result, err := Run(context.Background(), graph, doers, ArtifactValues{"in": value}, RunOptions{Cache: cache})
		if err != nil {
			t.Fatal(err)
		}
		return result.Artifacts["out"].(int)
	}
	values := []any{nil, false, "1", int(1), int8(1), uint(1), float32(1), float64(1), []byte(nil), []byte{}, []byte("1"), []int{1}, []int{1}}
	for i, value := range values {
		want := i + 1
		if got := run(value); got != want {
			t.Errorf("%T(%v): got %d, want %d", value, value, got, want)
		}
	}
	if got := run([]byte("1")); got != 11 {
		t.Errorf("byte slice cache hit = %d, want 11", got)
	}
	if got := run(int(1)); got != 4 {
		t.Errorf("int cache hit = %d, want 4", got)
	}
	type customInt int
	if got := run(customInt(1)); got != 14 {
		t.Errorf("named types must skip default encoding: %d", got)
	}
}

func TestCacheCustomKeyAndDeclarationIsolation(t *testing.T) {
	store := NewMemoryCache()
	cache := &CacheOptions{
		Enabled: true, Store: store, Units: []string{"unit"},
		KeyFunc: func(_ dag.Unit, in ArtifactValues) (string, bool) {
			if in["in"] == nil {
				return "", false
			}
			return fmt.Sprint(in["in"]), true
		},
	}
	var calls int
	do := doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
		calls++
		return ArtifactValues{"out": calls}, nil
	})
	graph := mustBuild(t, []dag.Unit{{ID: "unit", Inputs: []dag.ArtifactID{"in"}, Outputs: []dag.ArtifactID{"out"}}})
	for _, input := range []any{[]int{1}, []int{1}, nil, nil} {
		_, err := Run(context.Background(), graph, map[string]UnitDoer{"unit": do},
			ArtifactValues{"in": input}, RunOptions{Cache: cache})
		if err != nil {
			t.Fatal(err)
		}
	}
	if calls != 3 {
		t.Fatalf("custom key calls = %d, want 3", calls)
	}
	// Reusing the same unit ID with a different declaration must not reuse
	// entries from a previous graph, even if the custom key is identical.
	changed := mustBuild(t, []dag.Unit{{ID: "unit", Inputs: []dag.ArtifactID{"in"}, Outputs: []dag.ArtifactID{"different"}}})
	_, err := Run(context.Background(), changed, map[string]UnitDoer{
		"unit": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			calls++
			return ArtifactValues{"different": calls}, nil
		}),
	}, ArtifactValues{"in": []int{1}}, RunOptions{Cache: cache})
	if err != nil || calls != 4 {
		t.Fatalf("changed declaration: calls=%d, err=%v", calls, err)
	}
}

func TestCacheOnlyStoresValidatedSuccessfulResults(t *testing.T) {
	graph := mustBuild(t, []dag.Unit{{ID: "unit", Outputs: []dag.ArtifactID{"out"}}})
	cache := &CacheOptions{Enabled: true, Store: NewMemoryCache(), Units: []string{"unit"}}
	var calls int
	var output ArtifactValues
	var doErr error
	doers := map[string]UnitDoer{
		"unit": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			calls++
			return output, doErr
		}),
	}
	run := func() (*RunResult, error) {
		return Run(context.Background(), graph, doers, nil, RunOptions{Cache: cache})
	}
	doErr = errors.New("failed")
	if _, err := run(); !errors.Is(err, doErr) {
		t.Fatal(err)
	}
	doErr = nil
	output = ArtifactValues{"extra": 1}
	if _, err := run(); !errors.Is(err, ErrInvalidOutput) {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatal("invalid outputs should not hit previous failures")
	}
	output = ArtifactValues{"out": 42}
	result, err := run()
	if err != nil || result.Artifacts["out"] != 42 {
		t.Fatalf("valid output = (%v, %v)", result, err)
	}
	output["out"] = 99
	result, err = run()
	if err != nil || result.Artifacts["out"] != 42 || calls != 3 {
		t.Fatalf("cached output = (%v, %v), calls = %d", result, err, calls)
	}
}

func TestCacheDoesNotStoreCanceledCompletion(t *testing.T) {
	graph := mustBuild(t, []dag.Unit{{ID: "unit", Outputs: []dag.ArtifactID{"out"}}})
	opts := RunOptions{Cache: &CacheOptions{Enabled: true, Store: NewMemoryCache(), Units: []string{"unit"}}}
	ctx, cancel := context.WithCancel(context.Background())
	var calls int
	doers := map[string]UnitDoer{
		"unit": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			calls++
			if calls == 1 {
				cancel()
			}
			return ArtifactValues{"out": calls}, nil
		}),
	}
	if result, err := Run(ctx, graph, doers, nil, opts); result != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled run = (%v, %v)", result, err)
	}
	result, err := Run(context.Background(), graph, doers, nil, opts)
	if err != nil || calls != 2 || result.Artifacts["out"] != 2 {
		t.Fatalf("after cancellation = (%v, %v), calls = %d", result, err, calls)
	}
}

func TestCacheConfigRejectedBeforeAnyDo(t *testing.T) {
	graph := mustBuild(t, []dag.Unit{
		{ID: "fixed", Outputs: []dag.ArtifactID{"base"}},
		{ID: "case", Inputs: []dag.ArtifactID{"seed", "base"}},
	})
	var calls atomic.Int32
	doers := map[string]UnitDoer{
		"fixed": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			calls.Add(1)
			return ArtifactValues{"base": 1}, nil
		}),
		"case": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			calls.Add(1)
			return nil, nil
		}),
	}
	var typedNil *MemoryCache
	for _, tc := range []struct {
		name string
		opts *CacheOptions
	}{
		{"missing store", &CacheOptions{Enabled: true, Units: []string{"fixed"}}},
		{"typed nil store", &CacheOptions{Enabled: true, Store: typedNil, Units: []string{"fixed"}}},
		{"missing units", &CacheOptions{Enabled: true, Store: NewMemoryCache()}},
		{"negative ttl", &CacheOptions{Enabled: true, Store: NewMemoryCache(), Units: []string{"fixed"}, TTL: -1}},
		{"unknown unit", &CacheOptions{Enabled: true, Store: NewMemoryCache(), Units: []string{"absent"}}},
		{"duplicate unit", &CacheOptions{Enabled: true, Store: NewMemoryCache(), Units: []string{"fixed", "fixed"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := RunOptions{Cache: tc.opts}
			if result, err := Run(context.Background(), graph, doers, ArtifactValues{"seed": 1}, opts); result != nil || !errors.Is(err, ErrInvalidRunConfig) {
				t.Errorf("Run() = (%v, %v)", result, err)
			}
			if result, err := RunBatch(context.Background(), graph, doers, nil, []ArtifactValues{{"seed": 1}}, opts); result != nil || !errors.Is(err, ErrInvalidRunConfig) {
				t.Errorf("RunBatch() = (%v, %v)", result, err)
			}
			if calls.Load() != 0 {
				t.Fatalf("invalid cache invoked Do %d times", calls.Load())
			}
		})
	}
}

func TestCacheRunBatchOnlyVariantPartition(t *testing.T) {
	graph := mustBuild(t, []dag.Unit{
		{ID: "unit", Inputs: []dag.ArtifactID{"seed"}, Outputs: []dag.ArtifactID{"out"}},
	})
	var calls atomic.Int32
	doers := map[string]UnitDoer{
		"unit": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			calls.Add(1)
			return ArtifactValues{"out": in["seed"]}, nil
		}),
	}
	opts := RunOptions{Cache: &CacheOptions{Enabled: true, Store: NewMemoryCache(), Units: []string{"unit"}}}
	for range 2 {
		results, err := RunBatch(context.Background(), graph, doers, nil,
			[]ArtifactValues{{"seed": 1}}, opts)
		if err != nil || results[0].Artifacts["out"] != 1 {
			t.Fatalf("RunBatch = (%v, %v)", results, err)
		}
	}
	if calls.Load() != 1 {
		t.Errorf("case-only cache: %d calls, want 1", calls.Load())
	}
}

func TestCacheRunBatchAcrossCallsAndPartitions(t *testing.T) {
	graph := mustBuild(t, []dag.Unit{
		{ID: "fixed", Inputs: []dag.ArtifactID{"fixedSeed"}, Outputs: []dag.ArtifactID{"base"}},
		{ID: "case", Inputs: []dag.ArtifactID{"seed", "base"}, Outputs: []dag.ArtifactID{"out"}},
	})
	var fixedCalls, caseCalls atomic.Int32
	doers := map[string]UnitDoer{
		"fixed": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			fixedCalls.Add(1)
			return ArtifactValues{"base": in["fixedSeed"]}, nil
		}),
		"case": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			caseCalls.Add(1)
			return ArtifactValues{"out": in["seed"].(int) + in["base"].(int)}, nil
		}),
	}
	opts := RunOptions{MaxParallel: 2, Cache: &CacheOptions{
		Enabled: true, Store: NewMemoryCache(), Units: []string{"fixed", "case"},
	}}
	run := func(seeds ...int) {
		t.Helper()
		cases := make([]ArtifactValues, len(seeds))
		for i, seed := range seeds {
			cases[i] = ArtifactValues{"seed": seed}
		}
		results, err := RunBatch(context.Background(), graph, doers, ArtifactValues{"fixedSeed": 10}, cases, opts)
		if err != nil {
			t.Fatal(err)
		}
		for i, result := range results {
			if result.Artifacts["out"] != seeds[i]+10 {
				t.Errorf("case %d: %v", i, result.Artifacts)
			}
		}
	}
	run(1, 2)
	if fixedCalls.Load() != 1 || caseCalls.Load() != 2 {
		t.Fatalf("first batch calls: fixed=%d, case=%d", fixedCalls.Load(), caseCalls.Load())
	}
	run(1, 2)
	if fixedCalls.Load() != 1 || caseCalls.Load() != 2 {
		t.Fatalf("repeat batch calls: fixed=%d, case=%d", fixedCalls.Load(), caseCalls.Load())
	}
	run(2, 3)
	if fixedCalls.Load() != 1 || caseCalls.Load() != 3 {
		t.Fatalf("partial cache hit: fixed=%d, case=%d", fixedCalls.Load(), caseCalls.Load())
	}
}

func TestCacheConcurrentRunsAndBoundedCapacity(t *testing.T) {
	graph := mustBuild(t, []dag.Unit{
		{ID: "unit", Inputs: []dag.ArtifactID{"in"}, Outputs: []dag.ArtifactID{"out"}},
	})
	store := NewMemoryCache()
	opts := RunOptions{Cache: &CacheOptions{Enabled: true, Store: store, Units: []string{"unit"}}}
	doers := map[string]UnitDoer{
		"unit": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			return ArtifactValues{"out": in["in"]}, nil
		}),
	}
	var group sync.WaitGroup
	errs := make(chan error, 32)
	for i := range 32 {
		group.Add(1)
		go func() {
			defer group.Done()
			result, err := Run(context.Background(), graph, doers, ArtifactValues{"in": i % 4}, opts)
			if err == nil && !reflect.DeepEqual(result.Artifacts["out"], i%4) {
				err = fmt.Errorf("wrong output: %v", result.Artifacts)
			}
			errs <- err
		}()
	}
	group.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	for i := range defaultCacheCapacity + 1 {
		store.Set(context.Background(), fmt.Sprint(i), ArtifactValues{"out": i}, time.Hour)
	}
	if len(store.entries) != defaultCacheCapacity {
		t.Fatalf("cache size = %d", len(store.entries))
	}
	if _, ok := store.Get(context.Background(), "0"); ok {
		t.Fatal("oldest entry was not evicted")
	}
	if got, ok := store.Get(context.Background(), "1"); !ok || got["out"] != 1 {
		t.Fatalf("next entry = (%v, %v)", got, ok)
	}
}

func TestCacheCustomKeyPanicIsUnitError(t *testing.T) {
	graph := mustBuild(t, []dag.Unit{{ID: "unit"}})
	ran := false
	result, err := Run(context.Background(), graph, map[string]UnitDoer{
		"unit": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			ran = true
			return nil, nil
		}),
	}, nil, RunOptions{Cache: &CacheOptions{
		Enabled: true, Store: NewMemoryCache(), Units: []string{"unit"},
		KeyFunc: func(dag.Unit, ArtifactValues) (string, bool) { panic("key error") },
	}})
	var unitErr *UnitError
	var panicErr *UnitPanicError
	if result != nil || ran || !errors.As(err, &unitErr) || unitErr.UnitID != "unit" ||
		!errors.As(err, &panicErr) || panicErr.Value != "key error" {
		t.Fatalf("Run = (%v, %v), ran = %v", result, err, ran)
	}
}
