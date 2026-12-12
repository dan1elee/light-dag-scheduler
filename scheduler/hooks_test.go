package scheduler

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/dan1elee/light-dag-scheduler/dag"
)

type hookCtxKey string

func TestHooksLifecycleContextPropagationAndQueueDuration(t *testing.T) {
	g := mustBuild(t, []dag.Unit{
		{ID: "a", Outputs: []dag.ArtifactID{"x"}},
		{ID: "b", Outputs: []dag.ArtifactID{"y"}},
		{ID: "c", Inputs: []dag.ArtifactID{"x", "y"}, Outputs: []dag.ArtifactID{"result"}},
	})

	var (
		runStarts  []RunStartEvent
		runEnds    []RunEndEvent
		unitStarts []UnitStartEvent
		unitEnds   map[string]UnitEndEvent = make(map[string]UnitEndEvent)
		endSpanIDs map[string]string       = make(map[string]string)
		doSpanIDs  map[string]string       = make(map[string]string)
		mu         sync.Mutex
	)

	doers := map[string]UnitDoer{
		"a": doFunc(func(ctx context.Context, _ ArtifactValues) (ArtifactValues, error) {
			mu.Lock()
			doSpanIDs["a"], _ = ctx.Value(hookCtxKey("span")).(string)
			mu.Unlock()
			time.Sleep(15 * time.Millisecond)
			return ArtifactValues{"x": 1}, nil
		}),
		"b": doFunc(func(ctx context.Context, _ ArtifactValues) (ArtifactValues, error) {
			mu.Lock()
			doSpanIDs["b"], _ = ctx.Value(hookCtxKey("span")).(string)
			mu.Unlock()
			return ArtifactValues{"y": 2}, nil
		}),
		"c": doFunc(func(ctx context.Context, in ArtifactValues) (ArtifactValues, error) {
			mu.Lock()
			doSpanIDs["c"], _ = ctx.Value(hookCtxKey("span")).(string)
			mu.Unlock()
			return ArtifactValues{"result": in["x"].(int) + in["y"].(int)}, nil
		}),
	}

	hooks := &Hooks{
		OnRunStart: func(ctx context.Context, e RunStartEvent) context.Context {
			runStarts = append(runStarts, e)
			return context.WithValue(ctx, hookCtxKey("trace"), "trace-1")
		},
		OnRunEnd: func(ctx context.Context, e RunEndEvent) {
			if got, _ := ctx.Value(hookCtxKey("trace")).(string); got != "trace-1" {
				t.Errorf("OnRunEnd missing trace context: got %q", got)
			}
			runEnds = append(runEnds, e)
		},
		OnUnitStart: func(ctx context.Context, e UnitStartEvent) context.Context {
			if got, _ := ctx.Value(hookCtxKey("trace")).(string); got != "trace-1" {
				t.Errorf("OnUnitStart(%s) missing trace context: got %q", e.UnitID, got)
			}
			unitStarts = append(unitStarts, e)
			return context.WithValue(ctx, hookCtxKey("span"), "span-"+e.UnitID)
		},
		OnUnitEnd: func(ctx context.Context, e UnitEndEvent) {
			unitEnds[e.UnitID] = e
			endSpanIDs[e.UnitID], _ = ctx.Value(hookCtxKey("span")).(string)
		},
	}

	// MaxParallel=1 forces "b" (ready at t=0) to wait in queue while "a" runs.
	res, err := Run(context.Background(), g, doers, nil, RunOptions{
		MaxParallel: 1,
		Hooks:       hooks,
	})
	if err != nil || res.Artifacts["result"] != 3 {
		t.Fatalf("Run() = (%+v, %v)", res, err)
	}
	if len(runStarts) != 1 || runStarts[0].Phase != RunPhaseSingle || runStarts[0].CaseIndex != -1 || runStarts[0].UnitCount != 3 {
		t.Fatalf("runStarts = %+v", runStarts)
	}
	if len(runEnds) != 1 || runEnds[0].Err != nil || runEnds[0].EarlyStopped || runEnds[0].Duration <= 0 {
		t.Fatalf("runEnds = %+v", runEnds)
	}
	if len(unitStarts) != 3 || len(unitEnds) != 3 {
		t.Fatalf("starts=%d ends=%d, want 3 and 3", len(unitStarts), len(unitEnds))
	}
	for _, id := range []string{"a", "b", "c"} {
		e := unitEnds[id]
		if e.Status != UnitStatusSucceeded || e.CacheHit || e.Skipped || e.Err != nil {
			t.Errorf("unit %q end = %+v", id, e)
		}
		if doSpanIDs[id] != "span-"+id || endSpanIDs[id] != "span-"+id {
			t.Errorf("unit %q span propagation: do=%q end=%q", id, doSpanIDs[id], endSpanIDs[id])
		}
	}
	if unitEnds["b"].QueueDuration < 10*time.Millisecond {
		t.Errorf("expected b to observe queue wait while a ran, got QueueDuration=%v", unitEnds["b"].QueueDuration)
	}
	if unitEnds["a"].Duration < 10*time.Millisecond {
		t.Errorf("expected a execution duration >= 10ms, got %v", unitEnds["a"].Duration)
	}
}

func TestHooksCacheHitEarlyExitCanceledAndSkipped(t *testing.T) {
	g := mustBuild(t, []dag.Unit{
		{ID: "check_a", Inputs: []dag.ArtifactID{"user"}, Outputs: []dag.ArtifactID{"a_ok"}},
		{ID: "check_b", Inputs: []dag.ArtifactID{"user"}, Outputs: []dag.ArtifactID{"b_ok"}},
		{ID: "final", Inputs: []dag.ArtifactID{"a_ok", "b_ok"}, Outputs: []dag.ArtifactID{"result"}},
	})
	store := NewMemoryCache()
	bStarted := make(chan struct{})
	doers := map[string]UnitDoer{
		"check_a": doFunc(func(ctx context.Context, _ ArtifactValues) (ArtifactValues, error) {
			select {
			case <-bStarted:
				return ArtifactValues{"a_ok": false}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}),
		"check_b": doFunc(func(ctx context.Context, _ ArtifactValues) (ArtifactValues, error) {
			close(bStarted)
			<-ctx.Done()
			return nil, ctx.Err()
		}),
		"final": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			return ArtifactValues{"result": "pass"}, nil
		}),
	}

	collect := func(maxParallel int) (map[string]int, map[string]UnitEndEvent, RunEndEvent) {
		starts := make(map[string]int)
		ends := make(map[string]UnitEndEvent)
		var runEnd RunEndEvent
		res, err := Run(context.Background(), g, doers, ArtifactValues{"user": "u1"}, RunOptions{
			MaxParallel: maxParallel,
			Cache: &CacheOptions{
				Enabled: true,
				Store:   store,
				Units:   []string{"check_a"},
			},
			EarlyExit: func(unitID string, outputs, _ ArtifactValues) (ArtifactValues, bool) {
				if unitID == "check_a" && outputs["a_ok"] == false {
					return ArtifactValues{"result": "rejected"}, true
				}
				return nil, false
			},
			Hooks: &Hooks{
				OnUnitStart: func(ctx context.Context, e UnitStartEvent) context.Context {
					starts[e.UnitID]++
					return ctx
				},
				OnUnitEnd: func(_ context.Context, e UnitEndEvent) {
					ends[e.UnitID] = e
				},
				OnRunEnd: func(_ context.Context, e RunEndEvent) {
					runEnd = e
				},
			},
		})
		if err != nil || !res.EarlyStopped || res.Artifacts["result"] != "rejected" {
			t.Fatalf("Run() = (%+v, %v)", res, err)
		}
		return starts, ends, runEnd
	}

	// First run: check_a runs and early-exits, check_b is canceled in flight, final is skipped.
	starts1, ends1, runEnd1 := collect(2)
	if !runEnd1.EarlyStopped || runEnd1.StoppedBy != "check_a" || runEnd1.Err != nil {
		t.Fatalf("runEnd1 = %+v", runEnd1)
	}
	if starts1["check_a"] != 1 || starts1["check_b"] != 1 || starts1["final"] != 0 {
		t.Fatalf("starts1 = %v", starts1)
	}
	if ends1["check_a"].Status != UnitStatusSucceeded || ends1["check_a"].CacheHit || !ends1["check_a"].EarlyStopped {
		t.Errorf("check_a end1 = %+v", ends1["check_a"])
	}
	if ends1["check_b"].Status != UnitStatusCanceled || ends1["check_b"].Skipped {
		t.Errorf("check_b end1 = %+v", ends1["check_b"])
	}
	if ends1["final"].Status != UnitStatusSkipped || !ends1["final"].Skipped {
		t.Errorf("final end1 = %+v", ends1["final"])
	}

	// Second run: check_a hits cache and immediately early-exits before check_b starts.
	starts2, ends2, runEnd2 := collect(2)
	if !runEnd2.EarlyStopped || runEnd2.StoppedBy != "check_a" {
		t.Fatalf("runEnd2 = %+v", runEnd2)
	}
	if starts2["check_a"] != 1 || starts2["check_b"] != 0 || starts2["final"] != 0 {
		t.Fatalf("starts2 = %v", starts2)
	}
	if ends2["check_a"].Status != UnitStatusCached || !ends2["check_a"].CacheHit || !ends2["check_a"].EarlyStopped {
		t.Errorf("check_a end2 = %+v", ends2["check_a"])
	}
	if ends2["check_b"].Status != UnitStatusSkipped || !ends2["check_b"].Skipped {
		t.Errorf("check_b end2 = %+v", ends2["check_b"])
	}
	if ends2["final"].Status != UnitStatusSkipped || !ends2["final"].Skipped {
		t.Errorf("final end2 = %+v", ends2["final"])
	}
}

func TestHooksFailureReportsFailedAndSkippedUnits(t *testing.T) {
	g := mustBuild(t, []dag.Unit{
		{ID: "first", Outputs: []dag.ArtifactID{"x"}},
		{ID: "second", Inputs: []dag.ArtifactID{"x"}, Outputs: []dag.ArtifactID{"y"}},
	})
	cause := errors.New("db down")
	ends := make(map[string]UnitEndEvent)
	var runEnd RunEndEvent
	_, err := Run(context.Background(), g, map[string]UnitDoer{
		"first":  doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) { return nil, cause }),
		"second": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) { return ArtifactValues{"y": 1}, nil }),
	}, nil, RunOptions{
		Hooks: &Hooks{
			OnUnitEnd: func(_ context.Context, e UnitEndEvent) { ends[e.UnitID] = e },
			OnRunEnd:  func(_ context.Context, e RunEndEvent) { runEnd = e },
		},
	})
	if !errors.Is(err, cause) || !errors.Is(runEnd.Err, cause) {
		t.Fatalf("err=%v runEnd=%+v", err, runEnd)
	}
	if ends["first"].Status != UnitStatusFailed || !errors.Is(ends["first"].Err, cause) {
		t.Errorf("first end = %+v", ends["first"])
	}
	if ends["second"].Status != UnitStatusSkipped || !ends["second"].Skipped {
		t.Errorf("second end = %+v", ends["second"])
	}
}

func TestHooksRunBatchPhasesAndSharedEarlyExit(t *testing.T) {
	g := mustBuild(t, []dag.Unit{
		{ID: "shared_load", Inputs: []dag.ArtifactID{"user"}, Outputs: []dag.ArtifactID{"tier"}},
		{ID: "check_scene", Inputs: []dag.ArtifactID{"scene", "tier"}, Outputs: []dag.ArtifactID{"ok"}},
		{ID: "final", Inputs: []dag.ArtifactID{"ok"}, Outputs: []dag.ArtifactID{"result"}},
	})
	sysErr := errors.New("scene rpc failed")
	doers := map[string]UnitDoer{
		"shared_load": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			return ArtifactValues{"tier": in["user"]}, nil
		}),
		"check_scene": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			switch in["scene"] {
			case "s_err":
				return nil, sysErr
			case "s_early":
				return ArtifactValues{"ok": false}, nil
			default:
				return ArtifactValues{"ok": true}, nil
			}
		}),
		"final": doFunc(func(_ context.Context, _ ArtifactValues) (ArtifactValues, error) {
			return ArtifactValues{"result": "pass"}, nil
		}),
	}

	var mu sync.Mutex
	var sharedEnds []UnitEndEvent
	caseEnds := make(map[int]map[string]UnitEndEvent)
	caseRunEnds := make(map[int]RunEndEvent)
	hooks := &Hooks{
		OnUnitEnd: func(_ context.Context, e UnitEndEvent) {
			mu.Lock()
			defer mu.Unlock()
			if e.Phase == RunPhaseShared {
				sharedEnds = append(sharedEnds, e)
				return
			}
			if caseEnds[e.CaseIndex] == nil {
				caseEnds[e.CaseIndex] = make(map[string]UnitEndEvent)
			}
			caseEnds[e.CaseIndex][e.UnitID] = e
		},
		OnRunEnd: func(_ context.Context, e RunEndEvent) {
			mu.Lock()
			defer mu.Unlock()
			if e.Phase == RunPhaseCase {
				caseRunEnds[e.CaseIndex] = e
			}
		},
	}

	results, err := RunBatch(context.Background(), g, doers,
		ArtifactValues{"user": "vip"},
		[]ArtifactValues{{"scene": "s_ok"}, {"scene": "s_early"}, {"scene": "s_err"}},
		RunOptions{
			MaxParallel: 3,
			EarlyExit: func(unitID string, outputs, _ ArtifactValues) (ArtifactValues, bool) {
				if unitID == "check_scene" && outputs["ok"] == false {
					return ArtifactValues{"result": "rejected"}, true
				}
				return nil, false
			},
			Hooks: hooks,
		},
	)
	if len(results) != 3 || !errors.Is(err, sysErr) {
		t.Fatalf("RunBatch() = (%+v, %v)", results, err)
	}
	if len(sharedEnds) != 1 || sharedEnds[0].UnitID != "shared_load" || sharedEnds[0].CaseIndex != -1 {
		t.Fatalf("sharedEnds = %+v", sharedEnds)
	}
	if caseEnds[0]["final"].Status != UnitStatusSucceeded || caseRunEnds[0].Err != nil {
		t.Errorf("case 0 hooks: ends=%+v runEnd=%+v", caseEnds[0], caseRunEnds[0])
	}
	if !caseEnds[1]["check_scene"].EarlyStopped || caseEnds[1]["final"].Status != UnitStatusSkipped || !caseRunEnds[1].EarlyStopped {
		t.Errorf("case 1 hooks: ends=%+v runEnd=%+v", caseEnds[1], caseRunEnds[1])
	}
	if caseEnds[2]["check_scene"].Status != UnitStatusFailed || caseEnds[2]["final"].Status != UnitStatusSkipped || !errors.Is(caseRunEnds[2].Err, sysErr) {
		t.Errorf("case 2 hooks: ends=%+v runEnd=%+v", caseEnds[2], caseRunEnds[2])
	}

	// Shared-phase early exit reports skipped case units for each case.
	sharedEnds = nil
	caseEnds = make(map[int]map[string]UnitEndEvent)
	caseRunEnds = make(map[int]RunEndEvent)
	results, err = RunBatch(context.Background(), g, doers,
		ArtifactValues{"user": "blocked"},
		[]ArtifactValues{{"scene": "s1"}, {"scene": "s2"}},
		RunOptions{
			EarlyExit: func(unitID string, outputs, _ ArtifactValues) (ArtifactValues, bool) {
				if unitID == "shared_load" && outputs["tier"] == "blocked" {
					return ArtifactValues{"result": "blocked"}, true
				}
				return nil, false
			},
			Hooks: hooks,
		},
	)
	if err != nil || len(results) != 2 {
		t.Fatalf("shared early-exit RunBatch() = (%+v, %v)", results, err)
	}
	for i := range 2 {
		if !caseRunEnds[i].EarlyStopped || caseRunEnds[i].StoppedBy != "shared_load" {
			t.Errorf("case %d runEnd = %+v", i, caseRunEnds[i])
		}
		for _, id := range []string{"check_scene", "final"} {
			if caseEnds[i][id].Status != UnitStatusSkipped || !caseEnds[i][id].Skipped {
				t.Errorf("case %d unit %q = %+v, want skipped", i, id, caseEnds[i][id])
			}
		}
	}
}

func TestHooksPanicDoesNotFailOrCrashRun(t *testing.T) {
	g := mustBuild(t, []dag.Unit{{ID: "a", Outputs: []dag.ArtifactID{"out"}}})
	res, err := Run(context.Background(), g, map[string]UnitDoer{
		"a": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			return ArtifactValues{"out": 42}, nil
		}),
	}, nil, RunOptions{
		Hooks: &Hooks{
			OnRunStart:  func(context.Context, RunStartEvent) context.Context { panic("run start panic") },
			OnUnitStart: func(context.Context, UnitStartEvent) context.Context { panic("unit start panic") },
			OnUnitEnd:   func(context.Context, UnitEndEvent) { panic("unit end panic") },
			OnRunEnd:    func(context.Context, RunEndEvent) { panic("run end panic") },
		},
	})
	if err != nil || res == nil || res.Artifacts["out"] != 42 {
		t.Fatalf("Run() with panicking hooks = (%+v, %v)", res, err)
	}
}
