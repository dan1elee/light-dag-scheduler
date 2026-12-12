package scheduler

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dan1elee/light-dag-scheduler/dag"
)

func TestRunEarlyExitSynthesizesFinalResultAndCancelsSiblings(t *testing.T) {
	g := mustBuild(t, []dag.Unit{
		{ID: "check_a", Inputs: []dag.ArtifactID{"user"}, Outputs: []dag.ArtifactID{"a_ok"}},
		{ID: "check_b", Inputs: []dag.ArtifactID{"user"}, Outputs: []dag.ArtifactID{"b_ok"}},
		{ID: "final", Inputs: []dag.ArtifactID{"a_ok", "b_ok"}, Outputs: []dag.ArtifactID{"result"}},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	bStarted, bCanceled := make(chan struct{}), make(chan struct{})
	var finalCalled atomic.Bool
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
			close(bCanceled)
			return nil, errors.New("late sibling error after cancel")
		}),
		"final": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			finalCalled.Store(true)
			return ArtifactValues{"result": "pass"}, nil
		}),
	}
	opts := RunOptions{
		MaxParallel: 2,
		EarlyExit: func(unitID string, outputs ArtifactValues, store ArtifactValues) (ArtifactValues, bool) {
			if unitID == "check_a" && outputs["a_ok"] == false {
				// Mutating snapshots must not affect scheduler state.
				outputs["a_ok"] = true
				store["user"] = "mutated"
				return ArtifactValues{"result": "rejected_by_a"}, true
			}
			return nil, false
		},
	}
	outcome := awaitRun(t, ctx, runAsync(ctx, g, doers, ArtifactValues{"user": "u1"}, opts))
	if outcome.err != nil || outcome.result == nil {
		t.Fatalf("Run() = (%+v, %v), want early-stopped result", outcome.result, outcome.err)
	}
	if !outcome.result.EarlyStopped || outcome.result.StoppedBy != "check_a" {
		t.Errorf("EarlyStopped=%v StoppedBy=%q, want true / check_a",
			outcome.result.EarlyStopped, outcome.result.StoppedBy)
	}
	if outcome.result.Artifacts["result"] != "rejected_by_a" ||
		outcome.result.Artifacts["a_ok"] != false ||
		outcome.result.Artifacts["user"] != "u1" {
		t.Errorf("Artifacts = %v", outcome.result.Artifacts)
	}
	if finalCalled.Load() {
		t.Error("final unit should not have been executed")
	}
	select {
	case <-bCanceled:
	default:
		t.Error("Run returned before canceled sibling exited")
	}
}

func TestRunEarlyExitWithNilFinalOutputs(t *testing.T) {
	g := mustBuild(t, []dag.Unit{
		{ID: "first", Outputs: []dag.ArtifactID{"flag"}},
		{ID: "second", Inputs: []dag.ArtifactID{"flag"}, Outputs: []dag.ArtifactID{"done"}},
	})
	var secondCalled atomic.Bool
	doers := map[string]UnitDoer{
		"first": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			return ArtifactValues{"flag": "stop"}, nil
		}),
		"second": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			secondCalled.Store(true)
			return ArtifactValues{"done": true}, nil
		}),
	}
	result, err := Run(context.Background(), g, doers, nil, RunOptions{
		EarlyExit: func(unitID string, outputs ArtifactValues, _ ArtifactValues) (ArtifactValues, bool) {
			return nil, unitID == "first" && outputs["flag"] == "stop"
		},
	})
	if err != nil || result == nil || !result.EarlyStopped || result.StoppedBy != "first" ||
		result.Artifacts["flag"] != "stop" || secondCalled.Load() {
		t.Fatalf("Run() = (%+v, %v), secondCalled=%v", result, err, secondCalled.Load())
	}
}

func TestRunEarlyExitTriggeredByCacheHit(t *testing.T) {
	g := mustBuild(t, []dag.Unit{
		{ID: "check", Inputs: []dag.ArtifactID{"user"}, Outputs: []dag.ArtifactID{"blocked"}},
		{ID: "final", Inputs: []dag.ArtifactID{"blocked"}, Outputs: []dag.ArtifactID{"result"}},
	})
	var checkCalls, finalCalls atomic.Int32
	doers := map[string]UnitDoer{
		"check": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			checkCalls.Add(1)
			return ArtifactValues{"blocked": in["user"] == "bad"}, nil
		}),
		"final": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			finalCalls.Add(1)
			return ArtifactValues{"result": "allowed"}, nil
		}),
	}
	opts := RunOptions{
		Cache: &CacheOptions{
			Enabled: true,
			Store:   NewMemoryCache(),
			Units:   []string{"check", "final"},
		},
		EarlyExit: func(unitID string, outputs ArtifactValues, _ ArtifactValues) (ArtifactValues, bool) {
			if unitID == "check" && outputs["blocked"] == true {
				return ArtifactValues{"result": "blocked"}, true
			}
			return nil, false
		},
	}
	first, err := Run(context.Background(), g, doers, ArtifactValues{"user": "bad"}, opts)
	if err != nil || !first.EarlyStopped || first.StoppedBy != "check" || first.Artifacts["result"] != "blocked" {
		t.Fatalf("first Run() = (%+v, %v)", first, err)
	}
	second, err := Run(context.Background(), g, doers, ArtifactValues{"user": "bad"}, opts)
	if err != nil || !second.EarlyStopped || second.StoppedBy != "check" || second.Artifacts["result"] != "blocked" {
		t.Fatalf("second Run() = (%+v, %v)", second, err)
	}
	if checkCalls.Load() != 1 || finalCalls.Load() != 0 {
		t.Errorf("calls: check=%d final=%d, want 1 and 0", checkCalls.Load(), finalCalls.Load())
	}
}

func TestRunEarlyExitValidationAndPanic(t *testing.T) {
	g := mustBuild(t, []dag.Unit{
		{ID: "check", Outputs: []dag.ArtifactID{"ok"}},
		{ID: "final", Inputs: []dag.ArtifactID{"ok"}, Outputs: []dag.ArtifactID{"result"}},
	})
	doers := map[string]UnitDoer{
		"check": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			return ArtifactValues{"ok": false}, nil
		}),
		"final": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			return ArtifactValues{"result": "pass"}, nil
		}),
	}

	result, err := Run(context.Background(), g, doers, nil, RunOptions{
		EarlyExit: func(string, ArtifactValues, ArtifactValues) (ArtifactValues, bool) {
			return ArtifactValues{"undeclared": 1}, true
		},
	})
	var unitErr *UnitError
	if result != nil || !errors.Is(err, ErrInvalidOutput) || !errors.As(err, &unitErr) || unitErr.UnitID != "check" {
		t.Errorf("undeclared early-exit output: (%v, %v)", result, err)
	}

	result, err = Run(context.Background(), g, doers, nil, RunOptions{
		EarlyExit: func(string, ArtifactValues, ArtifactValues) (ArtifactValues, bool) {
			panic("boom")
		},
	})
	var panicErr *UnitPanicError
	if result != nil || !errors.As(err, &unitErr) || unitErr.UnitID != "check" ||
		!errors.As(err, &panicErr) || panicErr.Value != "boom" ||
		!strings.Contains(panicErr.Stack, "TestRunEarlyExitValidationAndPanic") {
		t.Errorf("early-exit panic: (%v, %v)", result, err)
	}
}

func TestRunBatchIsolatesEarlyExitSystemErrorAndSuccess(t *testing.T) {
	g := mustBuild(t, []dag.Unit{
		{ID: "load_user", Inputs: []dag.ArtifactID{"user"}, Outputs: []dag.ArtifactID{"tier"}},
		{ID: "check_scene", Inputs: []dag.ArtifactID{"scene", "tier"}, Outputs: []dag.ArtifactID{"status"}},
		{ID: "expensive_rpc", Inputs: []dag.ArtifactID{"scene", "status"}, Outputs: []dag.ArtifactID{"detail"}},
		{ID: "final", Inputs: []dag.ArtifactID{"status", "detail"}, Outputs: []dag.ArtifactID{"result"}},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sysErr := errors.New("downstream rpc timeout")
	var userCalls, expensiveCalls, finalCalls atomic.Int32
	errorSceneDone := make(chan struct{})

	doers := map[string]UnitDoer{
		"load_user": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			userCalls.Add(1)
			return ArtifactValues{"tier": "vip"}, nil
		}),
		"check_scene": doFunc(func(ctx context.Context, in ArtifactValues) (ArtifactValues, error) {
			switch in["scene"] {
			case "s_err":
				close(errorSceneDone)
				return nil, sysErr
			case "s_early_reject":
				return ArtifactValues{"status": "reject"}, nil
			case "s_early_match":
				// Ensure s_err has already failed before this scene finishes.
				select {
				case <-errorSceneDone:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return ArtifactValues{"status": "match"}, nil
			default:
				select {
				case <-errorSceneDone:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return ArtifactValues{"status": "continue"}, nil
			}
		}),
		"expensive_rpc": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			expensiveCalls.Add(1)
			return ArtifactValues{"detail": "ok"}, nil
		}),
		"final": doFunc(func(_ context.Context, in ArtifactValues) (ArtifactValues, error) {
			finalCalls.Add(1)
			return ArtifactValues{"result": "full_pass"}, nil
		}),
	}

	opts := RunOptions{
		MaxParallel: 4,
		EarlyExit: func(unitID string, outputs ArtifactValues, store ArtifactValues) (ArtifactValues, bool) {
			if unitID != "check_scene" {
				return nil, false
			}
			// Verify shared artifacts are visible in store during case EarlyExit.
			if store["tier"] != "vip" {
				t.Errorf("expected shared artifact tier=vip in EarlyExit store, got %v", store)
			}
			switch outputs["status"] {
			case "reject":
				return ArtifactValues{"result": "early_rejected"}, true
			case "match":
				return ArtifactValues{"result": "early_matched"}, true
			default:
				return nil, false
			}
		},
	}

	cases := []ArtifactValues{
		{"scene": "s_full"},
		{"scene": "s_early_reject"},
		{"scene": "s_err"},
		{"scene": "s_early_match"},
	}
	results, err := RunBatch(ctx, g, doers, ArtifactValues{"user": "u1"}, cases, opts)

	var caseErr *CaseError
	if len(results) != 4 || !errors.Is(err, sysErr) || !errors.As(err, &caseErr) || caseErr.Index != 2 {
		t.Fatalf("RunBatch() = (%+v, %v), caseErr=%v", results, err, caseErr)
	}
	if userCalls.Load() != 1 || expensiveCalls.Load() != 1 || finalCalls.Load() != 1 {
		t.Errorf("calls: user=%d expensive=%d final=%d, want 1, 1, 1",
			userCalls.Load(), expensiveCalls.Load(), finalCalls.Load())
	}

	// Case 0: full execution succeeded.
	if results[0].Err != nil || results[0].EarlyStopped || results[0].Artifacts["result"] != "full_pass" {
		t.Errorf("case 0 = %+v", results[0])
	}
	// Case 1: early-exit business rejection (not an error).
	if results[1].Err != nil || !results[1].EarlyStopped || results[1].StoppedBy != "check_scene" ||
		results[1].Artifacts["result"] != "early_rejected" {
		t.Errorf("case 1 = %+v", results[1])
	}
	// Case 2: system error isolated to case 2.
	if !errors.Is(results[2].Err, sysErr) || results[2].Artifacts != nil {
		t.Errorf("case 2 = %+v", results[2])
	}
	// Case 3: early-exit business match unaffected by case 2's system error.
	if results[3].Err != nil || !results[3].EarlyStopped || results[3].StoppedBy != "check_scene" ||
		results[3].Artifacts["result"] != "early_matched" {
		t.Errorf("case 3 = %+v", results[3])
	}
}

func TestRunBatchSharedEarlyExitSkipsAllCases(t *testing.T) {
	g := mustBuild(t, []dag.Unit{
		{ID: "check_blacklist", Inputs: []dag.ArtifactID{"user"}, Outputs: []dag.ArtifactID{"blacklisted"}},
		{ID: "check_scene", Inputs: []dag.ArtifactID{"scene", "blacklisted"}, Outputs: []dag.ArtifactID{"result"}},
	})
	var blacklistCalls, sceneCalls atomic.Int32
	doers := map[string]UnitDoer{
		"check_blacklist": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			blacklistCalls.Add(1)
			return ArtifactValues{"blacklisted": true}, nil
		}),
		"check_scene": doFunc(func(context.Context, ArtifactValues) (ArtifactValues, error) {
			sceneCalls.Add(1)
			return ArtifactValues{"result": "ok"}, nil
		}),
	}
	opts := RunOptions{
		EarlyExit: func(unitID string, outputs ArtifactValues, _ ArtifactValues) (ArtifactValues, bool) {
			if unitID == "check_blacklist" && outputs["blacklisted"] == true {
				return ArtifactValues{"result": "blacklisted"}, true
			}
			return nil, false
		},
	}
	results, err := RunBatch(context.Background(), g, doers,
		ArtifactValues{"user": "u_bad"},
		[]ArtifactValues{{"scene": "home"}, {"scene": "pay"}},
		opts,
	)
	if err != nil || len(results) != 2 {
		t.Fatalf("RunBatch() = (%+v, %v)", results, err)
	}
	if blacklistCalls.Load() != 1 || sceneCalls.Load() != 0 {
		t.Errorf("calls: blacklist=%d scene=%d, want 1 and 0", blacklistCalls.Load(), sceneCalls.Load())
	}
	for i, wantScene := range []string{"home", "pay"} {
		r := results[i]
		if r.Err != nil || !r.EarlyStopped || r.StoppedBy != "check_blacklist" ||
			r.Artifacts["result"] != "blacklisted" || r.Artifacts["scene"] != wantScene ||
			r.Artifacts["user"] != "u_bad" {
			t.Errorf("case %d = %+v", i, r)
		}
	}
	results[0].Artifacts["result"] = "mutated"
	if results[1].Artifacts["result"] != "blacklisted" {
		t.Error("shared early-exit result maps must be independent per case")
	}
}
