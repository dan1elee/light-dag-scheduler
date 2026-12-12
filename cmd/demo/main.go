package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"sync/atomic"

	"github.com/dan1elee/light-dag-scheduler/dag"
	"github.com/dan1elee/light-dag-scheduler/scheduler"
)

const (
	seedID       dag.ArtifactID = "seed"
	rawID        dag.ArtifactID = "raw"
	leftID       dag.ArtifactID = "left"
	rightID      dag.ArtifactID = "right"
	factorSeedID dag.ArtifactID = "factorSeed"
	factorID     dag.ArtifactID = "factor"
	bonusID      dag.ArtifactID = "bonus"
	resultID     dag.ArtifactID = "result"
)

type sourceDo struct{}

func (sourceDo) Do(ctx context.Context, inputs scheduler.ArtifactValues) (scheduler.ArtifactValues, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	seed, err := intInput(inputs, seedID)
	if err != nil {
		return nil, err
	}
	return scheduler.ArtifactValues{rawID: seed}, nil
}

type doubleDo struct{}

func (doubleDo) Do(ctx context.Context, inputs scheduler.ArtifactValues) (scheduler.ArtifactValues, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	raw, err := intInput(inputs, rawID)
	if err != nil {
		return nil, err
	}
	return scheduler.ArtifactValues{leftID: raw * 2}, nil
}

type incrementDo struct{}

func (incrementDo) Do(ctx context.Context, inputs scheduler.ArtifactValues) (scheduler.ArtifactValues, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	raw, err := intInput(inputs, rawID)
	if err != nil {
		return nil, err
	}
	return scheduler.ArtifactValues{rightID: raw + 3}, nil
}

type factorDo struct{}

func (factorDo) Do(ctx context.Context, inputs scheduler.ArtifactValues) (scheduler.ArtifactValues, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	factor, err := intInput(inputs, factorSeedID)
	if err != nil {
		return nil, err
	}
	return scheduler.ArtifactValues{factorID: factor}, nil
}

type bonusDo struct{}

func (bonusDo) Do(ctx context.Context, _ scheduler.ArtifactValues) (scheduler.ArtifactValues, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return scheduler.ArtifactValues{bonusID: 5}, nil
}

type countedDoer struct {
	doer  scheduler.UnitDoer
	calls *atomic.Int32
}

func (d countedDoer) Do(ctx context.Context, inputs scheduler.ArtifactValues) (scheduler.ArtifactValues, error) {
	d.calls.Add(1)
	return d.doer.Do(ctx, inputs)
}

type guardedSourceDo struct {
	doer scheduler.UnitDoer
}

func (d guardedSourceDo) Do(ctx context.Context, inputs scheduler.ArtifactValues) (scheduler.ArtifactValues, error) {
	seed, err := intInput(inputs, seedID)
	if err != nil {
		return nil, err
	}
	if seed < 0 {
		return nil, errors.New("negative seed rejected by downstream")
	}
	return d.doer.Do(ctx, inputs)
}

type sumDo struct{}

func (sumDo) Do(ctx context.Context, inputs scheduler.ArtifactValues) (scheduler.ArtifactValues, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	left, err := intInput(inputs, leftID)
	if err != nil {
		return nil, err
	}
	right, err := intInput(inputs, rightID)
	if err != nil {
		return nil, err
	}
	factor, err := intInput(inputs, factorID)
	if err != nil {
		return nil, err
	}
	bonus, err := intInput(inputs, bonusID)
	if err != nil {
		return nil, err
	}
	return scheduler.ArtifactValues{resultID: (left+right)*factor + bonus}, nil
}

func intInput(inputs scheduler.ArtifactValues, id dag.ArtifactID) (int, error) {
	value, ok := inputs[id]
	if !ok {
		return 0, fmt.Errorf("missing input %q", id)
	}
	number, ok := value.(int)
	if !ok {
		return 0, fmt.Errorf("input %q: expected int, got %T", id, value)
	}
	return number, nil
}

func run(ctx context.Context, output io.Writer) error {
	registry := dag.NewArtifactRegistry()
	for _, id := range []dag.ArtifactID{
		seedID, rawID, leftID, rightID, factorSeedID, factorID, bonusID, resultID,
	} {
		if _, err := registry.Register(id.String()); err != nil {
			return fmt.Errorf("register artifact %q: %w", id, err)
		}
	}

	graph, err := dag.Build(registry, []dag.Unit{
		{ID: "source", Inputs: []dag.ArtifactID{seedID}, Outputs: []dag.ArtifactID{rawID}},
		{ID: "double", Inputs: []dag.ArtifactID{rawID}, Outputs: []dag.ArtifactID{leftID}},
		{ID: "increment", Inputs: []dag.ArtifactID{rawID}, Outputs: []dag.ArtifactID{rightID}},
		{ID: "factor", Inputs: []dag.ArtifactID{factorSeedID}, Outputs: []dag.ArtifactID{factorID}},
		{ID: "bonus", Outputs: []dag.ArtifactID{bonusID}},
		{ID: "sum", Inputs: []dag.ArtifactID{leftID, rightID, factorID, bonusID}, Outputs: []dag.ArtifactID{resultID}},
	}, dag.Options{})
	if err != nil {
		return fmt.Errorf("build graph: %w", err)
	}

	var sourceCalls, bonusCalls, factorCalls atomic.Int32
	cases := []scheduler.ArtifactValues{
		{seedID: 7},
		{seedID: 8},
		{seedID: 9},
	}
	doers := map[string]scheduler.UnitDoer{
		"source":    countedDoer{doer: sourceDo{}, calls: &sourceCalls},
		"double":    doubleDo{},
		"increment": incrementDo{},
		"factor":    countedDoer{doer: factorDo{}, calls: &factorCalls},
		"bonus":     countedDoer{doer: bonusDo{}, calls: &bonusCalls},
		"sum":       sumDo{},
	}
	memCache := scheduler.NewMemoryCacheWithOptions(scheduler.MemoryCacheOptions{
		Capacity:            256,
		InitialCapacity:     64,
		ProactiveExpiration: true,
	})
	defer memCache.Close()
	var cacheStore scheduler.CacheStore = memCache
	plan, err := scheduler.Compile(graph, doers, scheduler.CompileOptions{
		Cache: &scheduler.CacheOptions{
			Enabled: true,
			Store:   cacheStore,
			Units:   []string{"source", "double", "increment", "factor", "bonus", "sum"},
			Version: "demo-v1",
		},
	})
	if err != nil {
		return fmt.Errorf("compile plan: %w", err)
	}
	batchPlan, err := plan.CompileBatch([]dag.ArtifactID{factorSeedID})
	if err != nil {
		return fmt.Errorf("compile batch plan: %w", err)
	}
	options := scheduler.RunOptions{MaxParallel: 3}
	fixed := scheduler.ArtifactValues{factorSeedID: 3}
	results, err := batchPlan.Run(ctx, fixed, cases, options)
	if err != nil {
		return fmt.Errorf("run graph batch: %w", err)
	}

	if _, err := fmt.Fprintf(output, "Graph:\n%sDOT:\n%sMermaid:\n%s",
		graph.Text(), graph.DOT(), graph.Mermaid()); err != nil {
		return err
	}
	for i, result := range results {
		if _, err := fmt.Fprintf(output, "Case %d: seed=%v result=%v\n",
			i, cases[i][seedID], result.Artifacts[resultID]); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(output, "Shared calls: bonus=%d factor=%d\n",
		bonusCalls.Load(), factorCalls.Load()); err != nil {
		return err
	}
	var cachedHits, cachedRuns atomic.Int32
	cachedOpts := options
	cachedOpts.Hooks = &scheduler.Hooks{
		OnUnitEnd: func(_ context.Context, e scheduler.UnitEndEvent) {
			if e.CacheHit {
				cachedHits.Add(1)
			} else if e.Status == scheduler.UnitStatusSucceeded {
				cachedRuns.Add(1)
			}
		},
	}
	nextCases := []scheduler.ArtifactValues{{seedID: 7}, {seedID: 10}}
	cached, err := batchPlan.Run(ctx, fixed, nextCases, cachedOpts)
	if err != nil {
		return fmt.Errorf("run cached graph batch: %w", err)
	}
	for i, result := range cached {
		if _, err := fmt.Fprintf(output, "Cached case %d: seed=%v result=%v\n",
			i, nextCases[i][seedID], result.Artifacts[resultID]); err != nil {
			return err
		}
	}
	memCache.CleanUp()
	if _, err := fmt.Fprintf(output, "After reuse: source=%d bonus=%d factor=%d cacheEntries=%d (hook hits=%d executed=%d)\n",
		sourceCalls.Load(),
		bonusCalls.Load(), factorCalls.Load(), memCache.Len(), cachedHits.Load(), cachedRuns.Load()); err != nil {
		return err
	}

	// Demonstrate EarlyExit and per-case failure isolation on the same graph:
	// seed=7 runs normally, seed=0 short-circuits right after source (skipping sum),
	// and seed=-1 fails without affecting the other cases.
	var isolatedSumCalls, hookSucceeded, hookSkipped, hookFailed atomic.Int32
	isolatedDoers := map[string]scheduler.UnitDoer{
		"source":    guardedSourceDo{doer: sourceDo{}},
		"double":    doubleDo{},
		"increment": incrementDo{},
		"factor":    factorDo{},
		"bonus":     bonusDo{},
		"sum":       countedDoer{doer: sumDo{}, calls: &isolatedSumCalls},
	}
	isolatedCases := []scheduler.ArtifactValues{{seedID: 7}, {seedID: 0}, {seedID: -1}}
	isolatedOpts := scheduler.RunOptions{
		MaxParallel: 3,
		EarlyExit: func(unitID string, outputs, _ scheduler.ArtifactValues) (scheduler.ArtifactValues, bool) {
			if unitID == "source" && outputs[rawID] == 0 {
				return scheduler.ArtifactValues{resultID: 0}, true
			}
			return nil, false
		},
		Hooks: &scheduler.Hooks{
			OnUnitEnd: func(_ context.Context, e scheduler.UnitEndEvent) {
				switch e.Status {
				case scheduler.UnitStatusSucceeded:
					hookSucceeded.Add(1)
				case scheduler.UnitStatusSkipped:
					hookSkipped.Add(1)
				case scheduler.UnitStatusFailed:
					hookFailed.Add(1)
				}
			},
		},
	}
	isolatedResults, batchErr := scheduler.RunBatch(ctx, graph, isolatedDoers, fixed, isolatedCases, isolatedOpts)
	if isolatedResults == nil {
		return fmt.Errorf("run isolated batch: %w", batchErr)
	}
	for i, result := range isolatedResults {
		switch {
		case result.Err != nil:
			if _, err := fmt.Fprintf(output, "Isolated case %d: seed=%v err=%v\n",
				i, isolatedCases[i][seedID], result.Err); err != nil {
				return err
			}
		case result.EarlyStopped:
			if _, err := fmt.Fprintf(output, "Isolated case %d: seed=%v result=%v (early-stopped by %s)\n",
				i, isolatedCases[i][seedID], result.Artifacts[resultID], result.StoppedBy); err != nil {
				return err
			}
		default:
			if _, err := fmt.Fprintf(output, "Isolated case %d: seed=%v result=%v\n",
				i, isolatedCases[i][seedID], result.Artifacts[resultID]); err != nil {
				return err
			}
		}
	}
	_, err = fmt.Fprintf(output, "Isolated batch sum calls: %d (batchErr present: %v, hooks: succeeded=%d skipped=%d failed=%d)\n",
		isolatedSumCalls.Load(), batchErr != nil, hookSucceeded.Load(), hookSkipped.Load(), hookFailed.Load())
	return err
}

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}
