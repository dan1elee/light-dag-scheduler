# light-dag-scheduler

[简体中文](README.zh-CN.md) | English

A Go 1.24 library for building and running dependency graphs. The `dag` package identifies dependencies from units' declared inputs and outputs, validates the graph, and renders it. The `scheduler` package runs units concurrently when their dependencies are ready. Graph algorithms and the ready queue live under `internal` and are not public API.

Run the complete example with `go run ./cmd/demo`. In addition to `source → double / increment → sum`, the graph includes `bonus → sum` and `factor → sum`, which do not depend on `source`; `factor` uses the external input `factorSeed`. A batch with seeds `7/8/9` yields `77/86/95`, running `bonus` and `factor` once each. A second batch with seeds `7/10` reuses cached unit outputs for seed 7 and executes the new seed-10 branch. The demo also prints text, DOT, and Mermaid representations; see `cmd/demo/main.go`.

```go
package main

import (
	"fmt"
	"log"

	"github.com/dan1elee/light-dag-scheduler/dag"
)

func main() {
	registry := dag.NewArtifactRegistry()
	raw, err := registry.Register("raw")
	if err != nil {
		log.Fatal(err)
	}
	for _, name := range []string{"url", "a", "b", "result"} {
		if _, err := registry.Register(name); err != nil {
			log.Fatal(err)
		}
	}

	graph, err := dag.Build(registry, []dag.Unit{
		{ID: "fetch", Inputs: []dag.ArtifactID{"url"}, Outputs: []dag.ArtifactID{raw}},
		{ID: "parse-a", Inputs: []dag.ArtifactID{raw}, Outputs: []dag.ArtifactID{"a"}},
		{ID: "parse-b", Inputs: []dag.ArtifactID{raw}, Outputs: []dag.ArtifactID{"b"}},
		{ID: "merge", Inputs: []dag.ArtifactID{"a", "b"}, Outputs: []dag.ArtifactID{"result"}},
	}, dag.Options{})
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println(graph.Layers())         // [[fetch] [parse-a parse-b] [merge]]
	fmt.Println(graph.ExternalInputs()) // [url]
	fmt.Println(graph.TerminalOutputs()) // [result]
	fmt.Print(graph.Text())              // Deterministic text report
	fmt.Print(graph.DOT())               // Graphviz DOT
	fmt.Print(graph.Mermaid())           // Mermaid flowchart
}
```

`ArtifactID` identifies an artifact; it does not hold its runtime value. Before building a graph, create an `ArtifactRegistry` and call `Register` for every input and output. Registration validates the name and returns an `ArtifactID`. `NewArtifactID` and string literals only create IDs; they **do not register them**. `Build` rejects unregistered IDs. Dependencies are determined by exact `ArtifactID` equality, not by inspecting types or values.

An input with no producing unit is treated as an external input by default. To require every input to be produced by a unit, use `dag.Options{RejectExternalInputs: true}`. Each output ID can have only one producer. Duplicate declarations, multiple producers, external inputs in strict mode, and cycles cause `Build` to return `nil, error`. Use `errors.Is(err, dag.ErrCycle)` or other sentinel errors to identify the failure; `errors.As` exposes the detailed `*dag.BuildError`, including a closed cycle path.

`Graph.Edges()` returns direct `From -> To` dependencies and the artifacts behind each edge. `Graph.Predecessors` and `Graph.Successors` return direct neighbors; `Graph.Layers()` groups units by their earliest possible start layer. Renderings show unit nodes only. Query external inputs and terminal outputs through the graph API or `Text()`.

## Scheduling example

The caller supplies each unit's behavior by implementing `UnitDoer.Do(ctx, inputs)`. The scheduler binds implementations by unit ID. `Do` receives only its declared inputs and must return exactly its declared outputs:

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/dan1elee/light-dag-scheduler/dag"
	"github.com/dan1elee/light-dag-scheduler/scheduler"
)

type sourceDo struct{}

func (sourceDo) Do(ctx context.Context, inputs scheduler.ArtifactValues) (scheduler.ArtifactValues, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return scheduler.ArtifactValues{"raw": inputs["seed"]}, nil
}

type consumeDo struct{}

func (consumeDo) Do(ctx context.Context, inputs scheduler.ArtifactValues) (scheduler.ArtifactValues, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return scheduler.ArtifactValues{"result": inputs["raw"]}, nil
}

func main() {
	registry := dag.NewArtifactRegistry()
	for _, name := range []string{"seed", "raw", "result"} {
		if _, err := registry.Register(name); err != nil {
			log.Fatal(err)
		}
	}
	graph, err := dag.Build(registry, []dag.Unit{
		{ID: "source", Inputs: []dag.ArtifactID{"seed"}, Outputs: []dag.ArtifactID{"raw"}},
		{ID: "consume", Inputs: []dag.ArtifactID{"raw"}, Outputs: []dag.ArtifactID{"result"}},
	}, dag.Options{})
	if err != nil {
		log.Fatal(err)
	}

	result, err := scheduler.Run(
		context.Background(),
		graph,
		map[string]scheduler.UnitDoer{"source": sourceDo{}, "consume": consumeDo{}},
		scheduler.ArtifactValues{"seed": "hello"},
		scheduler.RunOptions{MaxParallel: 2},
	)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(result.Artifacts["result"]) // hello
}
```

`scheduler.Run` does not wait for an entire layer: a unit may start as soon as all its predecessors have succeeded and their outputs pass validation. The default concurrency limit is `runtime.GOMAXPROCS(0)`. On failure, it stops dispatching work, cancels running `Do` calls, waits for them to respond to the context, and returns `nil, error`. Artifact values use `any`; callers must make shared mutable values safe for concurrent access. There are no automatic retries or rollback.

`scheduler.RunBatch(ctx, graph, doers, shared, cases, opts)` runs one graph against multiple sets of external values. Put fixed values (such as `factorSeed`) in `shared`, and varying values (such as different `seed` values) in the ordered `cases` slice. Units independent of the varying inputs run once, and their outputs are reused; the other units run per case. Results follow the order of `cases`. The scheduler does not compare `any` values for equality. `MaxParallel` applies across all cases. Shared work finishes before case-specific work begins, and the same `UnitDoer` may run concurrently across cases, so it must be reentrant. If a case fails, no partial results are returned; `CaseError.Index` identifies the case.

Cross-run caching is disabled by default. Enable it explicitly for `Run` or `RunBatch`:

```go
var store scheduler.CacheStore = scheduler.NewMemoryCache()
opts := scheduler.RunOptions{Cache: &scheduler.CacheOptions{
	Enabled: true,
	Store:   store,                    // Reuse the same instance across runs
	Units:   []string{"source", "sum"}, // Only deterministic, side-effect-free units
	TTL:     10 * time.Minute,         // Defaults to five minutes
	Version: "v1",                     // Update when Do behavior changes
}}
```

Pass `opts` to `Run` or `RunBatch`. `Store` accepts the `CacheStore` interface: callers can implement `Get(ctx, key) (ArtifactValues, bool)` and `Set(ctx, key, outputs, ttl)` for their own backend. Implementations must be concurrency-safe, enforce TTL, and handle backend failures themselves (treat read errors as misses and skip failed writes). The scheduler copies maps at the store boundary and validates cached output IDs; values are still shallow-copied. The built-in `MemoryCache` retains at most 1024 entries and evicts older insertions when full. Default keys support `nil`, `bool`, `string`, built-in integer and floating-point types, and `[]byte`. Unsupported input values run normally without caching; for complex values, provide a stable `KeyFunc` that distinguishes all inputs affecting the output. Concurrent requests for a cold key may compute it more than once; there is no singleflight deduplication. Enabling caching requires a `Store` and a nonempty `Units` allowlist. Negative TTLs and unknown or duplicate unit IDs are rejected before any `Do` starts. Do not cache units with side effects.

Run tests with `go test ./...`.
