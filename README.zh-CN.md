# light-dag-scheduler

[English](README.md) | 简体中文

Go 1.24 库：`dag` 根据 unit 的 input / output 识别、检测并绘制 DAG；`scheduler` 在图上按依赖并行执行 unit。内部图算法和就绪队列位于 `internal`，不构成对外 API。

运行完整示例：`go run ./cmd/demo`。除了 `source → double / increment → sum`，它还有不依赖 `source` 的 `bonus → sum` 和 `factor → sum`；`factor` 使用外部输入 `factorSeed`。示例对 `seed=7/8/9` 批量运行，输出 `77/86/95`，而 `bonus` 和 `factor` 各只执行一次；第二次运行 `seed=7/10` 时命中跨次缓存，只有新输入 10 的链路再次执行。同时打印文本、DOT 和 Mermaid。源码见 `cmd/demo/main.go`。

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
	fmt.Print(graph.Text())              // 稳定的文本报告
	fmt.Print(graph.DOT())               // Graphviz DOT
	fmt.Print(graph.Mermaid())           // Mermaid flowchart
}
```

`ArtifactID` 是产物标识符，不是实际数据。每次构图先创建 `ArtifactRegistry`，用 `Register` 登记所有 input/output；它会校验名称并返回 `ArtifactID`。`NewArtifactID` 或字面量只创建 ID，**不会注册**；未注册的 ID 会被 `Build` 拒绝。依赖识别仍通过 `ArtifactID` 的精确相等完成，不会推断产物的类型或内容。

没有生产者的 input 默认视为外部输入。若所有 input 必须由传入的 unit 生成，使用 `dag.Options{RejectExternalInputs: true}`。同名 output 只能有一个生产者；重复声明、重复生产者、严格模式下的外部 input 或环都会使 `Build` 返回 `nil, error`。可通过 `errors.Is(err, dag.ErrCycle)` 等哨兵错误判断类型，使用 `errors.As` 取得 `*dag.BuildError` 中的详细信息及闭合的环路径。

`Graph.Edges()` 返回直接的 `From -> To` 依赖及对应的产物名；`Graph.Predecessors` / `Graph.Successors` 可查询 unit 的直接相邻节点；`Graph.Layers()` 返回最早可开始的分层。渲染仅展示 unit 节点；外部输入和终点产物可通过查询 API 或 `Text()` 获取。

## 调度示例

每个 unit 的具体行为由调用方实现 `UnitDoer.Do(ctx, inputs)`；调度器按 unit ID 绑定实现。`Do` 只收到该 unit 声明的 input，返回的 output 必须与声明完全一致：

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

`scheduler.Run` 不等整层结束：某 unit 的全部前驱成功、产物通过校验后即可开始。默认并发上限为 `runtime.GOMAXPROCS(0)`；失败时停止派发并取消正在运行的 `Do`，等待它们响应 context 后返回 `nil, error`。产物值使用 `any`，共享的可变值须由调用方保证并发安全；没有自动重试或回滚。

`scheduler.RunBatch(ctx, graph, doers, shared, cases, opts)` 对同一张图的多组外部值运行：`shared` 放固定值（例如 `factorSeed`），`cases` 按顺序放每组变化值（例如不同的 `seed`）。调度器根据依赖找出不受变化值影响的 unit，只执行一次并复用产物；其他 unit 逐组运行，返回与 `cases` 同序的结果。不会对 `any` 做相等比较；`MaxParallel` 是所有 case 共享的并发上限。共享计算先完成，然后才运行逐组分支；同一个 `UnitDoer` 可能跨 case 并发执行，需要可重入。任一 case 失败则不返回部分结果，错误含 `CaseError.Index`。

跨次缓存默认关闭；`Run` 和 `RunBatch` 均可显式开启：

```go
var store scheduler.CacheStore = scheduler.NewMemoryCache()
opts := scheduler.RunOptions{Cache: &scheduler.CacheOptions{
	Enabled: true,
	Store:   store,                    // 多次调用复用同一实例
	Units:   []string{"source", "sum"}, // 仅列出确定性、无副作用的 unit
	TTL:     10 * time.Minute,         // 省略时为 5 分钟
	Version: "v1",                     // Do 实现改变后更新
}}
```

使用 `opts` 调用 `Run` / `RunBatch` 即可。`Store` 是 `CacheStore` 接口，调用方可实现 `Get(ctx, key) (ArtifactValues, bool)` 和 `Set(ctx, key, outputs, ttl)` 接入自己的存储；实现需要并发安全、遵守 TTL，并自行处理后端读写故障（读失败视为未命中，写失败跳过）。调度器会复制接口边界的 map 并校验命中的 output ID；值仍仅浅拷贝。内置 `MemoryCache` 最多保存 1024 条，满额淘汰较早写入的条目。默认 key 支持 `nil`、`bool`、`string`、内置整数/浮点数和 `[]byte`；不支持的输入正常执行但不缓存。复杂值可提供 `KeyFunc`，由调用方保证 key 包含所有影响输出的输入且稳定；并发同 key 的首次请求可能重复计算，不做 singleflight。开启缓存必须提供 `Store` 和非空 `Units`，负 TTL、未知/重复 unit ID 会在任何 `Do` 启动前报错。没有副作用保证的 unit 不应加入 allowlist。

运行测试：`go test ./...`。
