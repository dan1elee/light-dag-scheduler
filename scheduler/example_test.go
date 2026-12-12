package scheduler_test

import (
	"context"
	"fmt"

	"github.com/dan1elee/light-dag-scheduler/dag"
	"github.com/dan1elee/light-dag-scheduler/scheduler"
)

type passDo struct{}

func (passDo) Do(ctx context.Context, inputs scheduler.ArtifactValues) (scheduler.ArtifactValues, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return scheduler.ArtifactValues{"result": inputs["seed"]}, nil
}

func ExampleRun() {
	registry := dag.NewArtifactRegistry()
	seed, err := registry.Register("seed")
	if err != nil {
		panic(err)
	}
	resultID, err := registry.Register("result")
	if err != nil {
		panic(err)
	}
	graph, err := dag.Build(registry, []dag.Unit{
		{ID: "pass", Inputs: []dag.ArtifactID{seed}, Outputs: []dag.ArtifactID{resultID}},
	}, dag.Options{})
	if err != nil {
		panic(err)
	}
	result, err := scheduler.Run(
		context.Background(),
		graph,
		map[string]scheduler.UnitDoer{"pass": passDo{}},
		scheduler.ArtifactValues{"seed": "hello"},
		scheduler.RunOptions{},
	)
	if err != nil {
		panic(err)
	}
	fmt.Println(result.Artifacts["result"])
	// Output: hello
}
