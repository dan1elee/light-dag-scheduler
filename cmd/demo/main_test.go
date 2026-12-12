package main

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/dan1elee/light-dag-scheduler/scheduler"
)

func TestDemo(t *testing.T) {
	var output bytes.Buffer
	if err := run(context.Background(), &output); err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{
		"  0: [\"bonus\", \"factor\", \"source\"]\n",
		"  1: [\"double\", \"increment\"]\n",
		"  2: [\"sum\"]\n",
		"\"bonus\" inputs=[] outputs=[\"bonus\"]\n",
		"\"factor\" inputs=[\"factorSeed\"] outputs=[\"factor\"]\n",
		"\"sum\" inputs=[\"bonus\", \"factor\", \"left\", \"right\"] outputs=[\"result\"]\n",
		"\"bonus\" -> \"sum\": [\"bonus\"]\n",
		"\"factor\" -> \"sum\": [\"factor\"]\n",
		"external inputs: [\"factorSeed\", \"seed\"]\n",
		"DOT:\ndigraph DAG {\n",
		"Mermaid:\nflowchart LR\n",
		"Case 0: seed=7 result=77\n",
		"Case 1: seed=8 result=86\n",
		"Case 2: seed=9 result=95\n",
		"Shared calls: bonus=1 factor=1\n",
		"Cached case 0: seed=7 result=77\n",
		"Cached case 1: seed=10 result=104\n",
		"After reuse: source=4 bonus=1 factor=1 cacheEntries=18 (hook hits=6 executed=4)\n",
		"Isolated case 0: seed=7 result=77\n",
		"Isolated case 1: seed=0 result=0 (early-stopped by source)\n",
		"Isolated case 2: seed=-1 err=unit \"source\" failed: negative seed rejected by downstream\n",
		"Isolated batch sum calls: 1 (batchErr present: true, hooks: succeeded=7 skipped=6 failed=1)\n",
	} {
		if !strings.Contains(output.String(), expected) {
			t.Errorf("demo output missing %q:\n%s", expected, output.String())
		}
	}
}

func TestIntInput(t *testing.T) {
	for _, test := range []struct {
		name   string
		inputs scheduler.ArtifactValues
		want   string
	}{
		{"missing", nil, "missing input"},
		{"wrong type", scheduler.ArtifactValues{seedID: "seven"}, "expected int"},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := intInput(test.inputs, seedID)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Errorf("intInput() error = %v, want %q", err, test.want)
			}
		})
	}
}

type errorWriter struct{ err error }

func (w errorWriter) Write([]byte) (int, error) { return 0, w.err }

func TestDemoWriterError(t *testing.T) {
	want := errors.New("write failed")
	if err := run(context.Background(), errorWriter{err: want}); !errors.Is(err, want) {
		t.Errorf("run() error = %v, want %v", err, want)
	}
}
