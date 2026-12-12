package dag

import (
	"strings"
	"testing"
)

func TestRenderers(t *testing.T) {
	g := mustBuild(t, []Unit{
		{ID: "consume", Inputs: []ArtifactID{"x"}, Outputs: []ArtifactID{"done"}},
		{ID: "produce", Inputs: []ArtifactID{"seed"}, Outputs: []ArtifactID{"x"}},
	}, Options{})
	wantText := "units:\n" +
		"  \"consume\" inputs=[\"x\"] outputs=[\"done\"]\n" +
		"  \"produce\" inputs=[\"seed\"] outputs=[\"x\"]\n" +
		"layers:\n" +
		"  0: [\"produce\"]\n" +
		"  1: [\"consume\"]\n" +
		"edges:\n" +
		"  \"produce\" -> \"consume\": [\"x\"]\n" +
		"external inputs: [\"seed\"]\n" +
		"terminal outputs: [\"done\"]\n"
	if got := g.Text(); got != wantText {
		t.Errorf("Text():\ngot:\n%s\nwant:\n%s", got, wantText)
	}
	wantDOT := "digraph DAG {\n" +
		"  n0 [label=\"consume\"];\n" +
		"  n1 [label=\"produce\"];\n" +
		"  n1 -> n0 [label=\"x\"];\n" +
		"}\n"
	if got := g.DOT(); got != wantDOT {
		t.Errorf("DOT():\ngot:\n%s\nwant:\n%s", got, wantDOT)
	}
	wantMermaid := "flowchart LR\n" +
		"  n0[\"consume\"]\n" +
		"  n1[\"produce\"]\n" +
		"  n1 -->|x| n0\n"
	if got := g.Mermaid(); got != wantMermaid {
		t.Errorf("Mermaid():\ngot:\n%s\nwant:\n%s", got, wantMermaid)
	}
}

func TestRenderEscapesSyntaxInLabels(t *testing.T) {
	g := mustBuild(t, []Unit{
		{ID: "a\"\\\n]", Outputs: []ArtifactID{"x|\"\\\n"}},
		{ID: "b[<", Inputs: []ArtifactID{"x|\"\\\n"}},
	}, Options{})
	if got := g.DOT(); !strings.Contains(got, `label="a\"\\\n]"`) ||
		!strings.Contains(got, `label="x|\"\\\n"`) {
		t.Errorf("DOT escaping failed:\n%s", got)
	}
	if got := g.Mermaid(); !strings.Contains(got, `a#34;#92;#10;#93;`) ||
		!strings.Contains(got, `b#91;#60;`) ||
		!strings.Contains(got, `x#124;#34;#92;#10;`) {
		t.Errorf("Mermaid escaping failed:\n%s", got)
	}
	if got := g.Text(); !strings.Contains(got, `"a\"\\\n]"`) ||
		!strings.Contains(got, `"x|\"\\\n"`) {
		t.Errorf("Text escaping failed:\n%s", got)
	}
}

func TestRenderEmptyGraph(t *testing.T) {
	g := mustBuild(t, nil, Options{})
	if got := g.DOT(); got != "digraph DAG {\n}\n" {
		t.Errorf("empty DOT = %q", got)
	}
	if got := g.Mermaid(); got != "flowchart LR\n" {
		t.Errorf("empty Mermaid = %q", got)
	}
	if got := g.Text(); got != "units:\nlayers:\nedges:\nexternal inputs: []\nterminal outputs: []\n" {
		t.Errorf("empty Text = %q", got)
	}
}
