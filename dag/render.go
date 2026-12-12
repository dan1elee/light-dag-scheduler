package dag

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
)

// Text returns a deterministic, human-readable description of the graph.
func (g *Graph) Text() string {
	var b strings.Builder
	b.WriteString("units:\n")
	for _, unit := range g.units {
		fmt.Fprintf(&b, "  %s inputs=%s outputs=%s\n",
			strconv.Quote(unit.ID), quotedList(unit.Inputs), quotedList(unit.Outputs))
	}
	b.WriteString("layers:\n")
	for i, layer := range g.layers {
		fmt.Fprintf(&b, "  %d: %s\n", i, quotedList(layer))
	}
	b.WriteString("edges:\n")
	for _, edge := range g.edges {
		fmt.Fprintf(&b, "  %s -> %s: %s\n",
			strconv.Quote(edge.From), strconv.Quote(edge.To), quotedList(edge.Outputs))
	}
	fmt.Fprintf(&b, "external inputs: %s\n", quotedList(g.externalInputs))
	fmt.Fprintf(&b, "terminal outputs: %s\n", quotedList(g.terminalOutputs))
	return b.String()
}

func quotedList[T ~string](names []T) string {
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = strconv.Quote(string(name))
	}
	return "[" + strings.Join(quoted, ", ") + "]"
}

// DOT renders a Graphviz DOT graph. Node identifiers are generated, not
// derived from user-supplied IDs; the original IDs are visible as labels.
func (g *Graph) DOT() string {
	var b strings.Builder
	b.WriteString("digraph DAG {\n")
	for i, unit := range g.units {
		fmt.Fprintf(&b, "  n%d [label=%s];\n", i, dotQuote(unit.ID))
	}
	for _, edge := range g.edges {
		labels := make([]string, len(edge.Outputs))
		for i, output := range edge.Outputs {
			labels[i] = output.String()
		}
		fmt.Fprintf(&b, "  n%d -> n%d [label=%s];\n",
			g.byID[edge.From], g.byID[edge.To], dotQuote(strings.Join(labels, ", ")))
	}
	b.WriteString("}\n")
	return b.String()
}

func dotQuote(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if unicode.IsControl(r) {
				fmt.Fprintf(&b, `\\u%04X`, r)
			} else {
				b.WriteRune(r)
			}
		}
	}
	b.WriteByte('"')
	return b.String()
}

// Mermaid renders a Mermaid flowchart. Generated node identifiers avoid
// interpreting user-supplied IDs as diagram syntax.
func (g *Graph) Mermaid() string {
	var b strings.Builder
	b.WriteString("flowchart LR\n")
	for i, unit := range g.units {
		fmt.Fprintf(&b, "  n%d[\"%s\"]\n", i, mermaidEscape(unit.ID))
	}
	for _, edge := range g.edges {
		labels := make([]string, len(edge.Outputs))
		for i, output := range edge.Outputs {
			labels[i] = mermaidEscape(output.String())
		}
		fmt.Fprintf(&b, "  n%d -->|%s| n%d\n",
			g.byID[edge.From], strings.Join(labels, ", "), g.byID[edge.To])
	}
	return b.String()
}

// Mermaid supports decimal entity codes of the form #<codepoint>; in labels.
// Escape punctuation that could terminate a node or edge label, as well as
// controls. Keep ordinary letters, numbers, and spaces legible.
func mermaidEscape(s string) string {
	var b strings.Builder
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsNumber(r) || r == ' ' || r == '_' || r == '-' || r == '.' {
			b.WriteRune(r)
		} else {
			fmt.Fprintf(&b, "#%d;", r)
		}
	}
	return b.String()
}
