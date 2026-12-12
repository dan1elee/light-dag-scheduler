package dag

import (
	"errors"
	"reflect"
	"testing"
)

func TestNewArtifactID(t *testing.T) {
	id, err := NewArtifactID("原始数据")
	if err != nil || id != ArtifactID("原始数据") || id.String() != "原始数据" {
		t.Fatalf("NewArtifactID() = (%q, %v)", id, err)
	}
	for _, invalid := range []string{"", string([]byte{0xff})} {
		id, err := NewArtifactID(invalid)
		if id != "" || !errors.Is(err, ErrInvalidArtifactID) {
			t.Errorf("NewArtifactID(%q) = (%q, %v), want invalid artifact ID", invalid, id, err)
		}
	}
}

func TestConstructedArtifactIDMatchesDeclarations(t *testing.T) {
	id, err := NewArtifactID("raw")
	if err != nil {
		t.Fatal(err)
	}
	g := mustBuild(t, []Unit{
		{ID: "source", Outputs: []ArtifactID{id}},
		{ID: "consumer", Inputs: []ArtifactID{id, "Raw"}},
	}, Options{})
	if got := g.Edges(); !reflect.DeepEqual(got, []Edge{
		{From: "source", To: "consumer", Outputs: []ArtifactID{id}},
	}) {
		t.Errorf("Edges() = %#v", got)
	}
	if got := g.ExternalInputs(); !reflect.DeepEqual(got, []ArtifactID{"Raw"}) {
		t.Errorf("ExternalInputs() = %v", got)
	}
}
