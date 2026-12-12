package dag

import (
	"errors"
	"fmt"
	"unicode/utf8"
)

// ArtifactID identifies a logical input or output, not its runtime value.
// Matching is exact and case-sensitive.
type ArtifactID string

// ErrInvalidArtifactID indicates an empty or non-UTF-8 artifact identifier.
var ErrInvalidArtifactID = errors.New("invalid artifact ID")

// NewArtifactID validates and constructs an artifact identifier.
func NewArtifactID(name string) (ArtifactID, error) {
	id := ArtifactID(name)
	if err := validateArtifactID(id); err != nil {
		return "", err
	}
	return id, nil
}

func validateArtifactID(id ArtifactID) error {
	if id == "" {
		return fmt.Errorf("%w: empty name", ErrInvalidArtifactID)
	}
	if !utf8.ValidString(string(id)) {
		return fmt.Errorf("%w: invalid UTF-8", ErrInvalidArtifactID)
	}
	return nil
}

// String returns the underlying artifact name.
func (id ArtifactID) String() string { return string(id) }
