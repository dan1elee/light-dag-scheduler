// Package graphalg holds dependency algorithms not exposed by the graph API.
package graphalg

import "slices"

// FindCycle returns a closed cycle among the vertices left by Kahn's algorithm.
// IDs and successor lists must be sorted for a deterministic result.
func FindCycle(ids []string, successors map[string][]string, indegree map[string]int) []string {
	state := make(map[string]uint8, len(ids))
	position := make(map[string]int, len(ids))
	var path []string
	var visit func(string) []string
	visit = func(id string) []string {
		state[id] = 1
		position[id] = len(path)
		path = append(path, id)
		for _, next := range successors[id] {
			if indegree[next] == 0 {
				continue
			}
			switch state[next] {
			case 0:
				if cycle := visit(next); cycle != nil {
					return cycle
				}
			case 1:
				return append(slices.Clone(path[position[next]:]), next)
			}
		}
		path = path[:len(path)-1]
		state[id] = 2
		return nil
	}
	for _, id := range ids {
		if indegree[id] > 0 && state[id] == 0 {
			if cycle := visit(id); cycle != nil {
				return cycle
			}
		}
	}
	return nil // Unreachable for a graph left unprocessed by Kahn's algorithm.
}
