// Package readyqueue provides a lexicographic priority queue for ready unit IDs.
package readyqueue

// IDs implements heap.Interface. Use container/heap to push or pop IDs.
type IDs []string

func (ids IDs) Len() int           { return len(ids) }
func (ids IDs) Less(i, j int) bool { return ids[i] < ids[j] }
func (ids IDs) Swap(i, j int)      { ids[i], ids[j] = ids[j], ids[i] }

func (ids *IDs) Push(value any) { *ids = append(*ids, value.(string)) }

func (ids *IDs) Pop() any {
	last := len(*ids) - 1
	value := (*ids)[last]
	*ids = (*ids)[:last]
	return value
}
