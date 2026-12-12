package readyqueue

// Ints is a binary min-heap of dense unit indices (0..N-1).
// Because units are sorted lexicographically by ID, popping the smallest index
// preserves deterministic lexicographic unit ID order without interface boxing.
type Ints []int

// Push inserts idx while maintaining the min-heap invariant.
func (h *Ints) Push(idx int) {
	*h = append(*h, idx)
	h.up(len(*h) - 1)
}

// Pop removes and returns the smallest index in the heap.
// Caller must ensure len(*h) > 0.
func (h *Ints) Pop() int {
	s := *h
	top := s[0]
	last := len(s) - 1
	s[0] = s[last]
	*h = s[:last]
	if last > 0 {
		h.down(0, last)
	}
	return top
}

func (h *Ints) up(i int) {
	s := *h
	for {
		parent := (i - 1) / 2
		if i == 0 || s[parent] <= s[i] {
			break
		}
		s[parent], s[i] = s[i], s[parent]
		i = parent
	}
}

func (h *Ints) down(i, n int) {
	s := *h
	for {
		left := 2*i + 1
		if left >= n {
			break
		}
		smallest := left
		if right := left + 1; right < n && s[right] < s[left] {
			smallest = right
		}
		if s[i] <= s[smallest] {
			break
		}
		s[i], s[smallest] = s[smallest], s[i]
		i = smallest
	}
}
