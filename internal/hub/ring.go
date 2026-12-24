package hub

import (
	"sort"
	"time"
)

// ring keeps the latest values, up to a number and an age, in position
// order. It is a circular buffer: values are added at one end and dropped
// from the other without moving the rest.
type ring[T Value] struct {
	// vals and added hold n values, from first, and when each was added.
	// They are separate so that the values can be copied out in one go.
	vals   []T
	added  []time.Time
	first  int
	n      int
	maxAge time.Duration // 0 means no limit
}

func newRing[T Value](capacity int, maxAge time.Duration) *ring[T] {
	return &ring[T]{vals: make([]T, capacity), added: make([]time.Time, capacity), maxAge: maxAge}
}

// index returns the index in vals of the i-th value kept, from the oldest.
func (r *ring[T]) index(i int) int {
	return (r.first + i) % len(r.vals)
}

// push adds v, added at now, dropping values beyond the ring's number or
// age. It returns the position of the newest value dropped, and whether
// any was: every value after that position is kept.
func (r *ring[T]) push(v T, now time.Time) (dropped uint64, ok bool) {
	if len(r.vals) == 0 {
		return v.Position(), true // keeps nothing
	}
	if r.n == len(r.vals) {
		dropped, ok = r.drop(), true
	}
	i := r.index(r.n)
	r.vals[i], r.added[i] = v, now
	r.n++
	// Ends at the latest: at no age, it is never too old.
	for r.maxAge > 0 && now.Sub(r.added[r.first]) > r.maxAge {
		dropped, ok = r.drop(), true
	}
	return dropped, ok
}

// drop removes the oldest value and returns its position.
func (r *ring[T]) drop() uint64 {
	pos := r.vals[r.first].Position()
	var zero T
	r.vals[r.first] = zero // so the value can be garbage collected
	r.first = (r.first + 1) % len(r.vals)
	r.n--
	return pos
}

// clear drops every value.
func (r *ring[T]) clear() {
	clear(r.vals) // so the values can be garbage collected
	r.first, r.n = 0, 0
}

// after returns the values kept with a position after pos, oldest first,
// in a new slice.
func (r *ring[T]) after(pos uint64) []T {
	// Positions only increase, so the values after pos are the last ones.
	i := sort.Search(r.n, func(i int) bool { return r.vals[r.index(i)].Position() > pos })
	if i == r.n {
		return nil
	}
	// The values are in at most two runs: to the end of vals, then from
	// its start.
	out := make([]T, r.n-i)
	from := r.index(i)
	k := copy(out, r.vals[from:min(from+len(out), len(r.vals))])
	copy(out[k:], r.vals)
	return out
}
