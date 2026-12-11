// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package flow

// Ring is a fixed-size history of one lane. A poll that failed pushes the
// missing Measure, which reads back as a gap rather than a zero. It is not safe
// for concurrent use.
type Ring struct {
	buf  []Measure
	head int // index of the next write
	n    int
}

// NewRing returns a ring holding the last capacity values (at least 1).
func NewRing(capacity int) *Ring {
	return &Ring{buf: make([]Measure, max(capacity, 1))}
}

// Push appends a value, dropping the oldest when full.
func (r *Ring) Push(m Measure) {
	r.buf[r.head] = m
	r.head = (r.head + 1) % len(r.buf)
	r.n = min(r.n+1, len(r.buf))
}

// Cap is the most values the ring keeps.
func (r *Ring) Cap() int {
	return len(r.buf)
}

// Len is how many values the ring holds now.
func (r *Ring) Len() int {
	return r.n
}

// Last returns a copy of the newest n values, oldest first. Fewer come back
// when the ring holds fewer.
func (r *Ring) Last(n int) []Measure {
	n = min(max(n, 0), r.n)
	out := make([]Measure, n)
	start := (r.head - n + len(r.buf)) % len(r.buf)
	for i := range out {
		out[i] = r.buf[(start+i)%len(r.buf)]
	}

	return out
}

// Reset forgets every value.
func (r *Ring) Reset() {
	clear(r.buf)
	r.head, r.n = 0, 0
}
