// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package flow

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func vals(ms []Measure) []float64 {
	out := make([]float64, len(ms))
	for i, m := range ms {
		out[i] = -1
		if v, ok := m.Get(); ok {
			out[i] = v
		}
	}

	return out
}

func TestRingFillsThenWraps(t *testing.T) {
	r := NewRing(3)
	assert.Empty(t, r.Last(5))
	assert.Equal(t, 3, r.Cap())

	r.Push(Some(1))
	r.Push(Some(2))
	assert.Equal(t, []float64{1, 2}, vals(r.Last(5)))
	assert.Equal(t, 2, r.Len())

	r.Push(Some(3))
	r.Push(Some(4))
	r.Push(Some(5))
	assert.Equal(t, 3, r.Len())
	assert.Equal(t, []float64{3, 4, 5}, vals(r.Last(3)))
	assert.Equal(t, []float64{4, 5}, vals(r.Last(2)))
	assert.Empty(t, r.Last(0))
	assert.Empty(t, r.Last(-1))
}

func TestRingKeepsGaps(t *testing.T) {
	r := NewRing(4)
	r.Push(Some(1))
	r.Push(Measure{})
	r.Push(Some(0))

	got := r.Last(3)
	assert.True(t, got[0].Known())
	assert.False(t, got[1].Known(), "a missed poll is a gap")
	assert.True(t, got[2].Known(), "an observed zero stays data")
}

func TestRingLastIsACopy(t *testing.T) {
	r := NewRing(2)
	r.Push(Some(1))
	r.Push(Some(2))

	got := r.Last(2)
	got[0] = Some(99)
	assert.Equal(t, []float64{1, 2}, vals(r.Last(2)))
}

func TestRingMinimumCapacity(t *testing.T) {
	r := NewRing(0)
	r.Push(Some(1))
	r.Push(Some(2))
	assert.Equal(t, []float64{2}, vals(r.Last(9)))
}

func TestRingReset(t *testing.T) {
	r := NewRing(3)
	for i := range 5 {
		r.Push(Some(float64(i)))
	}

	r.Reset()

	assert.Zero(t, r.Len())
	assert.Empty(t, r.Last(3))
	r.Push(Some(9))
	assert.Equal(t, []Measure{Some(9)}, r.Last(3))
}
