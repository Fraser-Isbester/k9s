// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package flow

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestMeasureZeroValueIsNoData(t *testing.T) {
	var m Measure
	v, ok := m.Get()
	assert.False(t, ok)
	assert.Zero(t, v)
	assert.False(t, m.Known())

	var l Lane
	assert.False(t, l.RPS.Known(), "an unset field must not read as 0")
}

func TestMeasureSome(t *testing.T) {
	for _, in := range []float64{0, 1.5, -2} {
		v, ok := Some(in).Get()
		assert.True(t, ok)
		assert.InDelta(t, in, v, 0)
	}
	assert.True(t, Some(0).Known(), "an observed zero is data")
	assert.Equal(t, Measure{}, Some(math.NaN()))
	assert.Equal(t, Measure{}, Some(math.Inf(1)))
	assert.Equal(t, Measure{}, Some(math.Inf(-1)))
}
