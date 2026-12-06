// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tchart

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSpark(t *testing.T) {
	uu := map[string]struct {
		vals    []float64
		present []bool
		max     float64
		want    string
	}{
		"ramp":          {vals: []float64{0, 1, 2, 3, 4, 5, 6, 7}, max: 7, want: "▁▂▃▄▅▆▇█"},
		"scaled":        {vals: []float64{0, 50, 100}, max: 100, want: "▁▅█"},
		"over max":      {vals: []float64{200}, max: 100, want: "█"},
		"negative":      {vals: []float64{-3}, max: 100, want: "▁"},
		"zero max":      {vals: []float64{0, 5}, max: 0, want: "▁▁"},
		"negative max":  {vals: []float64{5}, max: -1, want: "▁"},
		"gap":           {vals: []float64{1, 0, 1}, present: []bool{true, false, true}, max: 1, want: "█·█"},
		"a zero is not": {vals: []float64{0, 0}, present: []bool{true, false}, max: 1, want: "▁·"},
		"short present": {vals: []float64{1, 1}, present: []bool{true}, max: 1, want: "█·"},
		"not finite":    {vals: []float64{math.NaN(), math.Inf(1), math.Inf(-1)}, max: 1, want: "···"},
		"empty":         {want: ""},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.want, string(Spark(u.vals, u.present, u.max)))
		})
	}
}

// makeBlock must keep drawing what it always did.
func TestMakeBlockKeepsItsGlyphs(t *testing.T) {
	s := new(SparkLine)
	for scaled := range 40 {
		b := s.makeBlock(float64(scaled), 1)
		assert.Equal(t, scaled/len(sparks), b.full, scaled)
		if p := scaled % len(sparks); p == 0 {
			assert.Zero(t, b.partial, scaled)
		} else {
			assert.Equal(t, sparks[p], b.partial, scaled)
		}
	}
	assert.Equal(t, block{}, s.makeBlock(-4, 1))
	assert.Equal(t, block{}, s.makeBlock(0, 0), "no scale, nothing to draw")
}

func TestSparkScalesThatDoNotFitAnInt(t *testing.T) {
	for _, top := range []float64{1e-300, math.NaN(), math.Inf(1), math.Inf(-1)} {
		assert.NotPanics(t, func() { Spark([]float64{1, 1e300}, nil, top) }, "top %v", top)
	}
	assert.Equal(t, string(sparks[len(sparks)-1]), string(Spark([]float64{1}, nil, 1e-300)))
}
