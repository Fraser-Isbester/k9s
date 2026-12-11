// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package flow

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ms builds readings from numbers, with a negative one standing for missing.
func series(vs ...float64) []Measure {
	out := make([]Measure, len(vs))
	for i, v := range vs {
		if v >= 0 {
			out[i] = Some(v)
		}
	}

	return out
}

func readings(in []Measure) []any {
	out := make([]any, len(in))
	for i, m := range in {
		if v, ok := m.Get(); ok {
			out[i] = v
		}
	}

	return out
}

func TestColumns(t *testing.T) {
	tests := map[string]struct {
		in   []Measure
		n    int
		want []any
	}{
		"same":            {series(1, 2, 3), 3, []any{1.0, 2.0, 3.0}},
		"mean, but now":   {series(1, 3, 5, 7), 2, []any{2.0, 7.0}},
		"mean of present": {series(1, -1, 5, 7), 2, []any{1.0, 7.0}},
		"all missing":     {series(1, 2, -1, -1), 2, []any{1.5, nil}},
		"zero is a zero":  {series(0, 0, 4, 4), 2, []any{0.0, 4.0}},
		"repeat":          {series(1, 2), 4, []any{1.0, 1.0, 2.0, 2.0}},
		"repeat gap":      {series(-1, 2), 4, []any{nil, nil, 2.0, 2.0}},
		"uneven":          {series(1, 2, 3, 4, 5), 2, []any{1.5, 5.0}},
		"none":            {nil, 3, []any{nil, nil, nil}},
		"no columns":      {series(1, 2), 0, []any{}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			s := Split{Step: time.Minute, Bands: []Band{{Key: "a", Values: tt.in}}}
			assert.Equal(t, tt.want, readings(s.Columns(tt.n).Bands[0].Values))
		})
	}
}

func TestColumnsKeepsTheTimeAndTheBands(t *testing.T) {
	end := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	s := Split{Basis: BasisCPU, End: end, Step: 10 * time.Second, Bands: []Band{
		{Key: "a", Label: "A", Values: series(1, 2, 3, 4), Unread: "why"},
		{Key: "b", Values: series(5, 6)}, // newer than the longest: missing before
	}}
	got := s.Columns(2)
	assert.Equal(t, BasisCPU, got.Basis)
	assert.Equal(t, end, got.End)
	assert.Equal(t, 20*time.Second, got.Step)
	assert.Equal(t, "why", got.Bands[0].Unread)
	assert.Equal(t, "A", got.Bands[0].Label)
	assert.Equal(t, []any{nil, 6.0}, readings(got.Bands[1].Values), "short bands are aligned at the newest column")
	assert.Equal(t, 4, s.Len())
}

func TestShares(t *testing.T) {
	s := Split{Bands: []Band{
		{Key: "a", Values: series(4, 1)},
		{Key: "b", Values: series(4, 3)},
		{Key: "c", Values: series(4, -1)},
		{Key: "d", Values: series(4, 0)},
	}}
	assert.Equal(t, []any{0.25, 0.75, nil, 0.0}, readings(s.Shares()), "over the bands read now; missing is never a zero share")

	s = Split{Bands: []Band{{Values: series(0)}, {Values: series(-1)}}}
	assert.Equal(t, []any{nil, nil}, readings(s.Shares()), "nothing flows: no shares")
	assert.Empty(t, (&Split{}).Shares())
}

func TestTotal(t *testing.T) {
	s := Split{Bands: []Band{
		{Key: "a", Values: series(1, 2, -1, 0)},
		{Key: "b", Values: series(3, -1, 4, 0)},
		{Key: "c", Values: series(5, 6)}, // short: missing before
	}}
	assert.Equal(t, []any{nil, nil, nil, 6.0}, readings(s.Total().Values), "no total where a band is missing")

	s = Split{Bands: []Band{{Values: series(1, 2, -1)}, {Values: series(3, -1, 4)}}}
	assert.Equal(t, []any{4.0, nil, nil}, readings(s.Total().Values))
	assert.Equal(t, []any{}, readings((&Split{}).Total().Values))
	assert.Equal(t, "total", s.Total().Label)
}

func TestLatest(t *testing.T) {
	b := Band{Values: series(1, 2, -1)}
	assert.False(t, b.Latest().Known(), "the newest reading is missing, not the last present one")
	b = Band{Values: series(1, 0)}
	v, ok := b.Latest().Get()
	assert.True(t, ok)
	assert.InDelta(t, 0, v, 0)
	assert.False(t, (&Band{}).Latest().Known())
}

func TestTrend(t *testing.T) {
	tests := map[string]struct {
		in   []Measure
		want Trend
	}{
		"empty":            {nil, TrendFlat},
		"one reading":      {series(5), TrendFlat},
		"rising":           {series(10, 10, 10, 10, 20), TrendUp},
		"falling":          {series(10, 10, 10, 10, 0), TrendDown},
		"noise":            {series(100, 98, 103, 99, 101), TrendFlat},
		"just inside":      {series(100, 100, 100, 100, 109), TrendFlat},
		"just outside":     {series(100, 100, 100, 100, 120), TrendUp},
		"missing now":      {series(10, 10, 10, 10, -1), TrendFlat},
		"nothing before":   {series(-1, -1, -1, -1, 7), TrendFlat},
		"gaps are skipped": {series(10, -1, -1, 10, 30), TrendUp},
		"settled at zero":  {series(50, 40, 0, 0, 0, 0, 0, 0), TrendFlat},
		"all zero":         {series(0, 0, 0), TrendFlat},
		"only a window":    {series(500, 10, 10, 10, 10, 10), TrendFlat},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			b := Band{Values: tt.in}
			require.Equal(t, tt.want, b.Trend())
		})
	}
}

func TestStatus(t *testing.T) {
	ramp := func(from, to float64, n int) []float64 {
		out := make([]float64, n)
		for i := range out {
			out[i] = from + (to-from)*float64(i)/float64(n-1)
		}

		return out
	}
	tests := map[string]struct {
		in   []Measure
		want Status
	}{
		"empty":               {nil, StatusSteady},
		"steady":              {series(100, 101, 99, 100, 102, 100, 99, 100), StatusSteady},
		"rising":              {series(ramp(20, 200, 20)...), StatusUp},
		"falling":             {series(append(ramp(100, 100, 10), ramp(100, 55, 10)...)...), StatusDown},
		"draining":            {series(append(ramp(100, 100, 10), ramp(100, 20, 10)...)...), StatusDraining},
		"drained":             {series(100, 100, 100, 50, 0, 0, 0, 0), StatusDrained},
		"never served":        {series(0, 0, 0, 0), StatusSteady},
		"unread, then seen":   {series(-1, -1, -1, 40, 40, 40, 40, 40), StatusSteady},
		"unread, zero, then":  {series(-1, -1, 0, 5, 20, 40, 40, 40), StatusNew},
		"new, from zero":      {series(0, 0, 0, 5, 20, 40, 40, 40), StatusNew},
		"not read now":        {series(100, 100, 100, -1), StatusSteady},
		"gone and back":       {series(100, -1, -1, 100, 100, 100), StatusSteady},
		"noise is not a move": {series(100, 96, 104, 99, 101, 97, 103, 100), StatusSteady},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			b := Band{Values: tt.in}
			require.Equal(t, tt.want, b.Status())
		})
	}
}

func TestColumnsKeepNowAsItWasRead(t *testing.T) {
	unread := Band{Key: "a", Values: []Measure{Some(10), Some(10), Some(10), {}}}
	zero := Band{Key: "b", Values: []Measure{Some(10), Some(10), Some(10), Some(0)}}
	got := (&Split{Step: time.Second, Bands: []Band{unread, zero}}).Columns(2)

	assert.False(t, got.Bands[0].Latest().Known(), "a band that is not read now shows no figure for now")
	v, ok := got.Bands[1].Latest().Get()
	assert.True(t, ok)
	assert.Zero(t, v, "and one that carries nothing now is not lifted by what it carried before")
}
