// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tchart

import "math"

// gap stands for a value that is missing.
const gap = '·'

// Spark renders one glyph per value, scaled between 0 and top. A value that is
// not present (present[i] false, or no present slice at all meaning all are) or
// that is not a finite number renders as a gap, never as a low bar. Negative
// values and a top that is not positive render as the lowest bar.
func Spark(vals []float64, present []bool, top float64) []rune {
	out := make([]rune, len(vals))
	gated := present != nil
	for i, v := range vals {
		switch {
		case gated && (i >= len(present) || !present[i]), math.IsNaN(v), math.IsInf(v, 0):
			out[i] = gap
		case !(top > 0) || v <= 0:
			// !(top > 0) also catches a top that is not a number.
			out[i] = sparks[0]
		default:
			// Clamped before the conversion: a huge ratio does not fit an int.
			out[i] = sparks[int(math.Round(min(v/top, 1)*float64(len(sparks)-1)))]
		}
	}

	return out
}
