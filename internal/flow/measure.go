// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package flow

import "math"

// Measure is a reading that may be absent. The zero value is "no data", so a
// field nobody set reads as missing, never as 0. There is deliberately no
// accessor that substitutes a default: callers must handle the missing branch.
type Measure struct {
	v  float64
	ok bool
}

// Some returns a present reading. NaN and infinities are not readings and give
// the missing Measure.
func Some(v float64) Measure {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return Measure{}
	}

	return Measure{v: v, ok: true}
}

// Get returns the value and whether there is one.
func (m Measure) Get() (float64, bool) {
	if !m.ok {
		return 0, false
	}

	return m.v, true
}

// Known reports whether the reading is present.
func (m Measure) Known() bool {
	return m.ok
}
