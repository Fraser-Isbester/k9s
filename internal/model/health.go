// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import "sync"

// Health tracks the state of a cluster connection.
type Health int

const (
	// Connecting indicates no connectivity check has completed yet.
	Connecting Health = iota
	// Ready indicates the connection is healthy.
	Ready
	// Degraded indicates the connection is failing.
	Degraded
	// Failed indicates the connection kept failing past the failure threshold.
	Failed
)

// String returns a human readable state.
func (h Health) String() string {
	switch h {
	case Connecting:
		return "connecting"
	case Ready:
		return "ready"
	case Degraded:
		return "degraded"
	case Failed:
		return "failed"
	default:
		return "unknown"
	}
}

// HealthTracker tracks connection health from a stream of observations.
// It is safe for concurrent use.
type HealthTracker struct {
	mx        sync.Mutex
	state     Health
	failures  int
	failAfter int
}

// NewHealthTracker returns a tracker that reports Failed after failAfter
// consecutive failures. Values below 1 are treated as 1.
func NewHealthTracker(failAfter int) *HealthTracker {
	if failAfter < 1 {
		failAfter = 1
	}

	return &HealthTracker{state: Connecting, failAfter: failAfter}
}

// Observe records a connectivity check result and returns the resulting state
// and whether the state changed.
func (h *HealthTracker) Observe(ok bool) (state Health, changed bool) {
	h.mx.Lock()
	defer h.mx.Unlock()

	prev := h.state
	if ok {
		h.failures = 0
		h.state = Ready
	} else {
		h.failures++
		if h.failures >= h.failAfter {
			h.state = Failed
		} else {
			h.state = Degraded
		}
	}

	return h.state, h.state != prev
}

// State returns the current state.
func (h *HealthTracker) State() Health {
	h.mx.Lock()
	defer h.mx.Unlock()

	return h.state
}

// Failures returns the current consecutive failure count.
func (h *HealthTracker) Failures() int {
	h.mx.Lock()
	defer h.mx.Unlock()

	return h.failures
}
