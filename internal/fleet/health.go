// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fleet

import (
	"sync"
	"time"
)

// Health tracks the sync and connectivity state of a cluster session.
type Health int

const (
	// Connecting indicates the cluster is being dialed and no connection exists yet.
	Connecting Health = iota
	// Syncing indicates the cluster is connected and performing initial cache sync.
	Syncing
	// Live indicates the cluster is connected, synced, and healthy.
	Live
	// Stale indicates the cluster is degraded or experiencing transient errors;
	// cached data may be out of date.
	Stale
	// Offline indicates the cluster is unreachable or failed past the threshold.
	Offline

	// Backward-compatible aliases for callers using the previous names.
	Ready    = Live
	Degraded = Stale
	Failed   = Offline
)

// String returns a human-readable state name.
func (h Health) String() string {
	switch h {
	case Connecting:
		return "connecting"
	case Syncing:
		return "syncing"
	case Live:
		return "live"
	case Stale:
		return "stale"
	case Offline:
		return "offline"
	default:
		return "unknown"
	}
}

// HealthSummary is a point-in-time breakdown of cluster states across a fleet.
type HealthSummary struct {
	Total      int
	Connecting int
	Syncing    int
	Live       int
	Stale      int
	Offline    int
}

// EventKind describes a fleet lifecycle or cluster state change.
type EventKind int

const (
	// EventAdded is emitted when a new cluster session is registered in the fleet.
	EventAdded EventKind = iota
	// EventStateChanged is emitted when a cluster session transitions between Health states.
	EventStateChanged
	// EventRemoved is emitted when a cluster session is evicted or removed from the fleet.
	EventRemoved
)

// String returns a human-readable event kind.
func (k EventKind) String() string {
	switch k {
	case EventAdded:
		return "added"
	case EventStateChanged:
		return "state_changed"
	case EventRemoved:
		return "removed"
	default:
		return "unknown"
	}
}

// Event is emitted whenever a cluster appears, changes state, or disappears.
type Event struct {
	Kind    EventKind
	Cluster ClusterName
	Session *Session
	Prev    Health
	State   Health
	Err     error
	At      time.Time
}

// EventListener receives fleet lifecycle and state-change events.
// Listeners are invoked outside Fleet locks and must be non-blocking.
type EventListener func(Event)

// HealthTracker tracks connection health from a stream of observations.
// It is safe for concurrent use.
type HealthTracker struct {
	mx        sync.Mutex
	state     Health
	failures  int
	failAfter int
}

// NewHealthTracker returns a tracker that reports Offline after failAfter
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
		h.state = Live
	} else {
		h.failures++
		if h.failures >= h.failAfter {
			h.state = Offline
		} else {
			h.state = Stale
		}
	}

	return h.state, h.state != prev
}

// SetSyncing transitions the tracker to Syncing and resets consecutive failures.
func (h *HealthTracker) SetSyncing() (state Health, changed bool) {
	h.mx.Lock()
	defer h.mx.Unlock()

	prev := h.state
	h.failures = 0
	h.state = Syncing

	return h.state, h.state != prev
}

// SetState explicitly sets the tracker state.
func (h *HealthTracker) SetState(next Health) (prev Health, changed bool) {
	h.mx.Lock()
	defer h.mx.Unlock()

	prev = h.state
	if next == Live || next == Syncing || next == Connecting {
		h.failures = 0
	} else if next == Offline {
		h.failures = max(h.failures+1, h.failAfter)
	}
	h.state = next

	return prev, h.state != prev
}

// Fail marks the connection Offline right away, e.g. when it could never be
// established, regardless of the failure threshold.
func (h *HealthTracker) Fail() (prev Health, changed bool) {
	h.mx.Lock()
	defer h.mx.Unlock()

	prev = h.state
	h.failures = max(h.failures+1, h.failAfter)
	h.state = Offline

	return prev, h.state != prev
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
