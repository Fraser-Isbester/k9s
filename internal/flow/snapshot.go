// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package flow

import "time"

// Basis says what the numbers of a lane mean.
type Basis uint8

// Bases a lane can be measured on. Numbers of different bases are never
// mixed in one share.
const (
	BasisNone     Basis = iota
	BasisRequests       // requests per second seen by the mesh
	BasisIngress        // requests per second seen at an ingress
	BasisCPU            // millicores of the service's pods, a stand-in for load
)

// String names the basis the way a user reads it.
func (b Basis) String() string {
	switch b {
	case BasisRequests:
		return "rps"
	case BasisIngress:
		return "ingress rps"
	case BasisCPU:
		return "cpu"
	default:
		return "no data"
	}
}

// LaneState says how much a lane's numbers can be trusted.
type LaneState uint8

// Lane states.
const (
	LanePending LaneState = iota // not sampled yet, or caches not synced
	LaneLive                     // fresh answer
	LaneStale                    // last good answer shown; Reason says why
	LaneNoData                   // cluster reachable, no metrics for this service
	LaneDown                     // cluster not ready or unreachable
	LaneFailed                   // cluster reachable, but what was asked of it failed; Reason says what
)

// String names the state the way a user reads it.
func (s LaneState) String() string {
	switch s {
	case LaneLive:
		return "live"
	case LaneStale:
		return "stale"
	case LaneNoData:
		return "no data"
	case LaneDown:
		return "down"
	case LaneFailed:
		return "failed"
	default:
		return "pending"
	}
}

// HasData reports whether a lane in this state carries readings.
func (s LaneState) HasData() bool {
	return s == LaneLive || s == LaneStale
}

// ServiceRef names the service being watched.
type ServiceRef struct{ Namespace, Name string }

// ClusterRef identifies one lane.
type ClusterRef struct {
	Name    string
	Display string
	Color   string
	MeshID  string // the mesh's own cluster ID, may be ""
}

// Share is a lane's part of the inbound traffic of the fleet. Only the lanes
// that are live on Snapshot.ShareBasis have one: Snapshot.Coverage says how
// many that is, and what the others are.
type Share struct {
	Frac Measure // 0..1; missing when the lane is not live on Snapshot.ShareBasis
}

// PodCell is one pod of a lane.
type PodCell struct {
	Name     string
	Ready    bool
	Workload Workload // what runs the pod, see PodInfo
	Value    Measure  // rps (requests basis) or millicores (CPU basis)
	Heat     Measure  // 0..1, Value over the largest Value of the same basis in the snapshot
}

// Lane is everything shown for one cluster.
type Lane struct {
	Cluster ClusterRef
	State   LaneState
	Reason  string // short and already redacted; "" when live
	Basis   Basis
	Source  string // where the numbers come from: "prom", "prom stale", "cpu proxy"...
	At      time.Time
	Share   Share
	RPS     Measure
	ErrRate Measure // a 0..1 fraction; missing when RPS is missing or 0
	CPU     Measure // millicores
	P50     Measure // milliseconds
	P99     Measure // milliseconds
	Pods    []PodCell
	History []Measure // oldest first; missing is a gap, not a zero bar
	// NoSeries is set on a LaneNoData lane whose source answered and holds no
	// series of the service: see Sample.NoSeries.
	NoSeries bool
}

// SourceKind says what the From of a Flow names. A name that is not a member
// is a mesh ID, which may be spelled like a member without being one.
type SourceKind int

const (
	// SourceMember is a member of the fleet, known by its name.
	SourceMember SourceKind = iota
	// SourceUnmapped is a mesh ID that none of the members reports.
	SourceUnmapped
	// SourceAmbiguous is a mesh ID that several members report: whichever of
	// them sent the traffic can't be told.
	SourceAmbiguous
	// SourceUnknown is traffic that does not say where it came from.
	SourceUnknown
)

// Flow is observed traffic from one cluster to another.
type Flow struct {
	From, To string // To is a member name; From is told by Source
	Source   SourceKind
	RPS      float64 // a Flow exists only when it was observed, so a plain float is safe
	Weight   float64 // RPS over the inbound RPS of To
	// Stale is set when a lane the flow comes from or goes to shows its last
	// figures instead of fresh ones.
	Stale bool
}

// Coverage counts the lanes by what they can tell. Live counts the lanes the
// shares are over: those live on Snapshot.ShareBasis. A lane is in one of the
// counts only.
type Coverage struct {
	Live       int
	Stale      int
	OtherBasis int // live, but not on the basis of the shares
	NoData     int
	Failed     int
	Down       int
	Pending    int
	Total      int
}

// SharedID is a mesh ID that more than one cluster reports as its own.
type SharedID struct {
	MeshID   string
	Clusters []string
}

// Snapshot is one consistent picture of a service across the fleet.
type Snapshot struct {
	// Seq orders the snapshots a model makes: a bigger one is newer. Assemble
	// leaves it to the model.
	Seq      uint64
	Service  ServiceRef
	At       time.Time
	Interval time.Duration
	// HistoryCap is the readings the history of a lane holds when it is full:
	// the history of a view that was just opened has fewer.
	HistoryCap int
	// Window is the shortest window of the rates the lanes show, WindowMax the
	// longest: they differ when sources of the fleet read with windows of
	// their own.
	Window     time.Duration
	WindowMax  time.Duration
	ShareBasis Basis
	Lanes      []Lane // in the order of the members given to Assemble
	Flows      []Flow // RPS descending
	Coverage   Coverage
	// Ambiguous lists the mesh IDs that several clusters claim. The traffic
	// whose source is one of them is not attributed to any cluster.
	Ambiguous []SharedID
	// UnknownIDs lists the members whose mesh ID is not known. While there is
	// one, no ID is attributed to a member: it may be that member's.
	UnknownIDs []string
}

// Sample is what a source returns for one cluster. It is the input to Assemble.
type Sample struct {
	Cluster ClusterRef
	Basis   Basis
	State   LaneState
	Reason  string
	Source  string
	At      time.Time
	// Window is the window of the rates the sample holds. It is zero when the
	// sample does not tell, which is the window that was configured.
	Window time.Duration
	// NoSeries is set, on a LaneNoData sample only, when the metrics source of
	// the cluster answered and holds no series of the service: what a cluster
	// says once its pods are gone, or when it never had the service. That is
	// an observed zero, the cluster carries none of it. A cluster with no
	// source to ask says LaneNoData too, and does not set it: that one has
	// said nothing. Only the source that answers sets it.
	NoSeries bool

	// Inbound is requests per second by source mesh ID. An empty non-nil map
	// is an observed idle service; nil means it was not queried.
	Inbound map[string]float64
	// Errors is 5xx requests per second by source mesh ID. An empty non-nil map
	// means none were seen; nil means it was not queried and the error rate
	// stays unknown.
	Errors map[string]float64
	// PerPod is rps (requests basis) or millicores (CPU basis) by pod name.
	PerPod map[string]float64

	P50, P99 Measure
	// CPU is the lane total in millicores on the CPU basis.
	CPU Measure
}

// Load is the figure the sample is charted and ranked by: the requests per
// second it saw, or the CPU of the pods on the CPU basis. It is missing when
// the sample did not read it.
func (s *Sample) Load() Measure {
	switch {
	case s.Basis == BasisCPU:
		return s.CPU
	case s.Inbound == nil:
		return Measure{}
	}

	return Some(sum(s.Inbound))
}

// Load is the figure a lane is ranked by, on its own basis.
func (l *Lane) Load() Measure {
	if l.Basis == BasisCPU {
		return l.CPU
	}

	return l.RPS
}

// Member is the live membership of one cluster, read from caches.
type Member struct {
	Ref    ClusterRef
	Pods   []PodInfo
	Synced bool
}

// PodInfo is one pod of a member.
type PodInfo struct {
	Name  string
	Ready bool
	// Workload is what runs the pod, blank when it is not known.
	Workload Workload
}

// Workload names what runs a pod: its owner, or the owner of its replica set.
// Its kind is blank when it is not known; a pod that nothing runs is its own
// workload, of kind Pod.
type Workload struct {
	Kind, Name string
}
