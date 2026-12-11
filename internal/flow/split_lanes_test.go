// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package flow

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var splitAt = time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)

// laneOf is a lane of a snapshot. Its history is given with a negative number
// for a gap.
func laneOf(name string, st LaneState, b Basis, rps float64, reason string, hist ...float64) Lane {
	l := Lane{
		Cluster: ClusterRef{Name: name}, State: st, Basis: b, Reason: reason,
		History: series(hist...),
	}
	if rps >= 0 {
		if b == BasisCPU {
			l.CPU = Some(rps)
		} else {
			l.RPS = Some(rps)
		}
	}

	return l
}

func snapshotOf(share Basis, ll ...Lane) *Snapshot {
	return &Snapshot{At: splitAt, Interval: 5 * time.Second, HistoryCap: 120, ShareBasis: share, Lanes: ll}
}

// Every state of a lane, said once, with the figures that make it honest.
func TestSplitByClusterReadsEveryState(t *testing.T) {
	tests := map[string]struct {
		lane   Lane
		share  Basis
		values []any // nil is missing
		unread string
	}{
		"live is its history and its figure now": {
			lane: laneOf("a", LaneLive, BasisRequests, 9, "", 3, 4, 5), share: BasisRequests,
			values: []any{3.0, 4.0, 9.0},
		},
		"live with a gap keeps the gap": {
			lane: laneOf("a", LaneLive, BasisRequests, 9, "", 3, -1, 5), share: BasisRequests,
			values: []any{3.0, nil, 9.0},
		},
		"live and idle is an observed zero": {
			lane: laneOf("a", LaneLive, BasisRequests, 0, "", 3, 0), share: BasisRequests,
			values: []any{3.0, 0.0},
		},
		"live with no history is one column": {
			lane: laneOf("a", LaneLive, BasisRequests, 9, ""), share: BasisRequests,
			values: []any{9.0},
		},
		"live with no figure is unread": {
			lane: laneOf("a", LaneLive, BasisRequests, -1, "", 3, 4), share: BasisRequests,
			values: []any{3.0, nil}, unread: "no reading",
		},
		"live on the ingress basis when the shares are of the mesh": {
			lane: laneOf("a", LaneLive, BasisIngress, 9, "", 3, 4), share: BasisRequests,
			values: []any{nil, nil}, unread: "other basis: ingress rps",
		},
		"the cpu proxy is never plotted as requests": {
			lane: laneOf("a", LaneLive, BasisCPU, 1840, "", 900, 1200, 1840), share: BasisRequests,
			values: []any{nil, nil, nil}, unread: "other basis: cpu",
		},
		"stale keeps what was read, and the old figure is not now": {
			lane: laneOf("a", LaneStale, BasisRequests, 7, "slow (>2s)", 5, 6, -1), share: BasisRequests,
			values: []any{5.0, 6.0, nil}, unread: "stale · slow (>2s)",
		},
		"stale with no reason": {
			lane: laneOf("a", LaneStale, BasisRequests, 7, "", 5), share: BasisRequests,
			values: []any{nil}, unread: "stale",
		},
		"stale on another basis": {
			lane: laneOf("a", LaneStale, BasisCPU, 700, "slow", 500, 600), share: BasisRequests,
			values: []any{nil, nil}, unread: "other basis: cpu",
		},
		"down": {
			lane: laneOf("a", LaneDown, BasisNone, -1, "unreachable: timeout", 3, 4), share: BasisRequests,
			values: []any{3.0, nil}, unread: "down · unreachable: timeout",
		},
		"failed": {
			lane: laneOf("a", LaneFailed, BasisRequests, -1, "GMP: forbidden", 3, 4), share: BasisRequests,
			values: []any{3.0, nil}, unread: "failed · GMP: forbidden",
		},
		"pending": {
			lane: laneOf("a", LanePending, BasisNone, -1, "", 3), share: BasisRequests,
			values: []any{nil}, unread: "pending",
		},
		"pending with its reason": {
			lane: laneOf("a", LanePending, BasisNone, -1, "syncing"), share: BasisRequests,
			values: []any{nil}, unread: "pending · syncing",
		},
		// The source answered that it holds no series: the service carries nothing.
		"a drained cluster is zero now": {
			lane: func() Lane {
				l := laneOf("a", LaneNoData, BasisRequests, -1, "no istio_requests_total in the window", 8, 4, 0)
				l.NoSeries = true

				return l
			}(), share: BasisRequests,
			values: []any{8.0, 4.0, 0.0},
		},
		"a cluster that never had the service is flat zero": {
			lane: func() Lane {
				l := laneOf("a", LaneNoData, BasisNone, -1, "no istio_requests_total for this service", 0, 0)
				l.NoSeries = true

				return l
			}(), share: BasisRequests,
			values: []any{0.0, 0.0},
		},
		"a drained cluster with no history yet is a zero too": {
			lane: func() Lane {
				l := laneOf("a", LaneNoData, BasisNone, -1, "no istio_requests_total for this service")
				l.NoSeries = true

				return l
			}(), share: BasisRequests,
			values: []any{0.0},
		},
		// Nobody answered: nothing is known of the cluster.
		"a cluster with no Prometheus has said nothing": {
			lane: laneOf("a", LaneNoData, BasisNone, -1, "no Prometheus reachable for this cluster (tried: k9s.metrics: none bound)", -1, -1), share: BasisRequests,
			values: []any{nil, nil}, unread: "no data · no Prometheus reachable for this cluster (tried: k9s.metrics: none bound)",
		},
		"a service not found is not an answer of a source": {
			lane: laneOf("a", LaneNoData, BasisNone, -1, "service not found"), share: BasisRequests,
			values: []any{nil}, unread: "no data · service not found",
		},
		// A zero of requests is not a zero of the load of another basis.
		"no series of requests is not a zero of cpu": {
			lane: func() Lane {
				l := laneOf("a", LaneNoData, BasisRequests, -1, "no istio_requests_total in the window", 300)
				l.NoSeries = true

				return l
			}(), share: BasisCPU,
			values: []any{nil}, unread: "no data · no istio_requests_total in the window",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			tc.lane.Cluster.Display = "Alpha"
			s := snapshotOf(tc.share, tc.lane)

			got := s.SplitByCluster()

			require.Len(t, got.Bands, 1)
			b := got.Bands[0]
			assert.Equal(t, "a", b.Key, "the key is the cluster, the color follows it")
			assert.Equal(t, "Alpha", b.Label)
			assert.Equal(t, tc.values, readings(b.Values))
			assert.Equal(t, tc.unread, b.Unread)
			assert.Equal(t, tc.share, got.Basis)
			assert.Equal(t, splitAt, got.End)
			assert.Equal(t, 5*time.Second, got.Step)
			assert.Equal(t, 120, got.Cap)
		})
	}
}

func TestSplitByClusterLabelIsTheNameWithoutAnAlias(t *testing.T) {
	got := snapshotOf(BasisRequests, laneOf("apps-east-1", LaneLive, BasisRequests, 1, "")).SplitByCluster()

	assert.Equal(t, "apps-east-1", got.Bands[0].Label)
}

// One band for each lane, in the order of the lanes, never another cluster's
// readings under a name.
func TestSplitByClusterKeepsTheLanesApart(t *testing.T) {
	s := snapshotOf(BasisRequests,
		laneOf("a", LaneLive, BasisRequests, 1, "", 1, 1),
		laneOf("b", LaneDown, BasisNone, -1, "unreachable: timeout", 2, 2),
		laneOf("c", LaneLive, BasisRequests, 3, "", 3, 3),
	)

	got := s.SplitByCluster()

	require.Len(t, got.Bands, 3)
	assert.Equal(t, []any{1.0, 1.0}, readings(got.Bands[0].Values))
	assert.Equal(t, []any{2.0, nil}, readings(got.Bands[1].Values))
	assert.Equal(t, []any{3.0, 3.0}, readings(got.Bands[2].Values))
	assert.Equal(t, []string{"a", "b", "c"}, []string{got.Bands[0].Key, got.Bands[1].Key, got.Bands[2].Key})
	// Not read now, the total has no sum for now.
	tot := got.Total()
	assert.False(t, tot.Latest().Known())
	assert.Equal(t, []Measure{Some(6)}, tot.Values[:1])
}

// A view that was just opened has fewer readings than it will have: the bands
// that have fewer are at the newest columns, and the split says how many it
// will be, so that a chart can grow into it.
func TestSplitByClusterOfAFillingWindow(t *testing.T) {
	s := snapshotOf(BasisRequests,
		laneOf("a", LaneLive, BasisRequests, 5, "", 4, 4, 4),
		laneOf("b", LaneLive, BasisRequests, 7, ""),
	)

	got := s.SplitByCluster()

	assert.Equal(t, 3, got.Len())
	assert.Equal(t, 120, got.Cap)
	assert.Equal(t, []any{4.0, 4.0, 5.0}, readings(got.Bands[0].Values))
	assert.Equal(t, []any{7.0}, readings(got.Bands[1].Values), "missing before it, as the split says")
}

func TestSplitByClusterOfNothing(t *testing.T) {
	got := (&Snapshot{At: splitAt}).SplitByCluster()

	assert.Empty(t, got.Bands)
	assert.Zero(t, got.Len())
}

// What the model records, as the chart reads it: a drained lane is zero all the
// way down, and the status of the chart says so.
func TestSplitByClusterShowsADrain(t *testing.T) {
	l := laneOf("a", LaneNoData, BasisRequests, -1, "no istio_requests_total in the window", 100, 100, 80, 40, 10, 0, 0, 0)
	l.NoSeries = true
	s := snapshotOf(BasisRequests, l, laneOf("b", LaneLive, BasisRequests, 200, "", 100, 100, 120, 160, 190, 200, 200))

	got := s.SplitByCluster()

	assert.Equal(t, StatusDrained, got.Bands[0].Status())
	assert.Empty(t, got.Bands[0].Unread)
}

func TestAssembleSaysHowMuchHistoryItHolds(t *testing.T) {
	m := []Member{{Ref: ClusterRef{Name: "a"}, Synced: true}}
	s := Assemble(ServiceRef{Name: "x"}, splitAt, time.Second, time.Minute, m, nil, map[string]*Ring{"a": NewRing(30), "b": nil})

	assert.Equal(t, 30, s.HistoryCap)
}

func TestAssembleCarriesNoSeriesOfANoDataLaneOnly(t *testing.T) {
	m := []Member{{Ref: ClusterRef{Name: "a"}, Synced: true}, {Ref: ClusterRef{Name: "b"}, Synced: true}}
	smp := map[string]Sample{
		"a": {State: LaneNoData, NoSeries: true},
		"b": {State: LaneLive, Basis: BasisRequests, Inbound: map[string]float64{}, NoSeries: true},
	}

	s := Assemble(ServiceRef{Name: "x"}, splitAt, time.Second, time.Minute, m, smp, nil)

	assert.True(t, s.Lanes[0].NoSeries)
	assert.False(t, s.Lanes[1].NoSeries, "a lane that reads has series")
}
