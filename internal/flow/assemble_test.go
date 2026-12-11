// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package flow

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	t0  = time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	svc = ServiceRef{Namespace: "bookinfo", Name: "reviews"}
)

func ref(name string) ClusterRef { return ClusterRef{Name: name, MeshID: "mesh-" + name} }

func member(name string, pods ...string) Member {
	m := Member{Ref: ref(name), Synced: true}
	for _, p := range pods {
		m.Pods = append(m.Pods, PodInfo{Name: p, Ready: true})
	}

	return m
}

func live(name string, in, perPod map[string]float64) Sample {
	return Sample{
		Cluster: ref(name), Basis: BasisRequests, State: LaneLive, Source: "prom", At: t0,
		Inbound: in, PerPod: perPod,
	}
}

func cpu(name string, millicores float64, perPod map[string]float64) Sample {
	return Sample{
		Cluster: ref(name), Basis: BasisCPU, State: LaneLive, Source: "cpu proxy", At: t0,
		CPU: Some(millicores), PerPod: perPod,
	}
}

func bySample(ss ...Sample) map[string]Sample {
	out := map[string]Sample{}
	for i := range ss {
		out[ss[i].Cluster.Name] = ss[i]
	}

	return out
}

func get(t *testing.T, m Measure) float64 {
	t.Helper()
	v, ok := m.Get()
	require.True(t, ok, "measure is missing")

	return v
}

func lane(t *testing.T, s *Snapshot, name string) *Lane {
	t.Helper()
	for i := range s.Lanes {
		if s.Lanes[i].Cluster.Name == name {
			return &s.Lanes[i]
		}
	}
	require.FailNow(t, "no lane "+name)

	return nil
}

// noZero fails when a lane without data carries a number that could be
// mistaken for a reading.
func noZero(t *testing.T, l *Lane) {
	t.Helper()
	for name, m := range map[string]Measure{"rps": l.RPS, "err": l.ErrRate, "cpu": l.CPU, "p50": l.P50, "p99": l.P99, "share": l.Share.Frac} {
		assert.False(t, m.Known(), "%s of %s must be missing", name, l.Cluster.Name)
	}
	for _, c := range l.Pods {
		assert.False(t, c.Value.Known(), "pod %s value", c.Name)
		assert.False(t, c.Heat.Known(), "pod %s heat", c.Name)
	}
}

func TestAssemble(t *testing.T) {
	tests := map[string]struct {
		members []Member
		samples map[string]Sample
		check   func(*testing.T, Snapshot)
	}{
		"all live": {
			members: []Member{member("east"), member("west")},
			samples: bySample(
				live("east", map[string]float64{"mesh-east": 300, "mesh-west": 100}, nil),
				live("west", map[string]float64{"mesh-west": 100}, nil),
			),
			check: func(t *testing.T, s Snapshot) {
				assert.Equal(t, BasisRequests, s.ShareBasis)
				assert.Equal(t, Coverage{Live: 2, Total: 2}, s.Coverage)
				e, w := lane(t, &s, "east"), lane(t, &s, "west")
				assert.InDelta(t, 400, get(t, e.RPS), 1e-9)
				assert.InDelta(t, 0.8, get(t, e.Share.Frac), 1e-9)
				assert.InDelta(t, 0.2, get(t, w.Share.Frac), 1e-9)
				assert.Empty(t, e.Reason)
			},
		},
		"one lane without data is counted apart and never a zero": {
			members: []Member{member("east", "a"), member("west", "b", "c"), member("south", "d")},
			samples: bySample(
				live("east", map[string]float64{"mesh-east": 50}, map[string]float64{"a": 50}),
				live("west", map[string]float64{"mesh-west": 50}, nil),
				Sample{
					Cluster: ref("south"), Basis: BasisRequests, State: LaneNoData, Reason: "matchers required",
					// A sloppy source may leave numbers behind; they must not show.
					Inbound: map[string]float64{"mesh-south": 9}, PerPod: map[string]float64{"d": 9},
					P50: Some(5), CPU: Some(7),
				},
			),
			check: func(t *testing.T, s Snapshot) {
				assert.Equal(t, Coverage{Live: 2, NoData: 1, Total: 3}, s.Coverage)
				assert.InDelta(t, 0.5, get(t, lane(t, &s, "east").Share.Frac), 1e-9)
				south := lane(t, &s, "south")
				noZero(t, south)
				assert.Equal(t, LaneNoData, south.State)
				assert.Equal(t, "matchers required", south.Reason)
				require.Len(t, south.Pods, 1, "pods from the informers stay")
				for _, f := range s.Flows {
					assert.NotEqual(t, "south", f.To)
				}
			},
		},
		"all down": {
			members: []Member{member("east", "a"), member("west")},
			samples: bySample(
				Sample{Cluster: ref("east"), Basis: BasisRequests, State: LaneDown, Reason: "not ready"},
				Sample{Cluster: ref("west"), State: LaneDown, Reason: "unreachable"},
			),
			check: func(t *testing.T, s Snapshot) {
				assert.Equal(t, Coverage{Down: 2, Total: 2}, s.Coverage)
				assert.Equal(t, BasisNone, s.ShareBasis)
				assert.Empty(t, s.Flows)
				for i := range s.Lanes {
					noZero(t, &s.Lanes[i])
					assert.Equal(t, LaneDown, s.Lanes[i].State)
				}
				assert.Equal(t, "not ready", s.Lanes[0].Reason)
			},
		},
		"idle lane is an observed zero": {
			members: []Member{member("east", "a"), member("west")},
			samples: bySample(
				live("east", map[string]float64{}, map[string]float64{}),
				live("west", map[string]float64{"mesh-west": 10}, nil),
			),
			check: func(t *testing.T, s Snapshot) {
				e := lane(t, &s, "east")
				assert.InDelta(t, 0, get(t, e.RPS), 0)
				assert.False(t, e.ErrRate.Known(), "no requests, no error rate")
				assert.InDelta(t, 0, get(t, e.Share.Frac), 0)
				assert.False(t, e.Pods[0].Value.Known(), "a pod metrics never mentioned has no value")
				assert.Equal(t, 2, s.Coverage.Live)
			},
		},
		"everything idle has no share to draw": {
			members: []Member{member("east"), member("west")},
			samples: bySample(
				live("east", map[string]float64{}, nil),
				live("west", map[string]float64{}, nil),
			),
			check: func(t *testing.T, s Snapshot) {
				assert.Equal(t, BasisRequests, s.ShareBasis)
				for _, l := range s.Lanes {
					assert.InDelta(t, 0, get(t, l.RPS), 0)
					assert.False(t, l.Share.Frac.Known(), "0/0 is not a share")
				}
				assert.Empty(t, s.Flows)
			},
		},
		"mixed basis keeps cpu out of the requests share": {
			members: []Member{member("east", "a"), member("west", "b")},
			samples: bySample(
				live("east", map[string]float64{"mesh-east": 80}, map[string]float64{"a": 80}),
				cpu("west", 1800, map[string]float64{"b": 1800}),
			),
			check: func(t *testing.T, s Snapshot) {
				assert.Equal(t, BasisRequests, s.ShareBasis)
				e, w := lane(t, &s, "east"), lane(t, &s, "west")
				assert.InDelta(t, 1, get(t, e.Share.Frac), 1e-9)
				assert.False(t, w.Share.Frac.Known())
				assert.InDelta(t, 1800, get(t, w.CPU), 0)
				assert.False(t, w.RPS.Known())
				assert.Equal(t, Coverage{Live: 1, OtherBasis: 1, Total: 2}, s.Coverage, "cpu is not counted on the basis of the shares")
				// Heat is per basis: 1800m must not cool the 80 rps pod.
				assert.InDelta(t, 1, get(t, e.Pods[0].Heat), 0)
				assert.InDelta(t, 1, get(t, w.Pods[0].Heat), 0)
			},
		},
		"only cpu lanes share on cpu": {
			members: []Member{member("east"), member("west")},
			samples: bySample(cpu("east", 3000, nil), cpu("west", 1000, nil)),
			check: func(t *testing.T, s Snapshot) {
				assert.Equal(t, BasisCPU, s.ShareBasis)
				assert.InDelta(t, 0.75, get(t, lane(t, &s, "east").Share.Frac), 1e-9)
			},
		},
		"stale keeps the last values and is no part of the share": {
			members: []Member{member("east", "a"), member("west")},
			samples: func() map[string]Sample {
				st := live("east", map[string]float64{"mesh-east": 30}, map[string]float64{"a": 30})
				st.State, st.Reason = LaneStale, "slow (>2s)"
				st.P99 = Some(120)
				st.Errors = map[string]float64{"mesh-east": 3}

				return bySample(st, live("west", map[string]float64{"mesh-west": 10}, nil))
			}(),
			check: func(t *testing.T, s Snapshot) {
				e := lane(t, &s, "east")
				assert.Equal(t, LaneStale, e.State)
				assert.Equal(t, "slow (>2s)", e.Reason)
				assert.InDelta(t, 30, get(t, e.RPS), 0)
				assert.InDelta(t, 0.1, get(t, e.ErrRate), 1e-9)
				assert.InDelta(t, 120, get(t, e.P99), 0)
				assert.False(t, e.Share.Frac.Known(), "a lane that is not read now has no share")
				assert.InDelta(t, 1, get(t, lane(t, &s, "west").Share.Frac), 1e-9, "the live lanes share it all")
				assert.Equal(t, t0, e.At)
				assert.Equal(t, Coverage{Live: 1, Stale: 1, Total: 2}, s.Coverage)
				require.Len(t, s.Flows, 2)
				for _, f := range s.Flows {
					assert.Equal(t, f.To == "east" || f.From == "east", f.Stale, "%s -> %s", f.From, f.To)
				}
			},
		},
		"error rate needs an errors reading": {
			members: []Member{member("east"), member("west"), member("south")},
			samples: func() map[string]Sample {
				none := live("east", map[string]float64{"mesh-east": 10}, nil) // errors never queried
				zero := live("west", map[string]float64{"mesh-west": 10}, nil)
				zero.Errors = map[string]float64{} // queried, none seen
				some := live("south", map[string]float64{"mesh-south": 10}, nil)
				some.Errors = map[string]float64{"mesh-south": 1, "mesh-east": 100} // capped at all of it

				return bySample(none, zero, some)
			}(),
			check: func(t *testing.T, s Snapshot) {
				assert.False(t, lane(t, &s, "east").ErrRate.Known())
				assert.InDelta(t, 0, get(t, lane(t, &s, "west").ErrRate), 0)
				assert.InDelta(t, 1, get(t, lane(t, &s, "south").ErrRate), 0)
			},
		},
		"mesh ids map to members and unknown ids stay": {
			members: []Member{member("east"), member("west")},
			samples: bySample(
				live("east", map[string]float64{"mesh-east": 90, "mesh-west": 10, "": 4, "unknown": 1, "mesh-gone": 5}, nil),
				live("west", map[string]float64{"mesh-west": 20}, nil),
			),
			check: func(t *testing.T, s Snapshot) {
				want := []Flow{
					{From: "east", To: "east", RPS: 90, Weight: 90.0 / 110},
					{From: "west", To: "west", RPS: 20, Weight: 1},
					{From: "west", To: "east", RPS: 10, Weight: 10.0 / 110},
					{From: "mesh-gone", To: "east", Source: SourceUnmapped, RPS: 5, Weight: 5.0 / 110},
					{From: UnknownSource, To: "east", Source: SourceUnknown, RPS: 4, Weight: 4.0 / 110},
					{From: UnknownSource, To: "east", Source: SourceUnmapped, RPS: 1, Weight: 1.0 / 110},
				}
				require.Len(t, s.Flows, len(want))
				for i, w := range want {
					assert.Equal(t, w.From, s.Flows[i].From, i)
					assert.Equal(t, w.To, s.Flows[i].To, i)
					assert.Equal(t, w.Source, s.Flows[i].Source, i)
					assert.InDelta(t, w.RPS, s.Flows[i].RPS, 1e-9, i)
					assert.InDelta(t, w.Weight, s.Flows[i].Weight, 1e-9, i)
				}
			},
		},
		"flows ignore zero and broken rates": {
			members: []Member{member("east")},
			samples: bySample(live("east", map[string]float64{"mesh-east": 0, "x": -1}, nil)),
			check: func(t *testing.T, s Snapshot) {
				assert.Empty(t, s.Flows)
				assert.InDelta(t, 0, get(t, s.Lanes[0].RPS), 0)
			},
		},
		"pods missing from metrics or from membership": {
			members: []Member{member("east", "pod-b", "pod-a", "pod-c")},
			samples: bySample(live("east", map[string]float64{"mesh-east": 30},
				map[string]float64{"pod-a": 10, "pod-b": 20, "pod-gone": 99})),
			check: func(t *testing.T, s Snapshot) {
				pods := s.Lanes[0].Pods
				require.Len(t, pods, 3, "a pod that is gone is dropped")
				assert.Equal(t, []string{"pod-a", "pod-b", "pod-c"}, []string{pods[0].Name, pods[1].Name, pods[2].Name})
				assert.False(t, pods[2].Value.Known())
				assert.False(t, pods[2].Heat.Known(), "unmeasured is not cold")
				assert.InDelta(t, 0.5, get(t, pods[0].Heat), 1e-9)
				assert.InDelta(t, 1, get(t, pods[1].Heat), 1e-9, "the busiest pod of the snapshot is hottest, even if gone pods were busier")
			},
		},
		"heat is normalised across lanes of the same basis": {
			members: []Member{member("east", "a"), member("west", "b", "c")},
			samples: bySample(
				live("east", map[string]float64{"mesh-east": 100}, map[string]float64{"a": 100}),
				live("west", map[string]float64{"mesh-west": 30}, map[string]float64{"b": 25, "c": 0}),
			),
			check: func(t *testing.T, s Snapshot) {
				assert.InDelta(t, 1, get(t, lane(t, &s, "east").Pods[0].Heat), 1e-9)
				w := lane(t, &s, "west").Pods
				assert.InDelta(t, 0.25, get(t, w[0].Heat), 1e-9)
				assert.InDelta(t, 0, get(t, w[1].Heat), 0, "an observed zero is cold")
				assert.InDelta(t, 0, get(t, w[1].Value), 0)
			},
		},
		"only stale lanes leave no share and no basis": {
			members: []Member{member("east"), member("west")},
			samples: func() map[string]Sample {
				a := live("east", map[string]float64{"mesh-east": 30}, nil)
				a.State = LaneStale
				b := live("west", map[string]float64{"mesh-west": 10}, nil)
				b.State = LaneStale

				return bySample(a, b)
			}(),
			check: func(t *testing.T, s Snapshot) {
				assert.Equal(t, BasisNone, s.ShareBasis)
				assert.Equal(t, Coverage{Stale: 2, Total: 2}, s.Coverage)
				for i := range s.Lanes {
					assert.False(t, s.Lanes[i].Share.Frac.Known())
				}
			},
		},
		"a failed lane is counted as failed": {
			members: []Member{member("east"), member("west")},
			samples: bySample(
				live("east", map[string]float64{"mesh-east": 30}, nil),
				Sample{Cluster: ref("west"), Basis: BasisRequests, State: LaneFailed, Reason: "prometheus: forbidden"},
			),
			check: func(t *testing.T, s Snapshot) {
				assert.Equal(t, Coverage{Live: 1, Failed: 1, Total: 2}, s.Coverage)
				w := lane(t, &s, "west")
				noZero(t, w)
				assert.Equal(t, "prometheus: forbidden", w.Reason)
			},
		},
		"unlabelled requests are not the cluster whose id is unknown": {
			members: []Member{{Ref: ClusterRef{Name: "east", MeshID: "unknown"}, Synced: true}},
			samples: bySample(live("east", map[string]float64{"unknown": 10, "": 5}, nil)),
			check: func(t *testing.T, s Snapshot) {
				require.Len(t, s.Flows, 2)
				assert.Equal(t, Flow{From: "east", To: "east", RPS: 10, Weight: 10.0 / 15}, withoutStale(s.Flows[0]))
				assert.Equal(t, Flow{From: UnknownSource, To: "east", Source: SourceUnknown, RPS: 5, Weight: 5.0 / 15}, withoutStale(s.Flows[1]))
			},
		},
		"an id is attributed only when every member's id is known": {
			members: []Member{
				{Ref: ClusterRef{Name: "alpha", MeshID: "a"}, Synced: true},
				{Ref: ClusterRef{Name: "beta"}, Synced: true},
			},
			samples: bySample(live("alpha", map[string]float64{"a": 10}, nil)),
			check: func(t *testing.T, s Snapshot) {
				require.Len(t, s.Flows, 1)
				assert.Equal(t, SourceAmbiguous, s.Flows[0].Source, "beta may be a too")
				assert.Equal(t, []string{"beta"}, s.UnknownIDs)
			},
		},
		"an ambiguous or unmapped id is not a member, whatever it is spelled like": {
			members: []Member{
				{Ref: ClusterRef{Name: "Kubernetes", MeshID: "Kubernetes"}, Synced: true},
				{Ref: ClusterRef{Name: "west", MeshID: "Kubernetes"}, Synced: true},
				{Ref: ClusterRef{Name: "north", MeshID: "north"}, Synced: true},
			},
			samples: bySample(
				Sample{Cluster: ClusterRef{Name: "west"}, Basis: BasisRequests, State: LaneLive, At: t0, Inbound: map[string]float64{"Kubernetes": 90, "west": 7}},
			),
			check: func(t *testing.T, s Snapshot) {
				got := map[string]SourceKind{}
				for _, f := range s.Flows {
					got[f.From] = f.Source
				}
				assert.Equal(t, map[string]SourceKind{"Kubernetes": SourceAmbiguous, "west": SourceUnmapped}, got,
					"neither is a member: a member named like the id did not send it")
			},
		},
		"a mesh id that two clusters claim is attributed to none": {
			members: []Member{
				{Ref: ClusterRef{Name: "east", MeshID: "Kubernetes"}, Synced: true},
				{Ref: ClusterRef{Name: "west", MeshID: "Kubernetes"}, Synced: true},
				{Ref: ClusterRef{Name: "north", MeshID: "north"}, Synced: true},
			},
			samples: bySample(
				Sample{Cluster: ClusterRef{Name: "east"}, Basis: BasisRequests, State: LaneLive, At: t0, Inbound: map[string]float64{"Kubernetes": 90, "north": 10}},
				Sample{Cluster: ClusterRef{Name: "west"}, Basis: BasisRequests, State: LaneLive, At: t0, Inbound: map[string]float64{"Kubernetes": 20}},
			),
			check: func(t *testing.T, s Snapshot) {
				assert.Equal(t, []SharedID{{MeshID: "Kubernetes", Clusters: []string{"east", "west"}}}, s.Ambiguous)
				for _, f := range s.Flows {
					if f.From == "east" || f.From == "west" {
						assert.NotContains(t, []string{"east", "west"}, f.From, "traffic of an ambiguous id is not %s's", f.From)
					}
				}
				var seen bool
				for _, f := range s.Flows {
					if f.From == "north" && f.To == "east" {
						seen = true
					}
				}
				assert.True(t, seen, "an unambiguous id is still attributed")
			},
		},
		"nothing sampled yet": {
			members: []Member{member("east", "a"), {Ref: ref("west")}},
			check: func(t *testing.T, s Snapshot) {
				assert.Equal(t, BasisNone, s.ShareBasis)
				assert.Equal(t, Coverage{Pending: 2, Total: 2}, s.Coverage)
				e, w := lane(t, &s, "east"), lane(t, &s, "west")
				assert.Equal(t, LanePending, e.State)
				assert.Equal(t, LanePending, w.State)
				assert.Equal(t, "syncing", w.Reason)
				assert.NotEqual(t, "syncing", e.Reason)
				noZero(t, e)
				noZero(t, w)
				require.Len(t, e.Pods, 1)
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			s := Assemble(svc, t0, 5*time.Second, time.Minute, tt.members, tt.samples, nil)
			assert.Equal(t, svc, s.Service)
			assert.Equal(t, t0, s.At)
			assert.Equal(t, 5*time.Second, s.Interval)
			assert.Equal(t, time.Minute, s.Window)
			require.Len(t, s.Lanes, len(tt.members))
			tt.check(t, s)
		})
	}
}

func TestAssembleKeepsMemberOrderAndCopiesHistory(t *testing.T) {
	r := NewRing(4)
	r.Push(Some(1))
	r.Push(Measure{})
	r.Push(Some(3))

	members := []Member{member("west"), member("east")}
	s := Assemble(svc, t0, 0, 0, members, nil, map[string]*Ring{"east": r})

	assert.Equal(t, "west", s.Lanes[0].Cluster.Name)
	assert.Empty(t, s.Lanes[0].History)
	h := s.Lanes[1].History
	require.Len(t, h, 3)
	assert.False(t, h[1].Known())

	h[0] = Some(42)
	r.Push(Some(9))
	assert.InDelta(t, 1, get(t, r.Last(4)[0]), 0, "the snapshot owns its history")
	assert.Len(t, s.Lanes[1].History, 3, "later pushes do not leak in")
}

func TestAssembleDoesNotMutateInputs(t *testing.T) {
	m := member("east", "pod-b", "pod-a")
	smp := live("east", map[string]float64{"mesh-east": 5}, map[string]float64{"pod-a": 5})
	Assemble(svc, t0, 0, 0, []Member{m}, bySample(smp), nil)

	assert.Equal(t, "pod-b", m.Pods[0].Name, "membership order is the caller's")
	assert.Len(t, smp.Inbound, 1)
}

func withoutStale(f Flow) Flow {
	f.Stale = false

	return f
}

// A pod's cell says what runs it.
func TestPodCellsTellTheWorkload(t *testing.T) {
	w := Workload{Kind: "StatefulSet", Name: "db"}
	cells := podCells([]PodInfo{{Name: "db-0", Ready: true, Workload: w}, {Name: "x"}}, nil)

	require.Len(t, cells, 2)
	assert.Equal(t, w, cells[0].Workload)
	assert.Equal(t, Workload{}, cells[1].Workload, "not known")
}

// A figure that is no load leaves the pod unmeasured, and the heat of the
// others is what it would be without it.
func TestPodCellsDropFiguresThatAreNoLoad(t *testing.T) {
	pods := []PodInfo{{Name: "a", Ready: true}, {Name: "b", Ready: true}, {Name: "c", Ready: true}, {Name: "d", Ready: true}}
	cells := podCells(pods, map[string]float64{"a": 100, "b": -100, "c": math.NaN(), "d": math.Inf(1)})

	require.Len(t, cells, 4)
	assert.True(t, cells[0].Value.Known())
	for _, c := range cells[1:] {
		assert.False(t, c.Value.Known(), c.Name)
	}

	s := Snapshot{Lanes: []Lane{{Basis: BasisRequests, Pods: cells}}}
	applyHeat(&s)
	for _, c := range s.Lanes[0].Pods {
		if h, ok := c.Heat.Get(); ok {
			assert.GreaterOrEqual(t, h, 0.0, c.Name)
			assert.LessOrEqual(t, h, 1.0, c.Name)
		}
	}
}

// The window the screen states is the one the lanes with figures read with: a
// source with a window of its own must not be shown as having the configured one.
func TestAssembleWindows(t *testing.T) {
	long := live("west", map[string]float64{"x": 1}, nil)
	long.Window = 4 * time.Minute
	plain := live("east", map[string]float64{"x": 1}, nil)
	failed := Sample{Cluster: ref("down"), State: LaneFailed, Window: 9 * time.Minute}
	members := []Member{member("east"), member("west"), member("down")}

	tests := map[string]struct {
		samples map[string]Sample
		lo, hi  time.Duration
	}{
		"no samples":        {samples: nil, lo: time.Minute, hi: time.Minute},
		"configured":        {samples: bySample(plain), lo: time.Minute, hi: time.Minute},
		"own window":        {samples: bySample(long), lo: 4 * time.Minute, hi: 4 * time.Minute},
		"differing":         {samples: bySample(plain, long), lo: time.Minute, hi: 4 * time.Minute},
		"no data is no use": {samples: bySample(plain, failed), lo: time.Minute, hi: time.Minute},
	}
	for k, tt := range tests {
		t.Run(k, func(t *testing.T) {
			s := Assemble(svc, t0, 5*time.Second, time.Minute, members, tt.samples, nil)

			assert.Equal(t, tt.lo, s.Window)
			assert.Equal(t, tt.hi, s.WindowMax)
		})
	}
}
