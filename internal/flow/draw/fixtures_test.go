// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package draw

import (
	"fmt"
	"time"

	"github.com/derailed/k9s/internal/flow"
)

var (
	now = time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	svc = flow.ServiceRef{Namespace: "bookinfo", Name: "reviews"}

	fixtureNames = []string{"live", "partial", "down", "cpuproxy", "idle", "failed", "shared"}
	laneNames    = []string{"us-east", "eu-west", "ap-south"}
	podSuffixes  = []string{"x7k2p", "m4t9q", "b8w3z", "h2n6c", "d5r1v", "f9j4s", "k3l8y"}
	podCounts    = map[string]int{"us-east": 7, "eu-west": 4, "ap-south": 3}
)

func cluster(name string) flow.ClusterRef {
	return flow.ClusterRef{Name: name, MeshID: name}
}

func members() []flow.Member {
	out := make([]flow.Member, 0, len(laneNames))
	for i, n := range laneNames {
		m := flow.Member{Ref: cluster(n), Synced: true}
		for k := range podCounts[n] {
			m.Pods = append(m.Pods, flow.PodInfo{
				Name:  fmt.Sprintf("reviews-v%d-6f8d9c7b54-%s", i+1, podSuffixes[k]),
				Ready: !(n == "eu-west" && k == 3),
			})
		}
		out = append(out, m)
	}

	return out
}

// perPod spreads total over the pods of a lane, unevenly but deterministically.
func perPod(n string, total float64) map[string]float64 {
	var ms []flow.Member
	for _, m := range members() {
		if m.Ref.Name == n {
			ms = append(ms, m)
		}
	}
	out := map[string]float64{}
	pods := ms[0].Pods
	weights := 0
	for k := range pods {
		weights += k + 1
	}
	for k, p := range pods {
		out[p.Name] = total * float64(k+1) / float64(weights)
	}

	return out
}

func liveSample(n string, in, errs map[string]float64, total, p50, p99 float64) flow.Sample {
	return flow.Sample{
		Cluster: cluster(n), Basis: flow.BasisRequests, State: flow.LaneLive, Source: "prom", At: now.Add(-3 * time.Second),
		Inbound: in, Errors: errs, PerPod: perPod(n, total), P50: flow.Some(p50), P99: flow.Some(p99),
	}
}

func usEast() flow.Sample {
	return liveSample("us-east",
		map[string]float64{"us-east": 354.3, "eu-west": 50, "": 8},
		map[string]float64{"us-east": 1.649}, 412.3, 12, 88)
}

func euWest() flow.Sample {
	return liveSample("eu-west",
		map[string]float64{"eu-west": 213, "ap-south": 50},
		map[string]float64{"eu-west": 5.523}, 263, 15, 1400)
}

func apSouth() flow.Sample {
	return liveSample("ap-south", map[string]float64{"ap-south": 90.5}, map[string]float64{}, 90.5, 31, 210)
}

func history(seed int) *flow.Ring {
	r := flow.NewRing(60)
	for i := range 42 {
		switch {
		case i%13 == 12:
			r.Push(flow.Measure{})
		default:
			r.Push(flow.Some(float64(50 + (i*7+seed*5)%23*4 + i)))
		}
	}

	return r
}

func histories() map[string]*flow.Ring {
	return map[string]*flow.Ring{"us-east": history(1), "eu-west": history(2), "ap-south": history(3)}
}

// fixture is one of the situations the goldens capture.
func fixture(kind string) (flow.Snapshot, Cursor) {
	mm := members()
	if kind == "shared" {
		mm[0].Ref.MeshID, mm[1].Ref.MeshID = "Kubernetes", "Kubernetes"
	}
	samples := map[string]flow.Sample{}
	cur := Cursor{Lane: 0, Pod: -1}
	switch kind {
	case "live":
		samples["us-east"], samples["eu-west"], samples["ap-south"] = usEast(), euWest(), apSouth()
		cur = Cursor{Lane: 1, Pod: 3}
	case "partial":
		stale := euWest()
		stale.State, stale.Reason, stale.At = flow.LaneStale, "slow (>2s)", now.Add(-14*time.Second)
		samples["us-east"], samples["eu-west"] = usEast(), stale
		samples["ap-south"] = flow.Sample{
			Cluster: cluster("ap-south"), Basis: flow.BasisRequests, State: flow.LaneNoData,
			Reason: "prometheus: matchers required", Source: "prom",
		}
		cur = Cursor{Lane: 0, Pod: 2}
	case "down":
		samples["us-east"] = usEast()
		samples["eu-west"] = flow.Sample{Cluster: cluster("eu-west"), State: flow.LaneDown, Reason: "cluster not ready: connection refused"}
		samples["ap-south"] = flow.Sample{Cluster: cluster("ap-south"), State: flow.LaneDown, Reason: "unreachable: timeout"}
		cur = Cursor{Lane: 1, Pod: -1}
	case "cpuproxy":
		samples["us-east"] = usEast()
		samples["eu-west"] = flow.Sample{
			Cluster: cluster("eu-west"), Basis: flow.BasisCPU, State: flow.LaneLive, Source: "cpu proxy · ms",
			At: now.Add(-2 * time.Second), CPU: flow.Some(1840), PerPod: perPod("eu-west", 1840),
		}
		samples["ap-south"] = flow.Sample{
			Cluster: cluster("ap-south"), Basis: flow.BasisCPU, State: flow.LaneLive, Source: "cpu proxy · ms",
			At: now.Add(-2 * time.Second), CPU: flow.Some(320), PerPod: perPod("ap-south", 320),
		}
		cur = Cursor{Lane: 1, Pod: 0}
	case "failed":
		samples["us-east"], samples["ap-south"] = usEast(), apSouth()
		samples["eu-west"] = flow.Sample{
			Cluster: cluster("eu-west"), Basis: flow.BasisRequests, State: flow.LaneFailed,
			Reason: "prometheus: forbidden", Source: "prom",
		}
		cur = Cursor{Lane: 1, Pod: -1}
	case "shared":
		// Two clusters that Istio left with its default ID, and one that has its own.
		samples["us-east"], samples["eu-west"], samples["ap-south"] = usEast(), euWest(), apSouth()
		for _, n := range []string{"us-east", "eu-west"} {
			s := samples[n]
			s.Inbound = map[string]float64{"Kubernetes": 100, "ap-south": 20}
			samples[n] = s
		}
		cur = Cursor{Lane: 2, Pod: -1}
	case "idle":
		for _, n := range laneNames {
			samples[n] = liveSample(n, map[string]float64{}, map[string]float64{}, 0, 0, 0)
			s := samples[n]
			s.P50, s.P99, s.PerPod = flow.Measure{}, flow.Measure{}, nil
			samples[n] = s
		}
	}

	return flow.Assemble(svc, now, 5*time.Second, time.Minute, mm, samples, histories()), cur
}
