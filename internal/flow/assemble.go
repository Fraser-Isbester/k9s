// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package flow

import (
	"math"
	"sort"
	"time"
)

// UnknownSource names inbound traffic whose source cluster is not reported.
const UnknownSource = "unknown"

// Assemble joins what each cluster reported with its pod membership. Lanes
// come out in the order of members, so the caller decides which is first.
// samples and hist are keyed by cluster name; a member with no sample is
// pending. It is pure: nothing is read but the arguments.
func Assemble(svc ServiceRef, at time.Time, iv, win time.Duration,
	members []Member, samples map[string]Sample, hist map[string]*Ring,
) Snapshot {
	lanes := make([]Lane, len(members))
	inbound := make([]map[string]float64, len(members))
	for i := range members {
		lanes[i], inbound[i] = newLane(&members[i], samples, hist)
	}

	s := Snapshot{
		Service:    svc,
		At:         at,
		Interval:   iv,
		ShareBasis: shareBasis(lanes),
		Lanes:      lanes,
	}
	for _, r := range hist {
		if r != nil {
			s.HistoryCap = max(s.HistoryCap, r.Cap())
		}
	}
	s.Window, s.WindowMax = windows(win, members, samples)
	applyShares(&s)
	applyHeat(&s)
	s.Flows, s.Ambiguous, s.UnknownIDs = flows(lanes, inbound)
	s.Coverage = coverage(&s)

	return s
}

// windows tells the windows of the rates that are shown: those of the lanes
// that have figures, the configured one for a sample that does not tell. With
// no figures, it is the configured window.
func windows(win time.Duration, members []Member, samples map[string]Sample) (lo, hi time.Duration) {
	for i := range members {
		smp, ok := samples[members[i].Ref.Name]
		if !ok || !smp.State.HasData() {
			continue
		}
		w := smp.Window
		if w <= 0 {
			w = win
		}
		if lo == 0 || w < lo {
			lo = w
		}
		hi = max(hi, w)
	}
	if lo == 0 {
		return win, win
	}

	return lo, hi
}

func newLane(m *Member, samples map[string]Sample, hist map[string]*Ring) (l Lane, inbound map[string]float64) {
	l.Cluster = m.Ref
	if r := hist[m.Ref.Name]; r != nil {
		l.History = r.Last(r.Len())
	}
	smp, ok := samples[m.Ref.Name]
	if !ok {
		l.Reason = "waiting for the first sample"
		if !m.Synced {
			l.Reason = "syncing"
		}
		l.Pods = podCells(m.Pods, nil)

		return l, nil
	}

	l.State, l.Basis, l.Source, l.At = smp.State, smp.Basis, smp.Source, smp.At
	if smp.State != LaneLive {
		l.Reason = smp.Reason
	}
	l.NoSeries = smp.State == LaneNoData && smp.NoSeries
	if !smp.State.HasData() {
		l.Pods = podCells(m.Pods, nil)
		return l, nil
	}

	l.P50, l.P99, l.CPU = smp.P50, smp.P99, smp.CPU
	if smp.Basis == BasisRequests || smp.Basis == BasisIngress {
		l.RPS, l.ErrRate = requestRates(&smp)
	}
	l.Pods = podCells(m.Pods, smp.PerPod)

	return l, smp.Inbound
}

// coverage counts each lane once, by what it can tell.
func coverage(s *Snapshot) Coverage {
	c := Coverage{Total: len(s.Lanes)}
	for i := range s.Lanes {
		l := &s.Lanes[i]
		switch {
		case l.State == LaneLive && hasData(l) && l.Basis == s.ShareBasis:
			c.Live++
		case l.State == LaneLive:
			c.OtherBasis++
		case l.State == LaneStale:
			c.Stale++
		case l.State == LaneNoData:
			c.NoData++
		case l.State == LaneFailed:
			c.Failed++
		case l.State == LaneDown:
			c.Down++
		default:
			c.Pending++
		}
	}

	return c
}

func requestRates(s *Sample) (rps, errRate Measure) {
	if s.Inbound == nil {
		return Measure{}, Measure{}
	}
	in := sum(s.Inbound)
	rps = Some(in)
	if in > 0 && s.Errors != nil {
		errRate = Some(min(sum(s.Errors)/in, 1))
	}

	return rps, errRate
}

func sum(m map[string]float64) float64 {
	var t float64
	for _, v := range m {
		if v > 0 && !math.IsInf(v, 0) {
			t += v
		}
	}

	return t
}

// podCells lists the pods of the membership; pods only metrics know are gone.
func podCells(pods []PodInfo, usage map[string]float64) []PodCell {
	if len(pods) == 0 {
		return nil
	}
	cells := make([]PodCell, len(pods))
	for i, p := range pods {
		cells[i] = PodCell{Name: p.Name, Ready: p.Ready, Workload: p.Workload}
		// A figure that is no load (negative, or not a number) is not one
		// the pod is measured by: it stays unmeasured.
		if v, ok := usage[p.Name]; ok && v >= 0 && !math.IsInf(v, 0) {
			cells[i].Value = Some(v)
		}
	}
	sort.Slice(cells, func(i, j int) bool { return cells[i].Name < cells[j].Name })

	return cells
}

func hasData(l *Lane) bool {
	return l.State.HasData() && l.Basis != BasisNone && l.Load().Known()
}

// isLive is a lane that is read now, with a figure to rank it by.
func isLive(l *Lane) bool { return l.State == LaneLive && hasData(l) }

// shareBasis picks the one basis shares are computed on: requests when any
// live lane has them, then ingress, then CPU. A lane that shows its last
// figures does not say what the traffic is now.
func shareBasis(lanes []Lane) Basis {
	var seen [BasisCPU + 1]bool
	for i := range lanes {
		if isLive(&lanes[i]) {
			seen[lanes[i].Basis] = true
		}
	}
	for _, b := range []Basis{BasisRequests, BasisIngress, BasisCPU} {
		if seen[b] {
			return b
		}
	}

	return BasisNone
}

// applyShares gives the live lanes of the share basis their part of the
// total of those lanes: no other lane is in the denominator.
func applyShares(s *Snapshot) {
	var total float64
	for i := range s.Lanes {
		l := &s.Lanes[i]
		if isLive(l) && l.Basis == s.ShareBasis {
			v, _ := l.Load().Get()
			total += v
		}
	}
	for i := range s.Lanes {
		l := &s.Lanes[i]
		if !isLive(l) || l.Basis != s.ShareBasis || total <= 0 {
			continue
		}
		v, _ := l.Load().Get()
		l.Share.Frac = Some(v / total)
	}
}

// applyHeat scales every pod by the busiest pod of its basis, so heat is
// comparable between lanes but never across bases.
func applyHeat(s *Snapshot) {
	peak := map[Basis]float64{}
	for i := range s.Lanes {
		l := &s.Lanes[i]
		for _, c := range l.Pods {
			if v, ok := c.Value.Get(); ok && v > peak[l.Basis] {
				peak[l.Basis] = v
			}
		}
	}
	for i := range s.Lanes {
		l := &s.Lanes[i]
		for j := range l.Pods {
			if v, ok := l.Pods[j].Value.Get(); ok {
				l.Pods[j].Heat = heat(v, peak[l.Basis])
			}
		}
	}
}

func heat(v, peak float64) Measure {
	if peak <= 0 {
		return Some(0)
	}

	return Some(min(v/peak, 1))
}

type edge struct {
	from, to string
	kind     SourceKind
}

// flows turns each lane's inbound-by-source map into edges between members.
// A mesh ID is attributed to a member only if the ID of every member is known
// and it is that member's alone. A mesh ID that several members report, as
// Istio's default does, can not say which of them sent the traffic, and one
// that a member of unknown ID may report as well can't either: that traffic is
// attributed to none. The IDs shared, and the members whose ID is not known,
// are returned.
func flows(lanes []Lane, inbound []map[string]float64) (out []Flow, shared []SharedID, unknown []string) {
	names := map[string]string{} // mesh ID -> member name
	ambiguous := map[string]bool{}
	owners := map[string][]string{}
	for i := range lanes {
		id := lanes[i].Cluster.MeshID
		if id == "" {
			unknown = append(unknown, lanes[i].Cluster.Name)
			continue
		}
		names[id] = lanes[i].Cluster.Name
		owners[id] = append(owners[id], lanes[i].Cluster.Name)
	}
	for id, cc := range owners {
		if len(cc) > 1 {
			delete(names, id)
			ambiguous[id] = true
			sort.Strings(cc)
			shared = append(shared, SharedID{MeshID: id, Clusters: cc})
		}
	}
	if len(unknown) > 0 {
		for id := range names {
			ambiguous[id] = true
		}
		clear(names)
		sort.Strings(unknown)
	}
	sort.Slice(shared, func(i, j int) bool { return shared[i].MeshID < shared[j].MeshID })
	stale := map[string]bool{}
	for i := range lanes {
		stale[lanes[i].Cluster.Name] = lanes[i].State == LaneStale
	}

	rps := map[edge]float64{}
	totals := map[string]float64{}
	for i, in := range inbound {
		to := lanes[i].Cluster.Name
		for src, v := range in {
			if math.IsNaN(v) || v <= 0 || math.IsInf(v, 0) {
				continue
			}
			e := edge{from: src, to: to, kind: SourceUnmapped}
			switch n, ok := names[src]; {
			case ok:
				e.from, e.kind = n, SourceMember
			case ambiguous[src]:
				e.kind = SourceAmbiguous
			case src == "":
				e.from, e.kind = UnknownSource, SourceUnknown
			}
			rps[e] += v
			totals[to] += v
		}
	}

	out = make([]Flow, 0, len(rps))
	for e, v := range rps {
		out = append(out, Flow{From: e.from, To: e.to, Source: e.kind, RPS: v, Weight: v / totals[e.to], Stale: e.kind == SourceMember && stale[e.from] || stale[e.to]})
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		switch {
		case a.RPS != b.RPS:
			return a.RPS > b.RPS
		case a.From != b.From:
			return a.From < b.From
		case a.Source != b.Source:
			return a.Source < b.Source
		default:
			return a.To < b.To
		}
	})

	return out, shared, unknown
}
