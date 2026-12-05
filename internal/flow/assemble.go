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
		Window:     win,
		ShareBasis: shareBasis(lanes),
		Lanes:      lanes,
	}
	applyShares(&s)
	applyHeat(&s)
	s.Flows = flows(lanes, inbound)
	for i := range lanes {
		if hasData(&lanes[i]) {
			s.Coverage.WithData++
		}
	}
	s.Coverage.Total = len(lanes)

	return s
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
		cells[i] = PodCell{Name: p.Name, Ready: p.Ready}
		if v, ok := usage[p.Name]; ok {
			cells[i].Value = Some(v)
		}
	}
	sort.Slice(cells, func(i, j int) bool { return cells[i].Name < cells[j].Name })

	return cells
}

// load is the figure a lane is ranked by, on its own basis.
func load(l *Lane) Measure {
	if l.Basis == BasisCPU {
		return l.CPU
	}

	return l.RPS
}

func hasData(l *Lane) bool {
	return l.State.HasData() && l.Basis != BasisNone && load(l).Known()
}

// shareBasis picks the one basis shares are computed on: requests when any
// lane has them, then ingress, then CPU.
func shareBasis(lanes []Lane) Basis {
	var seen [BasisCPU + 1]bool
	for i := range lanes {
		if hasData(&lanes[i]) {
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

func applyShares(s *Snapshot) {
	var total float64
	partial := false
	for i := range s.Lanes {
		l := &s.Lanes[i]
		if hasData(l) && l.Basis == s.ShareBasis {
			v, _ := load(l).Get()
			total += v
			continue
		}
		partial = true
	}
	for i := range s.Lanes {
		l := &s.Lanes[i]
		l.Share.Partial = partial
		if !hasData(l) || l.Basis != s.ShareBasis || total <= 0 {
			continue
		}
		v, _ := load(l).Get()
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

type edge struct{ from, to string }

// flows turns each lane's inbound-by-source map into edges between members.
func flows(lanes []Lane, inbound []map[string]float64) []Flow {
	names := map[string]string{} // mesh ID -> member name
	for i := range lanes {
		if id := lanes[i].Cluster.MeshID; id != "" {
			names[id] = lanes[i].Cluster.Name
		}
	}

	rps := map[edge]float64{}
	totals := map[string]float64{}
	for i, in := range inbound {
		to := lanes[i].Cluster.Name
		for src, v := range in {
			if math.IsNaN(v) || v <= 0 || math.IsInf(v, 0) {
				continue
			}
			from := src
			if n, ok := names[src]; ok {
				from = n
			}
			if from == "" {
				from = UnknownSource
			}
			rps[edge{from, to}] += v
			totals[to] += v
		}
	}

	out := make([]Flow, 0, len(rps))
	for e, v := range rps {
		out = append(out, Flow{From: e.from, To: e.to, RPS: v, Weight: v / totals[e.to]})
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		switch {
		case a.RPS != b.RPS:
			return a.RPS > b.RPS
		case a.From != b.From:
			return a.From < b.From
		default:
			return a.To < b.To
		}
	})

	return out
}
