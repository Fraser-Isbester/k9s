// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package gpu

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/render"
	"k8s.io/apimachinery/pkg/runtime"
)

const (
	gpuUtil = client.GPUUtil
	gpuMem  = client.GPUMemUsed | client.GPUMemTotal
)

var _ dao.Accessor = (*Devices)(nil)

// Devices lists the GPUs of the clusters of the fleet. It is not merged across
// clusters: it asks each of them itself.
type Devices struct {
	dao.NonResource
}

// List returns a row per GPU, or per node. A cluster that is not ready,
// unreachable or slow has no rows and is told to the stats, and never holds
// the others back. One whose metrics source fails still has the devices its
// nodes say they have.
func (*Devices) List(ctx context.Context, _ string) ([]runtime.Object, error) {
	env, ok := EnvFrom(ctx)
	if !ok {
		return nil, errors.New("no cluster available to the GPU view")
	}
	opts := optsFrom(ctx)
	members := env.Members()

	sessions := make([]*fleet.Session, len(members))
	bySession := make(map[*fleet.Session]*Member, len(members))
	for i := range members {
		s := new(fleet.Session)
		sessions[i] = s
		bySession[s] = &members[i]
	}
	summary := fleet.NewCollector[Inventory](0, env.timeout()).Collect(ctx, sessions, func(cctx context.Context, s *fleet.Session) (Inventory, error) {
		inv := env.Collect(cctx, bySession[s])
		return inv, inv.Err
	})

	invs := make([]Inventory, len(summary.Results))
	for i, r := range summary.Results {
		inv := r.Value
		if r.Err != nil && inv.Name == "" {
			m := &members[i]
			inv = Inventory{Name: m.Name, Display: orStr(m.Display, m.Name), Err: r.Err, Limits: DefaultLimits()}
		}
		invs[i] = inv
	}

	now := env.now()
	multi := len(members) > 1
	var oo []runtime.Object
	for i := range invs {
		inv := &invs[i]
		if inv.Err != nil {
			continue
		}
		oo = appendEntries(oo, inv, multi, opts, now)
	}

	if opts.Stats != nil {
		var (
			noSource []string
			failed   []Failure
		)
		limits := DefaultLimits()
		for i := range invs {
			inv := &invs[i]
			switch {
			case inv.Failed():
				failed = append(failed, Failure{Name: inv.Name, Err: cmp.Or(inv.Err, inv.SourceErr)})
			case !inv.HasSource:
				noSource = append(noSource, inv.Name)
			}
			if inv.HasSource {
				limits = inv.Limits
			}
		}
		opts.Stats.Set(Summarize(invs...), noSource, failed, limits)
	}

	return oo, nil
}

func appendEntries(oo []runtime.Object, inv *Inventory, multi bool, opts *Opts, now time.Time) []runtime.Object {
	entries := make([]*render.GPUEntry, 0, len(inv.Devices))
	for i := range inv.Devices {
		d := &inv.Devices[i]
		if opts.IdleOnly && !opts.ByNode && !opts.ByDomain && d.Idle != Idle {
			continue
		}
		entries = append(entries, entryOf(inv, d, multi, now))
	}
	switch {
	case opts.ByDomain:
		entries = groupByDomain(entries)
		if opts.IdleOnly {
			entries = slices.DeleteFunc(entries, func(e *render.GPUEntry) bool { return e.IdleCount == 0 })
		}
	case opts.ByNode:
		entries = groupByNode(entries)
		if opts.IdleOnly {
			entries = slices.DeleteFunc(entries, func(e *render.GPUEntry) bool { return e.IdleCount == 0 })
		}
	}
	for _, e := range entries {
		oo = append(oo, e)
	}

	return oo
}

func entryOf(inv *Inventory, d *Device, multi bool, now time.Time) *render.GPUEntry {
	diag := d.Diagnosis
	if diag == "" {
		diag = Diagnose(d)
	}
	e := &render.GPUEntry{
		Name: inv.Name, Cluster: inv.Display, Fleet: multi,
		Node: nodeOf(d), NodeUnmatched: d.NodeName == "" && !d.AllocOnly,
		Index: d.Index, Seq: d.Seq, Model: shortModel(d.Model),
		Have: d.Have, Util: d.Util, MemUsed: d.MemUsed, MemTotal: d.MemTotal, TempC: d.TempC, PowerW: d.PowerW,
		SMActive: d.SMActive, HasSM: d.Have&client.GPUSMActive != 0,
		TensorActive: d.TensorActive, HasTensor: d.Have&client.GPUTensorActive != 0,
		DRAMActive: d.DRAMActive, HasDRAM: d.Have&client.GPUDRAMActive != 0,
		NVLinkRxGBs: d.NVLinkRxGBs, NVLinkTxGBs: d.NVLinkTxGBs,
		PCIeRxGBs: d.PCIeRxGBs, PCIeTxGBs: d.PCIeTxGBs,
		SharingMode: d.SharingMode, Pods: slices.Clone(d.Pods),
		Diagnosis: diag,
		XIDError:  d.XIDError, XIDDesc: XIDDescription(d.XIDError),
		ECCDBE: d.ECCDBE, NVLinkErr: d.NVLinkReplayErr + d.NVLinkCRCErr,
		Shared: d.Shared, Idle: d.Idle, AllocOnly: d.AllocOnly,
		Topology: d.Topology.String(), Faults: slices.Clone(d.Faults),
		Straggler: d.IsStraggler, Zombie: d.IsZombie,
	}
	if d.Instance != "" {
		e.Index += ":" + d.Instance
	}
	if d.Pod != "" {
		e.Namespace, e.Pod = client.Namespaced(d.Pod)
	}
	if !d.SampledAt.IsZero() && !d.AllocOnly {
		e.Sampled, e.Age = d.SampledAt, max(now.Sub(d.SampledAt), 0)
	}

	return e
}

// nodeOf is how to call the node of a device: the node of the cluster if the
// device has one, else what the exporter says.
func nodeOf(d *Device) string {
	if d.NodeName != "" {
		return d.NodeName
	}

	return d.Node
}

// shortModel drops what every model of a vendor starts with.
func shortModel(m string) string {
	for _, p := range []string{"NVIDIA ", "Tesla ", "GeForce "} {
		if len(m) > len(p) && m[:len(p)] == p {
			m = m[len(p):]
		}
	}

	return m
}

// groupByNode folds the entries of the devices into one per node, in the order
// the nodes are first met.
func groupByNode(devs []*render.GPUEntry) []*render.GPUEntry {
	type key struct{ cluster, node string }
	var (
		order   []key
		nodes   = map[key]*render.GPUEntry{}
		utils   = map[key]float64{}
		nUtil   = map[key]int{}
		smSum   = map[key]float64{}
		nSM     = map[key]int{}
		tenSum  = map[key]float64{}
		nTen    = map[key]int{}
		dramSum = map[key]float64{}
		nDRAM   = map[key]int{}
		nss     = map[key]map[string]struct{}{}
		pods    = map[key]map[string]struct{}{}
	)
	for _, d := range devs {
		k := key{d.Name, d.Node}
		g, ok := nodes[k]
		if !ok {
			g = &render.GPUEntry{
				Name: d.Name, Cluster: d.Cluster, Fleet: d.Fleet,
				Node: d.Node, Topology: d.Topology, Group: true, Model: d.Model,
			}
			nodes[k], nss[k], pods[k] = g, map[string]struct{}{}, map[string]struct{}{}
			order = append(order, k)
		}
		g.Devices++
		g.NodeUnmatched = g.NodeUnmatched || d.NodeUnmatched
		if g.Topology == "" && d.Topology != "" {
			g.Topology = d.Topology
		}
		if len(d.Faults) > 0 {
			g.FaultCount++
			for _, f := range d.Faults {
				if !slices.Contains(g.Faults, f) {
					g.Faults = append(g.Faults, f)
				}
			}
		}
		if d.Straggler {
			g.StragglerCount++
			g.Straggler = true
		}
		if d.Zombie {
			g.ZombieCount++
			g.Zombie = true
		}
		if g.Model != d.Model && d.Model != "" {
			if g.Model == "" {
				g.Model = d.Model
			} else {
				g.Model = "mixed"
			}
		}
		if d.Pod != "" {
			g.Allocated++
			nss[k][d.Namespace] = struct{}{}
			pods[k][d.Namespace+"/"+d.Pod] = struct{}{}
			for _, fqn := range d.Pods {
				pns, _ := client.Namespaced(fqn)
				if pns != "" {
					nss[k][pns] = struct{}{}
				}
				pods[k][fqn] = struct{}{}
			}
			g.Namespace, g.Pod = d.Namespace, d.Pod
		}
		switch {
		case d.Idle == render.GPUIdling:
			g.IdleCount++
		case d.Idle == render.GPUIdleUnknown && d.Pod != "":
			g.IdleUnknown++
		}
		if d.Have&gpuUtil != 0 {
			utils[k] += d.Util
			nUtil[k]++
			g.Have |= gpuUtil
		}
		if d.HasSM {
			smSum[k] += d.SMActive
			nSM[k]++
			g.HasSM = true
			g.Have |= client.GPUSMActive
		}
		if d.HasTensor {
			tenSum[k] += d.TensorActive
			nTen[k]++
			g.HasTensor = true
			g.Have |= client.GPUTensorActive
		}
		if d.HasDRAM {
			dramSum[k] += d.DRAMActive
			nDRAM[k]++
			g.HasDRAM = true
			g.Have |= client.GPUDRAMActive
		}
		if d.Have&gpuMem == gpuMem {
			g.MemUsed += d.MemUsed
			g.MemTotal += d.MemTotal
			g.Have |= gpuMem
		}
		if d.Have&client.GPUTemp != 0 {
			g.TempC, g.Have = max(g.TempC, d.TempC), g.Have|client.GPUTemp
		}
		if d.Have&client.GPUPower != 0 {
			g.PowerW, g.Have = g.PowerW+d.PowerW, g.Have|client.GPUPower
		}
		// The newest sample: a node is as old as its freshest device, so that
		// one that stopped reporting does not dim the others.
		if !d.Sampled.IsZero() && (g.Sampled.IsZero() || d.Sampled.After(g.Sampled)) {
			g.Sampled, g.Age = d.Sampled, d.Age
		}
	}

	out := make([]*render.GPUEntry, 0, len(order))
	for _, k := range order {
		g := nodes[k]
		if n := nUtil[k]; n > 0 {
			g.Util = utils[k] / float64(n)
		}
		if n := nSM[k]; n > 0 {
			g.SMActive = smSum[k] / float64(n)
		}
		if n := nTen[k]; n > 0 {
			g.TensorActive = tenSum[k] / float64(n)
		}
		if n := nDRAM[k]; n > 0 {
			g.DRAMActive = dramSum[k] / float64(n)
		}
		g.Namespaces, g.PodCount = len(nss[k]), len(pods[k])
		out = append(out, g)
	}

	return out
}

// groupByDomain folds the entries of the devices into one per topology domain
// (per cluster), in the order the domains are first met.
func groupByDomain(devs []*render.GPUEntry) []*render.GPUEntry {
	type key struct{ cluster, domain string }
	var (
		order   []key
		groups  = map[key]*render.GPUEntry{}
		utils   = map[key]float64{}
		nUtil   = map[key]int{}
		smSum   = map[key]float64{}
		nSM     = map[key]int{}
		tenSum  = map[key]float64{}
		nTen    = map[key]int{}
		dramSum = map[key]float64{}
		nDRAM   = map[key]int{}
		nodes   = map[key]map[string]struct{}{}
		nss     = map[key]map[string]struct{}{}
		pods    = map[key]map[string]struct{}{}
	)
	for _, d := range devs {
		dom := d.Topology
		if dom == "" {
			dom = string(TopologyUnknown)
		}
		k := key{d.Name, dom}
		g, ok := groups[k]
		if !ok {
			g = &render.GPUEntry{
				Name: d.Name, Cluster: d.Cluster, Fleet: d.Fleet,
				Node: dom, Topology: dom, Group: true, ByDomain: true, Model: d.Model,
			}
			groups[k] = g
			nodes[k], nss[k], pods[k] = map[string]struct{}{}, map[string]struct{}{}, map[string]struct{}{}
			order = append(order, k)
		}
		g.Devices++
		if d.Node != "" {
			nodes[k][d.Node] = struct{}{}
		}
		if g.Model != d.Model && d.Model != "" {
			if g.Model == "" {
				g.Model = d.Model
			} else {
				g.Model = "mixed"
			}
		}
		if d.Pod != "" {
			g.Allocated++
			nss[k][d.Namespace] = struct{}{}
			pods[k][d.Namespace+"/"+d.Pod] = struct{}{}
			for _, fqn := range d.Pods {
				pns, _ := client.Namespaced(fqn)
				if pns != "" {
					nss[k][pns] = struct{}{}
				}
				pods[k][fqn] = struct{}{}
			}
			g.Namespace, g.Pod = d.Namespace, d.Pod
		}
		switch {
		case d.Idle == render.GPUIdling:
			g.IdleCount++
		case d.Idle == render.GPUIdleUnknown && d.Pod != "":
			g.IdleUnknown++
		}
		if len(d.Faults) > 0 {
			g.FaultCount++
			for _, f := range d.Faults {
				if !slices.Contains(g.Faults, f) {
					g.Faults = append(g.Faults, f)
				}
			}
		}
		if d.Straggler {
			g.StragglerCount++
			g.Straggler = true
		}
		if d.Zombie {
			g.ZombieCount++
			g.Zombie = true
		}
		if d.Have&gpuUtil != 0 {
			utils[k] += d.Util
			nUtil[k]++
			g.Have |= gpuUtil
		}
		if d.HasSM {
			smSum[k] += d.SMActive
			nSM[k]++
			g.HasSM = true
			g.Have |= client.GPUSMActive
		}
		if d.HasTensor {
			tenSum[k] += d.TensorActive
			nTen[k]++
			g.HasTensor = true
			g.Have |= client.GPUTensorActive
		}
		if d.HasDRAM {
			dramSum[k] += d.DRAMActive
			nDRAM[k]++
			g.HasDRAM = true
			g.Have |= client.GPUDRAMActive
		}
		if d.Have&gpuMem == gpuMem {
			g.MemUsed += d.MemUsed
			g.MemTotal += d.MemTotal
			g.Have |= gpuMem
		}
		if d.Have&client.GPUTemp != 0 {
			g.TempC, g.Have = max(g.TempC, d.TempC), g.Have|client.GPUTemp
		}
		if d.Have&client.GPUPower != 0 {
			g.PowerW, g.Have = g.PowerW+d.PowerW, g.Have|client.GPUPower
		}
		if !d.Sampled.IsZero() && (g.Sampled.IsZero() || d.Sampled.After(g.Sampled)) {
			g.Sampled, g.Age = d.Sampled, d.Age
		}
	}

	out := make([]*render.GPUEntry, 0, len(order))
	for _, k := range order {
		g := groups[k]
		if n := nUtil[k]; n > 0 {
			g.Util = utils[k] / float64(n)
		}
		if n := nSM[k]; n > 0 {
			g.SMActive = smSum[k] / float64(n)
		}
		if n := nTen[k]; n > 0 {
			g.TensorActive = tenSum[k] / float64(n)
		}
		if n := nDRAM[k]; n > 0 {
			g.DRAMActive = dramSum[k] / float64(n)
		}
		g.Nodes, g.Namespaces, g.PodCount = len(nodes[k]), len(nss[k]), len(pods[k])
		out = append(out, g)
	}

	return out
}
