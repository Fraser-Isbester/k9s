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
		sum := Summarize(invs...)
		opts.Stats.Set(&sum, noSource, failed, limits)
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

type gpuGroupAcc struct {
	entry   *render.GPUEntry
	utilSum float64
	nUtil   int
	smSum   float64
	nSM     int
	tenSum  float64
	nTen    int
	dramSum float64
	nDRAM   int
	nodes   map[string]struct{}
	nss     map[string]struct{}
	pods    map[string]struct{}
}

func newGPUGroupAcc(entry *render.GPUEntry) *gpuGroupAcc {
	return &gpuGroupAcc{
		entry: entry,
		nodes: map[string]struct{}{},
		nss:   map[string]struct{}{},
		pods:  map[string]struct{}{},
	}
}

func (a *gpuGroupAcc) add(d *render.GPUEntry) {
	g := a.entry
	g.Devices++
	if d.Node != "" {
		a.nodes[d.Node] = struct{}{}
	}
	if g.Model != d.Model && d.Model != "" {
		if g.Model == "" {
			g.Model = d.Model
		} else {
			g.Model = "mixed"
		}
	}
	a.addWorkload(d)
	a.addFaults(d)
	a.addMetrics(d)
}

func (a *gpuGroupAcc) addWorkload(d *render.GPUEntry) {
	g := a.entry
	if d.Pod != "" {
		g.Allocated++
		a.nss[d.Namespace] = struct{}{}
		a.pods[d.Namespace+"/"+d.Pod] = struct{}{}
		for _, fqn := range d.Pods {
			pns, _ := client.Namespaced(fqn)
			if pns != "" {
				a.nss[pns] = struct{}{}
			}
			a.pods[fqn] = struct{}{}
		}
		g.Namespace, g.Pod = d.Namespace, d.Pod
	}
	switch {
	case d.Idle == render.GPUIdling:
		g.IdleCount++
	case d.Idle == render.GPUIdleUnknown && d.Pod != "":
		g.IdleUnknown++
	}
}

func (a *gpuGroupAcc) addFaults(d *render.GPUEntry) {
	g := a.entry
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
}

func (a *gpuGroupAcc) addMetrics(d *render.GPUEntry) {
	g := a.entry
	if d.Have&gpuUtil != 0 {
		a.utilSum += d.Util
		a.nUtil++
		g.Have |= gpuUtil
	}
	if d.HasSM {
		a.smSum += d.SMActive
		a.nSM++
		g.HasSM = true
		g.Have |= client.GPUSMActive
	}
	if d.HasTensor {
		a.tenSum += d.TensorActive
		a.nTen++
		g.HasTensor = true
		g.Have |= client.GPUTensorActive
	}
	if d.HasDRAM {
		a.dramSum += d.DRAMActive
		a.nDRAM++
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
	// The newest sample: a group is as old as its freshest device, so that
	// one that stopped reporting does not dim the others.
	if !d.Sampled.IsZero() && (g.Sampled.IsZero() || d.Sampled.After(g.Sampled)) {
		g.Sampled, g.Age = d.Sampled, d.Age
	}
}

func (a *gpuGroupAcc) finish(includeNodes bool) *render.GPUEntry {
	g := a.entry
	if a.nUtil > 0 {
		g.Util = a.utilSum / float64(a.nUtil)
	}
	if a.nSM > 0 {
		g.SMActive = a.smSum / float64(a.nSM)
	}
	if a.nTen > 0 {
		g.TensorActive = a.tenSum / float64(a.nTen)
	}
	if a.nDRAM > 0 {
		g.DRAMActive = a.dramSum / float64(a.nDRAM)
	}
	if includeNodes {
		g.Nodes = len(a.nodes)
	}
	g.Namespaces, g.PodCount = len(a.nss), len(a.pods)

	return g
}

// groupByNode folds the entries of the devices into one per node, in the order
// the nodes are first met.
func groupByNode(devs []*render.GPUEntry) []*render.GPUEntry {
	type key struct{ cluster, node string }
	var (
		order []key
		nodes = map[key]*gpuGroupAcc{}
	)
	for _, d := range devs {
		k := key{d.Name, d.Node}
		a, ok := nodes[k]
		if !ok {
			a = newGPUGroupAcc(&render.GPUEntry{
				Name: d.Name, Cluster: d.Cluster, Fleet: d.Fleet,
				Node: d.Node, Topology: d.Topology, Group: true, Model: d.Model,
			})
			nodes[k] = a
			order = append(order, k)
		}
		a.entry.NodeUnmatched = a.entry.NodeUnmatched || d.NodeUnmatched
		if a.entry.Topology == "" && d.Topology != "" {
			a.entry.Topology = d.Topology
		}
		a.add(d)
	}

	out := make([]*render.GPUEntry, 0, len(order))
	for _, k := range order {
		out = append(out, nodes[k].finish(false))
	}

	return out
}

// groupByDomain folds the entries of the devices into one per topology domain
// (per cluster), in the order the domains are first met.
func groupByDomain(devs []*render.GPUEntry) []*render.GPUEntry {
	type key struct{ cluster, domain string }
	var (
		order  []key
		groups = map[key]*gpuGroupAcc{}
	)
	for _, d := range devs {
		dom := d.Topology
		if dom == "" {
			dom = string(TopologyUnknown)
		}
		k := key{d.Name, dom}
		a, ok := groups[k]
		if !ok {
			a = newGPUGroupAcc(&render.GPUEntry{
				Name: d.Name, Cluster: d.Cluster, Fleet: d.Fleet,
				Node: dom, Topology: dom, Group: true, ByDomain: true, Model: d.Model,
			})
			groups[k] = a
			order = append(order, k)
		}
		a.add(d)
	}

	out := make([]*render.GPUEntry, 0, len(order))
	for _, k := range order {
		out = append(out, groups[k].finish(true))
	}

	return out
}
