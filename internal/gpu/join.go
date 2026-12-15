// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package gpu

import (
	"cmp"
	"slices"
	"strings"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/gpu/count"
	"github.com/derailed/k9s/internal/render"
	"github.com/fvbommel/sortorder"
)

// Node is a node of a cluster that has GPUs.
type Node struct {
	Name string
	// GPUs is the number of GPUs the node can allocate.
	GPUs int
	// Labels are the node's Kubernetes labels (used for topology detection).
	Labels map[string]string
	// Topology is the detected accelerator topology domain of the node.
	Topology TopologyDomain
}

// Pod is a pod of a cluster that has a node.
type Pod struct {
	Namespace, Name string
	Node            string
	Phase           string
	Started         time.Time
	// GPUs is the number of GPUs the pod asks for.
	GPUs int
	// ResourceClaims lists DRA ResourceClaim names referenced by the pod.
	ResourceClaims []string
}

// FQN is the path of the pod.
func (p *Pod) FQN() string {
	return p.Namespace + "/" + p.Name
}

func (p *Pod) finished() bool {
	return p.Phase == "Succeeded" || p.Phase == "Failed"
}

// IdleState tells if an allocated device does any work.
type IdleState = render.GPUIdle

const (
	// IdleUnknown is for a device that can't be told to idle yet.
	IdleUnknown = render.GPUIdleUnknown
	// NotIdle is for a device that works, or that no pod holds.
	NotIdle = render.GPUBusy
	// Idle is for a device a pod holds that does nothing.
	Idle = render.GPUIdling
)

// Device is a GPU of a cluster.
type Device struct {
	client.GPUDevice
	// NodeName is the node of the cluster that holds the device, blank if
	// none goes by the name the exporter gave.
	NodeName string
	// Pod is the primary pod that holds the device, as ns/name, blank if none.
	Pod string
	// Pods lists all pods sharing this physical GPU, as ns/name (longest-running first).
	Pods []string
	// SharingMode is the detected sharing mode ("exclusive", "time-sliced", "mps", "mig", "free").
	SharingMode string
	// Shared is the number of other pods that hold the device.
	Shared int
	Idle   IdleState
	// AllocOnly is true for a device made up from the capacity of its node.
	AllocOnly bool
	// Seq tells apart the made up devices of a node.
	Seq int
	// Topology is the accelerator topology domain of the device's node.
	Topology TopologyDomain
	// IsZombie is true when the device is allocated to a Running pod with
	// near-zero utilization over the configured idle window.
	IsZombie bool
	// IsStraggler is true when the device is an outlier (>2σ below peer mean
	// or hardware-faulted while domain peers are healthy) within its topology domain.
	IsStraggler bool
	// Diagnosis is a concise 0-token bottleneck or health diagnosis for the device.
	Diagnosis string
	// ResourceClaims lists DRA ResourceClaim names held by the pod(s) on this device.
	ResourceClaims []string
}

// Join makes the devices of a cluster out of what its exporter reports, the
// nodes and the pods. A holder the exporter names counts only if the pod is on
// the device's node, unfinished and asks for GPUs, which drops the exporter's
// own pod, whatever its labels say. The GPUs a node has that the exporter does
// not report, are made up and given to the pods that ask for more than the
// devices they hold. Those that are told and the made up ones are in node and
// device order.
func Join(devs []client.GPUDevice, nodes []Node, pods []Pod, spec *client.GPUSpec, now time.Time) []Device {
	byNode := make(map[string][]*Pod)
	byName := make(map[string]*Pod, len(pods))
	for i := range pods {
		p := &pods[i]
		byName[p.FQN()] = p
		if !p.finished() && p.GPUs > 0 {
			byNode[p.Node] = append(byNode[p.Node], p)
		}
	}

	names := make([]string, len(nodes))
	nodeByName := make(map[string]*Node, len(nodes))
	for i := range nodes {
		names[i] = nodes[i].Name
		nodeByName[nodes[i].Name] = &nodes[i]
	}
	idx := count.NewIndex(names)
	seen := make(map[string]int, len(nodes))
	held := make(map[string]int)

	out := joinReportedDevices(devs, idx, nodeByName, byName, seen, held, spec, now)
	out = appendMissingDevices(out, nodes, nodeByName, byNode, seen, held)

	slices.SortStableFunc(out, func(a, b Device) int { return compareDevices(&a, &b) })
	MarkStragglers(out)
	for i := range out {
		out[i].Diagnosis = Diagnose(&out[i])
	}

	return out
}

func nodeTopology(nodeByName map[string]*Node, nodeName string) TopologyDomain {
	n, ok := nodeByName[nodeName]
	if !ok {
		return TopologyDomain{Kind: TopologyUnknown}
	}
	if n.Topology.Kind != "" && n.Topology.Kind != TopologyUnknown {
		return n.Topology
	}
	if len(n.Labels) > 0 {
		return DetectTopologyDomain(n.Labels, nil)
	}
	if n.Topology.Kind != "" {
		return n.Topology
	}

	return TopologyDomain{Kind: TopologyUnknown}
}

func joinReportedDevices(
	devs []client.GPUDevice,
	idx *count.Index,
	nodeByName map[string]*Node,
	byName map[string]*Pod,
	seen, held map[string]int,
	spec *client.GPUSpec,
	now time.Time,
) []Device {
	out := make([]Device, 0, len(devs))
	for i := range devs {
		d := Device{GPUDevice: devs[i], NodeName: idx.Match(devs[i].Node)}
		if len(d.Faults) == 0 {
			d.Faults = d.ComputeFaults()
		}
		if d.NodeName != "" {
			seen[d.NodeName]++
			d.Topology = nodeTopology(nodeByName, d.NodeName)
		} else {
			d.Topology = TopologyDomain{Kind: TopologyUnknown}
		}
		hh := holdersOf(&d, byName)
		if len(hh) > 0 {
			d.Pod, d.Shared = hh[0].FQN(), len(hh)-1
			d.Pods = make([]string, 0, len(hh))
			for _, h := range hh {
				d.Pods = append(d.Pods, h.FQN())
				held[d.NodeName+"|"+h.FQN()]++
				for _, rc := range h.ResourceClaims {
					if !slices.Contains(d.ResourceClaims, rc) {
						d.ResourceClaims = append(d.ResourceClaims, rc)
					}
				}
			}
			slices.Sort(d.ResourceClaims)
			d.Idle = IsIdle(&d.GPUDevice, hh[0], spec, now)
			d.IsZombie = d.Idle == Idle
		} else {
			d.Idle = NotIdle
		}
		var nodeLbls map[string]string
		if n, ok := nodeByName[d.NodeName]; ok {
			nodeLbls = n.Labels
		}
		d.SharingMode = detectSharingMode(&d, nodeLbls)
		out = append(out, d)
	}

	return out
}

func appendMissingDevices(
	out []Device,
	nodes []Node,
	nodeByName map[string]*Node,
	byNode map[string][]*Pod,
	seen, held map[string]int,
) []Device {
	for i := range nodes {
		n := &nodes[i]
		missing := n.GPUs - seen[n.Name]
		if missing <= 0 {
			continue
		}
		var wants []*Pod
		for _, p := range sortedPods(byNode[n.Name]) {
			for range max(p.GPUs-held[n.Name+"|"+p.FQN()], 0) {
				wants = append(wants, p)
			}
		}
		topo := nodeTopology(nodeByName, n.Name)
		for k := range missing {
			d := Device{NodeName: n.Name, AllocOnly: true, Seq: k, Idle: IdleUnknown, Topology: topo}
			d.Node = n.Name
			if k < len(wants) {
				d.Pod = wants[k].FQN()
				d.Pods = []string{d.Pod}
				d.SharingMode = SharingExclusive
				d.ResourceClaims = slices.Clone(wants[k].ResourceClaims)
			} else {
				d.Idle = NotIdle
				d.SharingMode = SharingFree
			}
			out = append(out, d)
		}
	}

	return out
}

func compareDevices(a, b *Device) int {
	if c := sortorder.NaturalCompare(a.Node, b.Node); c != 0 {
		return c
	}
	if a.AllocOnly != b.AllocOnly {
		if a.AllocOnly {
			return 1
		}

		return -1
	}
	if c := sortorder.NaturalCompare(a.Index, b.Index); c != 0 {
		return c
	}

	return cmp.Or(sortorder.NaturalCompare(a.Instance, b.Instance), cmp.Compare(a.Seq, b.Seq))
}

// holdersOf returns the pods that hold a device, as verified: the one that
// runs for the longest first.
func holdersOf(d *Device, pods map[string]*Pod) []*Pod {
	if d.NodeName == "" {
		return nil
	}
	var hh []*Pod
	for _, h := range d.Holders {
		p, ok := pods[h.Namespace+"/"+h.Pod]
		if !ok || p.Node != d.NodeName || p.finished() || p.GPUs <= 0 || slices.Contains(hh, p) {
			continue
		}
		hh = append(hh, p)
	}
	slices.SortStableFunc(hh, func(a, b *Pod) int {
		switch {
		case a.Started.IsZero() != b.Started.IsZero():
			if a.Started.IsZero() {
				return 1
			}

			return -1
		case !a.Started.Equal(b.Started):
			return a.Started.Compare(b.Started)
		}

		return strings.Compare(a.FQN(), b.FQN())
	})

	return hh
}

func sortedPods(pp []*Pod) []*Pod {
	pp = slices.Clone(pp)
	slices.SortFunc(pp, func(a, b *Pod) int { return strings.Compare(a.FQN(), b.FQN()) })

	return pp
}

// IsIdle tells if a device does nothing for a pod that holds it. It does if
// the pod has run for the whole window of the spec, and the device has not
// been used above the threshold in all that time. It is not told while the
// window is not covered, as a young pod, a single sample or no window readings
// say nothing of the past. A device no pod holds is not idle, it is free.
func IsIdle(d *client.GPUDevice, pod *Pod, spec *client.GPUSpec, now time.Time) IdleState {
	switch {
	case pod == nil:
		return NotIdle
	case spec == nil, d.Have&client.GPUWindow == 0, d.Samples < 2:
		return IdleUnknown
	case pod.Phase != "Running", pod.Started.IsZero(), pod.Started.After(now.Add(-spec.IdleWindow)):
		return IdleUnknown
	case d.MaxUtil < spec.IdleThreshold:
		return Idle
	default:
		return NotIdle
	}
}
