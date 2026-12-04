// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package gpu

import (
	"cmp"
	"slices"
	"strings"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/render"
	"github.com/fvbommel/sortorder"
)

// Node is a node of a cluster that has GPUs.
type Node struct {
	Name string
	// GPUs is the number of GPUs the node can allocate.
	GPUs int
}

// Pod is a pod of a cluster that has a node.
type Pod struct {
	Namespace, Name string
	Node            string
	Phase           string
	Started         time.Time
	// GPUs is the number of GPUs the pod asks for.
	GPUs int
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
	// Pod is the pod that holds the device, as ns/name, blank if none.
	Pod string
	// Shared is the number of other pods that hold the device.
	Shared int
	Idle   IdleState
	// AllocOnly is true for a device made up from the capacity of its node.
	AllocOnly bool
	// Seq tells apart the made up devices of a node.
	Seq int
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

	out := make([]Device, 0, len(devs))
	seen := make(map[string]int, len(nodes))
	held := make(map[string]int)
	for i := range devs {
		d := Device{GPUDevice: devs[i], NodeName: matchNode(devs[i].Node, nodes)}
		if d.NodeName != "" {
			seen[d.NodeName]++
		}
		hh := holdersOf(&d, byName)
		if len(hh) > 0 {
			d.Pod, d.Shared = hh[0].FQN(), len(hh)-1
			for _, h := range hh {
				held[d.NodeName+"|"+h.FQN()]++
			}
			d.Idle = IsIdle(&d.GPUDevice, hh[0], spec, now)
		} else {
			d.Idle = NotIdle
		}
		out = append(out, d)
	}

	for i := range nodes {
		n := &nodes[i]
		missing := n.GPUs - seen[n.Name]
		if missing <= 0 {
			continue
		}
		var wants []string
		for _, p := range sortedPods(byNode[n.Name]) {
			for range max(p.GPUs-held[n.Name+"|"+p.FQN()], 0) {
				wants = append(wants, p.FQN())
			}
		}
		for k := range missing {
			d := Device{NodeName: n.Name, AllocOnly: true, Seq: k, Idle: IdleUnknown}
			d.Node = n.Name
			if k < len(wants) {
				d.Pod = wants[k]
			} else {
				d.Idle = NotIdle
			}
			out = append(out, d)
		}
	}

	slices.SortStableFunc(out, func(a, b Device) int {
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
	})

	return out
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

// matchNode returns the node an exporter's name for it stands for: the node
// itself, or the one whose fully qualified name starts with the short one.
func matchNode(name string, nodes []Node) string {
	if name == "" {
		return ""
	}
	var short string
	for i := range nodes {
		switch n := nodes[i].Name; {
		case n == name:
			return n
		case strings.HasPrefix(n, name+".") && short == "":
			short = n
		}
	}

	return short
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
