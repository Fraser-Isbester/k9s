// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao

import (
	"context"
	"slices"
	"strconv"
	"strings"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
)

// gpuHold is a device a pod holds, as the exporter says.
type gpuHold struct {
	dev  *client.GPUDevice
	node string
}

// gpuListing is what the GPU columns of the pods or the nodes of a cluster are
// made of. A cluster whose nodes can't allocate GPUs has none: it costs a look
// at its nodes, and nothing else.
type gpuListing struct {
	nodes map[string]*client.NodeGPU
	// alias maps the name an exporter gives a node to the node.
	alias map[string]string
	byPod map[string][]gpuHold
}

// loadGPU reads the GPUs of the cluster of a factory, or returns nil if it has
// none. The devices come from the metrics source if it reports GPUs. With
// pods, the GPUs the pods of the nodes ask for are counted.
func loadGPU(ctx context.Context, f Factory, pods bool) *gpuListing {
	if f == nil || f.Client() == nil {
		return nil
	}
	oo, err := f.List(client.NodeGVR, client.BlankNamespace, true, labels.Everything())
	if err != nil {
		return nil
	}

	g := &gpuListing{nodes: make(map[string]*client.NodeGPU)}
	for _, o := range oo {
		if u, ok := o.(*unstructured.Unstructured); ok {
			if n := gpuAllocatable(u); n > 0 {
				g.nodes[u.GetName()] = &client.NodeGPU{Total: n}
			}
		}
	}
	if len(g.nodes) == 0 {
		return nil
	}
	g.alias = nodeAliases(g.nodes)

	if mx := client.DialMetrics(f.Client()); mx != nil {
		if _, ok := mx.GPUSpec(); ok {
			// A source that does not answer leaves the figures unknown.
			if devs, e := mx.GPUDevices(ctx); e == nil {
				g.addDevices(devs)
			}
		}
	}
	if pods {
		g.countRequests(f)
	}

	return g
}

// nodeAliases maps the names an exporter may give the nodes to them: the node
// itself, or the part of its fully qualified name before a dot.
func nodeAliases(nodes map[string]*client.NodeGPU) map[string]string {
	names := make([]string, 0, len(nodes))
	for n := range nodes {
		names = append(names, n)
	}
	slices.Sort(names)

	alias := make(map[string]string, len(names))
	for _, n := range names {
		alias[n] = n
	}
	for _, n := range names {
		for i := range len(n) {
			if n[i] != '.' {
				continue
			}
			if _, ok := alias[n[:i]]; !ok {
				alias[n[:i]] = n
			}
		}
	}

	return alias
}

func (g *gpuListing) addDevices(devs []client.GPUDevice) {
	g.byPod = make(map[string][]gpuHold)
	for i := range devs {
		d := &devs[i]
		node, ok := g.alias[d.Node]
		if !ok {
			continue
		}
		n := g.nodes[node]
		if d.Have&client.GPUUtil != 0 {
			n.Measured++
			n.UtilSum += d.Util
		}
		if both := client.GPUMemUsed | client.GPUMemTotal; d.Have&both == both {
			n.MemKnown = true
			n.MemUsed += d.MemUsed
			n.MemTotal += d.MemTotal
		}

		var seen []string
		for _, h := range d.Holders {
			fqn := FQN(h.Namespace, h.Pod)
			if slices.Contains(seen, fqn) {
				continue
			}
			seen = append(seen, fqn)
			g.byPod[fqn] = append(g.byPod[fqn], gpuHold{dev: d, node: node})
		}
	}
}

// countRequests counts the GPUs the pods that run on the nodes ask for.
func (g *gpuListing) countRequests(f Factory) {
	oo, err := f.List(client.PodGVR, client.BlankNamespace, false, labels.Everything())
	if err != nil {
		return
	}
	for _, o := range oo {
		u, ok := o.(*unstructured.Unstructured)
		if !ok {
			continue
		}
		node, _, _ := unstructured.NestedString(u.Object, "spec", "nodeName")
		n, ok := g.nodes[node]
		if !ok {
			continue
		}
		if phase, _, _ := unstructured.NestedString(u.Object, "status", "phase"); phase == "Succeeded" || phase == "Failed" {
			continue
		}
		n.Alloc += gpuRequest(u)
	}
}

// forPod returns what the exporter says of the GPUs a pod holds on its node,
// nil if it says nothing.
func (g *gpuListing) forPod(fqn string, u *unstructured.Unstructured) *client.PodGPU {
	hh := g.byPod[fqn]
	if len(hh) == 0 {
		return nil
	}
	node, _, _ := unstructured.NestedString(u.Object, "spec", "nodeName")

	var p *client.PodGPU
	for _, h := range hh {
		if h.node != node {
			continue
		}
		if p == nil {
			p = new(client.PodGPU)
		}
		p.Devices++
		if h.dev.Have&client.GPUUtil != 0 {
			p.Measured++
			p.UtilSum += h.dev.Util
		}
		if h.dev.Have&client.GPUMemUsed != 0 {
			p.MemKnown = true
			p.MemUsed += h.dev.MemUsed
		}
	}

	return p
}

// forNode returns what is known of the GPUs of a node, nil if it has none.
func (g *gpuListing) forNode(name string) *client.NodeGPU {
	return g.nodes[name]
}

// gpuAllocatable returns the number of GPUs a node can allocate.
func gpuAllocatable(u *unstructured.Unstructured) int {
	v, _, _ := unstructured.NestedFieldNoCopy(u.Object, "status", "allocatable")
	alloc, ok := v.(map[string]any)
	if !ok {
		return 0
	}

	var n int
	for _, res := range config.KnownGPUVendors {
		n += wholeNumber(alloc[res])
	}

	return n
}

// gpuRequest returns the number of GPUs a pod asks for: those of its
// containers, or those of its largest init container if they ask for more.
func gpuRequest(u *unstructured.Unstructured) int {
	var n, init int
	cc, _, _ := unstructured.NestedFieldNoCopy(u.Object, "spec", "containers")
	list, _ := cc.([]any)
	for _, c := range list {
		n += containerGPUs(c)
	}
	cc, _, _ = unstructured.NestedFieldNoCopy(u.Object, "spec", "initContainers")
	list, _ = cc.([]any)
	for _, c := range list {
		init = max(init, containerGPUs(c))
	}

	return max(n, init)
}

func containerGPUs(c any) int {
	m, ok := c.(map[string]any)
	if !ok {
		return 0
	}
	res, _ := m["resources"].(map[string]any)
	reqs, _ := res["requests"].(map[string]any)
	lims, _ := res["limits"].(map[string]any)

	var n int
	for _, name := range config.KnownGPUVendors {
		// A limit stands for the request that is not given.
		if q, ok := reqs[name]; ok {
			n += wholeNumber(q)
		} else {
			n += wholeNumber(lims[name])
		}
	}

	return n
}

// wholeNumber reads a quantity that counts things.
func wholeNumber(v any) int {
	switch x := v.(type) {
	case string:
		n, err := strconv.Atoi(strings.TrimSpace(x))
		if err != nil {
			return 0
		}

		return n
	case int64:
		return int(x)
	case float64:
		return int(x)
	case int:
		return x
	}

	return 0
}
