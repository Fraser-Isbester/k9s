// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao

import (
	"context"
	"maps"
	"runtime"
	"slices"
	"sync"
	"weak"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/gpu/count"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	kruntime "k8s.io/apimachinery/pkg/runtime"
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
	alias *count.Index
	byPod map[string][]gpuHold
}

// gpuCache keeps what a cluster's GPUs were made of for as long as neither its
// nodes nor the answer of its metrics source change.
type gpuCache struct {
	mx sync.Mutex
	// stamp tells the nodes the totals were read from.
	stamp   uint64
	stamped bool
	// ver counts the readings of the nodes.
	ver    uint64
	totals map[string]int
	alias  *count.Index

	base    *gpuListing
	baseVer uint64
	baseGen uint64
	// baseHave is false when the source did not answer: the figures are unknown.
	baseHave bool
}

// gpuCaches holds the cache of each metrics source, which a connection owns:
// one per cluster. It lets go of a source that is gone.
var gpuCaches sync.Map

func gpuCacheOf(mx *client.MetricsServer) *gpuCache {
	k := weak.Make(mx)
	if v, ok := gpuCaches.Load(k); ok {
		return v.(*gpuCache)
	}
	v, loaded := gpuCaches.LoadOrStore(k, new(gpuCache))
	if !loaded {
		runtime.AddCleanup(mx, func(k weak.Pointer[client.MetricsServer]) { gpuCaches.Delete(k) }, k)
	}

	return v.(*gpuCache)
}

// loadGPU reads the GPUs of the cluster of a factory, or returns nil if it has
// none. The devices come from the metrics source if it reports GPUs. With
// pods, the GPUs the pods of the nodes ask for are counted.
//
// The nodes are read from the cache, without waiting for it to sync: until it
// has, the cluster has no GPUs to show.
func loadGPU(ctx context.Context, f Factory, pods bool) *gpuListing {
	if f == nil || f.Client() == nil {
		return nil
	}
	oo, err := f.List(client.NodeGVR, client.BlankNamespace, false, labels.Everything())
	if err != nil {
		return nil
	}

	mx := client.DialMetrics(f.Client())
	c := gpuCacheOf(mx)
	ver, totals, alias := c.read(oo)
	if len(totals) == 0 {
		return nil
	}

	var (
		devs []client.GPUDevice
		gen  uint64
		have bool
	)
	if _, ok := mx.GPUSpec(); ok {
		// A source that does not answer leaves the figures unknown.
		if d, n, e := mx.GPUSnapshot(ctx); e == nil {
			devs, gen, have = d, n, true
		}
	}
	g := c.listing(ver, totals, alias, devs, gen, have)
	if pods {
		g = g.withRequests(f)
	}

	return g
}

// read returns the GPU nodes of the listing of the nodes, and which reading of
// the nodes they come from.
func (c *gpuCache) read(oo []kruntime.Object) (ver uint64, totals map[string]int, alias *count.Index) {
	stamp, ok := nodesStamp(oo)

	c.mx.Lock()
	defer c.mx.Unlock()
	if !ok || !c.stamped || stamp != c.stamp {
		c.totals = make(map[string]int)
		res := count.ResourceNames(config.KnownGPUVendors)
		for _, o := range oo {
			if u, isU := o.(*unstructured.Unstructured); isU {
				if n := count.Allocatable(u.Object, res); n > 0 {
					c.totals[u.GetName()] = n
				}
			}
		}
		c.alias = count.NewIndex(slices.Collect(maps.Keys(c.totals)))
		c.stamp, c.stamped = stamp, ok
		c.ver++
	}

	return c.ver, c.totals, c.alias
}

// listing returns what is made of the nodes and the devices of a generation.
// It is shared, and not to be changed.
func (c *gpuCache) listing(ver uint64, totals map[string]int, alias *count.Index, devs []client.GPUDevice, gen uint64, have bool) *gpuListing {
	c.mx.Lock()
	defer c.mx.Unlock()
	if c.base != nil && c.baseVer == ver && c.baseGen == gen && c.baseHave == have {
		return c.base
	}

	g := &gpuListing{nodes: make(map[string]*client.NodeGPU, len(totals)), alias: alias}
	for n, t := range totals {
		g.nodes[n] = &client.NodeGPU{Total: t}
	}
	if have {
		g.addDevices(devs)
	}
	c.base, c.baseVer, c.baseGen, c.baseHave = g, ver, gen, have

	return g
}

// nodesStamp tells the nodes of a listing from the same nodes changed, by what
// the API server says of their versions. It is false for nodes that say none.
func nodesStamp(oo []kruntime.Object) (uint64, bool) {
	var sum uint64
	for _, o := range oo {
		u, ok := o.(*unstructured.Unstructured)
		if !ok {
			continue
		}
		rv := u.GetResourceVersion()
		if rv == "" {
			return 0, false
		}
		// A sum, as the listing has no order.
		sum += fnv(fnv(offset64, u.GetName()), rv)
	}

	return sum, true
}

const (
	offset64 = 14695981039346656037
	prime64  = 1099511628211
)

// fnv adds a string, and a separator, to an FNV-1a hash.
func fnv(h uint64, s string) uint64 {
	for i := range len(s) {
		h = (h ^ uint64(s[i])) * prime64
	}

	return (h ^ 0xff) * prime64
}

// withRequests returns the listing with the GPUs the pods ask for counted on
// its nodes.
func (g *gpuListing) withRequests(f Factory) *gpuListing {
	r := &gpuListing{nodes: make(map[string]*client.NodeGPU, len(g.nodes)), alias: g.alias, byPod: g.byPod}
	for n, v := range g.nodes {
		c := *v
		r.nodes[n] = &c
	}
	r.countRequests(f)

	return r
}

func (g *gpuListing) addDevices(devs []client.GPUDevice) {
	g.byPod = make(map[string][]gpuHold)
	for i := range devs {
		d := &devs[i]
		node := g.alias.Match(d.Node)
		if node == "" {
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
	res := count.ResourceNames(config.KnownGPUVendors)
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
		n.Alloc += count.Requested(u.Object, res)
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
