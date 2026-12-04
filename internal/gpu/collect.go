// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package gpu

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/dao"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
)

// Inventory is what is known of the GPUs of a cluster.
type Inventory struct {
	// Name identifies the cluster: it is the name of its session.
	Name string
	// Display is what to call the cluster.
	Display string
	// HasSource is true if the cluster has a GPU metrics source.
	HasSource bool
	// SourceErr is why the source could not be read, if it could not.
	SourceErr error
	// Err is why the cluster could not be read at all.
	Err     error
	Devices []Device
	// Alloc is the number of GPUs the scheduled pods ask for, Total the number
	// the nodes can allocate.
	Alloc, Total int
	Limits       Limits
}

// Failed is true if what the inventory holds is not all there is.
func (i *Inventory) Failed() bool {
	return i.Err != nil || i.SourceErr != nil
}

// Collect lists the GPUs of a cluster, within the timeout of the env. A cluster
// that is not ready or too slow gets an inventory that holds the reason.
func (e *Env) Collect(ctx context.Context, m *Member) Inventory {
	inv := Inventory{Name: m.Name, Display: orStr(m.Display, m.Name), Limits: DefaultLimits()}
	if !m.Ready || m.Factory == nil {
		inv.Err = fmt.Errorf("cluster %q is %s", m.Name, orStr(m.Health, "not connected"))
		return inv
	}

	cctx, cancel := context.WithTimeout(ctx, e.timeout())
	defer cancel()

	done := make(chan Inventory, 1)
	mine := inv // collect may still be writing after a timeout returns inv
	go func() { done <- e.collect(cctx, m, &mine) }()
	select {
	case r := <-done:
		return r
	case <-cctx.Done():
		inv.Err = fmt.Errorf("cluster %q did not answer in %s", m.Name, e.timeout())
		return inv
	}
}

// Load adds up the GPUs of a cluster for the header. A cluster whose nodes
// can't allocate GPUs is asked for its nodes and nothing else: it adds up to
// nothing. A source that fails leaves the sums of what the nodes and the pods
// say.
func (e *Env) Load(ctx context.Context, m *Member) (Summary, error) {
	if !m.Ready || m.Factory == nil {
		return Summary{}, fmt.Errorf("cluster %q is %s", m.Name, orStr(m.Health, "not connected"))
	}
	nodes, err := listNodes(m.Factory)
	if err != nil || len(nodes) == 0 {
		return Summary{}, err
	}
	inv := e.Collect(ctx, m)
	if inv.Err != nil {
		return Summary{}, inv.Err
	}

	return Summarize(inv), nil
}

func orStr(a, b string) string {
	if a != "" {
		return a
	}

	return b
}

func (e *Env) collect(ctx context.Context, m *Member, inv *Inventory) Inventory {
	var (
		mx       = client.DialMetrics(m.Factory.Client())
		spec, ok = mx.GPUSpec()
		devs     []client.GPUDevice
		devErr   error
		done     = make(chan struct{})
	)
	inv.HasSource = ok
	if ok {
		inv.Limits = limitsOf(&spec)
		go func() {
			defer close(done)
			devs, devErr = mx.GPUDevices(ctx)
		}()
	} else {
		close(done)
	}

	nodes, err := listNodes(m.Factory)
	if err != nil {
		<-done
		inv.Err = err
		return *inv
	}
	<-done
	if devErr != nil {
		inv.SourceErr = devErr
	}
	for i := range nodes {
		inv.Total += nodes[i].GPUs
	}

	var pods []Pod
	if len(nodes) > 0 || len(devs) > 0 {
		hot := sets.New[string]()
		for i := range nodes {
			hot.Insert(nodes[i].Name)
		}
		for i := range devs {
			hot.Insert(devs[i].Node)
		}
		if pods, err = listPods(m.Factory, hot); err != nil {
			inv.Err = err
			return *inv
		}
	}
	for i := range pods {
		if !pods[i].finished() {
			inv.Alloc += pods[i].GPUs
		}
	}

	var sp *client.GPUSpec
	if ok {
		sp = &spec
	}
	inv.Devices = Join(devs, nodes, pods, sp, e.now())

	return *inv
}

func limitsOf(s *client.GPUSpec) Limits {
	l := DefaultLimits()
	if s.TempWarn > 0 {
		l.TempWarn = s.TempWarn
	}
	if s.TempCritical > 0 {
		l.TempCrit = s.TempCritical
	}

	return l
}

// resources are the names of the resources that ask for GPUs.
func resources() sets.Set[string] {
	ss := sets.New[string]()
	for _, v := range config.KnownGPUVendors {
		ss.Insert(v)
	}

	return ss
}

// listAll lists a resource of a cluster as its informer holds it. Its answer is
// not told to be complete while the informer is still loading.
func listAll(f dao.Factory, gvr *client.GVR, ns string) ([]runtime.Object, error) {
	oo, err := f.List(gvr, ns, true, labels.Everything())
	if err != nil {
		return nil, err
	}
	inf, err := f.ForResource(ns, gvr)
	if err != nil {
		return nil, err
	}
	if !inf.Informer().HasSynced() {
		return nil, fmt.Errorf("%s are still loading", gvr.R())
	}

	return oo, nil
}

// listNodes returns the nodes that can allocate GPUs.
func listNodes(f dao.Factory) ([]Node, error) {
	oo, err := listAll(f, client.NodeGVR, client.BlankNamespace)
	if err != nil {
		return nil, err
	}

	var (
		res   = resources()
		nodes []Node
	)
	for _, o := range oo {
		u, ok := o.(*unstructured.Unstructured)
		if !ok {
			continue
		}
		var n int
		alloc, _, _ := unstructured.NestedMap(u.Object, "status", "allocatable")
		for k, v := range alloc {
			if res.Has(k) {
				n += quantityOf(v)
			}
		}
		if n > 0 {
			nodes = append(nodes, Node{Name: u.GetName(), GPUs: n})
		}
	}

	return nodes, nil
}

// listPods returns the pods that run on the given nodes.
func listPods(f dao.Factory, nodes sets.Set[string]) ([]Pod, error) {
	oo, err := listAll(f, client.PodGVR, client.BlankNamespace)
	if err != nil {
		return nil, err
	}

	res := resources()
	pods := make([]Pod, 0, 64)
	for _, o := range oo {
		u, ok := o.(*unstructured.Unstructured)
		if !ok {
			continue
		}
		// Most pods run elsewhere: they are not worth converting.
		node, _, _ := unstructured.NestedString(u.Object, "spec", "nodeName")
		if !nodes.Has(node) {
			continue
		}
		var po v1.Pod
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &po); err != nil {
			return nil, err
		}
		p := Pod{Namespace: po.Namespace, Name: po.Name, Node: node, Phase: string(po.Status.Phase), GPUs: podGPUs(&po, res)}
		if po.Status.StartTime != nil {
			p.Started = po.Status.StartTime.Time
		}
		pods = append(pods, p)
	}
	slices.SortFunc(pods, func(a, b Pod) int {
		return strings.Compare(a.FQN(), b.FQN())
	})

	return pods, nil
}

// podGPUs returns the number of GPUs a pod asks for: those of its containers,
// or those of its largest init container if they ask for more.
func podGPUs(po *v1.Pod, res sets.Set[string]) int {
	ask := func(c *v1.Container) int {
		var n int
		for name := range res {
			q, ok := c.Resources.Requests[v1.ResourceName(name)]
			if l, has := c.Resources.Limits[v1.ResourceName(name)]; !ok && has {
				q = l
			}
			n += int(q.Value())
		}

		return n
	}

	var n, init int
	for i := range po.Spec.Containers {
		n += ask(&po.Spec.Containers[i])
	}
	for i := range po.Spec.InitContainers {
		init = max(init, ask(&po.Spec.InitContainers[i]))
	}

	return max(n, init)
}

// quantityOf reads the whole number a node reports for a resource.
func quantityOf(v any) int {
	s, ok := v.(string)
	if !ok {
		return 0
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return 0
	}

	return n
}
