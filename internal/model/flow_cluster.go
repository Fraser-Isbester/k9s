// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/k9s/internal/flow/source"
	"github.com/derailed/k9s/internal/istio"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
)

// factoryGen identifies the informers a subscription was made on.
type factoryGen struct {
	f any
	n uint64
}

// synced is what a factory tells of its caches.
type synced interface {
	HasSynced(gvr *client.GVR, ns string) (bool, error)
}

// MeshCluster is a member of the mesh read as a FlowCluster: its pods and
// service come from the informers of its session, its traffic from its own
// metrics source. Nothing else is read, and no secret is.
type MeshCluster struct {
	member istio.Member
	ref    flow.ClusterRef
	rootNS string
	cache  *istio.Cache
}

// NewMeshCluster returns a member of the mesh as a cluster to follow a service
// on. ref names it; its mesh ID is found out through the cache.
func NewMeshCluster(m *istio.Member, ref flow.ClusterRef, rootNS string, cache *istio.Cache) *MeshCluster {
	return &MeshCluster{member: *m, ref: ref, rootNS: rootNS, cache: cache}
}

// Ref implements FlowCluster.
func (c *MeshCluster) Ref() flow.ClusterRef { return c.ref }

// Ready implements FlowCluster.
func (c *MeshCluster) Ready() error {
	switch {
	case c.member.Factory == nil:
		return errors.New("not connected")
	case !c.member.Ready:
		return fmt.Errorf("cluster %s", c.member.Health)
	}

	return nil
}

// Generation implements FlowCluster.
func (c *MeshCluster) Generation() any {
	g := factoryGen{f: c.member.Factory}
	if s, ok := c.member.Factory.(subscriber); ok {
		g.n = s.Generation()
	}

	return g
}

// Watch implements FlowCluster.
func (c *MeshCluster) Watch(svc flow.ServiceRef, fn func()) (cancel func(), err error) {
	sub, ok := c.member.Factory.(subscriber)
	if !ok {
		return nil, errors.New("the cluster does not tell of changes")
	}
	var cancels []func()
	undo := func() {
		for _, c := range cancels {
			c()
		}
	}
	for _, gvr := range []*client.GVR{client.PodGVR, client.SvcGVR} {
		cn, err := sub.Subscribe(gvr, svc.Namespace, func(string) { fn() })
		if err != nil {
			undo()
			return nil, err
		}
		cancels = append(cancels, cn)
	}

	return undo, nil
}

// Membership implements FlowCluster. It reads the caches only, and says they
// are not synced rather than asking the cluster.
func (c *MeshCluster) Membership(svc flow.ServiceRef) (pods []flow.PodInfo, ok bool, err error) {
	f := c.member.Factory
	if f == nil {
		return nil, false, errors.New("not connected")
	}
	if s, has := f.(synced); has {
		for _, gvr := range []*client.GVR{client.SvcGVR, client.PodGVR} {
			if has, herr := s.HasSynced(gvr, svc.Namespace); herr != nil || !has {
				return nil, false, nil
			}
		}
	}

	o, err := f.Get(client.SvcGVR, client.FQN(svc.Namespace, svc.Name), false, nil)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, true, fmt.Errorf("no service %s/%s on this cluster", svc.Namespace, svc.Name)
		}

		return nil, true, err
	}
	u, isU := o.(*unstructured.Unstructured)
	if !isU {
		return nil, true, fmt.Errorf("unexpected service object %T", o)
	}
	sel, _, _ := unstructured.NestedStringMap(u.Object, "spec", "selector")
	if len(sel) == 0 {
		return nil, true, nil
	}

	oo, err := f.List(client.PodGVR, svc.Namespace, false, labels.SelectorFromSet(sel))
	if err != nil {
		return nil, true, err
	}
	for _, o := range oo {
		if p, isU := o.(*unstructured.Unstructured); isU && podCounts(p) {
			pods = append(pods, flow.PodInfo{Name: p.GetName(), Ready: podReady(p)})
		}
	}
	slices.SortFunc(pods, func(a, b flow.PodInfo) int {
		switch {
		case a.Name < b.Name:
			return -1
		case a.Name > b.Name:
			return 1
		}

		return 0
	})

	return pods, true, nil
}

// podCounts is false for the pods that are done: they take no traffic.
func podCounts(p *unstructured.Unstructured) bool {
	phase, _, _ := unstructured.NestedString(p.Object, "status", "phase")

	return phase != "Succeeded" && phase != "Failed"
}

func podReady(p *unstructured.Unstructured) bool {
	cc, _, _ := unstructured.NestedSlice(p.Object, "status", "conditions")
	for _, c := range cc {
		m, ok := c.(map[string]any)
		if ok && m["type"] == "Ready" {
			return m["status"] == "True"
		}
	}

	return false
}

// MeshID implements FlowCluster.
func (c *MeshCluster) MeshID(ctx context.Context) string {
	if c.cache == nil || c.member.Factory == nil {
		return ""
	}
	id, err := c.cache.Identify(ctx, c.member.Name, c.member.Factory, c.rootNS)
	if err != nil {
		return ""
	}

	return id.ClusterID
}

func (c *MeshCluster) metrics() *client.MetricsServer {
	return client.DialMetrics(c.member.Factory.Client())
}

// Target implements FlowCluster.
func (c *MeshCluster) Target(svc flow.ServiceRef) source.Target {
	t := source.Target{Cluster: c.ref, Service: svc}
	if sp := c.metrics().Spec(); sp != nil {
		t.HasProm, t.Matchers = true, sp.Matchers
	}

	return t
}

// Sampler implements FlowCluster. It reads the metrics source of this cluster
// and no other.
func (c *MeshCluster) Sampler(spec client.TrafficSpec) FlowSampler { //nolint:gocritic // the spec is a value, as the config gives it.
	ms := c.metrics()

	return &source.Strategy{Tiers: []source.Source{&source.Istio{Q: ms, Spec: spec, Status: ms.Status}}}
}
