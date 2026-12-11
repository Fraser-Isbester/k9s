// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/k9s/internal/flow/source"
	"github.com/derailed/k9s/internal/istio"
	"github.com/derailed/k9s/internal/model"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
)

// factoryGen identifies the informers a subscription was made on.
type factoryGen struct {
	f any
	n uint64
}

// flowSubscriber is what a factory offers to be woken by changes of the objects
// it watches, see watch.Factory.
type flowSubscriber interface {
	Subscribe(gvr *client.GVR, ns string, fn func(key string)) (cancel func(), err error)
	// Generation changes when the factory drops its informers, and the
	// subscriptions with them.
	Generation() uint64
}

// flowSynced is what a factory tells of its caches.
type flowSynced interface {
	HasSynced(gvr *client.GVR, ns string) (bool, error)
}

// meshFlowCluster is a member of the mesh as the flow model reads it: its pods
// and service come from the informers of its session, its traffic from its own
// metrics source. Nothing else is read, and no secret is.
type meshFlowCluster struct {
	member istio.Member
	ref    flow.ClusterRef
	rootNS string
	cache  *istio.Cache
}

var _ model.FlowCluster = (*meshFlowCluster)(nil)

// newMeshFlowCluster returns a member of the mesh as a cluster to follow a
// service on. ref names it; its mesh ID is found out through the cache.
func newMeshFlowCluster(m *istio.Member, ref flow.ClusterRef, rootNS string, cache *istio.Cache) *meshFlowCluster {
	return &meshFlowCluster{member: *m, ref: ref, rootNS: rootNS, cache: cache}
}

// Ref implements model.FlowCluster.
func (c *meshFlowCluster) Ref() flow.ClusterRef { return c.ref }

// Ready implements model.FlowCluster.
func (c *meshFlowCluster) Ready() error {
	var what string
	switch {
	case c.member.Ready && c.member.Factory != nil:
		return nil
	case c.member.Factory == nil:
		what = "not connected"
	default:
		what = "cluster " + c.member.Health
	}
	if c.member.Why != "" {
		what += ": " + c.member.Why
	}

	return errors.New(what)
}

// Generation implements model.FlowCluster.
func (c *meshFlowCluster) Generation() any {
	g := factoryGen{f: c.member.Factory}
	if s, ok := c.member.Factory.(flowSubscriber); ok {
		g.n = s.Generation()
	}

	return g
}

// Watch implements model.FlowCluster.
func (c *meshFlowCluster) Watch(svc flow.ServiceRef, fn func()) (cancel func(), err error) {
	sub, ok := c.member.Factory.(flowSubscriber)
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
			return nil, fmt.Errorf("%s: %w", gvr.R(), err)
		}
		cancels = append(cancels, cn)
	}

	return undo, nil
}

// Membership implements model.FlowCluster. It reads the caches only, and says
// they are not synced rather than asking the cluster. Why they can't be read
// is an error, not a lack of pods.
func (c *meshFlowCluster) Membership(svc flow.ServiceRef) (pods []flow.PodInfo, ok bool, err error) {
	f := c.member.Factory
	if f == nil {
		return nil, false, errors.New("not connected")
	}
	if s, has := f.(flowSynced); has {
		for _, gvr := range []*client.GVR{client.SvcGVR, client.PodGVR} {
			synced, herr := s.HasSynced(gvr, svc.Namespace)
			if herr != nil {
				return nil, false, fmt.Errorf("%s: %w", gvr.R(), herr)
			}
			if !synced {
				return nil, false, nil
			}
		}
	}

	u, err := cachedService(f, svc)
	if err != nil {
		return nil, true, err
	}
	sel, _, _ := unstructured.NestedStringMap(u.Object, "spec", "selector")
	if len(sel) == 0 {
		return nil, true, nil
	}

	oo, err := f.List(client.PodGVR, svc.Namespace, false, labels.SelectorFromSet(sel))
	if err != nil {
		return nil, true, err
	}
	var sets map[string]flow.Workload
	owners := func() map[string]flow.Workload {
		if sets == nil {
			sets = replicaSetOwners(f, svc.Namespace)
		}
		return sets
	}
	for _, o := range oo {
		if p, isU := o.(*unstructured.Unstructured); isU && podCounts(p) {
			pods = append(pods, flow.PodInfo{Name: p.GetName(), Ready: podReady(p), Workload: podWorkload(p, owners)})
		}
	}
	slices.SortFunc(pods, func(a, b flow.PodInfo) int { return strings.Compare(a.Name, b.Name) })

	return pods, true, nil
}

// cachedService reads a service from the cache, and only from it. A Get of the
// factory asks the cluster when its cache is not synced, with nothing to stop
// it: a factory that a redial ended after it was found synced would hold the
// lane for as long as the cluster takes to answer.
func cachedService(f dao.Factory, svc flow.ServiceRef) (*unstructured.Unstructured, error) {
	oo, err := f.List(client.SvcGVR, svc.Namespace, false, labels.Everything())
	if err != nil {
		return nil, err
	}
	for _, o := range oo {
		u, ok := o.(*unstructured.Unstructured)
		if !ok {
			return nil, fmt.Errorf("unexpected service object %T", o)
		}
		if u.GetName() == svc.Name {
			return u, nil
		}
	}

	return nil, &model.FlowNoService{Service: svc}
}

// podWorkload tells what runs a pod: its controller, or for a replica set's pod
// the owner of the replica set, as owners tells it. It is blank if that is not
// known yet.
func podWorkload(p *unstructured.Unstructured, owners func() map[string]flow.Workload) flow.Workload {
	ref := metav1.GetControllerOfNoCopy(p)
	switch {
	case ref == nil:
		return flow.Workload{Kind: "Pod", Name: p.GetName()}
	case ref.Kind == "ReplicaSet":
		return owners()[ref.Name]
	default:
		return flow.Workload{Kind: ref.Kind, Name: ref.Name}
	}
}

// replicaSetOwners reads what runs the replica sets of a namespace from the
// cache, by their name, and only from it: a replica set the cache does not hold
// yet is not known, until it does.
func replicaSetOwners(f dao.Factory, ns string) map[string]flow.Workload {
	owners := make(map[string]flow.Workload)
	oo, err := f.List(client.RsGVR, ns, false, labels.Everything())
	if err != nil {
		return owners
	}
	for _, o := range oo {
		rs, ok := o.(*unstructured.Unstructured)
		if !ok {
			continue
		}
		if ref := metav1.GetControllerOfNoCopy(rs); ref != nil {
			owners[rs.GetName()] = flow.Workload{Kind: ref.Kind, Name: ref.Name}
		} else {
			owners[rs.GetName()] = flow.Workload{Kind: "ReplicaSet", Name: rs.GetName()}
		}
	}

	return owners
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

// MeshID implements model.FlowCluster. Only istiod's cluster ID is looked up,
// once per cluster at a time whoever asks, and a lookup that failed is not made
// again before its backoff passed.
func (c *meshFlowCluster) MeshID(ctx context.Context) string {
	if c.cache == nil {
		return ""
	}
	if c.Ready() != nil {
		// A member that is not ready is not asked: what is kept of it is all
		// there is to tell, and if nothing is, its ID is not known.
		id, _ := c.cache.Cached(c.member.Name)

		return id.ClusterID
	}
	id, err := c.cache.ClusterID(ctx, c.member.Name, c.member.Factory, c.rootNS)
	if err != nil {
		return ""
	}

	return id
}

// metrics is the metrics source of the cluster, or nil if it is not connected.
func (c *meshFlowCluster) metrics() *client.MetricsServer {
	if c.member.Factory == nil {
		return nil
	}
	cl := c.member.Factory.Client()
	if cl == nil {
		return nil
	}

	return client.DialMetrics(cl)
}

// Target implements model.FlowCluster.
func (c *meshFlowCluster) Target(svc flow.ServiceRef) source.Target {
	t := source.Target{Cluster: c.ref, Service: svc}
	if ms := c.metrics(); ms != nil {
		if sp := ms.Spec(); sp != nil {
			t.HasProm, t.Matchers, t.StaleAfter = true, sp.Matchers, sp.StaleWindow()
		}
	}

	return t
}

// MetricsBinding implements model.FlowCluster. A binding is set anew only when
// it changes, see bindMetrics.
func (c *meshFlowCluster) MetricsBinding() any {
	if c.member.Factory == nil {
		return (*client.MetricsSpec)(nil)
	}
	cl := c.member.Factory.Client()
	if cl == nil {
		return (*client.MetricsSpec)(nil)
	}

	return cl.Config().MetricsSpec()
}

// notConnected reads nothing, and says so.
type notConnected struct{}

func (notConnected) Sample(_ context.Context, t source.Target) flow.Sample { //nolint:gocritic // the interface passes a value.
	return flow.Sample{Cluster: t.Cluster, State: flow.LaneDown, Reason: "not connected"}
}

// Sampler implements model.FlowCluster. It reads the metrics source of this
// cluster and no other.
func (c *meshFlowCluster) Sampler(spec client.TrafficSpec) model.FlowSampler { //nolint:gocritic // the spec is a value, as the config gives it.
	ms := c.metrics()
	if ms == nil {
		return notConnected{}
	}

	return &source.Strategy{Tiers: flowTiers(ms, spec, c.gkeRef(ms))}
}

// flowTiers are the sources of the traffic of a cluster, the preferred first.
// A cluster that k9s.metrics binds to a source reads that one and no other: an
// explicit configuration overrides. Without one, Google Managed Prometheus is
// tried first, and then the source that no binding leaves, which says why.
// GMP is the source of Flow only: nothing else reads through it.
func flowTiers(ms *client.MetricsServer, spec client.TrafficSpec, ref *client.GKERef) []source.Source { //nolint:gocritic // the spec is a value, as the config gives it.
	bound := &source.Istio{Q: ms, Spec: spec, Status: ms.Status}
	if ms.Spec() != nil {
		return []source.Source{bound}
	}

	// GMP samples sparsely: a window shorter than this holds too few of them.
	spec.Window = max(spec.Normalized().Window, client.GMPMinWindow)
	q := client.NewGMPQuerier(ref)

	return []source.Source{
		&source.Istio{Q: q, Spec: spec, Status: q.Status, Own: true, Matchers: q.Matchers(), FreshFor: client.GMPFreshFor},
		bound,
	}
}

// gkeRef tells which GKE cluster this is, nil if it is not one. The name of the
// cluster in the kubeconfig is tried before the one of the context.
func (c *meshFlowCluster) gkeRef(ms *client.MetricsServer) *client.GKERef {
	var cluster string
	if cfg := ms.Connection.Config(); cfg != nil && cfg.Flags() != nil {
		cluster, _ = cfg.CurrentClusterName()
	}
	if ref, ok := client.GKEOf(cluster, c.member.Context); ok {
		return &ref
	}

	return nil
}
