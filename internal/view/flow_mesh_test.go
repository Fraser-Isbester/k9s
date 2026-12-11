// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/k9s/internal/flow/source"
	"github.com/derailed/k9s/internal/istio"
	"github.com/derailed/k9s/internal/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
)

var reviews = flow.ServiceRef{Namespace: "bookinfo", Name: "reviews"}

func meshSvc(selector map[string]any) *unstructured.Unstructured {
	s := fakecluster.NewObject("v1", "Service", "bookinfo", "reviews")
	s.Object["spec"] = map[string]any{"selector": selector}

	return s
}

func meshPod(name string, ready bool, phase string) *unstructured.Unstructured {
	p := fakecluster.Pod("bookinfo", name)
	p.SetLabels(map[string]string{"app": "reviews"})
	st := "False"
	if ready {
		st = "True"
	}
	p.Object["status"] = map[string]any{
		"phase":      phase,
		"conditions": []any{map[string]any{"type": "Ready", "status": st}},
	}

	return p
}

// alphaFlowCluster is alpha of the fleet, as the flow model reads it.
func alphaFlowCluster(t *testing.T) (*fakecluster.Cluster, *meshFlowCluster) {
	t.Helper()

	e := meshApp(t)
	for _, m := range e.app.meshMembers() {
		if m.Name == "alpha" {
			return e.clusters["alpha"], newMeshFlowCluster(&m, flow.ClusterRef{Name: "alpha"}, istio.DefaultRootNS, &istio.Cache{})
		}
	}
	require.FailNow(t, "no alpha")

	return nil, nil
}

func TestMeshFlowClusterMembership(t *testing.T) {
	c, mc := alphaFlowCluster(t)
	c.Add(meshSvc(map[string]any{"app": "reviews"}),
		meshPod("reviews-b", false, "Running"), meshPod("reviews-a", true, "Running"),
		meshPod("reviews-done", false, "Succeeded"),
		fakecluster.Pod("bookinfo", "ratings-x"))

	var (
		pods   []flow.PodInfo
		synced bool
		err    error
	)
	require.Eventually(t, func() bool {
		pods, synced, err = mc.Membership(reviews)
		return err == nil && synced && len(pods) == 2
	}, 5*time.Second, 10*time.Millisecond)

	assert.Equal(t, []flow.PodInfo{
		{Name: "reviews-a", Ready: true, Workload: flow.Workload{Kind: "Pod", Name: "reviews-a"}},
		{Name: "reviews-b", Workload: flow.Workload{Kind: "Pod", Name: "reviews-b"}},
	}, pods, "pods of the service, by name, without the ones that are done or are another service's")
}

// owned has o owned by a controller.
func owned(o *unstructured.Unstructured, kind, name string) *unstructured.Unstructured {
	ctl := true
	o.SetOwnerReferences([]metav1.OwnerReference{{APIVersion: "apps/v1", Kind: kind, Name: name, Controller: &ctl}})

	return o
}

// The workload of a pod is its real owner, as the caches tell it: a deployment
// through its replica set, a stateful set, or none. A replica set the cache does
// not hold leaves it unknown, not guessed from the pod's name.
func TestMeshFlowClusterTellsTheWorkloadOfAPod(t *testing.T) {
	c, mc := alphaFlowCluster(t)
	c.Add(meshSvc(map[string]any{"app": "reviews"}),
		owned(fakecluster.NewObject("apps/v1", "ReplicaSet", "bookinfo", "reviews-v1-6f8d9c7b54"), "Deployment", "reviews-v1"),
		owned(meshPod("reviews-v1-6f8d9c7b54-a1", true, "Running"), "ReplicaSet", "reviews-v1-6f8d9c7b54"),
		owned(meshPod("reviews-db-0", true, "Running"), "StatefulSet", "reviews-db"),
		owned(meshPod("reviews-gone-x1", true, "Running"), "ReplicaSet", "reviews-gone"),
		meshPod("reviews", true, "Running"))

	want := map[string]flow.Workload{
		"reviews-v1-6f8d9c7b54-a1": {Kind: "Deployment", Name: "reviews-v1"},
		"reviews-db-0":             {Kind: "StatefulSet", Name: "reviews-db"},
		"reviews-gone-x1":          {},
		"reviews":                  {Kind: "Pod", Name: "reviews"},
	}
	got := map[string]flow.Workload{}
	require.Eventually(t, func() bool {
		pods, synced, err := mc.Membership(reviews)
		if err != nil || !synced {
			return false
		}
		clear(got)
		for _, p := range pods {
			got[p.Name] = p.Workload
		}
		return assert.ObjectsAreEqual(want, got)
	}, 5*time.Second, 10*time.Millisecond, "%v", got)
}

func TestMeshFlowClusterWithoutTheService(t *testing.T) {
	_, mc := alphaFlowCluster(t)

	require.Eventually(t, func() bool {
		_, synced, err := mc.Membership(reviews)
		return synced && err != nil
	}, 5*time.Second, 10*time.Millisecond)

	_, _, err := mc.Membership(reviews)
	var none *model.FlowNoService
	require.ErrorAs(t, err, &none)
	assert.EqualError(t, err, "no service bookinfo/reviews on this cluster")
}

func TestMeshFlowClusterWatchTellsOfPodChanges(t *testing.T) {
	c, mc := alphaFlowCluster(t)
	c.Add(meshSvc(map[string]any{"app": "reviews"}))
	require.Eventually(t, func() bool { _, synced, err := mc.Membership(reviews); return synced && err == nil }, 5*time.Second, 10*time.Millisecond)

	told := make(chan struct{}, 16)
	cancel, err := mc.Watch(reviews, func() { told <- struct{}{} })
	require.NoError(t, err)

	c.Add(meshPod("reviews-a", true, "Running"))
	select {
	case <-told:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "no event for a new pod")
	}

	cancel()
}

// forbidden is a factory whose caches can't be read.
type forbidden struct{ dao.Factory }

func (forbidden) HasSynced(gvr *client.GVR, _ string) (bool, error) {
	return false, errors.New("is forbidden: User \"x\" cannot list resource \"" + gvr.R() + "\"")
}

// Why the caches can't be read is the error, not a cluster that is syncing.
func TestMeshFlowClusterTellsWhyItCannotBeRead(t *testing.T) {
	_, mc := alphaFlowCluster(t)
	mc.member.Factory = forbidden{mc.member.Factory}

	pods, synced, err := mc.Membership(reviews)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "forbidden")
	assert.False(t, synced)
	assert.Empty(t, pods)
}

func TestMeshFlowClusterNotReady(t *testing.T) {
	m := istio.Member{Name: "alpha", Health: "failed"}
	mc := newMeshFlowCluster(&m, flow.ClusterRef{Name: "alpha"}, "", nil)

	require.EqualError(t, mc.Ready(), "not connected")
	assert.Empty(t, mc.MeshID(context.Background()))
}

// Why a cluster is not there is told with it, when it is known.
func TestMeshFlowClusterNotReadySaysWhy(t *testing.T) {
	m := istio.Member{Name: "alpha", Health: "failed", Why: "x509: certificate has expired"}
	mc := newMeshFlowCluster(&m, flow.ClusterRef{Name: "alpha"}, "", nil)
	require.EqualError(t, mc.Ready(), "not connected: x509: certificate has expired")

	_, mc = alphaFlowCluster(t)
	mc.member.Ready, mc.member.Health, mc.member.Why = false, "failed", "dial tcp: i/o timeout"
	require.EqualError(t, mc.Ready(), "cluster failed: dial tcp: i/o timeout")
}

// cacheOnly is a factory that must not be asked for one object: a Get asks the
// cluster when its cache is not synced.
type cacheOnly struct {
	dao.Factory
	t *testing.T
}

func (c cacheOnly) Get(*client.GVR, string, bool, labels.Selector) (runtime.Object, error) {
	c.t.Error("the cluster may be asked")

	return nil, errors.New("asked")
}

func TestMeshFlowClusterMembershipReadsTheCachesOnly(t *testing.T) {
	c, mc := alphaFlowCluster(t)
	c.Add(meshSvc(map[string]any{"app": "reviews"}), meshPod("reviews-a", true, "Running"))
	mc.member.Factory = cacheOnly{Factory: mc.member.Factory, t: t}

	require.Eventually(t, func() bool {
		pods, synced, err := mc.Membership(reviews)
		return err == nil && synced && len(pods) == 1
	}, 5*time.Second, 10*time.Millisecond)

	_, _, err := mc.Membership(flow.ServiceRef{Namespace: reviews.Namespace, Name: "nope"})
	var none *model.FlowNoService
	require.ErrorAs(t, err, &none)
}

// A cluster that went away between the check and the read does not panic: it
// has nothing to read, and says so.
func TestMeshFlowClusterWithoutAFactoryReadsNothing(t *testing.T) {
	m := istio.Member{Name: "alpha", Ready: true}
	mc := newMeshFlowCluster(&m, flow.ClusterRef{Name: "alpha"}, "", nil)

	assert.NotPanics(t, func() {
		assert.False(t, mc.Target(reviews).HasProm)
		s := mc.Sampler(client.TrafficSpec{}).Sample(context.Background(), mc.Target(reviews))
		assert.Equal(t, flow.LaneDown, s.State)
		assert.Equal(t, "not connected", s.Reason)
		_, _, err := mc.Membership(reviews)
		require.Error(t, err)
		_ = mc.Generation()
	})
}

// A lane keeps its sampler for as long as the binding of its cluster's metrics
// holds: removing it, or binding another source, is a new binding, while
// binding the same source again is not.
func TestMeshFlowClusterMetricsBindingFollowsTheConfig(t *testing.T) {
	_, mc := alphaFlowCluster(t)
	conn := mc.member.Factory.Client()
	prom := &client.MetricsSpec{Name: "prom", Kind: client.PrometheusKind, URL: "http://prom.invalid"}
	bindMetrics(conn, prom)
	bound := mc.MetricsBinding()
	require.True(t, mc.Target(reviews).HasProm)

	bindMetrics(conn, &client.MetricsSpec{Name: "prom", Kind: client.PrometheusKind, URL: "http://prom.invalid"})
	assert.Same(t, bound, mc.MetricsBinding(), "the same source bound again is the same binding")

	bindMetrics(conn, nil)
	assert.NotSame(t, bound, mc.MetricsBinding(), "the binding was removed")
	assert.False(t, mc.Target(reviews).HasProm)
}

// A member that is not ready is not asked who it is: that is the one thing the
// sampling of the others must never wait on.
func TestMeshFlowClusterNotReadyDoesNotUseTheNetworkForItsIdentity(t *testing.T) {
	c, mc := alphaFlowCluster(t)
	mc.MeshID(context.Background())
	before := len(c.Requests())
	mc.member.Ready = false
	mc.cache = &istio.Cache{}

	assert.Empty(t, mc.MeshID(context.Background()), "nothing is known of it")
	assert.Len(t, c.Requests(), before, "and nothing was asked")
}

// istioTiers are the tiers of what a Sampler reads with.
func istioTiers(t *testing.T, s model.FlowSampler) []*source.Istio {
	t.Helper()

	st, ok := s.(*source.Strategy)
	require.True(t, ok, "%T", s)
	out := make([]*source.Istio, len(st.Tiers))
	for i, tier := range st.Tiers {
		out[i], ok = tier.(*source.Istio)
		require.True(t, ok, "%T", tier)
	}

	return out
}

// With no k9s.metrics binding for the context, the tiers are GMP and then the
// source that no binding leaves, which tells why.
func TestFlowTiersWithoutABinding(t *testing.T) {
	_, mc := alphaFlowCluster(t)
	require.Nil(t, mc.metrics().Spec())

	tt := istioTiers(t, mc.Sampler(client.TrafficSpec{Window: time.Minute}))

	require.Len(t, tt, 2)
	assert.True(t, tt[0].Own, "GMP is a source of its own")
	assert.False(t, tt[1].Own)
	assert.Equal(t, 4*time.Minute, tt[0].Spec.Window, "GMP samples sparsely")
	assert.Equal(t, client.GMPFreshFor, tt[0].FreshFor, "and is not asked more often than its series move")
	assert.Zero(t, tt[1].FreshFor)
	assert.Equal(t, time.Minute, tt[1].Spec.Window, "the other source keeps the configured window")
}

func TestFlowTiersWindowOfGMP(t *testing.T) {
	_, mc := alphaFlowCluster(t)
	ms := mc.metrics()
	ref := client.GKERef{Project: "p", Location: "l", Cluster: "c"}

	for name, tc := range map[string]struct{ cfg, want time.Duration }{
		"unset":   {cfg: 0, want: 4 * time.Minute},
		"short":   {cfg: 30 * time.Second, want: 4 * time.Minute},
		"exact":   {cfg: 4 * time.Minute, want: 4 * time.Minute},
		"longer":  {cfg: 10 * time.Minute, want: 10 * time.Minute},
		"default": {cfg: time.Minute, want: 4 * time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			tt := flowTiers(ms, client.TrafficSpec{Window: tc.cfg}, &ref)

			require.Len(t, tt, 2)
			assert.Equal(t, tc.want, tt[0].(*source.Istio).Spec.Window)
		})
	}
}

func TestFlowTiersGMPIsScopedToTheCluster(t *testing.T) {
	_, mc := alphaFlowCluster(t)
	ref := client.GKERef{Project: "acme", Location: "us-east1", Cluster: "apps"}

	tt := flowTiers(mc.metrics(), client.TrafficSpec{}, &ref)

	g := tt[0].(*source.Istio)
	assert.Equal(t, `cluster="apps",location="us-east1",project_id="acme"`, g.Matchers)
	assert.Equal(t, "gmp", g.Status().Short())
}

// An explicit k9s.metrics binding overrides: GMP is not even built.
func TestFlowTiersWithABindingNeverTriesGMP(t *testing.T) {
	_, mc := alphaFlowCluster(t)
	mc.member.Context = "gke_acme_us-east1_apps"
	bindMetrics(mc.member.Factory.Client(), &client.MetricsSpec{Name: "prom", Kind: client.PrometheusKind, URL: "http://prom.invalid"})

	tt := istioTiers(t, mc.Sampler(client.TrafficSpec{Window: time.Minute}))

	require.Len(t, tt, 1)
	assert.False(t, tt[0].Own)
	assert.Equal(t, time.Minute, tt[0].Spec.Window)
}

func TestFlowTiersNotGKE(t *testing.T) {
	_, mc := alphaFlowCluster(t)
	s := mc.Sampler(client.TrafficSpec{Window: time.Minute})

	got := s.Sample(context.Background(), mc.Target(reviews))

	assert.Equal(t, flow.LaneNoData, got.State)
	assert.Equal(t, "no Prometheus reachable for this cluster (tried: GMP: not a GKE context; k9s.metrics: none bound, discovery off)", got.Reason)
}

// GMP is for Flow only: the metrics of pods and nodes stay with the source they
// had.
func TestFlowTiersLeaveTheMetricsOfTheClusterAlone(t *testing.T) {
	_, mc := alphaFlowCluster(t)
	ms := mc.metrics()
	mc.Sampler(client.TrafficSpec{})

	assert.Nil(t, ms.Spec())
	assert.True(t, ms.Status().Default, "still metrics-server")
	assert.Equal(t, "metrics-server", string(ms.Status().Kind))
}

func TestMeshFlowClusterGKERef(t *testing.T) {
	_, mc := alphaFlowCluster(t)
	ms := mc.metrics()

	assert.Nil(t, mc.gkeRef(ms), "a cluster that is not a GKE's")

	mc.member.Context = "gke_acme_us-east1_apps"
	ref := mc.gkeRef(ms)
	require.NotNil(t, ref)
	assert.Equal(t, client.GKERef{Project: "acme", Location: "us-east1", Cluster: "apps"}, *ref)
}
