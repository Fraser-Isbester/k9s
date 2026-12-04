// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package istio_test

import (
	"context"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/istio"
	"github.com/derailed/k9s/internal/render"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func deploy(name, image string, replicas int64) *unstructured.Unstructured {
	d := fakecluster.NewObject("apps/v1", "Deployment", "shop", name)
	d.Object["spec"] = map[string]any{
		"replicas": replicas,
		"template": map[string]any{
			"metadata": map[string]any{"labels": map[string]any{"app": name}},
			"spec":     map[string]any{"containers": []any{map[string]any{"name": "app", "image": image}}},
		},
	}
	d.Object["status"] = map[string]any{"readyReplicas": replicas}

	return d
}

func driftCluster(t *testing.T, name string, objs ...*unstructured.Unstructured) *fakecluster.Cluster {
	t.Helper()

	c := fakecluster.New(t, fakecluster.Options{Name: name})
	c.Add(fakecluster.NewObject("v1", "Namespace", "", "shop"))
	c.Add(objs...)

	return c
}

func driftList(t *testing.T, env *istio.Env, ns string, opts *istio.DriftOpts) []*render.DriftEntry {
	t.Helper()

	ctx := istio.WithEnv(context.Background(), env)
	if opts != nil {
		ctx = istio.WithDrift(ctx, opts)
	}
	var d istio.Drift
	oo, err := d.List(ctx, ns)
	require.NoError(t, err)
	out := make([]*render.DriftEntry, len(oo))
	for i, o := range oo {
		out[i] = o.(*render.DriftEntry)
	}

	return out
}

func envOf(timeout time.Duration, mm ...istio.Member) *istio.Env {
	return &istio.Env{Members: func() []istio.Member { return mm }, Timeout: timeout}
}

func TestDriftList(t *testing.T) {
	hpaRes := metav1.APIResource{Name: "horizontalpodautoscalers", Kind: "HorizontalPodAutoscaler", Namespaced: true}
	hpaGV := schema.GroupVersion{Group: "autoscaling", Version: "v2"}
	hpa := fakecluster.NewObject("autoscaling/v2", "HorizontalPodAutoscaler", "shop", "scaled")
	hpa.Object["spec"] = map[string]any{"scaleTargetRef": map[string]any{"kind": "Deployment", "name": "scaled"}}

	use1 := driftCluster(t, "use1", deploy("web", "img:1", 3), deploy("same", "img:1", 2), deploy("scaled", "img:1", 2))
	euw1 := driftCluster(t, "euw1", deploy("web", "img:2", 3), deploy("same", "img:1", 2), deploy("scaled", "img:1", 8), deploy("only-eu", "img:1", 1))
	euw1.AddResource(hpaRes, hpaGV)
	euw1.Add(hpa)
	apse2 := driftCluster(t, "apse2", deploy("web", "img:1", 3), deploy("same", "img:1", 2), deploy("scaled", "img:1", 2))

	var stats istio.DriftStats
	env := envOf(5*time.Second,
		member(t, use1, "us-east", true, true),
		member(t, euw1, "eu-west", false, true),
		member(t, apse2, "ap-south", false, true),
	)
	ee := driftList(t, env, "shop", &istio.DriftOpts{Kinds: []string{"Deployment"}, Stats: &stats})

	byName := map[string]*render.DriftEntry{}
	var order []string
	for _, e := range ee {
		byName[e.Name] = e
		order = append(order, e.Name)
	}
	assert.Equal(t, []string{"only-eu", "web", "same", "scaled"}, order, "drifted first")
	assert.Equal(t, render.DriftEntry{
		GVR: "apps/v1/deployments", Kind: "Deployment", Namespace: "shop", Name: "web",
		Clusters: "3/3", Images: "2 variants", Replicas: "3|3|3", Ready: "3|3|3", Rev: "same", Drift: "image",
	}, *byName["web"])
	assert.Equal(t, "missing", byName["only-eu"].Drift)
	assert.Equal(t, "1/3", byName["only-eu"].Clusters)
	assert.Equal(t, "-|1|-", byName["only-eu"].Replicas)
	assert.Empty(t, byName["same"].Drift)
	assert.Empty(t, byName["scaled"].Drift, "an autoscaler in one cluster is enough to excuse the replicas")
	assert.Equal(t, "~2|8|2", byName["scaled"].Replicas)

	drifted, total, failed := stats.Snapshot()
	assert.Equal(t, 2, drifted)
	assert.Equal(t, 4, total)
	assert.Empty(t, failed)

	t.Run("only-drifted", func(t *testing.T) {
		ee := driftList(t, env, "shop", &istio.DriftOpts{Kinds: []string{"Deployment"}, OnlyDrifted: true, Stats: &stats})
		require.Len(t, ee, 2)
		_, total, _ := stats.Snapshot()
		assert.Equal(t, 4, total, "the total still counts what is hidden")
	})

	t.Run("kinds", func(t *testing.T) {
		assert.Empty(t, driftList(t, env, "shop", &istio.DriftOpts{Kinds: []string{"StatefulSet"}}))
		assert.Len(t, driftList(t, env, "shop", nil), 4, "all kinds by default")
		assert.Empty(t, driftList(t, env, "elsewhere", nil))
	})

	t.Run("gvr", func(t *testing.T) {
		gvr, ok := istio.GVROf("DaemonSet")
		require.True(t, ok)
		assert.Equal(t, client.DsGVR, gvr)
	})
}

func TestDriftListToleratesAFailedCluster(t *testing.T) {
	use1 := driftCluster(t, "use1", deploy("web", "img:1", 3))
	euw1 := driftCluster(t, "euw1", deploy("web", "img:2", 3))
	apse2 := driftCluster(t, "apse2", deploy("web", "img:1", 3))
	mm := []istio.Member{
		member(t, use1, "us-east", true, true),
		member(t, euw1, "eu-west", false, true),
		member(t, apse2, "ap-south", false, true),
	}
	apse2.SetReachable(false)

	var stats istio.DriftStats
	ee := driftList(t, envOf(5*time.Second, mm...), "shop", &istio.DriftOpts{Stats: &stats})

	require.Len(t, ee, 1)
	assert.Equal(t, "2/2", ee[0].Clusters, "the failed cluster is not counted as missing the workload")
	assert.Equal(t, "image", ee[0].Drift)
	_, _, failed := stats.Snapshot()
	assert.Equal(t, []string{"ap-south"}, failed)
}

func TestDriftListNamesAClusterThatIsDown(t *testing.T) {
	use1 := driftCluster(t, "use1", deploy("web", "img:1", 3))
	euw1 := driftCluster(t, "euw1", deploy("web", "img:1", 3))
	apse2 := driftCluster(t, "apse2", deploy("web", "img:1", 3))
	mm := []istio.Member{
		member(t, use1, "us-east", true, true),
		member(t, euw1, "eu-west", false, true),
		member(t, apse2, "ap-south", false, false),
	}

	var stats istio.DriftStats
	ee := driftList(t, envOf(5*time.Second, mm...), "shop", &istio.DriftOpts{Stats: &stats})

	require.Len(t, ee, 1)
	assert.Equal(t, "2/2", ee[0].Clusters)
	_, _, failed := stats.Snapshot()
	assert.Equal(t, []string{"ap-south"}, failed, "the title says which cluster is left out")
}

func TestDriftListSlowClusterIsLeftOut(t *testing.T) {
	use1 := driftCluster(t, "use1", deploy("web", "img:1", 3))
	euw1 := driftCluster(t, "euw1", deploy("web", "img:1", 3))
	slow := driftCluster(t, "slow", deploy("web", "img:1", 3))
	mm := []istio.Member{
		member(t, use1, "use1", true, true),
		member(t, euw1, "euw1", false, true),
		member(t, slow, "slow", false, true),
	}
	// The clusters that are not slow are warm: what they know is at hand.
	driftList(t, envOf(5*time.Second, mm[:2]...), "shop", nil)
	slow.SetLatency(time.Second)

	var stats istio.DriftStats
	start := time.Now()
	ee := driftList(t, envOf(200*time.Millisecond, mm...), "shop", &istio.DriftOpts{Stats: &stats})

	assert.Less(t, time.Since(start), 900*time.Millisecond)
	require.Len(t, ee, 1)
	assert.Equal(t, "2/2", ee[0].Clusters)
	_, _, failed := stats.Snapshot()
	assert.Equal(t, []string{"slow"}, failed)
}

func TestDriftListNeedsAFleet(t *testing.T) {
	use1 := driftCluster(t, "use1", deploy("web", "img:1", 3))
	euw1 := driftCluster(t, "euw1")

	uu := map[string][]istio.Member{
		"single":   {member(t, use1, "use1", true, true)},
		"one-down": {member(t, use1, "use1", true, true), member(t, euw1, "euw1", false, false)},
	}
	for k, mm := range uu {
		t.Run(k, func(t *testing.T) {
			var d istio.Drift
			_, err := d.List(istio.WithEnv(context.Background(), envOf(time.Second, mm...)), "")
			require.ErrorIs(t, err, istio.ErrNeedsFleet)
			assert.EqualError(t, err, "drift needs more than one cluster")
		})
	}
}

func TestDriftListNoClusterReadable(t *testing.T) {
	a := driftCluster(t, "a", deploy("web", "img:1", 3))
	b := driftCluster(t, "b", deploy("web", "img:1", 3))
	mm := []istio.Member{member(t, a, "a", true, true), member(t, b, "b", false, true)}
	a.SetReachable(false)
	b.SetReachable(false)

	var d istio.Drift
	_, err := d.List(istio.WithEnv(context.Background(), envOf(2*time.Second, mm...)), "shop")
	require.ErrorContains(t, err, "no cluster could be read")
}

func TestDiffOf(t *testing.T) {
	use1 := driftCluster(t, "use1", deploy("web", "img:1", 3))
	euw1 := driftCluster(t, "euw1", deploy("web", "img:2", 3))
	apse2 := driftCluster(t, "apse2")
	env := envOf(5*time.Second,
		member(t, use1, "us-east", true, true),
		member(t, euw1, "eu-west", false, true),
		member(t, apse2, "ap-south", false, true),
	)

	out, err := istio.DiffOf(context.Background(), env, client.DpGVR, "shop/web")
	require.NoError(t, err)

	assert.Contains(t, out, "--- us-east\n+++ eu-west\n")
	assert.Contains(t, out, "-  - image: img:1\n")
	assert.Contains(t, out, "+  - image: img:2\n")
	assert.Contains(t, out, "Not present in: ap-south")

	t.Run("identical", func(t *testing.T) {
		out, err := istio.DiffOf(context.Background(), env, client.DpGVR, "shop/nope")
		require.Error(t, err)
		assert.Empty(t, out)
	})

	t.Run("single", func(t *testing.T) {
		_, err := istio.DiffOf(context.Background(), envOf(time.Second, member(t, use1, "use1", true, true)), client.DpGVR, "shop/web")
		require.ErrorIs(t, err, istio.ErrNeedsFleet)
	})
}
