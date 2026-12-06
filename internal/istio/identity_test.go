// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package istio_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/istio"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func istiodDeployment(name, rev, image, clusterID string) *unstructured.Unstructured {
	d := fakecluster.NewObject("apps/v1", "Deployment", "istio-system", name)
	lbl := map[string]string{"app": "istiod"}
	if rev != "" {
		lbl["istio.io/rev"] = rev
	}
	d.SetLabels(lbl)
	env := []any{map[string]any{"name": "OTHER", "value": "x"}}
	if clusterID != "" {
		env = append(env, map[string]any{"name": "CLUSTER_ID", "value": clusterID})
	}
	d.Object["spec"] = map[string]any{"template": map[string]any{"spec": map[string]any{
		"containers": []any{
			map[string]any{"name": "sidecar", "image": "side:9.9", "env": []any{map[string]any{"name": "CLUSTER_ID", "value": "wrong"}}},
			map[string]any{"name": "discovery", "image": image, "env": env},
		},
	}}}

	return d
}

func node(name, region string) *unstructured.Unstructured {
	n := fakecluster.NewObject("v1", "Node", "", name)
	if region != "" {
		n.SetLabels(map[string]string{"topology.kubernetes.io/region": region})
	}

	return n
}

func meshCluster(t *testing.T, name string) *fakecluster.Cluster {
	t.Helper()

	c := fakecluster.New(t, fakecluster.Options{Name: name})
	ns := fakecluster.NewObject("v1", "Namespace", "", "istio-system")
	ns.SetLabels(map[string]string{"topology.istio.io/network": "net-" + name})
	c.Add(ns,
		istiodDeployment("istiod", "default", "docker.io/istio/pilot:1.22.3", name),
		istiodDeployment("istiod-canary", "canary", "registry.local:5000/istio/pilot:1.23.0@sha256:abc", name),
		node("n1", "us-east-1"), node("n2", "us-east-1"), node("n3", "eu-west-1"), node("n4", ""),
	)

	return c
}

func TestIdentify(t *testing.T) {
	t.Run("all-sources", func(t *testing.T) {
		c := meshCluster(t, "use1")

		id, err := istio.Identify(ctx5(t), newFactory(t, c), "istio-system")
		require.NoError(t, err)
		assert.Equal(t, istio.Identity{
			ClusterID: "use1",
			Network:   "net-use1",
			Regions:   "eu-west-1,us-east-1",
			Revisions: "canary,default",
			Version:   "1.22.3,1.23.0",
		}, id)
	})

	t.Run("no-istio", func(t *testing.T) {
		c := fakecluster.New(t, fakecluster.Options{Name: "bare"})
		c.Add(node("n1", "us-east-1"))

		id, err := istio.Identify(ctx5(t), newFactory(t, c), "istio-system")
		require.NoError(t, err)
		assert.Equal(t, istio.Identity{Regions: "us-east-1"}, id, "only the regions are known")
	})

	t.Run("no-cluster-id-env", func(t *testing.T) {
		c := fakecluster.New(t, fakecluster.Options{Name: "x"})
		c.Add(istiodDeployment("istiod", "", "pilot:1.1", ""))

		id, err := istio.Identify(ctx5(t), newFactory(t, c), "istio-system")
		require.NoError(t, err)
		assert.Equal(t, istio.Identity{Version: "1.1"}, id)
	})

	t.Run("custom-root-ns", func(t *testing.T) {
		c := meshCluster(t, "use1")

		id, err := istio.Identify(ctx5(t), newFactory(t, c), "mesh-root")
		require.NoError(t, err)
		assert.Equal(t, istio.Identity{Regions: "eu-west-1,us-east-1"}, id)
	})

	denied := map[string]struct {
		verb, res string
		want      istio.Identity
	}{
		"nodes-denied": {verb: "list", res: "nodes", want: istio.Identity{
			ClusterID: "use1", Network: "net-use1", Revisions: "canary,default", Version: "1.22.3,1.23.0",
		}},
		"deployments-denied": {verb: "list", res: "deployments", want: istio.Identity{
			Network: "net-use1", Regions: "eu-west-1,us-east-1",
		}},
		"namespace-denied": {verb: "get", res: "namespaces", want: istio.Identity{
			ClusterID: "use1", Regions: "eu-west-1,us-east-1", Revisions: "canary,default", Version: "1.22.3,1.23.0",
		}},
	}
	for k, u := range denied {
		t.Run(k, func(t *testing.T) {
			c := meshCluster(t, "use1")
			c.Deny(u.verb, u.res)

			id, err := istio.Identify(ctx5(t), newFactory(t, c), "istio-system")
			require.NoError(t, err, "a denied source never errors the call")
			assert.Equal(t, u.want, id)
		})
	}

	t.Run("deadline", func(t *testing.T) {
		c := meshCluster(t, "slow")
		f := newFactory(t, c)
		c.SetLatency(time.Second)

		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		start := time.Now()
		id, err := istio.Identify(ctx, f, "istio-system")

		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Less(t, time.Since(start), 2*time.Second, "the slow cluster is not waited for")
		assert.Equal(t, istio.Identity{}, id)
	})
}

func TestIdentityCache(t *testing.T) {
	c := meshCluster(t, "use1")
	f := newFactory(t, c)
	var cache istio.Cache

	id, err := cache.Identify(ctx5(t), "use1", f, "istio-system")
	require.NoError(t, err)
	assert.Equal(t, "use1", id.ClusterID)
	before := len(c.Requests())

	// Cached: nothing is asked again.
	id2, err := cache.Identify(ctx5(t), "use1", f, "istio-system")
	require.NoError(t, err)
	assert.Equal(t, id, id2)
	assert.Len(t, c.Requests(), before)

	// A redial brings a new factory: the identity is resolved anew.
	f2 := newFactory(t, c)
	_, err = cache.Identify(ctx5(t), "use1", f2, "istio-system")
	require.NoError(t, err)
	assert.Greater(t, len(c.Requests()), before)

	// An identity cut short is not kept.
	c.SetLatency(time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	cache.Forget("use1")
	_, err = cache.Identify(ctx, "use1", f2, "istio-system")
	require.Error(t, err)
	c.SetLatency(0)
	id3, err := cache.Identify(ctx5(t), "use1", f2, "istio-system")
	require.NoError(t, err)
	assert.Equal(t, "use1", id3.ClusterID)
}

// A source that failed to answer is not an answer: the identity says so, is
// not kept, and the next call asks again.
func TestIdentityCacheDoesNotKeepWhatFailedToAnswer(t *testing.T) {
	c := meshCluster(t, "use1")
	f := newFactory(t, c)
	var cache istio.Cache

	// What may be read is settled while the cluster answers.
	_, err := cache.Identify(ctx5(t), "use1", f, "istio-system")
	require.NoError(t, err)
	cache.Forget("use1")

	c.SetReachable(false)
	id, err := cache.Identify(ctx5(t), "use1", f, "istio-system")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "istiod: ")
	assert.Empty(t, id.ClusterID)
	_, kept := cache.Cached("use1")
	assert.False(t, kept)

	c.SetReachable(true)
	id, err = cache.Identify(ctx5(t), "use1", f, "istio-system")
	require.NoError(t, err)
	assert.Equal(t, "use1", id.ClusterID)
}

// A cluster with no ID to read is asked again after a while, and not before.
func TestIdentityCacheAsksAgainForAMissingID(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "bare"})
	f := newFactory(t, c)
	var cache istio.Cache

	id, err := cache.Identify(ctx5(t), "bare", f, "istio-system")
	require.NoError(t, err, "what is not there is an answer")
	assert.Empty(t, id.ClusterID)
	before := len(c.Requests())
	_, err = cache.Identify(ctx5(t), "bare", f, "istio-system")
	require.NoError(t, err)
	assert.Len(t, c.Requests(), before, "kept for now")

	c.Add(istiodDeployment("istiod", "default", "docker.io/istio/pilot:1.22.3", "bare"))
	istio.SetNoIDFor(t, 0)
	id, err = cache.Identify(ctx5(t), "bare", f, "istio-system")
	require.NoError(t, err)
	assert.Equal(t, "bare", id.ClusterID)
}

// What is kept of a cluster is told without asking it.
func TestIdentityCacheCached(t *testing.T) {
	c := meshCluster(t, "use1")
	var cache istio.Cache

	_, ok := cache.Cached("use1")
	assert.False(t, ok, "nothing was resolved yet")

	_, err := cache.Identify(ctx5(t), "use1", newFactory(t, c), "istio-system")
	require.NoError(t, err)
	before := len(c.Requests())

	id, ok := cache.Cached("use1")
	assert.True(t, ok)
	assert.Equal(t, "use1", id.ClusterID)
	assert.Len(t, c.Requests(), before, "no request was made")
}

const istiodPath = "/apis/apps/v1/namespaces/istio-system/deployments"

// The cluster ID alone is read from istiod: no node is listed, no namespace
// read. Once found, it is not asked again.
func TestCacheClusterIDReadsIstiodOnly(t *testing.T) {
	c := meshCluster(t, "use1")
	f := newFactory(t, c)
	var cache istio.Cache

	id, err := cache.ClusterID(ctx5(t), "use1", f, "istio-system")
	require.NoError(t, err)
	assert.Equal(t, "use1", id)
	assert.Zero(t, c.RequestCount("/api/v1/nodes"), "no node is listed")
	assert.Zero(t, c.RequestCount("/api/v1/namespaces/istio-system"), "the network is not looked up")
	before := len(c.Requests())

	id, err = cache.ClusterID(ctx5(t), "use1", f, "istio-system")
	require.NoError(t, err)
	assert.Equal(t, "use1", id)
	assert.Len(t, c.Requests(), before, "a found ID is kept")

	kept, ok := cache.Cached("use1")
	assert.True(t, ok)
	assert.Equal(t, istio.Identity{ClusterID: "use1"}, kept, "what is kept is the ID only")
}

// Callers that ask at once share one lookup.
func TestCacheClusterIDOneLookupPerCluster(t *testing.T) {
	c := meshCluster(t, "use1")
	f := newFactory(t, c)
	c.SetLatency(200 * time.Millisecond)
	var cache istio.Cache

	var wg sync.WaitGroup
	for range 5 {
		wg.Go(func() {
			id, err := cache.ClusterID(ctx5(t), "use1", f, "istio-system")
			if assert.NoError(t, err) { // Not the goroutine of the test: require may not end it.
				assert.Equal(t, "use1", id)
			}
		})
	}
	wg.Wait()
	assert.Equal(t, 1, c.RequestCount(istiodPath))
}

// A caller that stops waiting does not stop the lookup: what it finds is kept
// for the next one.
func TestCacheClusterIDKeepsALateAnswer(t *testing.T) {
	c := meshCluster(t, "use1")
	f := newFactory(t, c)
	c.SetLatency(300 * time.Millisecond)
	var cache istio.Cache

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := cache.ClusterID(ctx, "use1", f, "istio-system")
	require.Error(t, err)

	assert.Eventually(t, func() bool {
		_, ok := cache.Cached("use1")
		return ok
	}, 5*time.Second, 10*time.Millisecond)
	c.SetLatency(0)
	id, err := cache.ClusterID(ctx5(t), "use1", f, "istio-system")
	require.NoError(t, err)
	assert.Equal(t, "use1", id)
	assert.Equal(t, 1, c.RequestCount(istiodPath), "the cluster was asked once")
}

// A lookup that failed is not made again before its backoff passed: the error
// is told meanwhile.
func TestCacheClusterIDBacksOffAFailure(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "bare"})
	f := newFactory(t, c)
	var cache istio.Cache

	_, err := cache.ClusterID(ctx5(t), "bare", f, "istio-system")
	require.Error(t, err)
	before := c.RequestCount(istiodPath)
	require.Positive(t, before)

	_, err = cache.ClusterID(ctx5(t), "bare", f, "istio-system")
	require.Error(t, err)
	assert.Equal(t, before, c.RequestCount(istiodPath), "not asked again yet")

	// A new factory is a new session: it is asked.
	_, err = cache.ClusterID(ctx5(t), "bare", newFactory(t, c), "istio-system")
	require.Error(t, err)
	assert.Greater(t, c.RequestCount(istiodPath), before)
}
