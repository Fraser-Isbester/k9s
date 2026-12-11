// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao_test

import (
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/watch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
)

const (
	gpuPromNS  = "monitoring"
	gpuPromSvc = "http:prometheus-operated:9090"
)

// gpuFactory dials a cluster. A Prometheus that holds what the exporter says is
// behind it if there is one.
func gpuFactory(t testing.TB, c *fakecluster.Cluster, answer func(string) (int, string)) *watch.Factory {
	t.Helper()

	return gpuFactoryTTL(t, c, answer, 0)
}

// gpuFactoryTTL is gpuFactory with a source whose answers are fresh for a ttl.
func gpuFactoryTTL(t testing.TB, c *fakecluster.Cluster, answer func(string) (int, string), ttl time.Duration) *watch.Factory {
	t.Helper()

	cfg := fakecluster.Config(t, fakecluster.Kubeconfig(t, c), c.Name())
	if answer != nil {
		c.SetPrometheus(gpuPromNS, gpuPromSvc, answer)
		cfg.SetMetricsSpec(&client.MetricsSpec{
			Name:     "prom",
			Kind:     client.PrometheusKind,
			Service:  &client.ServiceRef{Namespace: gpuPromNS, Name: "prometheus-operated", Port: "9090", Scheme: "http"},
			Matchers: `cluster="` + c.Name() + `"`,
			TTL:      ttl,
			// A failing source is not served from what it last said.
			StaleAfter: ttl,
		})
	}
	conn, err := client.NewConnection(cfg, slog.Default())
	require.NoError(t, err)
	f := watch.NewFactory(conn)
	t.Cleanup(f.Terminate)

	return f
}

func listPods(t *testing.T, f *watch.Factory) map[string]*render.PodWithMetrics {
	t.Helper()

	var p dao.Pod
	p.Init(f, client.PodGVR)
	var oo []runtime.Object
	require.Eventually(t, func() bool {
		var err error
		// The GPUs of a pod come from the nodes, which are read without
		// waiting: a listing made before they are in tells of none.
		nodes, nerr := f.HasSynced(client.NodeGVR, client.BlankNamespace)
		oo, err = p.List(context.WithValue(context.Background(), internal.KeyWithMetrics, false), client.NamespaceAll)

		return err == nil && len(oo) > 0 && nerr == nil && nodes
	}, 10*time.Second, 20*time.Millisecond)

	out := make(map[string]*render.PodWithMetrics, len(oo))
	for _, o := range oo {
		pwm := o.(*render.PodWithMetrics)
		out[pwm.Raw.GetName()] = pwm
	}

	return out
}

func listNodes(t *testing.T, f *watch.Factory) map[string]*render.NodeWithMetrics {
	t.Helper()

	var n dao.Node
	n.Init(f, client.NodeGVR)
	var oo []runtime.Object
	require.Eventually(t, func() bool {
		var err error
		oo, err = n.List(context.Background(), "")

		return err == nil && len(oo) > 0
	}, 10*time.Second, 20*time.Millisecond)

	out := make(map[string]*render.NodeWithMetrics, len(oo))
	for _, o := range oo {
		nwm := o.(*render.NodeWithMetrics)
		out[nwm.Raw.GetName()] = nwm
	}

	return out
}

func TestGPUOfPodsAndNodes(t *testing.T) {
	now := time.Now()
	c := fakecluster.New(t, fakecluster.Options{Name: "gpus"})
	c.Add(
		fakecluster.GPUNode("g1", 4), fakecluster.GPUNode("g2.internal", 2), fakecluster.GPUNode("cpu", 0),
		fakecluster.GPUPod("ml", "train", "g1", 2, now.Add(-time.Hour)),
		fakecluster.GPUPod("ml", "other", "g2.internal", 1, now.Add(-time.Hour)),
		fakecluster.Pod("default", "plain"),
	)
	// The exporter's own pod, named as the holder of a device it does not hold.
	exp := &fakecluster.GPUExporter{Readings: func() []fakecluster.GPUReading {
		return []fakecluster.GPUReading{
			{Node: "g1", UUID: "u0", Index: "0", Util: 90, MemUsedMiB: 1024, MemFreeMiB: 1024, Namespace: "ml", Pod: "train"},
			{Node: "g1", UUID: "u1", Index: "1", Util: 50, MemUsedMiB: 1024, MemFreeMiB: 3072, Namespace: "ml", Pod: "train"},
			{Node: "g1", UUID: "u2", Index: "2", Util: 10, MemUsedMiB: 0, MemFreeMiB: 2048},
			{Node: "g2", UUID: "u3", Index: "0", Util: 30, MemUsedMiB: 512, MemFreeMiB: 512, Namespace: "ml", Pod: "other"},
			// The pod is not on this node.
			{Node: "g2", UUID: "u4", Index: "1", Util: 99, MemUsedMiB: 512, MemFreeMiB: 512, Namespace: "ml", Pod: "train"},
		}
	}}
	f := gpuFactory(t, c, exp.Answer)

	t.Run("pods", func(t *testing.T) {
		pods := listPods(t, f)
		for name, p := range pods {
			assert.True(t, p.GPUCols, "every pod of a cluster with GPUs: %s", name)
		}
		require.NotNil(t, pods["train"].GPU)
		assert.Equal(t, 2, pods["train"].GPU.Devices, "the device of another node is not its own")
		u, ok := pods["train"].GPU.Util()
		assert.True(t, ok)
		assert.InDelta(t, 70, u, 0.001)
		assert.Equal(t, int64(2048)<<20, pods["train"].GPU.MemUsed, "g2 matches g2.internal")
		require.NotNil(t, pods["other"].GPU)
		assert.Equal(t, 1, pods["other"].GPU.Devices)
		assert.Nil(t, pods["plain"].GPU)
	})

	t.Run("nodes", func(t *testing.T) {
		nodes := listNodes(t, f)
		for name, n := range nodes {
			assert.True(t, n.GPUCols, name)
		}
		g1 := nodes["g1"].GPU
		require.NotNil(t, g1)
		assert.Equal(t, 4, g1.Total)
		assert.Equal(t, 2, g1.Alloc)
		u, _ := g1.Util()
		assert.InDelta(t, 50, u, 0.001)
		assert.True(t, g1.MemKnown)
		g2 := nodes["g2.internal"].GPU
		require.NotNil(t, g2)
		assert.Equal(t, 1, g2.Alloc)
		assert.Equal(t, 2, g2.Measured, "the exporter's short name for the node")
		assert.Nil(t, nodes["cpu"].GPU, "a node without GPUs has none to tell")
	})
}

func TestGPUWithoutASource(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "nosrc"})
	c.Add(fakecluster.GPUNode("g1", 2), fakecluster.GPUPod("ml", "train", "g1", 2, time.Now().Add(-time.Hour)))
	f := gpuFactory(t, c, nil)

	p := listPods(t, f)["train"]
	assert.True(t, p.GPUCols)
	assert.Nil(t, p.GPU, "nothing is known of its use, which is not none")
	n := listNodes(t, f)["g1"]
	require.NotNil(t, n.GPU)
	assert.Equal(t, 2, n.GPU.Alloc)
	_, ok := n.GPU.Util()
	assert.False(t, ok)
}

// A cluster without GPUs is not asked for them, and its objects tell nothing of any.
func TestNoGPUsCostNothing(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "plain"})
	c.Add(fakecluster.NewObject("v1", "Node", "", "n1"), fakecluster.Pod("default", "p"))
	var asked atomic.Int32
	exp := &fakecluster.GPUExporter{Readings: func() []fakecluster.GPUReading { return nil }}
	f := gpuFactory(t, c, func(q string) (int, string) {
		if strings.Contains(q, "DCGM") {
			asked.Add(1)
		}

		return exp.Answer(q)
	})

	p := listPods(t, f)["p"]
	assert.False(t, p.GPUCols)
	assert.Nil(t, p.GPU)
	n := listNodes(t, f)["n1"]
	assert.False(t, n.GPUCols)
	assert.Zero(t, asked.Load(), "the source was not asked for GPUs")
}

// What the GPUs are made of is kept for as long as the nodes and the source
// stay as they are, and not longer.
func TestGPUFollowsNodesAndSource(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "follow"})
	c.Add(fakecluster.GPUNode("g1", 2), fakecluster.GPUPod("ml", "train", "g1", 1, time.Now().Add(-time.Hour)))
	var (
		util atomic.Int64
		down atomic.Bool
	)
	util.Store(10)
	exp := &fakecluster.GPUExporter{Readings: func() []fakecluster.GPUReading {
		return []fakecluster.GPUReading{{Node: "g1", UUID: "u0", Index: "0", Util: float64(util.Load()), MemUsedMiB: 1, MemFreeMiB: 1, Namespace: "ml", Pod: "train"}}
	}}
	f := gpuFactoryTTL(t, c, func(q string) (int, string) {
		if down.Load() {
			return 500, ""
		}

		return exp.Answer(q)
	}, 200*time.Millisecond)

	utilOf := func() (float64, bool) {
		g := listPods(t, f)["train"].GPU
		if g == nil {
			return 0, false
		}

		return g.Util()
	}
	require.Eventually(t, func() bool { u, ok := utilOf(); return ok && u == 10 }, 5*time.Second, 20*time.Millisecond)

	util.Store(80)
	u, _ := utilOf()
	assert.InDelta(t, 10, u, 0.001, "an answer is kept for its TTL")
	require.Eventually(t, func() bool { u, ok := utilOf(); return ok && u == 80 }, 5*time.Second, 20*time.Millisecond)

	down.Store(true)
	require.Eventually(t, func() bool { _, ok := utilOf(); return !ok }, 5*time.Second, 20*time.Millisecond, "a source that does not answer leaves the figures unknown")
	n := listNodes(t, f)["g1"]
	require.NotNil(t, n.GPU)
	assert.Equal(t, 2, n.GPU.Total, "the total comes from the node")
	_, ok := n.GPU.Util()
	assert.False(t, ok)

	down.Store(false)
	require.Eventually(t, func() bool { u, ok := utilOf(); return ok && u == 80 }, 5*time.Second, 20*time.Millisecond)

	c.Add(fakecluster.GPUNode("g2", 4))
	require.Eventually(t, func() bool { g, ok := listNodes(t, f)["g2"]; return ok && g.GPU != nil }, 5*time.Second, 20*time.Millisecond, "a node that comes is seen")
}

// waitRecorder notes whether the nodes were listed with a wait for the cache.
type waitRecorder struct {
	*watch.Factory
	waited atomic.Bool
}

func (f *waitRecorder) List(gvr *client.GVR, ns string, wait bool, sel labels.Selector) ([]runtime.Object, error) {
	if gvr == client.NodeGVR && wait {
		f.waited.Store(true)
	}

	return f.Factory.List(gvr, ns, wait, sel)
}

// Looking for GPUs on the way of every listing never holds it up.
func TestGPULookupDoesNotWait(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "nowait"})
	c.Add(fakecluster.NewObject("v1", "Node", "", "n1"), fakecluster.Pod("default", "p"))
	f := &waitRecorder{Factory: gpuFactory(t, c, nil)}

	var p dao.Pod
	p.Init(f, client.PodGVR)
	for range 20 {
		_, err := p.List(context.Background(), client.NamespaceAll)
		require.NoError(t, err)
	}
	var n dao.Node
	n.Init(f, client.NodeGVR)
	_, err := n.List(context.Background(), "")
	require.NoError(t, err)
	assert.False(t, f.waited.Load())
}
