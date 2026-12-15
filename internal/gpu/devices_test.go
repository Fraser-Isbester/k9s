// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package gpu_test

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/gpu"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/watch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	promNS = "monitoring"
	// promSvc is how the API server proxy names the service.
	promSvc = "http:prometheus-operated:9090"
)

// member returns a cluster of the fleet, dialed to a fake cluster. A Prometheus
// is behind it if the exporter is set.
func member(t *testing.T, c *fakecluster.Cluster, exp *fakecluster.GPUExporter, matchers string) gpu.Member {
	t.Helper()

	cfg := fakecluster.Config(t, fakecluster.Kubeconfig(t, c), c.Name())
	if exp != nil {
		c.SetPrometheus(promNS, promSvc, exp.Answer)
		cfg.SetMetricsSpec(&client.MetricsSpec{
			Name:     "prom",
			Kind:     client.PrometheusKind,
			Service:  &client.ServiceRef{Namespace: promNS, Name: "prometheus-operated", Port: "9090", Scheme: "http"},
			Matchers: matchers,
		})
	}
	conn, err := client.NewConnection(cfg, slog.Default())
	require.NoError(t, err)

	return gpu.Member{Name: c.Name(), Display: c.Name(), Health: "ready", Ready: true, Factory: watch.NewFactory(conn)}
}

// alpha has a source that names nodes with Hostname and the holder with
// exported_pod: n1 holds 4 GPUs, n2.internal 2.
func alpha(t *testing.T, now time.Time) gpu.Member {
	t.Helper()

	c := fakecluster.New(t, fakecluster.Options{Name: "alpha"})
	c.Add(fakecluster.GPUNode("n1", 4), fakecluster.GPUNode("n2.internal", 2), fakecluster.GPUNode("cpu-only", 0))
	c.Add(
		fakecluster.GPUPod("ml", "train-1", "n1", 2, now.Add(-time.Hour)),
		fakecluster.GPUPod("ml", "young", "n1", 1, now.Add(-time.Minute)),
		fakecluster.GPUPod("ml", "done", "n1", 1, now.Add(-time.Hour)),
		fakecluster.Pod("gpu-operator", "dcgm-exporter-x"),
		fakecluster.Pod("default", "elsewhere"),
	)
	// The exporter's own pod is on n2 and asks for no GPU.
	exp := fakecluster.Pod("gpu-operator", "dcgm-exporter-y")
	exp.Object["spec"] = map[string]any{"nodeName": "n2.internal", "containers": []any{map[string]any{"name": "c", "image": "i"}}}
	c.Add(exp)
	finished := fakecluster.GPUPod("ml", "done", "n1", 1, now.Add(-time.Hour))
	finished.Object["status"] = map[string]any{"phase": "Succeeded"}
	c.Add(finished)

	rr := []fakecluster.GPUReading{
		{Node: "n1", UUID: "GPU-0", Index: "0", Model: "NVIDIA A100-SXM4-80GB", Util: 97, MemUsedMiB: 70000, MemFreeMiB: 11920, Temp: 72, Power: 380, Namespace: "ml", Pod: "train-1", WindowMax: 99, WindowCount: 40},
		{Node: "n1", UUID: "GPU-1", Index: "1", Model: "NVIDIA A100-SXM4-80GB", Util: 3, MemUsedMiB: 1200, MemFreeMiB: 80720, Temp: 41, Power: 62, Namespace: "ml", Pod: "train-1", WindowMax: 2, WindowCount: 40},
		{Node: "n1", UUID: "GPU-2", Index: "2", Model: "NVIDIA A100-SXM4-80GB", Util: 0, MemUsedMiB: 0, MemFreeMiB: 81920, Temp: 38, Power: 55, Namespace: "ml", Pod: "young", WindowMax: 0, WindowCount: 40},
		{Node: "n1", UUID: "GPU-3", Index: "3", Model: "NVIDIA A100-SXM4-80GB", Util: 50, MemUsedMiB: 10, MemFreeMiB: 10, Temp: 91, Power: 200, WindowMax: 60, WindowCount: 40, SampleAge: 10 * time.Minute},
		// The exporter's own pod holds it as far as the labels go; a pod the API does not know too.
		{Node: "n2", UUID: "GPU-4", Index: "0", Model: "NVIDIA A100-SXM4-80GB", Util: 10, Namespace: "gpu-operator", Pod: "dcgm-exporter-y"},
		{Node: "n2", UUID: "GPU-5", Index: "1", Model: "NVIDIA A100-SXM4-80GB", Util: 10, Namespace: "ml", Pod: "ghost"},
	}

	return member(t, c, &fakecluster.GPUExporter{Readings: func() []fakecluster.GPUReading { return rr }}, `cluster="alpha"`)
}

// beta names nodes with node and does not export the holder under another name.
func beta(t *testing.T, now time.Time) gpu.Member {
	t.Helper()

	c := fakecluster.New(t, fakecluster.Options{Name: "beta"})
	c.Add(fakecluster.GPUNode("b1", 2), fakecluster.GPUPod("vision", "infer", "b1", 1, now.Add(-time.Hour)))
	rr := []fakecluster.GPUReading{
		{Node: "b1", UUID: "GPU-b0", Index: "0", Model: "NVIDIA L4", Util: 22, MemUsedMiB: 4096, MemFreeMiB: 20480, Temp: 55, Power: 40, Namespace: "vision", Pod: "infer", WindowMax: 30, WindowCount: 40},
		{Node: "b1", UUID: "GPU-b1", Index: "1", Model: "NVIDIA L4", Util: 0, MemUsedMiB: 0, MemFreeMiB: 24576, Temp: 40, Power: 20},
	}

	return member(t, c, &fakecluster.GPUExporter{Readings: func() []fakecluster.GPUReading { return rr }, NodeLabel: "node", Plain: true}, `cluster="beta"`)
}

// gamma has no source: 4 GPUs, 2 of them asked for.
func gamma(t *testing.T, now time.Time) gpu.Member {
	t.Helper()

	c := fakecluster.New(t, fakecluster.Options{Name: "gamma"})
	c.Add(fakecluster.GPUNode("g1", 4), fakecluster.GPUPod("batch", "job", "g1", 2, now.Add(-time.Hour)))

	return member(t, c, nil, "")
}

func list(t *testing.T, mm []gpu.Member, o *gpu.Opts) []*render.GPUEntry {
	t.Helper()

	env := &gpu.Env{Members: func() []gpu.Member { return mm }, Timeout: 5 * time.Second}
	ctx := gpu.WithOpts(gpu.WithEnv(context.Background(), env), o)
	var d gpu.Devices
	oo, err := d.List(ctx, "")
	require.NoError(t, err)
	out := make([]*render.GPUEntry, len(oo))
	for i := range oo {
		out[i] = oo[i].(*render.GPUEntry)
	}

	return out
}

func byCluster(ee []*render.GPUEntry, name string) []*render.GPUEntry {
	var out []*render.GPUEntry
	for _, e := range ee {
		if e.Name == name {
			out = append(out, e)
		}
	}

	return out
}

func TestListAcrossClusters(t *testing.T) {
	now := time.Now()
	var stats gpu.Stats
	ee := list(t, []gpu.Member{alpha(t, now), beta(t, now), gamma(t, now)}, &gpu.Opts{Stats: &stats})

	a := byCluster(ee, "alpha")
	require.Len(t, a, 6)
	for _, e := range ee {
		assert.True(t, e.Fleet)
	}

	t.Run("busy device held by a pod", func(t *testing.T) {
		assert.Equal(t, "n1", a[0].Node)
		assert.Equal(t, "0", a[0].Index)
		assert.Equal(t, "A100-SXM4-80GB", a[0].Model)
		assert.Equal(t, "ml", a[0].Namespace)
		assert.Equal(t, "train-1", a[0].Pod)
		assert.Equal(t, render.GPUBusy, a[0].Idle)
		assert.InDelta(t, 97, a[0].Util, 0)
		assert.Equal(t, int64(70000)<<20, a[0].MemUsed)
		assert.Equal(t, int64(81920)<<20, a[0].MemTotal)
		assert.False(t, a[0].NodeUnmatched)
	})
	t.Run("idle device held by an old pod", func(t *testing.T) {
		assert.Equal(t, render.GPUIdling, a[1].Idle)
	})
	t.Run("a young pod does not tell", func(t *testing.T) {
		assert.Equal(t, "young", a[2].Pod)
		assert.Equal(t, render.GPUIdleUnknown, a[2].Idle, "the window is not covered yet")
	})
	t.Run("free and stale", func(t *testing.T) {
		assert.Empty(t, a[3].Pod)
		assert.Equal(t, render.GPUBusy, a[3].Idle, "free is not idle")
		assert.GreaterOrEqual(t, a[3].Age, 9*time.Minute)
	})
	t.Run("holders are verified", func(t *testing.T) {
		assert.Equal(t, "n2.internal", a[4].Node, "the short name the exporter uses is the node's")
		assert.False(t, a[4].NodeUnmatched)
		assert.Empty(t, a[4].Pod, "the exporter's own pod asks for no GPU")
		assert.Empty(t, a[5].Pod, "a pod that does not exist holds nothing")
	})

	b := byCluster(ee, "beta")
	require.Len(t, b, 2)
	t.Run("labels are not those of alpha", func(t *testing.T) {
		assert.Equal(t, "b1", b[0].Node)
		assert.Equal(t, "infer", b[0].Pod)
		assert.Equal(t, "vision", b[0].Namespace)
		assert.Equal(t, "L4", b[0].Model)
		assert.Equal(t, render.GPUBusy, b[0].Idle)
		assert.Empty(t, b[1].Pod)
	})

	g := byCluster(ee, "gamma")
	t.Run("without a source the GPUs are the node's, given to the pods that ask", func(t *testing.T) {
		require.Len(t, g, 4)
		for i, e := range g {
			assert.True(t, e.AllocOnly)
			assert.Empty(t, e.Index)
			assert.Zero(t, e.Have)
			assert.True(t, e.Sampled.IsZero())
			assert.Equal(t, i, e.Seq)
		}
		assert.Equal(t, "job", g[0].Pod)
		assert.Equal(t, "job", g[1].Pod)
		assert.Empty(t, g[2].Pod)
		assert.Equal(t, render.GPUIdleUnknown, g[0].Idle)
		assert.Equal(t, render.GPUBusy, g[2].Idle)
	})

	t.Run("stats", func(t *testing.T) {
		sum, noSource, failed := stats.Snapshot()
		assert.Equal(t, []string{"gamma"}, noSource)
		assert.Empty(t, failed)
		assert.Equal(t, 6+2+4, sum.Devices)
		assert.Equal(t, 3+1+2, sum.Alloc)
		assert.Equal(t, 6+2+4, sum.Total)
		assert.Equal(t, 1, sum.Idle)
		assert.True(t, sum.IdleKnown)
		assert.Equal(t, 8, sum.Measured)
	})
}

func TestListSingleCluster(t *testing.T) {
	now := time.Now()
	ee := list(t, []gpu.Member{gamma(t, now)}, &gpu.Opts{})

	require.Len(t, ee, 4)
	for _, e := range ee {
		assert.False(t, e.Fleet, "a lone cluster has no cluster column")
	}
}

func TestListUnreachableAndNotReady(t *testing.T) {
	now := time.Now()
	g := gamma(t, now)
	bad := member(t, fakecluster.New(t, fakecluster.Options{Name: "delta"}), nil, "")
	bad.Ready, bad.Health = false, "failed"
	down := fakecluster.New(t, fakecluster.Options{Name: "eps"})
	dm := member(t, down, nil, "")
	down.SetReachable(false)

	var stats gpu.Stats
	ee := list(t, []gpu.Member{g, bad, dm}, &gpu.Opts{Stats: &stats})

	assert.Len(t, ee, 4, "only gamma has GPUs to show")
	sum, _, failed := stats.Snapshot()
	require.Len(t, failed, 2)
	assert.Equal(t, "delta", failed[0].Name)
	require.ErrorContains(t, failed[0].Err, "failed")
	assert.Equal(t, "eps", failed[1].Name)
	assert.Equal(t, 4, sum.Total, "what could not be read does not count")
}

func TestListMultiClusterSourceWithoutMatchers(t *testing.T) {
	now := time.Now()
	c := fakecluster.New(t, fakecluster.Options{Name: "zeta"})
	c.Add(fakecluster.GPUNode("z1", 2), fakecluster.GPUPod("ml", "p", "z1", 1, now.Add(-time.Hour)))
	exp := &fakecluster.GPUExporter{
		MultiCluster: true,
		Readings: func() []fakecluster.GPUReading {
			return []fakecluster.GPUReading{{Node: "z1", UUID: "u", Index: "0", Util: 5}}
		},
	}

	var stats gpu.Stats
	ee := list(t, []gpu.Member{member(t, c, exp, "")}, &gpu.Opts{Stats: &stats})

	_, noSource, failed := stats.Snapshot()
	assert.Empty(t, noSource)
	require.Len(t, failed, 1)
	require.ErrorContains(t, failed[0].Err, "matchers required")
	require.Len(t, ee, 2, "the devices the node says it has are still there")
	for _, e := range ee {
		assert.True(t, e.AllocOnly, "none of the numbers of a mixed Prometheus is shown")
	}
}

func TestListIdleOnly(t *testing.T) {
	now := time.Now()
	mm := []gpu.Member{alpha(t, now), beta(t, now), gamma(t, now)}
	ee := list(t, mm, &gpu.Opts{IdleOnly: true})

	require.Len(t, ee, 1)
	assert.Equal(t, "alpha", ee[0].Name)
	assert.Equal(t, "1", ee[0].Index)
}

func TestListByNode(t *testing.T) {
	now := time.Now()
	ee := list(t, []gpu.Member{alpha(t, now), beta(t, now), gamma(t, now)}, &gpu.Opts{ByNode: true})

	require.Len(t, ee, 4)
	n1 := ee[0]
	assert.True(t, n1.Group)
	assert.Equal(t, "n1", n1.Node)
	assert.Equal(t, 4, n1.Devices)
	assert.Equal(t, 3, n1.Allocated)
	assert.Equal(t, 1, n1.IdleCount)
	assert.InDelta(t, (97+3+0+50)/4.0, n1.Util, 0.001)
	assert.InDelta(t, 91, n1.TempC, 0)
	assert.InDelta(t, 380+62+55+200, n1.PowerW, 0)
	assert.Equal(t, 1, n1.Namespaces)
	assert.Equal(t, 2, n1.PodCount)
	assert.Equal(t, "A100-SXM4-80GB", n1.Model)
	assert.Equal(t, int64(71210)<<20, n1.MemUsed)
	assert.Less(t, n1.Age, time.Minute, "a node is as old as its freshest device: one that stopped reporting does not dim it")

	g1 := byCluster(ee, "gamma")
	require.Len(t, g1, 1)
	assert.Zero(t, g1[0].Have&client.GPUUtil, "no number is made up for a node that has none")
	assert.Equal(t, 4, g1[0].Devices)
	assert.Equal(t, 2, g1[0].Allocated)

	idle := list(t, []gpu.Member{alpha(t, now), gamma(t, now)}, &gpu.Opts{ByNode: true, IdleOnly: true})
	require.Len(t, idle, 1)
	assert.Equal(t, "n1", idle[0].Node)
}

func TestSecondListAsksTheSourceOnce(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "once"})
	c.Add(fakecluster.GPUNode("o1", 1))
	var n atomic.Int32
	exp := &fakecluster.GPUExporter{Readings: func() []fakecluster.GPUReading {
		n.Add(1)
		return []fakecluster.GPUReading{{Node: "o1", UUID: "u", Index: "0", Util: 5}}
	}}
	m := member(t, c, exp, `cluster="once"`)

	list(t, []gpu.Member{m}, &gpu.Opts{})
	first := n.Load()
	list(t, []gpu.Member{m}, &gpu.Opts{})
	assert.Equal(t, first, n.Load(), "the source caches: a refresh is not a query")
	assert.Equal(t, int32(4), first, "4 queries for the whole cluster")
}

func TestListScalesToManyDevices(t *testing.T) {
	const nodes, perNode = 250, 8
	c := fakecluster.New(t, fakecluster.Options{Name: "big"})
	rr := make([]fakecluster.GPUReading, 0, nodes*perNode)
	now := time.Now()
	for n := range nodes {
		name := fmt.Sprintf("node-%03d", n)
		c.Add(fakecluster.GPUNode(name, perNode), fakecluster.GPUPod("ml", "job-"+name, name, perNode, now.Add(-time.Hour)))
		for i := range perNode {
			rr = append(rr, fakecluster.GPUReading{
				Node: name, UUID: fmt.Sprintf("GPU-%d-%d", n, i), Index: fmt.Sprint(i), Model: "NVIDIA H100",
				Util: float64(i * 12), MemUsedMiB: 1000, MemFreeMiB: 79000, Temp: 60, Power: 300,
				Namespace: "ml", Pod: "job-" + name, WindowMax: 50, WindowCount: 40,
			})
		}
	}
	m := member(t, c, &fakecluster.GPUExporter{Readings: func() []fakecluster.GPUReading { return rr }}, `cluster="big"`)

	start := time.Now()
	ee := list(t, []gpu.Member{m}, &gpu.Opts{})
	took := time.Since(start)

	require.Len(t, ee, nodes*perNode)
	start = time.Now()
	list(t, []gpu.Member{m}, &gpu.Opts{})
	t.Logf("%d devices listed in %s cold, %s warm", len(ee), took, time.Since(start))
	assert.Less(t, took, 5*time.Second)
	assert.Equal(t, 4, c.RequestCount("/api/v1/namespaces/"+promNS+"/services/"), "4 queries for the cluster, none per node or device")
}

func TestLoadAddsUpAClusterForTheHeader(t *testing.T) {
	now := time.Now()
	env := &gpu.Env{Members: func() []gpu.Member { return nil }, Timeout: 5 * time.Second}
	a, g := alpha(t, now), gamma(t, now)

	sum, err := env.Load(context.Background(), &a)
	require.NoError(t, err)
	assert.Equal(t, 6, sum.Total)
	assert.Positive(t, sum.Measured)

	sum, err = env.Load(context.Background(), &g)
	require.NoError(t, err)
	assert.Equal(t, gpu.Summary{Alloc: 2, Total: 4, Devices: 4}, sum, "no source: what the API says")

	t.Run("a cluster without GPUs is not asked for them", func(t *testing.T) {
		c := fakecluster.New(t, fakecluster.Options{Name: "plain"})
		c.Add(fakecluster.Pod("default", "p"))
		var n atomic.Int32
		m := member(t, c, &fakecluster.GPUExporter{Readings: func() []fakecluster.GPUReading {
			n.Add(1)
			return nil
		}}, `cluster="plain"`)

		sum, err := env.Load(context.Background(), &m)
		require.NoError(t, err)
		assert.Zero(t, sum)
		assert.Zero(t, n.Load(), "the source is not asked")
	})

	t.Run("a cluster that is not ready fails", func(t *testing.T) {
		m := gpu.Member{Name: "down", Health: "failed"}
		_, err := env.Load(context.Background(), &m)
		require.Error(t, err)
		assert.Contains(t, err.Error(), `"down"`)
	})
}
