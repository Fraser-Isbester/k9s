// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	gpuPromNS  = "monitoring"
	gpuPromSvc = "http:prometheus-operated:9090"
)

// gpuSource has a cluster's connection ask a Prometheus behind the cluster.
func gpuSource(t *testing.T, conn client.Connection, c *fakecluster.Cluster, exp *fakecluster.GPUExporter) {
	t.Helper()

	c.SetPrometheus(gpuPromNS, gpuPromSvc, exp.Answer)
	conn.Config().SetMetricsSpec(&client.MetricsSpec{
		Name:     "prom",
		Kind:     client.PrometheusKind,
		Service:  &client.ServiceRef{Namespace: gpuPromNS, Name: "prometheus-operated", Port: "9090", Scheme: "http"},
		Matchers: `cluster="` + c.Name() + `"`,
	})
}

// gpuFleet is three clusters: alpha and beta have a source, gamma has none.
func gpuFleet(t *testing.T) *fleetEnv {
	t.Helper()

	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	now := time.Now()
	a, b, g := e.clusters["alpha"], e.clusters["beta"], e.clusters["gamma"]

	a.Add(fakecluster.GPUNode("a1", 2), fakecluster.GPUPod("ml", "train", "a1", 1, now.Add(-time.Hour)))
	b.Add(fakecluster.GPUNode("b1", 2), fakecluster.GPUPod("vision", "infer", "b1", 1, now.Add(-time.Hour)))
	g.Add(fakecluster.GPUNode("g1", 2), fakecluster.GPUPod("batch", "job", "g1", 1, now.Add(-time.Hour)))
	e.dial(t)

	exp := func(rr ...fakecluster.GPUReading) *fakecluster.GPUExporter {
		return &fakecluster.GPUExporter{Readings: func() []fakecluster.GPUReading { return rr }}
	}
	ss := e.app.Fleet().Sessions()
	for _, s := range ss {
		switch string(s.Name()) {
		case "alpha":
			gpuSource(t, s.Conn(), a, exp(
				fakecluster.GPUReading{Node: "a1", UUID: "GPU-a0", Index: "0", Model: "NVIDIA A100", Util: 96, MemUsedMiB: 40000, MemFreeMiB: 1000, Temp: 70, Power: 300, Namespace: "ml", Pod: "train", WindowMax: 99, WindowCount: 40},
				fakecluster.GPUReading{Node: "a1", UUID: "GPU-a1", Index: "1", Model: "NVIDIA A100", Util: 0, MemUsedMiB: 0, MemFreeMiB: 41000, Temp: 35, Power: 50},
			))
		case "beta":
			gpuSource(t, s.Conn(), b, exp(
				fakecluster.GPUReading{Node: "b1", UUID: "GPU-b0", Index: "0", Model: "NVIDIA L4", Util: 2, MemUsedMiB: 100, MemFreeMiB: 23000, Temp: 40, Power: 30, Namespace: "vision", Pod: "infer", WindowMax: 3, WindowCount: 40},
				fakecluster.GPUReading{Node: "b1", UUID: "GPU-b1", Index: "1", Model: "NVIDIA L4", Util: 55, MemUsedMiB: 9000, MemFreeMiB: 14000, Temp: 60, Power: 70},
			))
		}
	}

	return e
}

func gpuView(t *testing.T, e *fleetEnv, rows int) (*GPU, *Browser) {
	t.Helper()

	v := NewGPU(client.GpuGVR)
	require.NoError(t, v.Init(istioCtx(e.app)))
	b := browserOf(t, v)
	loadRows(t, b, rows)

	return v.(*GPU), b
}

// nextFlash returns the message flashed at the user.
func nextFlash(t *testing.T, a *App) model.LevelMessage {
	t.Helper()

	select {
	case m := <-a.Flash().Channel():
		return m
	case <-time.After(5 * time.Second):
		t.Fatal("nothing flashed")
	}

	return model.LevelMessage{}
}

func TestGPUView(t *testing.T) {
	e := gpuFleet(t)
	g, b := gpuView(t, e, 6)

	rows := fieldsOf(b)
	require.Len(t, rows, 6)
	hdr := b.GetModel().Peek().Header()
	assert.Equal(t, model1.ClusterColName, hdr[len(hdr)-2].Name, "before the age")

	busy := rows[pathOf("alpha", "a1|0|ml/train")]
	require.NotNil(t, busy)
	assert.Equal(t, []string{"a1", "0", "A100", "96%", "39.1/40Gi", "98%", "70°C", "300W", "ml", "train", "", "alpha", busy[12]}, busy)

	idle := rows[pathOf("beta", "b1|0|vision/infer")]
	require.NotNil(t, idle)
	assert.Equal(t, "infer", idle[9])
	assert.Equal(t, "idle", idle[10], "allocated, and under the threshold for the whole window")

	made := rows[pathOf("gamma", "g1|#0|batch/job")]
	require.NotNil(t, made, "%v", rowIDs(b))
	assert.Equal(t, []string{"g1", "-", "", "", "", "", "", "", "batch", "job", "n/a", "gamma", "n/a"}, made)

	t.Run("title", func(t *testing.T) {
		assert.Equal(t, "6 · alloc 3/6 · util 38% · idle 1 · no GPU metrics: gamma", g.countText(6))
	})

	t.Run("busiest first, what is not known last", func(t *testing.T) {
		var utilCol int
		for c := range b.GetColumnCount() {
			if strings.Contains(b.GetCell(0, c).Text, "UTIL") {
				utilCol = c
			}
		}
		var utils []string
		for r := 1; r < b.GetRowCount(); r++ {
			utils = append(utils, b.GetCell(r, utilCol).Text)
		}
		assert.Equal(t, []string{"96%", "55%", "2%", "0%", "n/a", "n/a"}, utils)
	})
}

func TestGPUViewSingleCluster(t *testing.T) {
	e := newFleetApp(t, false, "alpha")
	now := time.Now()
	c := e.clusters["alpha"]
	c.Add(fakecluster.GPUNode("a1", 2), fakecluster.GPUPod("ml", "train", "a1", 1, now.Add(-time.Hour)))

	g, b := gpuView(t, e, 2)

	hdr := b.GetModel().Peek().Header()
	assert.Equal(t, "NODE", hdr[0].Name, "no cluster column")
	rows := fieldsOf(b)
	require.Len(t, rows, 2)
	assert.Equal(t, []string{"a1", "-", "", "", "", "", "", "", "ml", "train", "n/a", "n/a"}, rows["a1|#0|ml/train"])
	assert.Equal(t, "2 · alloc 1/2 · util n/a · idle n/a · no GPU metrics source configured", g.countText(2))
}

func TestGPUViewToggles(t *testing.T) {
	e := gpuFleet(t)
	g, b := gpuView(t, e, 6)

	g.idleCmd(nil)
	eventually(t, "idle only", func() bool { return b.GetModel().Peek().RowCount() == 1 })
	assert.Equal(t, []string{pathOf("beta", "b1|0|vision/infer")}, rowIDs(b))
	assert.Contains(t, g.countText(1), "idle only")

	g.idleCmd(nil)
	g.groupCmd(nil)
	// The view's own watch lists again: nothing here asks for it.
	eventually(t, "a row per node", func() bool { return b.GetModel().Peek().RowCount() == 3 })
	md := b.GetModel().Peek()
	b.UpdateUI(b.Update(md, false), md)
	rows := fieldsOf(b)
	a1 := rows[pathOf("alpha", "a1")]
	require.NotNil(t, a1, "%v", rowIDs(b))
	assert.Equal(t, []string{"a1", "1/2", "A100", "48%", "39.1/80.1Gi", "49%", "70°C", "350W", "ml", "train", "0 idle", "alpha", a1[12]}, a1)
	assert.Contains(t, g.countText(3), "3 nodes")
	g1 := rows[pathOf("gamma", "g1")]
	assert.Empty(t, g1[3], "a node without numbers shows none")
}

func TestGPUEnterShowsTheHolderOnItsCluster(t *testing.T) {
	e := gpuFleet(t)
	g, b := gpuView(t, e, 6)
	a := e.app
	path := pathOf("beta", "b1|0|vision/infer")
	selectPath(t, b, path)

	g.enter(a, nil, nil, path)

	top, ok := a.Content.Top().(ResourceViewer)
	require.True(t, ok, "%T", a.Content.Top())
	assert.Equal(t, "Pod", top.Name())
	ctx := top.GetContextFn()(context.Background())
	assert.Equal(t, "beta", ctx.Value(internal.KeyClusterPin), "pinned to the holder's cluster")
	ns, own := browserOf(t, top).ownNamespace()
	assert.True(t, own)
	assert.Equal(t, "vision", ns)
	assert.Equal(t, `(^|\s)infer(\s|$)`, browserOf(t, top).CmdBuff().GetText())
}

func TestGPUEnterRefuses(t *testing.T) {
	e := gpuFleet(t)
	g, _ := gpuView(t, e, 6)
	a := e.app
	before := a.Content.Top()

	t.Run("free device", func(t *testing.T) {
		g.enter(a, nil, nil, pathOf("alpha", "a1|1|"))
		assert.Equal(t, before, a.Content.Top())
		m := nextFlash(t, a)
		assert.Equal(t, model.FlashWarn, m.Level)
		assert.Contains(t, m.Text, "a1/1")
		assert.Contains(t, m.Text, "is not allocated to a pod")
	})

	t.Run("unknown cluster", func(t *testing.T) {
		g.enter(a, nil, nil, pathOf("nowhere", "n|0|ml/p"))
		assert.Equal(t, before, a.Content.Top(), "it is not shown on another cluster")
		m := nextFlash(t, a)
		assert.Equal(t, model.FlashErr, m.Level)
		assert.Contains(t, m.Text, `"nowhere"`)
	})
}

func TestGPUEnterOnANodeShowsItsPods(t *testing.T) {
	e := gpuFleet(t)
	g, b := gpuView(t, e, 6)
	g.groupCmd(nil)
	eventually(t, "nodes", func() bool {
		loadRows(t, b, 1)
		return b.GetModel().Peek().RowCount() == 3
	})
	a := e.app

	g.enter(a, nil, nil, pathOf("gamma", "g1"))

	top, ok := a.Content.Top().(ResourceViewer)
	require.True(t, ok)
	assert.Equal(t, "Pod", top.Name())
	ctx := top.GetContextFn()(context.Background())
	assert.Equal(t, "gamma", ctx.Value(internal.KeyClusterPin))
	assert.Equal(t, "spec.nodeName=g1", ctx.Value(internal.KeyFields))
}

func TestGPUViewFailsVisiblyOnAMemberThatIsDown(t *testing.T) {
	e := gpuFleet(t)
	e.clusters["gamma"].SetReachable(false)
	g, b := gpuView(t, e, 4)

	assert.Len(t, fieldsOf(b), 4)
	txt := g.countText(4)
	assert.Contains(t, txt, "!gamma")
}

// a source that mixes the clusters it holds is told, and its numbers are not shown.
func TestGPUViewMultiClusterSourceWithoutMatchers(t *testing.T) {
	e := gpuFleet(t)
	for _, s := range e.app.Fleet().Sessions() {
		if string(s.Name()) == "beta" {
			s.Conn().Config().SetMetricsSpec(&client.MetricsSpec{
				Name:    "prom",
				Kind:    client.PrometheusKind,
				Service: &client.ServiceRef{Namespace: gpuPromNS, Name: "prometheus-operated", Port: "9090", Scheme: "http"},
			})
			e.clusters["beta"].SetPrometheus(gpuPromNS, gpuPromSvc, (&fakecluster.GPUExporter{
				MultiCluster: true,
				Readings:     func() []fakecluster.GPUReading { return nil },
			}).Answer)
		}
	}
	g, b := gpuView(t, e, 6)

	assert.Contains(t, g.countText(6), "!beta")
	rows := fieldsOf(b)
	assert.Empty(t, rows[pathOf("beta", "b1|#0|vision/infer")][3])
}

func TestGPURowsAreNotCachedAcrossRefreshes(t *testing.T) {
	e := gpuFleet(t)
	_, b := gpuView(t, e, 6)
	id := pathOf("alpha", "a1|0|ml/train")
	before := fieldsOf(b)[id][3]

	// What the exporter says changes: the next listing says so too.
	for _, s := range e.app.Fleet().Sessions() {
		if string(s.Name()) == "alpha" {
			s.Conn().Config().SetMetricsSpec(&client.MetricsSpec{
				Name:    "prom2",
				Kind:    client.PrometheusKind,
				Service: &client.ServiceRef{Namespace: gpuPromNS, Name: "prometheus-operated", Port: "9090", Scheme: "http"},
			})
		}
	}
	e.clusters["alpha"].SetPrometheus(gpuPromNS, gpuPromSvc, (&fakecluster.GPUExporter{Readings: func() []fakecluster.GPUReading {
		return []fakecluster.GPUReading{{Node: "a1", UUID: "GPU-a0", Index: "0", Util: 11, Namespace: "ml", Pod: "train"}}
	}}).Answer)
	eventually(t, "new numbers", func() bool {
		loadRows(t, b, 1)
		f := fieldsOf(b)[id]
		return len(f) > 3 && f[3] == "11%"
	})
	assert.Equal(t, "96%", before)
}
