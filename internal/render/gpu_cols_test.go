// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package render_test

import (
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	cfg "github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
)

const gib = 1 << 30

func gpuPod(name string, util float64, mem int64, cols bool) *render.PodWithMetrics {
	raw := fakecluster.GPUPod("ml", name, "gpu-1", 2, time.Now().Add(-time.Hour))
	raw.SetResourceVersion("7")
	pwm := &render.PodWithMetrics{Raw: raw, GPUCols: cols}
	if cols {
		pwm.GPU = &client.PodGPU{Devices: 2, Measured: 2, UtilSum: 2 * util, MemKnown: true, MemUsed: mem}
	}

	return pwm
}

// gpuCells returns what a rendered row shows under the given columns.
func gpuCells(t *testing.T, h model1.Header, r *model1.Row, cols ...string) []string {
	t.Helper()

	require.Len(t, r.Fields, len(h), "a row has a cell for every column of the header")
	out := make([]string, 0, len(cols))
	for _, c := range cols {
		i, ok := h.IndexOf(c, true)
		require.True(t, ok, "column %s", c)
		out = append(out, r.Fields[i])
	}

	return out
}

func names(h model1.Header) []string {
	out := make([]string, len(h))
	for i := range h {
		out[i] = h[i].Name
	}

	return out
}

// refresh renders objects the way a table does: with a renderer made for the
// refresh, and the cache of the table.
func refresh(t *testing.T, r model1.Renderer, c *model1.RenderCache, oo ...runtime.Object) (model1.Header, model1.Rows) {
	t.Helper()

	rows, hdr, err := model1.RenderRows("", r, oo, c, time.Now(), time.Minute)
	require.NoError(t, err)

	return hdr, rows
}

func TestPodGPUColumns(t *testing.T) {
	hdr, rows := refresh(t, render.NewPod(), nil, gpuPod("train", 73.4, 12*gib, true))
	assert.Equal(t, []string{"GPU", "GPU%", "GMEM", "AGE"}, names(hdr)[len(hdr)-4:], "before the age")
	assert.Equal(t, []string{"2", "73%", "12Gi"}, gpuCells(t, hdr, &rows[0], "GPU", "GPU%", "GMEM"))

	t.Run("unknown is n/a, never zero", func(t *testing.T) {
		pwm := gpuPod("train", 0, 0, true)
		pwm.GPU = nil
		hdr, rows := refresh(t, render.NewPod(), nil, pwm)
		assert.Equal(t, []string{"2", "n/a", "n/a"}, gpuCells(t, hdr, &rows[0], "GPU", "GPU%", "GMEM"))

		pwm.GPU = &client.PodGPU{Devices: 1}
		hdr, rows = refresh(t, render.NewPod(), nil, pwm)
		assert.Equal(t, []string{"2", "n/a", "n/a"}, gpuCells(t, hdr, &rows[0], "GPU", "GPU%", "GMEM"))
	})

	t.Run("a pod that asks for no GPU has nothing to tell", func(t *testing.T) {
		plain := &render.PodWithMetrics{Raw: fakecluster.GenPods(1, 1, 1)[0], GPUCols: true}
		hdr, rows := refresh(t, render.NewPod(), nil, plain, gpuPod("train", 10, gib, true))
		assert.Equal(t, []string{"", "", ""}, gpuCells(t, hdr, &rows[0], "GPU", "GPU%", "GMEM"))
	})

	t.Run("a cluster without GPUs has no such columns", func(t *testing.T) {
		hdr, rows := refresh(t, render.NewPod(), nil, gpuPod("train", 0, 0, false))
		assert.Equal(t, names(render.NewPod().Header("")), names(hdr))
		assert.Len(t, rows[0].Fields, len(hdr))
		assert.NotContains(t, names(hdr), "GPU%")
	})

	t.Run("custom columns are the user's", func(t *testing.T) {
		r := render.NewPod()
		r.SetViewSetting(&cfg.ViewSetting{Columns: []string{"NAME", "STATUS"}})
		hdr, rows := refresh(t, r, nil, gpuPod("train", 10, gib, true))
		assert.Equal(t, []string{"NAME", "STATUS"}, names(hdr)[:2])
		assert.NotContains(t, names(hdr), "GPU%")
		assert.Len(t, rows[0].Fields, len(hdr))
	})
}

// The header of a table is the header of its rows, also when none of them is
// rendered again.
func TestPodGPUColumnsOfCachedRows(t *testing.T) {
	c := model1.NewRenderCache()
	oo := []runtime.Object{gpuPod("a", 50, 8*gib, true), gpuPod("b", 20, 4*gib, true)}
	oo[1].(*render.PodWithMetrics).Raw.SetName("b")

	want, first := refresh(t, render.NewPod(), c, oo...)
	require.Contains(t, names(want), "GPU%")
	require.Equal(t, 2, c.Len())

	// A refresh with a renderer that renders nothing, as the table makes one
	// for every refresh.
	r := &countingPod{Pod: render.NewPod()}
	hdr, second := refresh(t, r, c, oo...)
	assert.Zero(t, r.rendered, "every row came from the cache")
	assert.Equal(t, names(want), names(hdr), "the header has the GPU columns")
	for i := range second {
		assert.Equal(t, first[i].Fields, second[i].Fields)
		assert.Len(t, second[i].Fields, len(hdr))
	}

	t.Run("a reading that changes repaints its row", func(t *testing.T) {
		oo[0] = gpuPod("a", 91, 8*gib, true)
		r := &countingPod{Pod: render.NewPod()}
		hdr, rows := refresh(t, r, c, oo...)
		assert.Equal(t, 1, r.rendered, "the row of a, and no other")
		assert.Equal(t, "91%", gpuCells(t, hdr, &rows[0], "GPU%")[0])
		assert.Equal(t, "20%", gpuCells(t, hdr, &rows[1], "GPU%")[0])
	})

	t.Run("a reading that reads the same does not", func(t *testing.T) {
		oo[0] = gpuPod("a", 91.2, 8*gib, true)
		r := &countingPod{Pod: render.NewPod()}
		refresh(t, r, c, oo...)
		assert.Zero(t, r.rendered)
	})

	t.Run("a cluster that gets GPUs repaints its rows, one that loses them too", func(t *testing.T) {
		rc := model1.NewRenderCache()
		plain := gpuPod("a", 0, 0, false)
		hdr, rows := refresh(t, render.NewPod(), rc, plain)
		assert.NotContains(t, names(hdr), "GPU%")
		assert.Len(t, rows[0].Fields, len(hdr))

		hdr, rows = refresh(t, render.NewPod(), rc, gpuPod("a", 5, gib, true))
		assert.Contains(t, names(hdr), "GPU%")
		assert.Equal(t, "5%", gpuCells(t, hdr, &rows[0], "GPU%")[0])

		hdr, rows = refresh(t, render.NewPod(), rc, plain)
		assert.NotContains(t, names(hdr), "GPU%")
		assert.Len(t, rows[0].Fields, len(hdr))
	})

	t.Run("no pods, no GPU columns", func(t *testing.T) {
		hdr, _ := refresh(t, render.NewPod(), c)
		assert.NotContains(t, names(hdr), "GPU%")
	})
}

// countingPod counts the rows it renders.
type countingPod struct {
	*render.Pod
	rendered int
}

func (c *countingPod) Render(o any, ns string, r *model1.Row) error {
	c.rendered++

	return c.Pod.Render(o, ns, r)
}

func gpuNode(name string, total, alloc int, util float64, cols bool) *render.NodeWithMetrics {
	raw := fakecluster.GPUNode(name, total)
	raw.SetResourceVersion("3")
	nwm := &render.NodeWithMetrics{Raw: raw, GPUCols: cols, PodCount: -1}
	if cols {
		nwm.GPU = &client.NodeGPU{Total: total, Alloc: alloc}
		if util >= 0 {
			nwm.GPU.Measured, nwm.GPU.UtilSum = 2, 2*util
			nwm.GPU.MemKnown, nwm.GPU.MemUsed, nwm.GPU.MemTotal = true, 12*gib, 48*gib
		}
	}

	return nwm
}

func TestNodeGPUColumns(t *testing.T) {
	c := model1.NewRenderCache()
	cpu := &render.NodeWithMetrics{Raw: fakecluster.GPUNode("cpu-1", 0), GPUCols: true, PodCount: -1}
	cpu.Raw.SetResourceVersion("1")
	nodes := []runtime.Object{gpuNode("gpu-1", 8, 6, 41.6, true), cpu}

	hdr, rows := refresh(t, new(render.Node), c, nodes...)
	assert.Equal(t, []string{"GPU", "GPU%", "GMEM%", "AGE"}, names(hdr)[len(hdr)-4:])
	assert.Equal(t, []string{"6/8", "42%", "25%"}, gpuCells(t, hdr, &rows[0], "GPU", "GPU%", "GMEM%"))
	assert.Equal(t, []string{"", "", ""}, gpuCells(t, hdr, &rows[1], "GPU", "GPU%", "GMEM%"), "a node without GPUs")

	t.Run("unknown is n/a", func(t *testing.T) {
		hdr, rows := refresh(t, new(render.Node), nil, gpuNode("gpu-1", 8, 6, -1, true))
		assert.Equal(t, []string{"6/8", "n/a", "n/a"}, gpuCells(t, hdr, &rows[0], "GPU", "GPU%", "GMEM%"))
	})

	t.Run("cached rows keep the columns, a new reading repaints", func(t *testing.T) {
		hdr, rows := refresh(t, new(render.Node), c, nodes...)
		assert.Contains(t, names(hdr), "GPU%")
		assert.Equal(t, "42%", gpuCells(t, hdr, &rows[0], "GPU%")[0])

		nodes[0] = gpuNode("gpu-1", 8, 6, 77, true)
		hdr, rows = refresh(t, new(render.Node), c, nodes...)
		assert.Equal(t, "77%", gpuCells(t, hdr, &rows[0], "GPU%")[0])
	})

	t.Run("the older GPU columns are for wide", func(t *testing.T) {
		hdr, _ := refresh(t, new(render.Node), nil, gpuNode("gpu-1", 8, 6, 41.6, true))
		wide := func(name string) bool {
			i, ok := hdr.IndexOf(name, true)
			require.True(t, ok, name)

			return hdr[i].Wide
		}
		for _, n := range []string{"GPU/A", "GPU/C", "SH-GPU/A", "SH-GPU/C"} {
			assert.True(t, wide(n), n)
		}
		for _, n := range []string{"GPU", "GPU%", "GMEM%"} {
			assert.False(t, wide(n), n)
		}
	})

	t.Run("a cluster without GPUs looks as before", func(t *testing.T) {
		hdr, rows := refresh(t, new(render.Node), nil, gpuNode("n1", 0, 0, 0, false))
		assert.Equal(t, names(new(render.Node).Header("")), names(hdr))
		assert.Len(t, rows[0].Fields, len(hdr))
		for _, n := range []string{"GPU/A", "GPU/C", "SH-GPU/A", "SH-GPU/C"} {
			i, ok := hdr.IndexOf(n, false)
			require.True(t, ok, "%s is shown without wide", n)
			assert.False(t, hdr[i].Wide, n)
		}
	})
}
