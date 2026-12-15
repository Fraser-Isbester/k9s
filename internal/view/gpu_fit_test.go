// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"testing"
	"time"

	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/mattn/go-runewidth"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
)

func TestFitTitleTellsLessToFit(t *testing.T) {
	g, _ := gpuView(t, gpuFleet(t), 6)
	sum, _, _ := g.stats.Snapshot()
	g.stats.Set(&sum, []string{"eu-west-1-prod", "eu-west-2-prod"}, nil, render.DefaultGPULimits())
	vv := g.titleVariants(6)
	require.Len(t, vv, 6)

	assert.Equal(t, "6 · alloc 3/6 · util 38% · idle 1 · 1 zombie · no GPU metrics: eu-west-1-prod,eu-west-2-prod", vv[0])
	for _, w := range []int{200, 120, 100, 90, 80, 60, 40} {
		got := fitTitle(vv, w)
		if runewidth.StringWidth(got) > w-titleChrome {
			assert.Equal(t, vv[len(vv)-1], got, "width %d: what does not fit tells the least", w)
		}
		t.Logf("%3d %s", w, got)
	}
	assert.Equal(t, vv[0], fitTitle(vv, 200))
	assert.Equal(t, vv[0], fitTitle(vv, 0), "everything while the width is not known")
	assert.Equal(t, "6 · alloc 3/6 · util 38% · idle 1 · 1 zombie · no metrics: 2", fitTitle(vv, 80))
}

func TestFitTitleKeepsWhatFailed(t *testing.T) {
	e := gpuFleet(t)
	e.clusters["gamma"].SetReachable(false)
	g, _ := gpuView(t, e, 4)

	assert.Contains(t, fitTitle(g.titleVariants(4), 80), "!gamma", "a cluster that failed is named, if it fits")
}

// gpuTable returns the table of the devices of three clusters, and a column
// that has to go for it to fit.
func gpuTable(t *testing.T, g *GPU) *model1.TableData {
	t.Helper()

	var (
		r  render.GPU
		oo []runtime.Object
	)
	for _, n := range []string{"alpha", "bravo", "charlie"} {
		oo = append(oo, &render.GPUEntry{
			Name: n, Cluster: n, Fleet: true, Node: "gpu-node-" + n, Index: "0", Model: "A100",
			Namespace: "ml", Pod: "train-" + n,
		})
	}
	rows, hdr, err := model1.RenderRows("", &r, oo, nil, time.Now(), 0)
	require.NoError(t, err)
	data := model1.NewTableData(g.GVR())
	data.Update(rows)
	data.SetHeader("", hdr)

	return data
}

func hidden(h model1.Header) []string {
	var out []string
	for i := range h {
		if h[i].Hide {
			out = append(out, h[i].Name)
		}
	}

	return out
}

func TestFitColumnsOnTheFirstDraw(t *testing.T) {
	g, _ := gpuView(t, gpuFleet(t), 6)

	for _, tc := range []struct {
		width int
		want  []string
	}{
		{width: 0},
		{width: 200},
		{width: 80, want: []string{"MODEL", "TENSOR%", "TEMP", "POWER", "TOPOLOGY"}},
		{width: 60, want: []string{"MODEL", "TENSOR%", "HBM", "TEMP", "POWER", "TOPOLOGY", "AGE"}},
	} {
		data := gpuTable(t, g)
		fitColumns(data, tc.width, gpuDropOrder)
		assert.Equal(t, tc.want, hidden(data.Header()), "width %d, before anything was drawn", tc.width)
	}

	t.Run("the screen it is drawn on tells the width", func(t *testing.T) {
		data := gpuTable(t, g)
		g.fit(data)
		assert.Empty(t, hidden(data.Header()), "no draw yet: nothing is known of the screen")
	})
}
