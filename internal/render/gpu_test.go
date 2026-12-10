// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package render_test

import (
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func init() {
	model1.PendingColor = tcell.ColorOrange
}

const allReadings = client.GPUUtil | client.GPUMemUsed | client.GPUMemTotal | client.GPUTemp | client.GPUPower

func busyGPU() *render.GPUEntry {
	return &render.GPUEntry{
		Name: "use1", Cluster: "us-east", Fleet: true,
		Node: "n1", Index: "3", Model: "A100-SXM4-80GB",
		Have: allReadings, Util: 87.4, MemUsed: 12<<30 + 300<<20, MemTotal: 24 << 30, TempC: 71.2, PowerW: 215.4,
		Namespace: "ml", Pod: "train-1", Idle: render.GPUBusy,
		Sampled: time.Now(), Age: 7 * time.Second,
	}
}

func renderGPU(t *testing.T, g *render.GPU, e *render.GPUEntry) model1.Row {
	t.Helper()

	r := model1.NewRow(0)
	require.NoError(t, g.Render(e, "", &r))

	return r
}

func TestGPUDeviceRow(t *testing.T) {
	var g render.GPU
	r := renderGPU(t, &g, busyGPU())

	assert.Equal(t, "use1\x1fn1|3|ml/train-1", r.ID)
	assert.Equal(t, "use1", r.Cluster)
	assert.Equal(t, model1.Fields{
		"n1", "3", "A100-SXM4-80GB", "87%", "12.3/24Gi", "51%", "71°C", "215W", "ml", "train-1", "", "us-east", "7s",
	}, r.Fields)

	h := g.Header("")
	require.Len(t, h, len(r.Fields))
	assert.Equal(t, model1.ClusterColName, h[len(h)-2].Name, "before the age")
	for _, c := range []string{"GPU", "UTIL", "MEM", "%MEM", "TEMP", "POWER", "AGE"} {
		i, ok := h.IndexOf(c, true)
		require.True(t, ok, c)
		assert.Equal(t, tview.AlignRight, h[i].Align, "%s is right aligned", c)
	}
}

func TestGPUSingleClusterHasNoClusterColumn(t *testing.T) {
	var g render.GPU
	e := busyGPU()
	e.Fleet = false
	r := renderGPU(t, &g, e)

	assert.Equal(t, "n1|3|ml/train-1", r.ID, "a path that is not qualified")
	assert.Empty(t, r.Cluster)
	h := g.Header("")
	require.Len(t, h, len(r.Fields))
	assert.Equal(t, "NODE", h[0].Name)
}

func TestGPUUnknownIsNeverZero(t *testing.T) {
	var g render.GPU
	e := &render.GPUEntry{Name: "c", Cluster: "c", Node: "n9", NodeUnmatched: true, Seq: 2, AllocOnly: true, Idle: render.GPUIdleUnknown, Namespace: "ml", Pod: "job", Shared: 2, Fleet: true}
	r := renderGPU(t, &g, e)

	assert.Equal(t, "c\x1fn9|#2|ml/job", r.ID)
	assert.Equal(t, model1.Fields{"n9?", "-", "", "", "", "", "", "", "ml", "job +2", "n/a", "c", "n/a"}, r.Fields)

	e.Have = client.GPUMemUsed
	e.MemUsed = 3 << 30
	assert.Equal(t, "3Gi", renderGPU(t, &g, e).Fields[4], "a total that is not known is not made up")
}

func TestGPUUnknownIsBlankAndShownAsNA(t *testing.T) {
	var g render.GPU
	h := g.Header("")
	for _, c := range []string{"UTIL", "MEM", "%MEM", "TEMP", "POWER"} {
		i, ok := h.IndexOf(c, true)
		require.True(t, ok, c)
		require.NotNil(t, h[i].Decorator, c)
		assert.Equal(t, "n/a", h[i].Decorator(""), c)
		assert.Equal(t, "87%", h[i].Decorator("87%"), c)
	}
}

func TestGPUMemoryUnits(t *testing.T) {
	uu := map[string]struct {
		used, total int64
		e           string
	}{
		"gi":         {12<<30 + 300<<20, 24 << 30, "12.3/24Gi"},
		"zero":       {0, 80 << 30, "0/80Gi"},
		"large used": {112 << 30, 141 << 30, "112/141Gi"},
		"mi":         {512 << 20, 1000 << 20, "512/1000Mi"},
		"ti":         {1 << 40, 2 << 40, "1/2Ti"},
		"fraction":   {1<<30 + 100<<20, 40 << 30, "1.1/40Gi"},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			var g render.GPU
			e := busyGPU()
			e.MemUsed, e.MemTotal = u.used, u.total
			assert.Equal(t, u.e, renderGPU(t, &g, e).Fields[4])
		})
	}
}

func TestGPUGroupRow(t *testing.T) {
	var g render.GPU
	e := &render.GPUEntry{
		Name: "use1", Cluster: "us-east", Fleet: true, Node: "n1", Group: true, Model: "A100",
		Devices: 8, Allocated: 6, IdleCount: 2, Namespaces: 2, Pods: 3,
		Have: allReadings, Util: 41.5, MemUsed: 100 << 30, MemTotal: 640 << 30, TempC: 77, PowerW: 1800,
		Sampled: time.Now(), Age: 2 * time.Minute,
	}
	r := renderGPU(t, &g, e)

	assert.Equal(t, "use1\x1fn1", r.ID)
	assert.Equal(t, model1.Fields{
		"n1", "6/8", "A100", "42%", "100/640Gi", "16%", "77°C", "1800W", "2 ns", "3 pods", "2 idle", "us-east", "2m",
	}, r.Fields)
}

func TestGPUGroupIdle(t *testing.T) {
	var g render.GPU
	idle := func(e render.GPUEntry) string {
		e.Group, e.Node = true, "n"
		return renderGPU(t, &g, &e).Fields[10]
	}

	assert.Equal(t, "2 idle", idle(render.GPUEntry{Allocated: 4, IdleCount: 2}))
	assert.Equal(t, "0 idle", idle(render.GPUEntry{}), "nothing is allocated: nothing idles")
	assert.Equal(t, "?", idle(render.GPUEntry{Allocated: 2, IdleUnknown: 2}), "no telling")
	assert.Equal(t, "1? idle", idle(render.GPUEntry{Allocated: 4, IdleCount: 1, IdleUnknown: 1}))
}

func TestGPUColorer(t *testing.T) {
	uu := map[string]struct {
		mut func(*render.GPUEntry)
		e   tcell.Color
	}{
		"normal":      {func(*render.GPUEntry) {}, model1.StdColor},
		"hot":         {func(e *render.GPUEntry) { e.Util = 93 }, model1.PendingColor},
		"just hot":    {func(e *render.GPUEntry) { e.Util = 90 }, model1.PendingColor},
		"just not":    {func(e *render.GPUEntry) { e.Util = 89 }, model1.StdColor},
		"warm":        {func(e *render.GPUEntry) { e.TempC = 80 }, model1.PendingColor},
		"overheating": {func(e *render.GPUEntry) { e.TempC = 91 }, model1.ErrColor},
		"idle":        {func(e *render.GPUEntry) { e.Idle = render.GPUIdling; e.Util = 0 }, model1.HighlightColor},
		"stale":       {func(e *render.GPUEntry) { e.Sampled = time.Now().Add(-time.Hour); e.TempC = 95 }, model1.CompletedColor},
		"no numbers": {func(e *render.GPUEntry) {
			e.Have, e.Sampled, e.AllocOnly = 0, time.Time{}, true
		}, model1.CompletedColor},
	}

	var g render.GPU
	f := g.ColorerFunc()
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			e := busyGPU()
			u.mut(e)
			r := renderGPU(t, &g, e)
			assert.Equal(t, u.e, f("", g.Header(""), &model1.RowEvent{Row: r}))
		})
	}

	t.Run("thresholds are the caller's", func(t *testing.T) {
		l := render.DefaultGPULimits()
		l.UtilHot, l.TempCrit = 50, 70
		r := renderGPU(t, &g, busyGPU())
		assert.Equal(t, model1.ErrColor, render.GPUColorer(func() render.GPULimits { return l })("", g.Header(""), &model1.RowEvent{Row: r}))
	})
}

// A refresh is made up anew: the cells follow the utilization, with nothing
// kept from the previous one.
func TestGPURefreshesFollowTheNumbers(t *testing.T) {
	var g render.GPU
	e := busyGPU()
	first := renderGPU(t, &g, e)

	e2 := *e
	e2.Util, e2.TempC, e2.MemUsed = 12, 40, 1<<30
	second := renderGPU(t, &g, &e2)

	assert.Equal(t, first.ID, second.ID, "the same device")
	assert.NotEqual(t, first.Fields, second.Fields)
	assert.Equal(t, "12%", second.Fields[3])
	assert.Equal(t, "40°C", second.Fields[6])
	assert.Equal(t, "1/24Gi", second.Fields[4])
}

func TestGPUPaths(t *testing.T) {
	ns, pod := render.GPUPod("use1\x1fn1|3|ml/train-1")
	assert.Equal(t, "ml", ns)
	assert.Equal(t, "train-1", pod)
	ns, pod = render.GPUPod("n1|3|")
	assert.Empty(t, ns+pod)
	ns, pod = render.GPUPod("use1\x1fn1")
	assert.Empty(t, ns+pod, "a node")
	assert.Equal(t, "n1", render.GPUNode("use1\x1fn1|3|ml/p"))
	assert.Equal(t, "n1", render.GPUNode("n1"))
}

func TestGPURejectsOtherObjects(t *testing.T) {
	var g render.GPU
	r := model1.NewRow(0)
	require.Error(t, g.Render(&render.MeshEntry{}, "", &r))
}
