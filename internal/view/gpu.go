// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"sync/atomic"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/gpu"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
	"github.com/mattn/go-runewidth"
)

// GPU presents the GPUs of the clusters of the fleet: how busy they are, and
// which pod holds them.
type GPU struct {
	ResourceViewer

	byNode   atomic.Bool
	idleOnly atomic.Bool
	stats    gpu.Stats
}

// NewGPU returns a new viewer.
func NewGPU(gvr *client.GVR) ResourceViewer {
	g := GPU{ResourceViewer: NewBrowser(gvr)}
	g.GetTable().SetEnterFn(g.enter)
	g.GetTable().SetCountFn(g.countText)
	g.GetTable().SetDecorateFn(g.fit)
	g.SetContextFn(g.gpuContext)
	g.AddBindKeysFn(g.bindKeys)
	// What works hardest first.
	g.GetTable().SetSortCol("UTIL", false)

	return &g
}

// Init initializes the viewer.
func (g *GPU) Init(ctx context.Context) error {
	if err := g.ResourceViewer.Init(ctx); err != nil {
		return err
	}
	// The thresholds are the ones of the clusters' configuration, which the
	// renderer does not know.
	g.GetTable().SetColorerFn(render.GPUColorer(g.stats.Limits))

	return nil
}

// gpuDropOrder lists the columns to leave out, the first ones first, when the
// table is wider than the screen.
var gpuDropOrder = []string{"MODEL", "%MEM", "POWER", "AGE", "NAMESPACE"}

// fit leaves out the columns that don't fit the width of the table, the least
// telling first: a table that scrolls sideways hides the pod that holds a GPU.
func (g *GPU) fit(data *model1.TableData) {
	hdr := data.Header()
	for _, name := range gpuDropOrder {
		if i, ok := hdr.IndexOf(name, true); ok {
			hdr[i].Hide = false
		}
	}
	_, _, width, _ := g.GetTable().GetInnerRect()
	if width <= 0 {
		return
	}

	// A column is as wide as its widest cell, the sort arrow and a gap.
	widths := make([]int, len(hdr))
	for i := range hdr {
		widths[i] = runewidth.StringWidth(hdr[i].Name) + 2
	}
	data.RowsRange(func(_ int, re model1.RowEvent) bool {
		for i, f := range re.Row.Fields {
			if i >= len(hdr) {
				break
			}
			if f == "" && hdr[i].Decorator != nil {
				f = hdr[i].Decorator(f)
			}
			widths[i] = max(widths[i], runewidth.StringWidth(f)+1)
		}

		return true
	})
	total := 0
	for i := range hdr {
		total += widths[i]
	}

	for _, name := range gpuDropOrder {
		if total <= width {
			return
		}
		if i, ok := hdr.IndexOf(name, true); ok {
			hdr[i].Hide = true
			total -= widths[i]
		}
	}
}

func (g *GPU) bindKeys(aa *ui.KeyActions) {
	aa.Bulk(ui.KeyMap{
		ui.KeyShiftG: ui.NewKeyAction("Group By Node", g.groupCmd, true),
		ui.KeyI:      ui.NewKeyAction("Toggle Idle Only", g.idleCmd, true),
		ui.KeyShiftU: ui.NewKeyAction("Sort Util", g.GetTable().SortColCmd("UTIL", false), false),
		ui.KeyShiftT: ui.NewKeyAction("Sort Temp", g.GetTable().SortColCmd("TEMP", false), false),
	})
}

// gpuContext hands the model the clusters to ask, and what to show.
func (g *GPU) gpuContext(ctx context.Context) context.Context {
	ctx = gpu.WithEnv(ctx, g.App().gpuEnv())

	return gpu.WithOpts(ctx, &gpu.Opts{
		ByNode:   g.byNode.Load(),
		IdleOnly: g.idleOnly.Load(),
		Stats:    &g.stats,
	})
}

// countText is what the title counts: the devices or nodes shown, what they
// add up to, and what could not be told or read.
func (g *GPU) countText(rows int64) string {
	sum, noSource, failed := g.stats.Snapshot()
	unit := ""
	if g.byNode.Load() {
		unit = " nodes"
	}
	parts := []string{render.AsThousands(rows) + unit, sum.Text()}
	if g.idleOnly.Load() {
		parts = append(parts, "idle only")
	}

	members := g.App().gpuMembers()
	switch {
	case len(noSource) > 0 && len(noSource) == len(members):
		parts = append(parts, "no GPU metrics source configured")
	case len(noSource) > 0:
		parts = append(parts, "no GPU metrics: "+strings.Join(noSource, ","))
	}
	txt := strings.Join(parts, " · ")

	switch {
	case len(failed) == 1 && len(members) == 1:
		txt += " !" + failed[0].Name + ": " + shorten(failed[0].Err.Error())
	case len(failed) > 0:
		names := make([]string, len(failed))
		for i := range failed {
			names[i] = failed[i].Name
		}
		txt += " !" + strings.Join(names, ",")
	}

	return txt
}

func (g *GPU) groupCmd(*tcell.EventKey) *tcell.EventKey {
	on := !g.byNode.Load()
	g.byNode.Store(on)
	if on {
		g.App().Flash().Info("Showing a row per node")
	} else {
		g.App().Flash().Info("Showing a row per GPU")
	}
	g.Start()

	return nil
}

func (g *GPU) idleCmd(*tcell.EventKey) *tcell.EventKey {
	on := !g.idleOnly.Load()
	g.idleOnly.Store(on)
	if on {
		g.App().Flash().Info("Showing allocated GPUs that idle only")
	} else {
		g.App().Flash().Info("Showing all GPUs")
	}
	g.Start()

	return nil
}

// enter shows the pod that holds a GPU, or the pods of a node, on the cluster
// the row is of.
func (*GPU) enter(app *App, _ ui.Tabular, _ *client.GVR, path string) {
	cluster, _ := clusterOf(path)
	if _, err := app.ref(client.ClusterFQN(cluster, "-")); err != nil {
		app.Flash().Err(err)
		return
	}

	if !strings.Contains(path, "|") {
		node := render.GPUNode(path)
		showPods(app, client.ClusterFQN(cluster, node), nil, "spec.nodeName="+node)
		return
	}

	ns, name := render.GPUPod(path)
	if name == "" {
		app.Flash().Warnf("GPU %s on %s is not allocated to a pod", gpuName(path), app.clusterLabel(cluster))
		return
	}
	v := NewPod(client.PodGVR)
	v.SetContextFn(pinned(cluster, nil))
	// The pod's own namespace: the primary's active one is not this row's.
	v.SetOwnNamespace(ns)
	v.SetFilter(fmt.Sprintf("(^|\\s)%s(\\s|$)", regexp.QuoteMeta(name)), true)
	if err := app.inject(v, false); err != nil {
		app.Flash().Err(err)
	}
}

// gpuName tells a device of a row path: its node and its index.
func gpuName(path string) string {
	_, p := client.SplitClusterFQN(path)
	parts := strings.Split(p, "|")
	if len(parts) < 2 {
		return p
	}

	return parts[0] + "/" + parts[1]
}
