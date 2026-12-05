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
	// The frame and its padding take 4 columns. What the table measures itself
	// to be is not known before it is drawn, and the first draw is to be right.
	fitColumns(data, g.width()-4, gpuDropOrder)
}

// fitColumns leaves out the columns that don't fit the width, if it is known.
func fitColumns(data *model1.TableData, width int, order []string) {
	hdr := data.Header()
	for _, name := range order {
		if i, ok := hdr.IndexOf(name, true); ok {
			hdr[i].Hide = false
		}
	}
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

	for _, name := range order {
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

// titleChrome is what the frame takes of the width of a table for its corners
// and the rest of its title, around the text that counts: the view's name, the
// brackets and the dashes that set it off.
const titleChrome = 20

// countText is what the title counts: the devices or nodes shown, what they
// add up to, and what could not be told or read. It tells less, as much as it
// takes to fit the table.
func (g *GPU) countText(rows int64) string {
	vv := g.titleVariants(rows)

	return fitTitle(vv, g.width())
}

// fitTitle returns the first of the variants that fits a table of the given
// width, the last one if none does. Any fits if the width is not known.
func fitTitle(vv []string, width int) string {
	if width <= 0 {
		return vv[0]
	}
	for _, v := range vv {
		if runewidth.StringWidth(v) <= width-titleChrome {
			return v
		}
	}

	return vv[len(vv)-1]
}

// width is the width of the screen the table is drawn on, zero if it is not
// known yet. The table fills it.
func (g *GPU) width() int {
	return g.App().ScreenWidth()
}

// titleVariants returns what the title may say, the most telling first.
func (g *GPU) titleVariants(rows int64) []string {
	sum, noSource, failed := g.stats.Snapshot()
	members := g.App().gpuMembers()

	unit := ""
	if g.byNode.Load() {
		unit = " nodes"
	}
	count := render.AsThousands(rows) + unit

	alloc := fmt.Sprintf("alloc %d/%d", sum.Alloc, sum.Total)
	util, idle := "util n/a", "idle n/a"
	if u, ok := sum.AvgUtil(); ok {
		util = fmt.Sprintf("util %.0f%%", u)
	}
	if sum.IdleKnown {
		idle = fmt.Sprintf("idle %d", sum.Idle)
	}
	var only string
	if g.idleOnly.Load() {
		only = "idle only"
	}

	var long, short string
	switch {
	case len(noSource) > 0 && len(noSource) == len(members):
		long, short = "no GPU metrics source configured", "no metrics source"
	case len(noSource) > 0:
		long, short = "no GPU metrics: "+strings.Join(noSource, ","), fmt.Sprintf("no metrics: %d", len(noSource))
	}

	var bang, bangShort string
	switch {
	case len(failed) == 1 && len(members) == 1:
		bang = " !" + failed[0].Name + ": " + shorten(failed[0].Err.Error())
		bangShort = " !" + failed[0].Name
	case len(failed) > 0:
		names := make([]string, len(failed))
		for i := range failed {
			names[i] = failed[i].Name
		}
		bang = " !" + strings.Join(names, ",")
		bangShort = fmt.Sprintf(" !%d", len(failed))
	}

	return []string{
		titleJoin(count, alloc, util, idle, only, long) + bang,
		// What is not known is the first thing to go.
		titleJoin(count, alloc, known(util), known(idle), only, long) + bang,
		titleJoin(count, alloc, known(util), known(idle), only, short) + bang,
		titleJoin(count, alloc, known(util), known(idle), only) + bang,
		titleJoin(count, alloc, only, short) + bang,
		titleJoin(count, only) + bangShort,
	}
}

// known is the text of a figure, blank if it is not known.
func known(s string) string {
	if strings.HasSuffix(s, " n/a") {
		return ""
	}

	return s
}

func titleJoin(parts ...string) string {
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p != "" {
			out = append(out, p)
		}
	}

	return strings.Join(out, " · ")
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
	p := client.PlainPath(path)
	parts := strings.Split(p, "|")
	if len(parts) < 2 {
		return p
	}

	return parts[0] + "/" + parts[1]
}
