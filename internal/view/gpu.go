// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"fmt"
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

type gpuGroupMode int32

const (
	gpuGroupDevices gpuGroupMode = iota
	gpuGroupNodes
	gpuGroupDomains
)

// GPU presents the GPUs of the clusters of the fleet: how busy they are, and
// which pod holds them.
type GPU struct {
	ResourceViewer

	byNode   atomic.Bool
	byDomain atomic.Bool
	idleOnly atomic.Bool
	stats    gpu.Stats
}

func (g *GPU) setGroupMode(m gpuGroupMode) {
	g.byNode.Store(m == gpuGroupNodes)
	g.byDomain.Store(m == gpuGroupDomains)
}

func (g *GPU) currentGroupMode() gpuGroupMode {
	switch {
	case g.byDomain.Load():
		return gpuGroupDomains
	case g.byNode.Load():
		return gpuGroupNodes
	default:
		return gpuGroupDevices
	}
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
	g.GetTable().SetSortCol("SM%", false)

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
// table is wider than the screen. Narrow terminals still keep SM%, DRAM%,
// WORKLOADS, and FAULTS.
var (
	gpuDropOrder       = []string{"POWER", "MODEL", "TENSOR%", "TOPOLOGY", "TEMP", "AGE", "HBM"}
	gpuDomainDropOrder = []string{"POWER", "MODEL", "TENSOR%", "TEMP", "AGE", "HBM"}
)

// fit leaves out the columns that don't fit the width of the table, the least
// telling first: a table that scrolls sideways hides the pod that holds a GPU.
func (g *GPU) fit(data *model1.TableData) {
	// The frame and its padding take 4 columns. What the table measures itself
	// to be is not known before it is drawn, and the first draw is to be right.
	drop := gpuDropOrder
	if g.currentGroupMode() == gpuGroupDomains {
		drop = gpuDomainDropOrder
	}
	fitColumns(data, g.width()-4, drop)
}

func (g *GPU) bindKeys(aa *ui.KeyActions) {
	aa.Bulk(ui.KeyMap{
		ui.KeyShiftG: ui.NewKeyAction("Group By Node", g.groupCmd, true),
		ui.KeyShiftT: ui.NewKeyAction("Cycle Grouping", g.cycleGroupCmd, true),
		ui.KeyI:      ui.NewKeyAction("Toggle Idle Only", g.idleCmd, true),
		ui.KeyShiftU: ui.NewKeyAction("Sort SM%", g.GetTable().SortColCmd("SM%", false), false),
	})
}

// gpuContext hands the model the clusters to ask, and what to show.
func (g *GPU) gpuContext(ctx context.Context) context.Context {
	ctx = gpu.WithEnv(ctx, g.App().gpuEnv())

	return gpu.WithOpts(ctx, &gpu.Opts{
		ByNode:   g.byNode.Load(),
		ByDomain: g.byDomain.Load(),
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
	var members []gpu.Member
	if g.App() != nil {
		members = g.App().gpuMembers()
	}

	unit := ""
	switch g.currentGroupMode() {
	case gpuGroupNodes:
		unit = " nodes"
	case gpuGroupDomains:
		unit = " domains"
	}
	count := render.AsThousands(rows) + unit

	var only string
	if g.idleOnly.Load() {
		only = "idle only"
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

	if sum.Total == 0 {
		return []string{
			titleJoin(count, "no GPUs", only) + bang,
			titleJoin(count, only) + bangShort,
		}
	}

	alloc := fmt.Sprintf("alloc %d/%d", sum.Alloc, sum.Total)
	var util, idle string
	if u, ok := sum.AvgUtil(); ok {
		util = fmt.Sprintf("util %.0f%%", u)
		if sum.IdleKnown {
			idle = fmt.Sprintf("idle %d", sum.Idle)
		} else {
			idle = "idle n/a"
		}
	}
	var faults, stragglers, zombies string
	if sum.Faults > 0 {
		faults = gpuPlural(sum.Faults, "fault")
	}
	if sum.Stragglers > 0 {
		stragglers = gpuPlural(sum.Stragglers, "straggler")
	}
	if sum.Zombies > 0 {
		zombies = gpuPlural(sum.Zombies, "zombie")
	}

	var long, short string
	switch {
	case len(noSource) > 0 && len(noSource) == len(members):
		long, short = "no GPU metrics source configured", "no metrics source"
	case len(noSource) > 0:
		long, short = "no GPU metrics: "+strings.Join(noSource, ","), fmt.Sprintf("no metrics: %d", len(noSource))
	case sum.Measured == 0:
		long, short = "no metrics", "no metrics"
	}

	return []string{
		titleJoin(count, alloc, util, idle, faults, stragglers, zombies, only, long) + bang,
		// What is not known is the first thing to go.
		titleJoin(count, alloc, known(util), known(idle), faults, stragglers, zombies, only, long) + bang,
		titleJoin(count, alloc, known(util), known(idle), faults, stragglers, zombies, only, short) + bang,
		titleJoin(count, alloc, known(util), known(idle), faults, stragglers, zombies, only) + bang,
		titleJoin(count, alloc, faults, only, short) + bang,
		titleJoin(count, only) + bangShort,
	}
}

func gpuPlural(n int, singular string) string {
	if n == 1 {
		return "1 " + singular
	}

	return fmt.Sprintf("%d %ss", n, singular)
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
	if g.currentGroupMode() == gpuGroupNodes {
		g.setGroupMode(gpuGroupDevices)
		g.App().Flash().Info("Showing a row per GPU")
	} else {
		g.setGroupMode(gpuGroupNodes)
		g.App().Flash().Info("Showing a row per node")
	}
	g.Start()

	return nil
}

func (g *GPU) cycleGroupCmd(*tcell.EventKey) *tcell.EventKey {
	next := (g.currentGroupMode() + 1) % 3
	g.setGroupMode(next)
	switch next {
	case gpuGroupDevices:
		g.App().Flash().Info("Showing a row per GPU")
	case gpuGroupNodes:
		g.App().Flash().Info("Showing a row per node")
	case gpuGroupDomains:
		g.App().Flash().Info("Showing a row per topology domain")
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

// enter opens the dedicated GPU detail view for a GPU device row, the pods of
// a node for a node row, or switches to node grouping filtered to a topology
// domain for a domain row.
func (g *GPU) enter(app *App, _ ui.Tabular, _ *client.GVR, path string) {
	cluster, _ := clusterOf(path)
	if _, err := app.ref(client.ClusterFQN(cluster, "-")); err != nil {
		app.Flash().Err(err)
		return
	}

	if domain, ok := render.GPUDomain(path); ok {
		g.setGroupMode(gpuGroupNodes)
		g.SetFilter(domain, false)
		app.Flash().Infof("Showing nodes in topology domain %s", domain)
		g.Start()
		return
	}

	if !strings.Contains(path, "|") {
		node := render.GPUNode(path)
		showPods(app, client.ClusterFQN(cluster, node), nil, "spec.nodeName="+node)
		return
	}

	entry, peers := g.lookupDevice(app, path)
	if entry == nil {
		app.Flash().Warnf("GPU %s on %s is no longer available", gpuName(path), app.clusterLabel(cluster))
		return
	}
	detail := NewGPUDetail(app, entry, peers)
	if err := app.inject(detail, false); err != nil {
		app.Flash().Err(err)
	}
}

// lookupDevice returns the GPUEntry matching row path and all peers sharing
// the same cluster and topology domain.
func (*GPU) lookupDevice(app *App, path string) (*render.GPUEntry, []*render.GPUEntry) {
	ctx := gpu.WithEnv(context.Background(), app.gpuEnv())
	ctx = gpu.WithOpts(ctx, &gpu.Opts{})
	oo, err := (&gpu.Devices{}).List(ctx, "")
	if err != nil {
		return nil, nil
	}

	var (
		all    = make([]*render.GPUEntry, 0, len(oo))
		target *render.GPUEntry
	)
	for _, o := range oo {
		e, ok := o.(*render.GPUEntry)
		if !ok {
			continue
		}
		all = append(all, e)
		if e.RowID() == path {
			target = e
		}
	}
	if target == nil {
		return nil, nil
	}

	var peers []*render.GPUEntry
	if target.Topology != "" {
		for _, e := range all {
			if e.Name == target.Name && e.Topology == target.Topology {
				peers = append(peers, e)
			}
		}
	}

	return target, peers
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
