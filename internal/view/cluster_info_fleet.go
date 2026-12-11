// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"fmt"

	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/ui"
)

const (
	degradedColor = "mediumvioletred"
)

// renderFleet shows the fleet in place of a cluster's identity. A fleet can
// hold any number of clusters, so the header only tells how many are ready:
// the contexts view lists them. CPU and MEM are the fleet's as a whole.
func (c *ClusterInfo) renderFleet(prev, curr *model.ClusterMeta) {
	f := curr.Fleet
	name := f.Label()
	if ic := ui.ROIndicator(c.app.Config.IsReadOnly(), c.app.Config.K9s.UI.NoIcons); ic != "" {
		name += " " + ic
	}
	ready, total := f.Ready(), len(f.Members)
	name += " " + c.readyText(f, ready, total)

	k9s := curr.K9sVer
	if curr.K9sLatest != "" {
		k9s = fmt.Sprintf("%s ⚡️[cadetblue::b]%s", curr.K9sVer, curr.K9sLatest)
	}
	cpu, mem := c.warnCell(render.NAValue), c.warnCell(render.NAValue)
	flashed := c.noteFleetMetrics(f)
	if f.Measured > 0 {
		cpu, mem = ui.AsPercDelta(prev.Cpu, curr.Cpu), ui.AsPercDelta(prev.Mem, curr.Mem)
		if f.MetricsStale() || f.Late > 0 {
			// Some of what the figures are made of is the last good answer.
			stale := fmt.Sprintf(" [%s::b]stale[-::-]", degradedColor)
			cpu, mem = cpu+stale, mem+stale
		}
		if f.Measured < total {
			// Not every cluster reports its usage: say how many this is about.
			part := fmt.Sprintf(" (%d/%d)", f.Measured, total)
			cpu, mem = cpu+part, mem+part
		}
		c.setDefCon(curr.Cpu, curr.Mem, flashed)
	}

	rows := []struct{ section, value string }{
		{"Fleet", name},
		{"Current", curr.Context},
		{revCol, k9s},
		{cpuCol, cpu},
		{memCol, mem},
	}
	if f.GPU != nil {
		rows = append(rows, struct{ section, value string }{"GPU", c.gpuText(f.GPU, total)})
	}
	if sum := f.MetricsSummary(); sum != "" {
		rows = append(rows, struct{ section, value string }{"Metrics", c.metricsRow(f, sum)})
	}
	for i, r := range rows {
		c.SetCell(i, 0, c.sectionCell(r.section))
		c.SetCell(i, 1, c.infoCell(r.value))
	}
	c.updateStyle()
}

// gpuText tells what the GPUs add up to: the ones the pods ask for out of those
// the nodes have, how busy they are, and how many idle. What is not known is
// left out. A count follows if not all of the clusters told.
func (*ClusterInfo) gpuText(g *model.GPUMeta, clusters int) string {
	txt := fmt.Sprintf("alloc %d/%d", g.Alloc, g.Total)
	if g.UtilKnown {
		txt += fmt.Sprintf(" · util %d%%", g.Util)
	}
	if g.IdleKnown && g.Idle > 0 {
		txt += fmt.Sprintf(" · [%s::b]%d idle[-::-]", degradedColor, g.Idle)
	}
	if g.Late > 0 {
		// Some of the clusters did not answer: theirs are the last figures.
		txt += fmt.Sprintf(" [%s::b]stale[-::-]", degradedColor)
	}
	if g.Reporting < clusters {
		txt += fmt.Sprintf(" (%d/%d)", g.Reporting, clusters)
	}

	return txt
}

// readyText reads `(3/3 ready)`, in the color of the worst member.
func (c *ClusterInfo) readyText(f *model.FleetMeta, ready, total int) string {
	text := fmt.Sprintf("(%d/%d ready)", ready, total)
	if ready == total {
		return text
	}
	for i := range f.Members {
		if f.Members[i].Health == fleet.Failed {
			return c.warnCell(text) + "[-::-]"
		}
	}

	return fmt.Sprintf("[%s::b]%s[-::-]", degradedColor, text)
}
