// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"fmt"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
)

var _ model.ClusterInfoListener = (*ClusterInfo)(nil)

// ClusterInfo represents a cluster info view.
type ClusterInfo struct {
	*tview.Table

	app    *App
	styles *config.Styles
}

// NewClusterInfo returns a new cluster info view.
func NewClusterInfo(app *App) *ClusterInfo {
	return &ClusterInfo{
		Table:  tview.NewTable(),
		app:    app,
		styles: app.Styles,
	}
}

// Init initializes the view.
func (c *ClusterInfo) Init() {
	c.SetBorderPadding(0, 0, 1, 0)
	c.app.Styles.AddListener(c)
	c.layout()
	c.StylesChanged(c.app.Styles)
}

// StylesChanged notifies skin changed.
func (c *ClusterInfo) StylesChanged(s *config.Styles) {
	c.styles = s
	c.SetBackgroundColor(s.BgColor())
	c.updateStyle()
}

func (c *ClusterInfo) hasMetrics() bool {
	mx := client.DialMetrics(c.app.Conn())

	return mx.HasMetrics() && mx.CanReadNodes()
}

func (c *ClusterInfo) layout() {
	c.layoutSections(clusterSections)
}

func (c *ClusterInfo) layoutSections(sections []string) {
	for row, section := range sections {
		c.SetCell(row, 0, c.sectionCell(section))
		c.SetCell(row, 1, c.infoCell(render.NAValue))
	}
}

// revCol is the section of the version of k9s.
const revCol = "K9s Rev"

var (
	clusterSections = []string{"Context", "Cluster", "User", revCol, "K8s Rev", cpuCol, memCol}
	// A cluster with GPUs gives its row to them: the header has no room for more.
	clusterGPUSections = []string{"Context", "User", revCol, "K8s Rev", cpuCol, memCol, "GPU"}
)

func (c *ClusterInfo) sectionCell(t string) *tview.TableCell {
	cell := tview.NewTableCell(t + ":")
	cell.SetAlign(tview.AlignLeft)
	cell.SetBackgroundColor(c.app.Styles.BgColor())

	return cell
}

func (c *ClusterInfo) infoCell(t string) *tview.TableCell {
	cell := tview.NewTableCell(t)
	cell.SetExpansion(2)
	cell.SetTextColor(c.styles.K9s.Info.FgColor.Color())
	cell.SetBackgroundColor(c.app.Styles.BgColor())

	return cell
}

func (c *ClusterInfo) setCell(row int, s string) int {
	if s == "" {
		s = render.NAValue
	}
	c.GetCell(row, 1).SetText(s)
	return row + 1
}

// ClusterInfoUpdated notifies the cluster meta was updated.
func (c *ClusterInfo) ClusterInfoUpdated(data *model.ClusterMeta) {
	c.ClusterInfoChanged(data, data)
}

func (*ClusterInfo) warnCell(s string) string {
	return fmt.Sprintf("[orangered::b]%s", s)
}

// ClusterInfoChanged notifies the cluster meta was changed.
func (c *ClusterInfo) ClusterInfoChanged(prev, curr *model.ClusterMeta) {
	c.app.QueueUpdateDraw(func() {
		c.render(prev, curr)
	})
}

func (c *ClusterInfo) render(prev, curr *model.ClusterMeta) {
	c.Clear()
	if curr.Fleet != nil {
		c.renderFleet(prev, curr)
		return
	}
	gpus := curr.GPU != nil
	if gpus {
		c.layoutSections(clusterGPUSections)
	} else {
		c.layout()
	}

	context := curr.Context
	if ic := ui.ROIndicator(c.app.Config.IsReadOnly(), c.app.Config.K9s.UI.NoIcons); ic != "" {
		context += " " + ic
	}
	row := c.setCell(0, context)
	if !gpus {
		row = c.setCell(row, curr.Cluster)
	}
	row = c.setCell(row, curr.User)
	if curr.K9sLatest != "" {
		row = c.setCell(row, fmt.Sprintf("%s ⚡️[cadetblue::b]%s", curr.K9sVer, curr.K9sLatest))
	} else {
		row = c.setCell(row, curr.K9sVer)
	}
	row = c.setCell(row, curr.K8sVer)
	if c.hasMetrics() {
		cpu, mem := ui.AsPercDelta(prev.Cpu, curr.Cpu), ui.AsPercDelta(prev.Mem, curr.Mem)
		var flashed bool
		if curr.Metrics.Custom {
			flashed = c.noteMetrics([]metricsNote{{curr.Context, &curr.Metrics}})
			cpu, mem = c.withSource(cpu, &curr.Metrics), c.withSource(mem, &curr.Metrics)
		}
		row = c.setCell(row, cpu)
		row = c.setCell(row, mem)
		if !curr.Metrics.Unread {
			c.setDefCon(curr.Cpu, curr.Mem, flashed)
		}
	} else {
		row = c.setCell(row, c.warnCell(render.NAValue))
		row = c.setCell(row, c.warnCell(render.NAValue))
	}
	if gpus {
		_ = c.setCell(row, c.gpuText(curr.GPU, 1))
	}
	c.updateStyle()
}

const defconFmt = "%s %s level!"

// setDefCon raises the status when the load is high, and takes it down when it
// is not, unless a flash is up that must not be wiped out.
func (c *ClusterInfo) setDefCon(cpu, mem int, keepFlash bool) {
	var set bool
	l := c.app.Config.K9s.Thresholds.LevelFor(config.CPU, cpu)
	if l > config.SeverityLow {
		c.app.Status(flashLevel(l), fmt.Sprintf(defconFmt, flashMessage(l), "CPU"))
		set = true
	}
	l = c.app.Config.K9s.Thresholds.LevelFor(config.MEM, mem)
	if l > config.SeverityLow {
		c.app.Status(flashLevel(l), fmt.Sprintf(defconFmt, flashMessage(l), "Memory"))
		set = true
	}
	if !set && !keepFlash && !c.app.IsBenchmarking() {
		c.app.ClearStatus(true)
	}
}

func (c *ClusterInfo) updateStyle() {
	for row := range c.GetRowCount() {
		c.GetCell(row, 0).SetTextColor(c.styles.K9s.Info.FgColor.Color())
		c.GetCell(row, 0).SetBackgroundColor(c.styles.BgColor())
		var s tcell.Style
		s = s.Bold(true)
		s = s.Foreground(c.styles.K9s.Info.SectionColor.Color())
		s = s.Background(c.styles.BgColor())
		c.GetCell(row, 1).SetStyle(s)
	}
}

// ----------------------------------------------------------------------------
// Helpers...

func flashLevel(l config.SeverityLevel) model.FlashLevel {
	//nolint:exhaustive
	switch l {
	case config.SeverityHigh:
		return model.FlashErr
	case config.SeverityMedium:
		return model.FlashWarn
	default:
		return model.FlashInfo
	}
}

func flashMessage(l config.SeverityLevel) string {
	//nolint:exhaustive
	switch l {
	case config.SeverityHigh:
		return "Critical"
	case config.SeverityMedium:
		return "Warning"
	default:
		return "OK"
	}
}
