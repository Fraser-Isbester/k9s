// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"fmt"
	"regexp"

	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/ui"
)

const (
	// fleetHeaderRows are the rows the header has: as many as the logo is high.
	fleetHeaderRows = ui.LogoArtHeight + 1
	// fleetFixedRows are the fleet, clusters, CPU and MEM rows.
	fleetFixedRows = 4
	// fleetMemberRows is how many rows are left for the members.
	fleetMemberRows = fleetHeaderRows - fleetFixedRows

	bullet        = "●"
	degradedColor = "mediumvioletred"
	failedColor   = "orangered"
)

var colorRX = regexp.MustCompile(`^(#[0-9a-fA-F]{6}|[a-zA-Z]+)$`)

// renderFleet shows the fleet in place of a cluster's identity: its name, how
// many clusters are ready and a line per member, as many as fit. CPU and MEM
// are the primary's.
func (c *ClusterInfo) renderFleet(prev, curr *model.ClusterMeta) {
	f := curr.Fleet
	c.SetCell(0, 0, c.sectionCell("Fleet"))
	name := f.Label()
	if ic := ui.ROIndicator(c.app.Config.IsReadOnly(), c.app.Config.K9s.UI.NoIcons); ic != "" {
		name += " " + ic
	}
	c.SetCell(0, 1, c.infoCell(name))

	ready, total := f.Ready(), len(f.Members)
	summary := c.warnCell(fmt.Sprintf("%d/%d ready", ready, total), ready < total)
	c.SetCell(1, 0, c.sectionCell("Clusters"))
	c.SetCell(1, 1, c.infoCell(summary))

	row := 2
	for _, l := range c.memberLines(f) {
		c.SetCell(row, 0, c.infoCell(""))
		c.SetCell(row, 1, c.infoCell(l))
		row++
	}

	c.SetCell(fleetHeaderRows-2, 0, c.sectionCell("CPU (primary)"))
	c.SetCell(fleetHeaderRows-1, 0, c.sectionCell("MEM (primary)"))
	if c.hasMetrics() {
		c.SetCell(fleetHeaderRows-2, 1, c.infoCell(ui.AsPercDelta(prev.Cpu, curr.Cpu)))
		c.SetCell(fleetHeaderRows-1, 1, c.infoCell(ui.AsPercDelta(prev.Mem, curr.Mem)))
		c.setDefCon(curr.Cpu, curr.Mem)
	} else {
		c.SetCell(fleetHeaderRows-2, 1, c.infoCell(c.warnCell(render.NAValue, true)))
		c.SetCell(fleetHeaderRows-1, 1, c.infoCell(c.warnCell(render.NAValue, true)))
	}
	c.updateStyle()
}

// memberLines returns one line per member that fits, and a count of those that
// don't.
func (c *ClusterInfo) memberLines(f *model.FleetMeta) []string {
	members := f.Members
	shown := len(members)
	if shown > fleetMemberRows {
		shown = fleetMemberRows - 1
	}
	lines := make([]string, 0, fleetMemberRows)
	for _, m := range members[:shown] {
		lines = append(lines, c.memberLine(m))
	}
	if more := len(members) - shown; more > 0 {
		lines = append(lines, fmt.Sprintf("+%d more", more))
	}

	return lines
}

// memberLine reads `● alias  version  health`. The bullet takes the member's
// color, and the line the style of a problem if the member is not healthy.
func (c *ClusterInfo) memberLine(m model.FleetMember) string {
	ver := m.Version
	if ver == "" {
		ver = render.NAValue
	}
	text := fmt.Sprintf("%s  %s  %s", m.Label(), ver, m.Health)

	dot := bullet
	if colorRX.MatchString(m.Color) {
		dot = fmt.Sprintf("[%s::]%s[%s::]", m.Color, bullet, c.styles.K9s.Info.SectionColor.String())
	}
	switch m.Health { //nolint:exhaustive
	case fleet.Degraded:
		return fmt.Sprintf("%s [%s::b]%s", dot, degradedColor, text)
	case fleet.Failed:
		return fmt.Sprintf("%s [%s::b]%s", dot, failedColor, text)
	default:
		return fmt.Sprintf("%s %s", dot, text)
	}
}
