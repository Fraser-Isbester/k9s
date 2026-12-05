// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/flow/draw"
	"github.com/derailed/k9s/internal/tchart"
	"github.com/derailed/tcell/v2"
)

// paletteFrom derives the palette of the flow renderer from the skin.
// laneColors maps a cluster name to a color name or hex; clusters without one
// are drawn in the body color. The sparklines are those of the charts.
func paletteFrom(s *config.Styles, laneColors map[string]string) draw.Palette {
	status := s.Frame().Status
	p := draw.Palette{
		Bg:        s.Charts().BgColor.Color(),
		Fg:        s.Body().FgColor.Color(),
		Header:    s.Table().Header.FgColor.Color(),
		Title:     s.Frame().Title.FgColor.Color(),
		Err:       status.ErrorColor.Color(),
		Pending:   status.PendingColor.Color(),
		Warn:      status.PendingColor.Color(),
		Highlight: status.HighlightColor.Color(),
		Lanes:     make(map[string]tcell.Color, len(laneColors)),
		Spark:     tchart.Spark,
	}
	p.Dim = mixColors(p.Fg, p.Bg, 0.5)
	lo, hi := p.Fg, p.Err
	if cc := s.Charts().DefaultChartColors.Colors(); len(cc) >= 2 {
		lo, hi = cc[0], cc[1]
	}
	p.OK = lo
	for i := range p.Heat {
		p.Heat[i] = mixColors(lo, hi, float64(i)/float64(len(p.Heat)-1))
	}
	for name, c := range laneColors {
		if c != "" {
			p.Lanes[name] = config.NewColor(c).Color()
		}
	}

	return p
}

// mixColors blends a toward b by t (0 is a). Colors that have no RGB, such as
// the terminal default, cannot be blended and give a.
func mixColors(a, b tcell.Color, t float64) tcell.Color {
	if !a.Valid() || !b.Valid() || a == tcell.ColorDefault || b == tcell.ColorDefault {
		return a
	}
	ar, ag, ab := a.TrueColor().RGB()
	br, bg, bb := b.TrueColor().RGB()
	lerp := func(x, y int32) int32 { return x + int32(float64(y-x)*t+0.5) }

	return tcell.NewRGBColor(lerp(ar, br), lerp(ag, bg), lerp(ab, bb))
}
