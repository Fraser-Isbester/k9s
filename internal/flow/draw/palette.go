// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package draw

import (
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/tcell/v2"
)

// SparkFunc turns a series into one glyph per value, scaled against max.
// present[i] false is a gap and must not look like a zero. The view can
// inject the shared sparkline of the charts here.
type SparkFunc func(vals []float64, present []bool, max float64) []rune

// Palette holds every color the renderer paints with.
type Palette struct {
	Bg, Fg, Dim        tcell.Color
	Header, Title      tcell.Color
	OK, Warn, Err      tcell.Color
	Pending, Highlight tcell.Color
	Heat               [4]tcell.Color // cold to hot
	Lanes              map[string]tcell.Color
	Spark              SparkFunc // nil draws with the built-in glyphs
}

const heatSteps = len(Palette{}.Heat)

// PaletteFrom derives the palette from the skin. laneColors maps a cluster
// name to a color name or hex; clusters without one are drawn in the body color.
func PaletteFrom(s *config.Styles, laneColors map[string]string) Palette {
	status := s.Frame().Status
	p := Palette{
		Bg:        s.Charts().BgColor.Color(),
		Fg:        s.Body().FgColor.Color(),
		Header:    s.Table().Header.FgColor.Color(),
		Title:     s.Frame().Title.FgColor.Color(),
		Err:       status.ErrorColor.Color(),
		Pending:   status.PendingColor.Color(),
		Warn:      status.PendingColor.Color(),
		Highlight: status.HighlightColor.Color(),
		Lanes:     make(map[string]tcell.Color, len(laneColors)),
	}
	p.Dim = mix(p.Fg, p.Bg, 0.5)
	lo, hi := p.Fg, p.Err
	if cc := s.Charts().DefaultChartColors.Colors(); len(cc) >= 2 {
		lo, hi = cc[0], cc[1]
	}
	p.OK = lo
	for i := range p.Heat {
		p.Heat[i] = mix(lo, hi, float64(i)/float64(heatSteps-1))
	}
	for name, c := range laneColors {
		if c != "" {
			p.Lanes[name] = config.Color(c).Color()
		}
	}

	return p
}

// mix blends a toward b by t (0 is a). Colors that have no RGB, such as the
// terminal default, cannot be blended and give a.
func mix(a, b tcell.Color, t float64) tcell.Color {
	if !a.Valid() || !b.Valid() || a == tcell.ColorDefault || b == tcell.ColorDefault {
		return a
	}
	ar, ag, ab := a.TrueColor().RGB()
	br, bg, bb := b.TrueColor().RGB()
	lerp := func(x, y int32) int32 { return x + int32(float64(y-x)*t+0.5) }

	return tcell.NewRGBColor(lerp(ar, br), lerp(ag, bg), lerp(ab, bb))
}

func (p *Palette) lane(name string) tcell.Color {
	if c, ok := p.Lanes[name]; ok {
		return c
	}

	return p.Fg
}

func (p *Palette) spark() SparkFunc {
	if p.Spark != nil {
		return p.Spark
	}

	return defaultSpark
}

var sparkGlyphs = []rune("▁▂▃▄▅▆▇█")

const gap = '·'

// defaultSpark scales each present value against max; a gap is a dot, never a
// low bar.
func defaultSpark(vals []float64, present []bool, top float64) []rune {
	out := make([]rune, len(vals))
	for i, v := range vals {
		if i >= len(present) || !present[i] {
			out[i] = gap
			continue
		}
		idx := 0
		if top > 0 && v > 0 {
			idx = min(int(v/top*float64(len(sparkGlyphs))), len(sparkGlyphs)-1)
		}
		out[i] = sparkGlyphs[idx]
	}

	return out
}
