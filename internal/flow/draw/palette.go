// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package draw

import "github.com/derailed/tcell/v2"

// SparkFunc turns a series into one glyph per value, scaled against max.
// present[i] false is a gap and must not look like a zero. The view injects
// the shared sparkline of the charts here.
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

// baseStyle is what a cell is painted with before anything is.
func (p *Palette) baseStyle() tcell.Style {
	return tcell.StyleDefault.Background(p.Bg).Foreground(p.Fg)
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
