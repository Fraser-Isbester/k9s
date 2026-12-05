// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

// Package draw renders a flow.Snapshot into a grid of styled cells. Render is
// a pure function of its arguments: it reads no clock, keeps no state and
// never writes outside the canvas it returns, so the same snapshot always
// paints the same screen.
package draw

import (
	"image"

	"github.com/derailed/tcell/v2"
)

// Cell is one painted position.
type Cell struct {
	R rune
	S tcell.Style
}

// Canvas is a W x H grid of cells, row by row.
type Canvas struct {
	W, H  int
	Cells []Cell
}

// At returns the cell at x, y, or the zero Cell outside the canvas.
func (c *Canvas) At(x, y int) Cell {
	if x < 0 || y < 0 || x >= c.W || y >= c.H {
		return Cell{}
	}

	return c.Cells[y*c.W+x]
}

// Hit says what is under a cell. Pod is -1 for the lane itself.
type Hit struct{ Lane, Pod int }

// pen paints inside a clip rectangle and records what each cell shows.
type pen struct {
	c    *Canvas
	clip image.Rectangle
	base tcell.Style
	hits map[image.Point]Hit
}

func newPen(w, h int, base tcell.Style) *pen {
	c := &Canvas{W: max(w, 0), H: max(h, 0)}
	c.Cells = make([]Cell, c.W*c.H)
	for i := range c.Cells {
		c.Cells[i] = Cell{R: ' ', S: base}
	}

	return &pen{c: c, clip: image.Rect(0, 0, c.W, c.H), base: base, hits: map[image.Point]Hit{}}
}

func (p *pen) fg(c tcell.Color) tcell.Style {
	return p.base.Foreground(c)
}

func (p *pen) put(x, y int, r rune, st tcell.Style) {
	if !(image.Point{X: x, Y: y}).In(p.clip) {
		return
	}
	p.c.Cells[y*p.c.W+x] = Cell{R: r, S: st}
}

// text writes s from x and returns the column after it.
func (p *pen) text(x, y int, s string, st tcell.Style) int {
	for _, r := range s {
		p.put(x, y, r, st)
		x++
	}

	return x
}

// fit writes s left aligned in w columns, cutting it with an ellipsis.
func (p *pen) fit(x, y, w int, s string, st tcell.Style) {
	p.text(x, y, cut(s, w), st)
}

// right writes s right aligned in w columns.
func (p *pen) right(x, y, w int, s string, st tcell.Style) {
	s = cut(s, w)
	p.text(x+w-len([]rune(s)), y, s, st)
}

func (p *pen) mark(r image.Rectangle, h Hit) {
	for y := r.Min.Y; y < r.Max.Y; y++ {
		for x := r.Min.X; x < r.Max.X; x++ {
			if pt := (image.Point{X: x, Y: y}); pt.In(p.clip) {
				p.hits[pt] = h
			}
		}
	}
}

// cut shortens s to w columns with an ellipsis. Every glyph the renderer uses
// is one column wide.
func cut(s string, w int) string {
	r := []rune(s)
	switch {
	case w <= 0:
		return ""
	case len(r) <= w:
		return s
	case w == 1:
		return "…"
	}

	return string(r[:w-1]) + "…"
}

// middle shortens s to w columns keeping its head and tail, like pod names
// whose suffix tells them apart.
func middle(s string, w int) string {
	r := []rune(s)
	if len(r) <= w || w < 5 {
		return cut(s, w)
	}
	tail := (w - 1) / 2
	head := w - 1 - tail

	return string(r[:head]) + "~" + string(r[len(r)-tail:])
}
