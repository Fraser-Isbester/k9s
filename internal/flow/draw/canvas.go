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

// Cell is one painted position. R is 0 in the cell that the wide rune before
// it covers: that cell is not painted of its own. Comb holds the combining
// marks that go on R.
type Cell struct {
	R    rune
	Comb string
	S    tcell.Style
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

// put paints a rune. One that takes two cells covers the next one too, which
// then holds no rune of its own; a rune that would not fit the clip is a
// blank. What a rune painted over was half of is blanked, so that no half of a
// wide rune is left behind.
func (p *pen) put(x, y int, r rune, st tcell.Style) {
	w := cells(r)
	switch {
	case w == 0:
		p.combine(x-1, y, r)
		return
	case !(image.Point{X: x, Y: y}).In(p.clip):
		return
	case w == 2 && !(image.Point{X: x + 1, Y: y}).In(p.clip):
		r, w = ' ', 1
	}

	p.blankHalves(x, y, w)
	p.c.Cells[y*p.c.W+x] = Cell{R: r, S: st}
	if w == 2 {
		p.c.Cells[y*p.c.W+x+1] = Cell{S: st}
	}
}

// combine puts a mark on the rune painted at x, which is the cell before the
// one where the mark would have been painted. A mark with nothing under it, or
// out of the clip, has nothing to go on.
func (p *pen) combine(x, y int, mark rune) {
	if !(image.Point{X: x, Y: y}).In(p.clip) {
		return
	}
	if p.c.Cells[y*p.c.W+x].R == 0 {
		x-- // the second cell of a wide rune
	}
	if !(image.Point{X: x, Y: y}).In(p.clip) {
		return
	}
	if c := &p.c.Cells[y*p.c.W+x]; c.R != 0 {
		c.Comb += string(mark)
	}
}

// blankHalves clears the wide runes that a rune of w cells at x overlaps.
func (p *pen) blankHalves(x, y, w int) {
	row := y * p.c.W
	if p.c.Cells[row+x].R == 0 && x > 0 {
		p.c.Cells[row+x-1] = Cell{R: ' ', S: p.c.Cells[row+x-1].S}
	}
	if end := x + w; end < p.c.W && p.c.Cells[row+end].R == 0 && cells(p.c.Cells[row+end-1].R) == 2 {
		p.c.Cells[row+end] = Cell{R: ' ', S: p.c.Cells[row+end].S}
	}
}

// text writes s from x and returns the column after it.
func (p *pen) text(x, y int, s string, st tcell.Style) int {
	for _, r := range s {
		p.put(x, y, r, st)
		x += cells(r)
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
	p.text(x+w-width(s), y, s, st)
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
