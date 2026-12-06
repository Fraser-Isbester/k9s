// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

// Package draw renders a flow.Snapshot into a grid of styled cells. Render is
// a pure function of its arguments: it reads no clock, keeps no state and
// never writes outside the canvas it returns, so the same snapshot always
// paints the same screen.
package draw

import (
	"image"
	"unicode/utf8"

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

// put paints a rune, as a cluster of its own.
func (p *pen) put(x, y int, r rune, st tcell.Style) { p.putCluster(x, y, string(r), st) }

// putCluster paints a cluster: its first rune is the cell's, and the rest of it
// goes in the cell's combining slot. One that takes two cells covers the next
// one too, which then holds no rune of its own; one that would not fit the
// clip is a blank. What a cluster painted over was half of is blanked, so
// that no half of a wide one is left behind. One that shows nothing is not
// painted.
func (p *pen) putCluster(x, y int, g string, st tcell.Style) {
	w := clusterWidth(g)
	if w == 0 || !(image.Point{X: x, Y: y}).In(p.clip) {
		return
	}
	if w == 2 && !(image.Point{X: x + 1, Y: y}).In(p.clip) {
		g, w = " ", 1
	}

	r, comb := firstRune(g)
	p.blankHalves(x, y, w)
	p.c.Cells[y*p.c.W+x] = Cell{R: r, Comb: comb, S: st}
	if w == 2 {
		p.c.Cells[y*p.c.W+x+1] = Cell{S: st}
	}
}

func firstRune(g string) (first rune, rest string) {
	r, n := utf8.DecodeRuneInString(g)
	if n == 0 {
		return ' ', ""
	}

	return r, g[n:]
}

// Width is the number of cells the cluster of the cell takes: 2 for a wide one,
// and 0 for the cell a wide one covers.
func (c Cell) Width() int {
	if c.R == 0 {
		return 0
	}

	return max(clusterWidth(string(c.R)+c.Comb), 1)
}

// Paintable tells whether a screen that measures a cell by its first rune alone
// gives it the cells the canvas does. Both are measured by the rule of the
// canvas, whatever the locale: a flag, of two runes that take one cell each
// and make one that takes two, is not paintable.
func (c Cell) Paintable() bool {
	return c.R == 0 || cond.RuneWidth(c.R) == c.Width()
}

// wide is true for the cell of a cluster that takes two.
func (c Cell) wide() bool { return c.Width() == 2 }

// blankHalves clears the wide clusters that one of w cells at x overlaps.
func (p *pen) blankHalves(x, y, w int) {
	row := y * p.c.W
	if p.c.Cells[row+x].R == 0 && x > 0 {
		p.c.Cells[row+x-1] = Cell{R: ' ', S: p.c.Cells[row+x-1].S}
	}
	if end := x + w; end < p.c.W && p.c.Cells[row+end].R == 0 && p.c.Cells[row+end-1].wide() {
		p.c.Cells[row+end] = Cell{R: ' ', S: p.c.Cells[row+end].S}
	}
}

// text writes s from x and returns the column after it.
func (p *pen) text(x, y int, s string, st tcell.Style) int {
	for _, g := range clusters(s) {
		p.putCluster(x, y, g, st)
		x += clusterWidth(g)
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
