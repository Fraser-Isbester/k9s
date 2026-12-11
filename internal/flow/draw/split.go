// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package draw

import (
	"fmt"
	"image"
	"slices"
	"sort"
	"strings"

	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/tcell/v2"
)

// SplitOptions are the choices of a split chart.
type SplitOptions struct {
	// PerLane scales each lane to its own largest value, to see the shape of a
	// small one. Without it all lanes share one scale, and heights compare.
	PerLane bool
	// Selected is the key of a band to mark as the one that is selected: a
	// pointer before its label, and the label bold. It always has a lane, and
	// room is kept for the pointer while it is set. Blank selects none.
	Selected string
	// MaxRows is the most rows of a lane, of splitMaxLane if not above 1.
	MaxRows int
}

const (
	splitMinPlot = 10 // narrowest plot worth drawing
	splitMaxLane = 4  // most rows of a lane
	splitStatus  = 8  // columns of the status word: draining
	splitLabel   = 16 // widest label
	splitMinName = 4  // narrowest label
	splitMark    = 2  // columns of the pointer to the selected lane
)

// lowerBlocks are the glyphs that fill n eighths of a cell from the bottom.
var lowerBlocks = []rune("▁▂▃▄▅▆▇")

// RenderSplit paints a chart of s, one lane for each band and one for their
// total, into a w x h canvas. It is a pure function of its arguments.
//
//nolint:gocritic // the palette is passed by value so RenderSplit is a pure function of its arguments
func RenderSplit(s *flow.Split, w, h int, p Palette, o SplitOptions) *Canvas {
	pn := newPen(w, h, tcell.StyleDefault.Background(p.Bg).Foreground(p.Fg))
	pn.split(pn.clip, s, o, &p)

	return pn.c
}

// split paints the chart of s in r, an area of the pen, and nothing outside
// it. What is too small to be of use is not painted.
func (p *pen) split(r image.Rectangle, s *flow.Split, o SplitOptions, pal *Palette) {
	defer func(c image.Rectangle) { p.clip = c }(p.clip)
	r = r.Intersect(p.clip)
	p.clip = r

	sv, ok := p.newSplitView(r, s, o, pal)
	if !ok {
		return
	}
	sv.header()
	for _, l := range sv.lanes {
		sv.lane(l)
	}
	if sv.more > 0 {
		sv.text(sv.g.label.Min.X, sv.moreY, cut(fmt.Sprintf("+%d more", sv.more), sv.g.label.Dx()), sv.fg(pal.Dim))
	}
	sv.timeAxis()
}

// splitGeom is the columns of the chart.
type splitGeom struct {
	label, plot, value, share, status image.Rectangle // empty for one that is dropped
	// area is where the plot may be. It is the plot, unless the columns are
	// fewer than its cells: the plot is then the end of it that they fill.
	area  image.Rectangle
	right int // where the last column ends
}

// lane is a row of the chart.
type lane struct {
	band int // index of the band, or -1 for the total
	y    int // top row
}

type splitView struct {
	*pen
	pal    *Palette
	opt    SplitOptions
	src    *flow.Split
	cols   *flow.Split // resampled to the plot
	tot    flow.Band   // of cols
	srcTot flow.Band   // of src
	g      splitGeom
	k      int // rows of a lane
	axis   int // row of the time axis

	lanes  []lane
	more   int // bands that have no lane
	moreY  int
	colors []tcell.Color
	scale  float64 // value of the full height of every lane but the total
	shares []flow.Measure
	read   int // bands read now
}

// newSplitView lays the chart out in r. It is false when r is too small.
func (p *pen) newSplitView(r image.Rectangle, s *flow.Split, o SplitOptions, pal *Palette) (*splitView, bool) {
	if s == nil || r.Dy() < 4 {
		return nil, false
	}
	sv := &splitView{pen: p, pal: pal, opt: o, src: s, shares: s.Shares(), colors: pal.bandColors(s.Bands)}
	for i := range s.Bands {
		if s.Bands[i].Latest().Known() {
			sv.read++
		}
	}
	sv.srcTot = s.Total()
	if !sv.place(r) {
		return nil, false
	}
	// A split still filling up takes the part of the plot that it is of its
	// full size, from the right.
	if n, w := s.Len(), sv.g.plot.Dx(); n > 0 && s.Cap > n && n*w/s.Cap < w {
		sv.g.plot.Min.X = sv.g.plot.Max.X - max(n*w/s.Cap, 1)
	}
	sv.cols = s.Columns(sv.g.plot.Dx())
	// The total is resampled from the totals of the readings, not added up
	// from the resampled bands: bands read at different times of a column
	// would add up to a total that no reading had.
	sv.tot = (&flow.Split{Bands: []flow.Band{sv.srcTot}}).Columns(sv.g.plot.Dx()).Bands[0]
	for i := range sv.cols.Bands {
		sv.scale = max(sv.scale, peak(sv.cols.Bands[i].Values))
	}

	return sv, true
}

func peak(vs []flow.Measure) float64 {
	var top float64
	for _, m := range vs {
		if v, ok := m.Get(); ok {
			top = max(top, v)
		}
	}

	return top
}

// interesting says that the band should not be left out for the sake of
// steadier ones.
func interesting(b *flow.Band) bool {
	if b.Unread != "" {
		return true
	}
	switch b.Status() {
	case flow.StatusNew, flow.StatusDraining, flow.StatusDrained, flow.StatusUp, flow.StatusDown:
		return true
	case flow.StatusSteady:
	}

	return false
}

// selected says that the band is the one marked as selected.
func (sv *splitView) selected(band int) bool {
	return sv.opt.Selected != "" && sv.src.Bands[band].Key == sv.opt.Selected
}

// pick chooses the bands that get a lane when there are room for n of them:
// the selected one, the interesting ones, then the largest now. They keep their order.
func (sv *splitView) pick(n int) []int {
	idx := make([]int, len(sv.src.Bands))
	for i := range idx {
		idx[i] = i
	}
	if len(idx) <= n {
		return idx
	}
	now := func(i int) float64 {
		if v, ok := sv.src.Bands[i].Latest().Get(); ok {
			return v
		}

		return -1
	}
	sort.SliceStable(idx, func(a, b int) bool {
		if sa, sb := sv.selected(idx[a]), sv.selected(idx[b]); sa != sb {
			return sa
		}
		ia, ib := interesting(&sv.src.Bands[idx[a]]), interesting(&sv.src.Bands[idx[b]])
		if ia != ib {
			return ia
		}

		return now(idx[a]) > now(idx[b])
	})
	idx = idx[:n]
	slices.Sort(idx)

	return idx
}

// place decides what is shown and where. It is false when there is no room.
func (sv *splitView) place(r image.Rectangle) bool {
	avail := r.Dy() - 2 // the header and the time axis
	n := len(sv.src.Bands)
	shown, extra := n, 0 // lanes of bands, and rows that are not lanes
	if n+1 > avail {
		if avail >= 3 {
			shown, extra = avail-2, 1
		} else {
			shown = avail - 1
		}
	}
	sv.more = n - shown
	if extra == 0 {
		sv.more = 0
	}

	// The tallest lanes that fit, with a blank row between them if they fit
	// with it, else with one between the bands and the total, else none.
	items := shown + 1
	var between, sep int
	for sv.k = sv.maxRows(); sv.k > 1; sv.k-- {
		need := items*sv.k + extra
		if shown > 0 && need+shown <= avail {
			between, sep = 1, 1

			break
		}
		if shown > 0 && need+1 <= avail {
			sep = 1

			break
		}
		if need <= avail {
			break
		}
	}

	y := r.Min.Y + 1
	bands := sv.pick(shown)
	for i, b := range bands {
		sv.lanes = append(sv.lanes, lane{band: b, y: y})
		y += sv.k
		if i < len(bands)-1 {
			y += between
		}
	}
	if extra > 0 {
		sv.moreY = y
		y++
	}
	y += sep
	sv.lanes = append(sv.lanes, lane{band: -1, y: y})
	sv.axis = y + sv.k

	return sv.columns(r)
}

// columns sizes the columns of a row. The status goes first when the plot
// would be too narrow, then the share, then the label shrinks.
func (sv *splitView) columns(r image.Rectangle) bool {
	label := splitMinName
	vw := 3
	for _, l := range sv.lanes {
		if l.band >= 0 {
			label = max(label, width(bandName(&sv.src.Bands[l.band])))
		}
		vw = max(vw, width(sv.value(l.band)))
	}
	label = min(max(label, 5), splitLabel) // the total is called total
	sw := width(sv.shareHead())

	x0, x1 := r.Min.X+sv.markW(), r.Max.X
	for _, drop := range []struct{ status, share bool }{{false, false}, {true, false}, {true, true}} {
		right := 1 + vw
		if !drop.share {
			right += 1 + sw
		}
		if !drop.status {
			right += 1 + splitStatus
		}
		for lw := label; lw >= splitMinName; lw-- {
			plot := x1 - x0 - lw - 1 - right
			if plot < splitMinPlot {
				continue
			}
			g := splitGeom{right: x1}
			g.label = image.Rect(x0, 0, x0+lw, 1)
			g.plot = image.Rect(x0+lw+1, r.Min.Y, x0+lw+1+plot, r.Max.Y)
			g.area = g.plot
			x := g.plot.Max.X + 1
			g.value = image.Rect(x, 0, x+vw, 1)
			x += vw + 1
			if !drop.share {
				g.share = image.Rect(x, 0, x+sw, 1)
				x += sw + 1
			}
			if !drop.status {
				g.status = image.Rect(x, 0, x+splitStatus, 1)
			}
			sv.g = g

			return true
		}
	}

	return false
}

func (sv *splitView) maxRows() int {
	if sv.opt.MaxRows > 1 {
		return sv.opt.MaxRows
	}

	return splitMaxLane
}

// markW is the columns kept before the labels.
func (sv *splitView) markW() int {
	if sv.opt.Selected != "" {
		return splitMark
	}

	return 0
}

func bandName(b *flow.Band) string {
	if b.Label != "" {
		return b.Label
	}

	return b.Key
}

// value is the newest reading of a lane.
func (sv *splitView) value(band int) string {
	b := sv.total(band)
	if v, ok := b.Latest().Get(); ok {
		return loadText(sv.src.Basis, v)
	}

	return none
}

// total is the band of a lane: the sum of them all when band is -1.
func (sv *splitView) total(band int) *flow.Band {
	if band >= 0 {
		return &sv.src.Bands[band]
	}

	return &sv.srcTot
}

// shareHead names the share column, and says over how many bands it is when
// not all are read.
func (sv *splitView) shareHead() string {
	if sv.read == len(sv.src.Bands) {
		return "SHARE"
	}

	return fmt.Sprintf("SHARE of %d/%d", sv.read, len(sv.src.Bands))
}

func loadText(b flow.Basis, v float64) string {
	if b != flow.BasisCPU {
		return rate(v)
	}
	if v < 1000 {
		return fmt.Sprintf("%.0fm", v)
	}

	return fmt.Sprintf("%.1fc", v/1000)
}

func (sv *splitView) header() {
	g := sv.g
	st := sv.fg(sv.pal.Header)
	y := sv.clip.Min.Y
	sv.fit(g.area.Min.X, y, g.area.Dx(), sv.scaleNote(), sv.fg(sv.pal.Dim))
	sv.right(g.value.Min.X, y, g.value.Dx(), sv.unit(), st)
	if !g.share.Empty() {
		sv.right(g.share.Min.X, y, g.share.Dx(), sv.shareHead(), st)
	}
	if !g.status.Empty() {
		sv.fit(g.status.Min.X, y, g.status.Dx(), "STATUS", st)
	}
}

func (sv *splitView) unit() string {
	if sv.src.Basis == flow.BasisNone {
		return "LOAD"
	}

	return strings.ToUpper(sv.src.Basis.String())
}

// scaleNote says which scale the lanes are drawn to.
func (sv *splitView) scaleNote() string {
	if sv.opt.PerLane {
		return "scale: each lane to its own max"
	}

	// The total is taller than any lane: it is drawn to its own scale, which
	// is told too, so that its height is not read against the lanes'.
	return "scale: lanes 0 to " + loadText(sv.src.Basis, sv.scale) +
		", total 0 to " + loadText(sv.src.Basis, peak(sv.tot.Values))
}

// lane paints a row of the chart: the plot over its rows, and the words at
// the baseline.
func (sv *splitView) lane(l lane) {
	g := sv.g
	b := sv.total(l.band)
	vals, top, color := sv.cols.Bands, sv.scale, sv.pal.Dim
	var series []flow.Measure
	if l.band >= 0 {
		series, color = vals[l.band].Values, sv.colors[l.band]
		if sv.opt.PerLane {
			top = peak(series)
		}
	} else {
		series = sv.tot.Values
		top = peak(series)
	}
	sv.series(l.y, series, top, color)

	y := l.y + sv.k - 1
	name, nameSt := "total", sv.fg(sv.pal.Fg)
	if l.band >= 0 {
		name, nameSt = bandName(b), sv.fg(color)
		sv.mark(image.Rect(sv.clip.Min.X, l.y, sv.clip.Max.X, l.y+sv.k), Hit{Lane: l.band, Pod: -1})
		if sv.selected(l.band) {
			sv.put(sv.clip.Min.X, y, '▶', sv.fg(sv.pal.Title).Bold(true))
			nameSt = nameSt.Bold(true)
		}
	}
	sv.fit(g.label.Min.X, y, g.label.Dx(), name, nameSt)

	if b.Unread != "" && l.band >= 0 {
		end := max(g.value.Max.X, g.share.Max.X, g.status.Max.X)
		sv.fit(g.value.Min.X, y, end-g.value.Min.X, b.Unread, sv.fg(sv.pal.Err))

		return
	}
	val := sv.value(l.band)
	vst := sv.fg(sv.pal.Fg)
	if val == none {
		vst = sv.fg(sv.pal.Dim)
	}
	sv.right(g.value.Min.X, y, g.value.Dx(), val, vst)
	if l.band < 0 {
		sv.status(y, b.Status(), true)

		return
	}
	if !g.share.Empty() {
		if sh, ok := sv.shares[l.band].Get(); ok {
			sv.right(g.share.Min.X, y, g.share.Dx(), percent(sh), sv.fg(sv.pal.Fg))
		} else {
			sv.right(g.share.Min.X, y, g.share.Dx(), none, sv.fg(sv.pal.Dim))
		}
	}
	sv.status(y, b.Status(), false)
}

// status writes the word of a status. The total has the arrows only.
func (sv *splitView) status(y int, s flow.Status, arrowsOnly bool) {
	g := sv.g.status
	if g.Empty() {
		return
	}
	word, color := "", sv.pal.Fg
	switch s {
	case flow.StatusUp:
		word = "↑"
	case flow.StatusDown:
		word = "↓"
	case flow.StatusNew:
		word, color = "new", sv.pal.OK
	case flow.StatusDraining:
		word, color = "draining", sv.pal.Warn
	case flow.StatusDrained:
		word, color = "drained", sv.pal.Warn
	case flow.StatusSteady:
	}
	if arrowsOnly {
		switch s {
		case flow.StatusDraining:
			word, color = "↓", sv.pal.Fg
		case flow.StatusNew, flow.StatusDrained:
			word = ""
		case flow.StatusUp, flow.StatusDown, flow.StatusSteady:
		}
	}
	sv.fit(g.Min.X, y, g.Dx(), word, sv.fg(color))
}

// series paints one lane: a filled area in color, k rows tall, scaled so that
// top is the full height. A reading that is missing is a dim dot on the
// baseline, a zero is a dim underline, and anything above zero is at least
// the lowest block, so the three never look alike.
func (sv *splitView) series(y int, vals []flow.Measure, top float64, color tcell.Color) {
	p := sv.g.plot
	full := sv.k * 8
	dim := sv.fg(sv.pal.Dim)
	for j := range p.Dx() {
		x := p.Min.X + j
		for r := range sv.k {
			sv.put(x, y+r, ' ', sv.fg(sv.pal.Fg))
		}
		var m flow.Measure
		if j < len(vals) {
			m = vals[j]
		}
		v, ok := m.Get()
		switch {
		case !ok:
			sv.put(x, y+sv.k-1, gap, dim)

			continue
		case v <= 0 || top <= 0:
			sv.put(x, y+sv.k-1, '_', dim)

			continue
		}
		eighths := min(max(int(v/top*float64(full)+0.5), 1), full)
		st := sv.fg(color)
		for r := range sv.k { // from the bottom
			switch n := min(eighths-r*8, 8); {
			case n >= 8:
				sv.put(x, y+sv.k-1-r, '█', st)
			case n > 0:
				sv.put(x, y+sv.k-1-r, lowerBlocks[n-1], st)
			}
		}
	}
}
