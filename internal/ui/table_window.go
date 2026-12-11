// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package ui

import (
	"log/slog"
	"strings"
	"time"

	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
)

// eagerRows is the number of rows up to which a table builds the cells of all
// its rows. Beyond it only the rows that are on screen, or about to be, have
// cells: tview reads nothing else of a table than the rows it draws, and the
// rows that move the selection.
var eagerRows = 500

// colSig is what of a column the cells of a table depend on.
type colSig struct {
	name                               string
	align                              int
	wide, mx, time, capacity, vs, hide bool
	decorated                          bool
	shown                              bool
}

// tableView is what a table shows, and the cells that are built for it. It
// belongs to the UI goroutine.
type tableView struct {
	// data holds the rows of the table, decorated and not filtered.
	data  *model1.TableData
	order rowOrder
	sig   []colSig
	// cellSig is the columns the cells were built for.
	cellSig []colSig
	pads    MaxyPad
	// widths count the widths of the fields of the rows in order.
	widths widths
	// gen counts the times the rows were changed. built[r] is the gen row r has
	// cells for, zero if it has none.
	gen    uint64
	built  []uint64
	nbuilt int
	// holder is the cell the rows that have no cells of their own are.
	holder *tview.TableCell
	// rows is the number of rows tview holds, header excluded.
	rows int
	ns   string
	// rebuilds counts the times rows were arranged from scratch.
	rebuilds int
	// agePaintedAt is when visible AGE cells were last formatted at paint time.
	agePaintedAt time.Time
}

func (v *tableView) reset() {
	*v = tableView{holder: v.holder, gen: v.gen}
}

// signature returns what the cells of the table depend on, columns included.
func (t *Table) signature(h model1.Header) []colSig {
	sig := make([]colSig, len(h))
	for i := range h {
		sig[i] = colSig{
			name: h[i].Name, align: h[i].Align,
			wide: h[i].Wide, mx: h[i].MX, time: h[i].Time, capacity: h[i].Capacity, vs: h[i].VS, hide: h[i].Hide,
			decorated: h[i].Decorator != nil,
			shown:     !t.shouldExcludeColumn(h[i]),
		}
	}

	return sig
}

// virtual tells if the cells of the table are built for the rows on screen only.
func (t *Table) virtual() bool {
	return len(t.view.order.ids) > eagerRows
}

// innerRows returns how many rows fit on screen.
func (t *Table) innerRows() int {
	_, _, _, h := t.GetInnerRect()

	return max(h, 1)
}

// materialize builds the cells of the rows that have to have them: the rows on
// screen and some around them, those the selection or a page jump can reach.
func (t *Table) materialize() {
	n := len(t.view.order.ids)
	if n == 0 {
		return
	}
	if !t.virtual() {
		t.build(1, n+1)
		return
	}
	h := t.innerRows()
	off, _ := t.GetOffset()
	sel, _ := t.GetSelection()
	// The table moves to show the selection when it draws.
	t.build(off+1-h/2, off+1+h+h/2)
	t.build(sel-h/2, sel+h+h/2)
}

// build builds the cells of rows first to last, last excluded, that are not up
// to date.
func (t *Table) build(first, last int) {
	v := &t.view
	if v.data == nil {
		return
	}
	var (
		ns      = t.GetModel().GetNamespace()
		hdr     = v.data.Header()
		color   = model1.DefaultColorer
		styles  = t.styles.Table()
		markFg  = styles.MarkColor.Color()
		cluster = model1.ClusterColName
	)
	if t.colorerFn != nil {
		color = t.colorerFn
	}
	if v.nbuilt > 12*t.innerRows()+eagerRows {
		// Cells of rows scrolled past pile up: start afresh.
		t.resetCells()
	}
	last = min(last, len(v.order.ids)+1)
	for r := max(first, 1); r < last; r++ {
		if v.built[r] == v.gen {
			continue
		}
		re, ok := v.data.FindRow(v.order.ids[r-1])
		if !ok {
			slog.Error("Unable to find row event", slogs.RowID, v.order.ids[r-1])
			continue
		}
		if v.built[r] == 0 {
			v.nbuilt++
		}
		v.built[r] = v.gen
		t.buildRow(r, &re, hdr, ns, color, cluster, markFg)
	}
}

func (t *Table) buildRow(r int, re *model1.RowEvent, h model1.Header, ns string, color model1.ColorerFunc, clusterCol string, markFg tcell.Color) {
	v := &t.view
	var (
		col     int
		fg      = color(ns, h, re)
		marked  = t.IsMarked(re.Row.ID)
		stale   = !marked && t.isClusterStale(re.Row.Cluster)
		cc, has = t.clusterColor(re.Row.Cluster)
		now     = time.Now()
	)
	for c, field := range re.Row.Fields {
		if c >= len(h) {
			slog.Error("Field/header overflow detected. Check your mappings!",
				slogs.GVR, t.GVR(),
				slogs.Cell, c,
				slogs.HeaderSize, len(h),
			)
			continue
		}
		if !v.sig[c].shown {
			continue
		}

		if h.IsTimeCol(c) {
			if isAgeCol(h, c) && !re.Row.CreationTimestamp().IsZero() {
				field = re.Row.FormatAge(now)
			} else if formatted, ok := formatPaintAge(field, now); ok {
				field = formatted
			}
		} else if !re.Deltas.IsBlank() {
			var old string
			if c < len(re.Deltas) {
				old = re.Deltas[c]
			}
			field += Deltas(old, field)
		}

		if h[c].Decorator != nil {
			field = h[c].Decorator(field)
		}
		if h[c].Align == tview.AlignLeft {
			if h.IsTimeCol(c) {
				field = padAge(field, v.pads[c])
			} else {
				field = formatCell(field, v.pads[c])
			}
		}
		if h[c].Clusters && !marked {
			field = t.colorClusters(field)
		}

		cell := tview.NewTableCell(field)
		cell.SetExpansion(1)
		cell.SetAlign(h[c].Align)
		cell.SetTextColor(fg)
		if has && h[c].Name == clusterCol {
			// The cluster is told by its color. Rows keep the color of their status elsewhere.
			cell.SetTextColor(cc)
		}
		if marked {
			cell.SetTextColor(markFg)
		}
		if stale {
			cell.SetAttributes(tcell.AttrDim)
		}
		if col == 0 {
			cell.SetReference(re.Row.ID)
		}
		t.SetCell(r, col, cell)
		col++
	}
}

// isAgeCol tells if a column shows the age of its row. Other time columns,
// such as the duration of a job or the last schedule of a cron job, tell a
// time of their own: the age of the row is not theirs.
func isAgeCol(h model1.Header, c int) bool {
	return h.IsTimeCol(c) && strings.EqualFold(h[c].Name, "AGE")
}

// padAge pads a time cell to the width of its column but never cuts it: the
// column is as wide as its fields were when the rows were rendered, and the
// time told at paint time can be wider, as 1m30s is than 90s, or grow since.
// The table widens the column to fit.
func padAge(field string, width int) string {
	if len(field) >= width || !IsASCII(field) {
		return field
	}

	return Pad(field, width)
}

// refreshVisibleAges updates AGE cells for only the currently visible viewport
// rows when at least one second has elapsed since the last paint-time age pass.
func (t *Table) refreshVisibleAges() {
	v := &t.view
	if v.data == nil || len(v.order.ids) == 0 {
		return
	}
	now := time.Now()
	if !v.agePaintedAt.IsZero() && now.Sub(v.agePaintedAt) < time.Second {
		return
	}
	v.agePaintedAt = now

	hdr := v.data.Header()
	// Find visible time column indices (field index -> visual column index).
	type ageCol struct {
		fieldIdx int
		visCol   int
	}
	var cols []ageCol
	vis := 0
	for c := range hdr {
		if c < len(v.sig) && !v.sig[c].shown {
			continue
		}
		if hdr.IsTimeCol(c) {
			cols = append(cols, ageCol{fieldIdx: c, visCol: vis})
		}
		vis++
	}
	if len(cols) == 0 {
		return
	}

	off, _ := t.GetOffset()
	last := min(off+1+t.innerRows(), len(v.order.ids)+1)
	for r := max(off+1, 1); r < last; r++ {
		if r >= len(v.built) || v.built[r] != v.gen {
			continue
		}
		re, ok := v.data.FindRow(v.order.ids[r-1])
		if !ok {
			continue
		}
		for _, ac := range cols {
			if ac.fieldIdx >= len(re.Row.Fields) {
				continue
			}
			var formatted string
			if isAgeCol(hdr, ac.fieldIdx) && !re.Row.CreationTimestamp().IsZero() {
				formatted = re.Row.FormatAge(now)
			} else {
				var ok bool
				formatted, ok = formatPaintAge(re.Row.Fields[ac.fieldIdx], now)
				if !ok {
					continue
				}
			}
			if hdr[ac.fieldIdx].Decorator != nil {
				formatted = hdr[ac.fieldIdx].Decorator(formatted)
			}
			if hdr[ac.fieldIdx].Align == tview.AlignLeft && ac.fieldIdx < len(v.pads) {
				formatted = padAge(formatted, v.pads[ac.fieldIdx])
			}
			if cell := t.GetCell(r, ac.visCol); cell != nil {
				cell.SetText(formatted)
			}
		}
	}
}

// Draw draws the table, with cells for the rows it shows.
func (t *Table) Draw(screen tcell.Screen) {
	t.materialize()
	t.refreshVisibleAges()
	t.SelectTable.Table.Draw(screen)
	// Drawing moves the table to keep the selection, or the end, in view.
	if t.shownRowsBuilt() {
		return
	}
	t.materialize()
	t.refreshVisibleAges()
	t.SelectTable.Table.Draw(screen)
}

// shownRowsBuilt tells if the rows the table was just drawn with have cells.
func (t *Table) shownRowsBuilt() bool {
	v := &t.view
	if !t.virtual() {
		return true
	}
	off, _ := t.GetOffset()
	for r := off + 1; r < min(off+1+t.innerRows(), len(v.order.ids)+1); r++ {
		if v.built[r] != v.gen {
			return false
		}
	}

	return true
}

// InputHandler returns the handler of keyboard events.
func (t *Table) InputHandler() func(event *tcell.EventKey, setFocus func(p tview.Primitive)) {
	inner := t.SelectTable.Table.InputHandler()

	return func(event *tcell.EventKey, setFocus func(p tview.Primitive)) {
		t.prepareMove()
		inner(event, setFocus)
	}
}

// prepareMove builds the cells of the rows the selection can move to, for the
// table moves it by looking at the cells it finds.
func (t *Table) prepareMove() {
	if !t.virtual() {
		return
	}
	n := len(t.view.order.ids)
	h := t.innerRows()
	sel, _ := t.GetSelection()
	t.build(max(1, sel-h), min(n+1, sel+h+1))
	t.build(1, 2)
	t.build(n, n+1)
}

// fitRows makes tview hold as many rows as the table has. Rows that have no
// cells yet are the same placeholder, which is selectable: tview moves the
// selection to the cells it finds.
func (t *Table) fitRows() {
	v := &t.view
	n := len(v.order.ids)
	for v.rows < n {
		v.rows++
		t.SetCell(v.rows, 0, v.holder)
	}
	for v.rows > n {
		t.RemoveRow(v.rows)
		v.rows--
	}
	switch {
	case len(v.built) <= n:
		v.built = append(v.built, make([]uint64, n+1-len(v.built))...)
	case len(v.built) > n+1:
		for _, g := range v.built[n+1:] {
			if g != 0 {
				v.nbuilt--
			}
		}
		v.built = v.built[:n+1]
	}
}

// resetCells drops all the cells, and makes the header and the placeholders again.
func (t *Table) resetCells() {
	v := &t.view
	t.SelectTable.Table.Clear()
	v.rows, v.built, v.nbuilt = 0, nil, 0
	if v.data != nil {
		t.refreshHeaders(v.data.Header())
	}
	t.fitRows()
}

// Clear removes all the rows of the table.
func (t *Table) Clear() *tview.Table {
	t.view.reset()

	return t.SelectTable.Table.Clear()
}
