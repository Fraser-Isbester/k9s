// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package ui

import (
	"slices"
	"sort"

	"github.com/derailed/k9s/internal/model1"
)

// rowOrder is the rows a table shows, in the order it shows them: the rows of
// the data that pass the filter, sorted. It follows changes of the data by
// placing the rows that changed instead of sorting all again. It belongs to
// the UI goroutine.
type rowOrder struct {
	ids    []string
	sc     model1.SortColumn
	filter model1.FilterOpts
	// order places a row among the others, and match tells if the filter keeps
	// it. They are bound to the header of the data the rows are of.
	order  model1.RowOrder
	match  func(*model1.RowEvent) bool
	sorted bool
	// noAge holds the rows that have no age: the rows are sorted by age only
	// as long as there are none.
	noAge map[string]struct{}
	// valid is set if ids are what sc and filter make of the data.
	valid bool
	// dropped and added are the rows apply took out and put in.
	dropped, added []string
}

// reset arranges the rows of data from scratch.
func (o *rowOrder) reset(data *model1.TableData, sc model1.SortColumn, f model1.FilterOpts) {
	o.ids, o.noAge, o.sorted = data.Arrange(f, sc)
	o.sc, o.filter = sc, f
	o.bind(data)
	o.valid = true
}

// bind readies the order and the filter for rows of data.
func (o *rowOrder) bind(data *model1.TableData) {
	o.order, _ = data.OrderBy(o.sc)
	o.order = o.order.WithAges(len(o.noAge) == 0)
	o.match = data.Matcher(o.filter)
}

// fits tells if the rows are arranged for sc and f.
func (o *rowOrder) fits(sc model1.SortColumn, f model1.FilterOpts) bool {
	return o.valid && o.sorted && o.sc == sc && o.filter == f
}

// mergeAbove is the number of rows to place at once above which they are
// merged in with the others instead of one by one.
const mergeAbove = 32

// apply follows the rows that changed or were removed: they are taken out and
// put in their place again if data still has them and the filter keeps them. It
// returns false, with the order left unusable, if the rows are to be arranged
// from scratch.
func (o *rowOrder) apply(data *model1.TableData, changed, deleted []string) bool {
	if !o.valid || !o.sorted {
		return false
	}
	touched := len(changed) + len(deleted)
	o.dropped, o.added = o.dropped[:0], o.added[:0]
	if touched == 0 {
		return true
	}
	if touched > len(o.ids)/2+mergeAbove {
		return false
	}
	byAge := o.order.ByAge()
	hadAges := len(o.noAge) == 0

	affected := make(map[string]struct{}, touched)
	for _, id := range changed {
		affected[id] = struct{}{}
	}
	for _, id := range deleted {
		affected[id] = struct{}{}
	}
	o.dropped, o.added = o.dropped[:0], o.added[:0]
	kept := o.ids[:0]
	for _, id := range o.ids {
		if _, ok := affected[id]; ok {
			delete(o.noAge, id)
			o.dropped = append(o.dropped, id)
			continue
		}
		kept = append(kept, id)
	}
	o.ids = kept

	placed := make([]model1.RowEvent, 0, len(affected))
	for id := range affected {
		re, ok := data.FindRow(id)
		if !ok || !o.match(&re) {
			continue
		}
		if re.Row.Age.IsZero() {
			o.noAge[id] = struct{}{}
		}
		placed = append(placed, re)
		o.added = append(o.added, id)
	}
	if hasAges := len(o.noAge) == 0; byAge && hasAges != hadAges {
		o.valid = false
		return false
	}
	o.order = o.order.WithAges(len(o.noAge) == 0)

	slices.SortFunc(placed, func(a, b model1.RowEvent) int {
		switch {
		case o.order.Before(&a.Row, &b.Row):
			return -1
		case o.order.Before(&b.Row, &a.Row):
			return 1
		}

		return 0
	})
	if len(placed) > mergeAbove {
		return o.merge(data, placed)
	}
	for i := range placed {
		if !o.insert(data, &placed[i]) {
			o.valid = false
			return false
		}
	}

	return true
}

// insert puts a row in its place.
func (o *rowOrder) insert(data *model1.TableData, re *model1.RowEvent) bool {
	var gone bool
	at := sort.Search(len(o.ids), func(i int) bool {
		other, ok := data.FindRow(o.ids[i])
		if !ok {
			gone = true
			return true
		}

		return !o.order.Before(&other.Row, &re.Row)
	})
	if gone {
		return false
	}
	o.ids = slices.Insert(o.ids, at, re.Row.ID)

	return true
}

// merge puts rows, which are sorted, in with the others in one go.
func (o *rowOrder) merge(data *model1.TableData, placed []model1.RowEvent) bool {
	out := make([]string, 0, len(o.ids)+len(placed))
	next := 0
	for _, id := range o.ids {
		other, ok := data.FindRow(id)
		if !ok {
			o.valid = false
			return false
		}
		for next < len(placed) && o.order.Before(&placed[next].Row, &other.Row) {
			out = append(out, placed[next].Row.ID)
			next++
		}
		out = append(out, id)
	}
	for ; next < len(placed); next++ {
		out = append(out, placed[next].Row.ID)
	}
	o.ids = out

	return true
}

// indexOf returns the position of a row, or -1.
func (o *rowOrder) indexOf(id string) int {
	return slices.Index(o.ids, id)
}

// widths counts, by column, how many rows have a field of each width, so that
// how wide columns are is known without looking at all rows again.
type widths [][]int32

// count adds a row to the counts, or takes it out if n is -1.
func (w *widths) count(re *model1.RowEvent, n int32) {
	for i, f := range re.Row.Fields {
		if i >= len(*w) {
			break
		}
		l := len(f) + 1
		col := (*w)[i]
		if l >= len(col) {
			col = append(col, make([]int32, l+1-len(col))...)
			(*w)[i] = col
		}
		col[l] += n
	}
}

// max returns the width of the widest field of a column.
func (w widths) max(col int) int {
	cc := w[col]
	for l := len(cc) - 1; l > 0; l-- {
		if cc[l] > 0 {
			return l
		}
	}

	return 0
}
