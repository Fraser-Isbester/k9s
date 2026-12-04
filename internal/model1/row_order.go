// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model1

import (
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/sahilm/fuzzy"
)

// RowOrder compares rows the way TableData.Sort orders them, so that a row can
// be put in its place in rows that are sorted already.
type RowOrder struct {
	idx                              int
	clusterCol                       int
	isNumber, isDuration, isCapacity bool
	byAge, isAge                     bool
	asc                              bool
}

// OrderBy returns the order Sort gives rows when sorting by sc. It returns false
// if the table has no such column: Sort then leaves the rows as they are.
func (t *TableData) OrderBy(sc SortColumn) (RowOrder, bool) {
	t.mx.RLock()
	defer t.mx.RUnlock()

	idx, ok := t.header.IndexOf(sc.Name, true)
	if !ok {
		return RowOrder{}, false
	}
	col := t.header[idx]
	clusterCol, ok := t.header.IndexOf(ClusterColName, true)
	if !ok {
		clusterCol = -1
	}

	return RowOrder{
		idx:        idx,
		clusterCol: clusterCol,
		isNumber:   col.MX,
		isDuration: col.Time,
		isCapacity: col.Capacity,
		byAge:      sc.Name == ageCol,
		asc:        sc.ASC,
	}, true
}

// ByAge tells if the rows are sorted by their age, as far as they all have one.
func (o RowOrder) ByAge() bool {
	return o.byAge
}

// WithAges tells the order if all the rows it sorts have an age. Rows are
// sorted by the time they were created only then: a row without one would
// make the order unfit for the others.
func (o RowOrder) WithAges(all bool) RowOrder {
	o.isAge = o.byAge && all

	return o
}

// Before returns true if r1 is to come before r2.
func (o RowOrder) Before(r1, r2 *Row) bool {
	less := lessRow(o.isAge, o.isNumber, o.isDuration, o.isCapacity, o.idx, o.clusterCol, *r1, *r2)
	if o.asc {
		return less
	}

	return !less
}

// Matcher returns what tells whether a row is kept by Filter. It is the
// filter of rows one by one: rows are kept if they match, whatever the others
// are, so a table can be filtered as it changes. The matcher is bound to the
// header of the table. It is not for concurrent use.
func (t *TableData) Matcher(f FilterOpts) func(*RowEvent) bool {
	t.mx.RLock()
	defer t.mx.RUnlock()

	var toast func(*RowEvent) bool
	if f.Toast {
		idx, ok := t.header.IndexOf("VALID", true)
		toast = func(re *RowEvent) bool { return ok && re.Row.Fields[idx] != "" }
	}
	text := t.textMatcher(f.Filter)
	switch {
	case toast == nil && text == nil:
		return func(*RowEvent) bool { return true }
	case text == nil:
		return toast
	case toast == nil:
		return text
	}

	return func(re *RowEvent) bool { return toast(re) && text(re) }
}

// textMatcher returns what tells whether a row matches a filter typed by the
// user, or nil if there is none to apply.
func (t *TableData) textMatcher(q string) func(*RowEvent) bool {
	if q == "" || internal.IsLabelSelector(q) {
		return nil
	}
	if fq, ok := internal.IsFuzzySelector(q); ok {
		fq = strings.TrimSpace(fq)
		ids := make([]string, 1)

		return func(re *RowEvent) bool {
			ids[0] = re.Row.ID

			return len(fuzzy.Find(fq, ids)) > 0
		}
	}
	if strings.Contains(q, " ") {
		return nil
	}

	inverse := internal.IsInverseSelector(q)
	if inverse {
		q = q[1:]
	}
	rx, err := regexp.Compile(`(?i)(` + q + `)`)
	if err != nil {
		slog.Error("RX filter failed", slogs.Error, fmt.Errorf("invalid rx filter %q: %w", q, err))
		return nil
	}
	vidx := t.header.FilterColIndices(t.namespace, true)
	var buf []byte

	return func(re *RowEvent) bool {
		buf = buf[:0]
		var n int
		for idx, r := range re.Row.Fields {
			if vidx.Has(idx) {
				if n > 0 {
					buf = append(buf, spacer...)
				}
				buf = append(buf, r...)
				n++
			}
		}

		return rx.Match(buf) != inverse
	}
}

// Same returns true if both events show the same.
func (r *RowEvent) Same(o *RowEvent) bool {
	if r.Kind != o.Kind || r.Row.ID != o.Row.ID || r.Row.Cluster != o.Row.Cluster || !r.Row.Age.Equal(o.Row.Age) {
		return false
	}
	if !r.Row.Fields.Equal(o.Row.Fields) {
		return false
	}

	return Fields(r.Deltas).Equal(Fields(o.Deltas))
}

// ChangesFrom tells which rows were added or changed, and which were removed,
// compared to the table it follows.
func (t *TableData) ChangesFrom(prev *TableData) (changed, deleted []string) {
	t.mx.RLock()
	defer t.mx.RUnlock()
	prev.mx.RLock()
	defer prev.mx.RUnlock()

	seen := make([]bool, len(prev.rowEvents.events))
	for i := range t.rowEvents.events {
		re := &t.rowEvents.events[i]
		j, ok := prev.rowEvents.index[re.Row.ID]
		if !ok {
			changed = append(changed, re.Row.ID)
			continue
		}
		seen[j] = true
		if !re.Same(&prev.rowEvents.events[j]) {
			changed = append(changed, re.Row.ID)
		}
	}
	for j, ok := range seen {
		if !ok {
			deleted = append(deleted, prev.rowEvents.events[j].Row.ID)
		}
	}

	return changed, deleted
}

// Arrange returns the ids of the rows f keeps, in the order Sort gives them when
// sorting by sc, and the ids of those that have no age. The table is left as
// it is. It returns false if the table has no column to sort by: rows are in
// the order Filter gives them then.
func (t *TableData) Arrange(f FilterOpts, sc SortColumn) (ids []string, noAge map[string]struct{}, sorted bool) {
	var evs []RowEvent
	if _, ranked := internal.IsFuzzySelector(f.Filter); ranked {
		// Fuzzy matching ranks rows: leave it to Filter.
		kept := t.Filter(f)
		kept.mx.RLock()
		evs = slices.Clone(kept.rowEvents.events)
		kept.mx.RUnlock()
	} else {
		match := t.Matcher(f)
		t.mx.RLock()
		evs = make([]RowEvent, 0, len(t.rowEvents.events))
		for i := range t.rowEvents.events {
			if match(&t.rowEvents.events[i]) {
				evs = append(evs, t.rowEvents.events[i])
			}
		}
		t.mx.RUnlock()
	}

	noAge = make(map[string]struct{})
	for i := range evs {
		if evs[i].Row.Age.IsZero() {
			noAge[evs[i].Row.ID] = struct{}{}
		}
	}
	order := make([]*RowEvent, len(evs))
	for i := range evs {
		order[i] = &evs[i]
	}
	var o RowOrder
	if o, sorted = t.OrderBy(sc); sorted {
		o = o.WithAges(len(noAge) == 0)
		slices.SortFunc(order, func(a, b *RowEvent) int {
			if a == b {
				return 0
			}
			if o.Before(&a.Row, &b.Row) {
				return -1
			}

			return 1
		})
	}
	ids = make([]string, len(order))
	for i, re := range order {
		ids[i] = re.Row.ID
	}

	return ids, noAge, sorted
}
