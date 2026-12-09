// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model1

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/sahilm/fuzzy"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
)

// SortFn represent a function that can sort columnar data.
type SortFn func(rows Rows, sortCol SortColumn)

// SortColumn represents a sortable column.
type SortColumn struct {
	Name string
	ASC  bool
}

// IsSet checks if the sort column is set.
func (s SortColumn) IsSet() bool {
	return s.Name != ""
}

const spacer = " "

type FilterOpts struct {
	Toast  bool
	Filter string
	Invert bool
}

// TableData tracks a K8s resource for tabular display.
type TableData struct {
	header    Header
	rowEvents *RowEvents
	namespace string
	gvr       *client.GVR
	mx        sync.RWMutex
	// changedAt tracks when the rows that are still highlighted changed, see
	// UpdateAt. seen is scratch space UpdateAt reuses.
	changedAt map[string]time.Time
	seen      []bool
	// lit holds the latest row of each row that is still highlighted, see Apply.
	lit map[string]Row
}

// NewTableData returns a new table.
func NewTableData(gvr *client.GVR) *TableData {
	return &TableData{
		gvr:       gvr,
		rowEvents: NewRowEvents(10),
	}
}

func NewTableDataFull(gvr *client.GVR, ns string, h Header, re *RowEvents) *TableData {
	t := NewTableDataWithRows(gvr, h, re)
	t.namespace = ns

	return t
}

func NewTableDataWithRows(gvr *client.GVR, h Header, re *RowEvents) *TableData {
	t := NewTableData(gvr)
	t.header, t.rowEvents = h, re

	return t
}

func NewTableDataFromTable(td *TableData) *TableData {
	t := NewTableData(td.gvr)
	t.header = td.header
	t.rowEvents = td.rowEvents
	t.namespace = td.namespace

	return t
}

func (t *TableData) AddRow(re *RowEvent) {
	t.rowEvents.Add(re)
}

func (t *TableData) SetRow(idx int, re *RowEvent) {
	t.rowEvents.Set(idx, re)
}

func (t *TableData) FindRow(id string) (RowEvent, bool) {
	t.mx.RLock()
	defer t.mx.RUnlock()

	return t.rowEvents.Get(id)
}

func (t *TableData) RowAt(idx int) (RowEvent, bool) {
	return t.rowEvents.At(idx)
}

func (t *TableData) RowsRange(f ReRangeFn) {
	t.rowEvents.Range(f)
}

func (t *TableData) Sort(sc SortColumn) {
	col, idx := t.HeadCol(sc.Name, true)
	if idx < 0 {
		return
	}
	_, t.rowEvents.clusterCol = t.HeadCol(ClusterColName, true)
	t.rowEvents.naLast = col.NALast
	t.rowEvents.Sort(
		t.GetNamespace(),
		idx,
		col.Time,
		col.MX,
		col.Capacity,
		sc.Name == ageCol,
		sc.ASC,
	)
}

func (t *TableData) Header() Header {
	return t.header
}

// HeaderCount returns the number of header cols.
func (t *TableData) HeaderCount() int {
	t.mx.RLock()
	defer t.mx.RUnlock()

	return len(t.header)
}

func (t *TableData) HeadCol(n string, w bool) (header HeaderColumn, idx int) {
	idx, ok := t.header.IndexOf(n, w)
	if !ok {
		return HeaderColumn{}, -1
	}

	return t.header[idx], idx
}

func (t *TableData) Filter(f FilterOpts) *TableData {
	td := NewTableDataFromTable(t)

	if f.Toast {
		td.rowEvents = t.filterToast()
	}
	if f.Filter == "" || internal.IsLabelSelector(f.Filter) {
		return td
	}
	if f, ok := internal.IsFuzzySelector(f.Filter); ok {
		td.rowEvents = td.fuzzyFilter(f)
		return td
	}
	rr, err := td.rxFilter(f.Filter, internal.IsInverseSelector(f.Filter))
	if err == nil {
		td.rowEvents = rr
	} else {
		slog.Error("RX filter failed", slogs.Error, err)
	}

	return td
}

func (t *TableData) rxFilter(q string, inverse bool) (*RowEvents, error) {
	if strings.Contains(q, " ") {
		return t.rowEvents, nil
	}

	if inverse {
		q = q[1:]
	}
	rx, err := regexp.Compile(`(?i)(` + q + `)`)
	if err != nil {
		return nil, fmt.Errorf("invalid rx filter %q: %w", q, err)
	}

	vidx := t.header.FilterColIndices(t.namespace, true)
	rr := NewRowEvents(t.RowCount() / 2)
	t.rowEvents.Range(func(_ int, re RowEvent) bool {
		ff := make([]string, 0, len(re.Row.Fields))
		for idx, r := range re.Row.Fields {
			if !vidx.Has(idx) {
				continue
			}
			ff = append(ff, r)
		}
		match := rx.MatchString(strings.Join(ff, spacer))
		if (inverse && !match) || (!inverse && match) {
			rr.Add(&re)
		}

		return true
	})

	return rr, nil
}

func (t *TableData) fuzzyFilter(q string) *RowEvents {
	q = strings.TrimSpace(q)
	ss := make([]string, 0, t.RowCount()/2)
	t.rowEvents.Range(func(_ int, re RowEvent) bool {
		ss = append(ss, re.Row.ID)
		return true
	})

	mm := fuzzy.Find(q, ss)
	rr := NewRowEvents(t.RowCount() / 2)
	for _, m := range mm {
		if re, ok := t.rowEvents.At(m.Index); !ok {
			slog.Error("Unable to find event for index in fuzzfilter", slogs.Index, m.Index)
		} else {
			rr.Add(&re)
		}
	}

	return rr
}

func (t *TableData) filterToast() *RowEvents {
	rr := NewRowEvents(10)
	idx, ok := t.header.IndexOf("VALID", true)
	if !ok {
		return rr
	}
	t.rowEvents.Range(func(_ int, re RowEvent) bool {
		if re.Row.Fields[idx] != "" {
			rr.Add(&re)
		}
		return true
	})

	return rr
}

func (t *TableData) GetNamespace() string {
	t.mx.RLock()
	defer t.mx.RUnlock()

	return t.namespace
}

func (t *TableData) Reset(ns string) {
	t.mx.Lock()
	t.namespace = ns
	t.mx.Unlock()

	t.Clear()
}

func (t *TableData) Render(ctx context.Context, r Renderer, oo []runtime.Object) error {
	_, _, err := t.RenderCached(ctx, r, oo, nil, time.Time{}, 0)

	return err
}

// RenderCached is Render, but reuses the rows c holds for objects that did not
// change, see HydrateCached. It tells which rows were added or changed and
// which were removed, see UpdateAt. A changed row stays highlighted for floor.
func (t *TableData) RenderCached(
	_ context.Context, r Renderer, oo []runtime.Object, c *RenderCache, now time.Time, floor time.Duration,
) (changed, deleted []string, err error) {
	ns := t.GetNamespace()
	rows, hdr, err := RenderRows(ns, r, oo, c, now, floor)
	if err != nil {
		return nil, nil, err
	}

	changed, deleted = t.UpdateAt(rows, now, floor)
	t.SetHeader(ns, hdr)
	if t.HeaderCount() == 0 {
		return nil, nil, fmt.Errorf("no data found for resource %s", t.gvr)
	}

	return changed, deleted, nil
}

// RenderRows renders objects to rows and returns them along with the header,
// reusing the rows c holds for objects that did not change, see HydrateCached.
func RenderRows(ns string, r Renderer, oo []runtime.Object, c *RenderCache, now time.Time, floor time.Duration) (Rows, Header, error) {
	var rows Rows
	if p, ok := r.(Preparer); ok {
		p.Prepare(oo)
	}
	if len(oo) > 0 {
		if r.IsGeneric() {
			table, ok := oo[0].(*metav1.Table)
			if !ok {
				return nil, nil, fmt.Errorf("expecting a meta table but got %T", oo[0])
			}
			rows = make(Rows, len(table.Rows))
			if err := GenericHydrate(ns, table, rows, r); err != nil {
				return nil, nil, err
			}
		} else {
			rows = make(Rows, len(oo))
			if _, err := HydrateCached(ns, oo, rows, r, c, now, floor); err != nil {
				return nil, nil, err
			}
		}
	}

	return rows, r.Header(ns), nil
}

// Empty checks if there are no entries.
func (t *TableData) Empty() bool {
	t.mx.RLock()
	defer t.mx.RUnlock()

	return t.rowEvents.Empty()
}

func (t *TableData) SetRowEvents(re *RowEvents) {
	t.rowEvents = re
}

func (t *TableData) GetRowEvents() *RowEvents {
	return t.rowEvents
}

// RowCount returns the number of rows.
func (t *TableData) RowCount() int {
	t.mx.RLock()
	defer t.mx.RUnlock()

	return t.rowEvents.Len()
}

// IndexOfHeader return the index of the header.
func (t *TableData) IndexOfHeader(h string) (int, bool) {
	return t.header.IndexOf(h, false)
}

// Labelize prints out specific label columns.
func (t *TableData) Labelize(labels []string) *TableData {
	idx, ok := t.header.IndexOf("LABELS", true)
	if !ok {
		return t
	}
	// The columns that name an object, and the cluster column wherever it is.
	cc := t.header.ClusterColIndex()
	var cols []int
	for i := range t.header {
		if i != cc {
			cols = append(cols, i)
		}
	}
	cols = cols[:min(2, len(cols))]
	if client.IsNamespaced(t.namespace) {
		cols = cols[1:]
	}
	if cc >= 0 {
		cols = append(cols, cc)
		slices.Sort(cols)
	}
	data := TableData{
		namespace: t.namespace,
		header:    t.header.Labelize(cols, idx, t.rowEvents),
	}
	data.rowEvents = t.rowEvents.Labelize(cols, idx, labels)

	return &data
}

// ComputeSortCol computes the best matched sort column.
func (t *TableData) ComputeSortCol(vs *config.ViewSetting, sc SortColumn, manual bool) SortColumn {
	if vs.IsBlank() {
		if sc.Name != "" {
			return sc
		}
		if psc, err := t.sortCol(vs); err == nil {
			return psc
		}
		return sc
	}
	if manual && sc.IsSet() {
		return sc
	}
	if s, asc, err := vs.SortCol(); err == nil {
		return SortColumn{Name: s, ASC: asc}
	}

	return sc
}

func (t *TableData) sortCol(vs *config.ViewSetting) (SortColumn, error) {
	var psc SortColumn

	if t.HeaderCount() == 0 {
		return psc, errors.New("no header found")
	}
	name, order, _ := vs.SortCol()
	if _, ok := t.header.IndexOf(name, false); ok {
		psc.Name, psc.ASC = name, order
		return psc, nil
	}
	if client.IsAllNamespaces(t.GetNamespace()) {
		if _, ok := t.header.IndexOf("NAMESPACE", false); ok {
			psc.Name = "NAMESPACE"
		} else if _, ok := t.header.IndexOf("NAME", false); ok {
			psc.Name = "NAME"
		}
	} else {
		if _, ok := t.header.IndexOf("NAME", false); ok {
			psc.Name = "NAME"
		} else {
			psc.Name = t.header[firstNonCluster(t.header)].Name
		}
	}
	psc.ASC = true

	return psc, nil
}

// firstNonCluster returns the index of the first column of a header that is not
// the cluster column, which is a detail of a row: the first column if it has
// no other.
func firstNonCluster(h Header) int {
	cc := h.ClusterColIndex()
	if cc == 0 && len(h) > 1 {
		return 1
	}

	return 0
}

// Clear clears out the entire table.
func (t *TableData) Clear() {
	t.mx.Lock()
	defer t.mx.Unlock()

	t.header = t.header.Clear()
	t.rowEvents.Clear()
	clear(t.changedAt)
	clear(t.lit)
}

// Fork returns a copy of the table that can be decorated, filtered and sorted
// at will. It shares the rows with the table, see SetField, so it is cheap.
func (t *TableData) Fork() *TableData {
	t.mx.RLock()
	defer t.mx.RUnlock()

	return &TableData{
		header:    t.header.Clone(),
		rowEvents: t.rowEvents.Fork(),
		namespace: t.namespace,
		gvr:       t.gvr,
	}
}

// Clone returns a deep copy of the table.
func (t *TableData) Clone() *TableData {
	t.mx.RLock()
	defer t.mx.RUnlock()

	return &TableData{
		header:    t.header.Clone(),
		rowEvents: t.rowEvents.Clone(),
		namespace: t.namespace,
		gvr:       t.gvr,
	}
}

func (t *TableData) ColumnNames(w bool) []string {
	t.mx.RLock()
	defer t.mx.RUnlock()

	return t.header.ColumnNames(w)
}

// GetHeader returns table header.
func (t *TableData) GetHeader() Header {
	t.mx.RLock()
	defer t.mx.RUnlock()

	return t.header
}

// SetHeader sets table header.
func (t *TableData) SetHeader(ns string, h Header) {
	t.mx.Lock()
	defer t.mx.Unlock()

	t.namespace, t.header = ns, h
}

// Update computes row deltas and update the table data.
func (t *TableData) Update(rows Rows) {
	t.UpdateAt(rows, time.Time{}, 0)
}

// UpdateAt computes row deltas and updates the table data. It tells which rows
// were added or changed, and which were removed. A row whose fields did not
// change costs nothing.
//
// A changed row stays highlighted, see RowEvent.Kind, until the next update.
// With a hold, it stays so until that long after it changed instead, no
// matter how often the table is updated meanwhile.
func (t *TableData) UpdateAt(rows Rows, now time.Time, hold time.Duration) (changed, deleted []string) {
	t.mx.Lock()
	defer t.mx.Unlock()

	if t.rowEvents.Empty() {
		return t.addAll(rows, now, hold), nil
	}

	known := t.rowEvents.Len()
	t.seen = slices.Grow(t.seen[:0], known)[:known]
	clear(t.seen)
	for i := range rows {
		index, existed, ch := t.upsert(&rows[i], now, hold)
		if existed && index < known {
			t.seen[index] = true
		}
		if ch {
			changed = append(changed, rows[i].ID)
		}
	}

	for i, ok := range t.seen {
		if !ok {
			deleted = append(deleted, t.rowEvents.events[i].Row.ID)
		}
	}
	t.remove(deleted)

	return changed, deleted
}

// Apply is UpdateAt for a table that is told what changed instead of what it
// holds: the rows to add or update, and the ids of those to remove. The table
// ends up as UpdateAt of the rows that result gives, at a cost that follows
// the rows told of, not those held. A removed id the table does not hold is
// ignored. A table is to be fed either by UpdateAt or by Apply, a mix of the
// two is not supported once rows were changed outside of them.
func (t *TableData) Apply(upserts Rows, deleted []string, now time.Time, hold time.Duration) (changed, removed []string) {
	t.mx.Lock()
	defer t.mx.Unlock()

	// Removal wins over an upsert of the same id, which addAll knows nothing of.
	if t.rowEvents.Empty() && len(deleted) == 0 {
		return t.addAll(upserts, now, hold), nil
	}

	told := make(map[string]struct{}, len(upserts)+len(deleted))
	for _, id := range deleted {
		told[id] = struct{}{}
	}
	for i := range upserts {
		if _, ok := told[upserts[i].ID]; ok {
			continue
		}
		told[upserts[i].ID] = struct{}{}
		if _, _, ch := t.upsert(&upserts[i], now, hold); ch {
			changed = append(changed, upserts[i].ID)
		}
	}

	// A highlighted row is looked at by every update, told of or not.
	lit := make([]string, 0, len(t.lit))
	for id := range t.lit {
		if _, ok := told[id]; !ok {
			lit = append(lit, id)
		}
	}
	slices.Sort(lit)
	for _, id := range lit {
		row := t.lit[id]
		if _, _, ch := t.upsert(&row, now, hold); ch {
			changed = append(changed, id)
		}
	}

	idx := make([]int, 0, len(deleted))
	for _, id := range deleted {
		if i, ok := t.rowEvents.FindIndex(id); ok {
			idx = append(idx, i)
		}
	}
	slices.Sort(idx)
	idx = slices.Compact(idx) // An id told of twice is removed, and reported, once.
	for _, i := range idx {
		removed = append(removed, t.rowEvents.events[i].Row.ID)
	}
	t.remove(removed)

	return changed, removed
}

// addAll adds rows to a table that has none, and returns their ids.
func (t *TableData) addAll(rows Rows, now time.Time, hold time.Duration) []string {
	ids := make([]string, 0, len(rows))
	for i := range rows {
		re := NewRowEvent(EventAdd, rows[i])
		t.rowEvents.Add(&re)
		ids = append(ids, rows[i].ID)
		t.stamp(rows[i].ID, now, hold)
		t.light(&rows[i])
	}

	return ids
}

// upsert adds a row, or updates the event of the row of the same id. It tells
// where the event is, whether it existed, and whether the row changed.
func (t *TableData) upsert(row *Row, now time.Time, hold time.Duration) (index int, existed, changed bool) {
	index, ok := t.rowEvents.FindIndex(row.ID)
	if !ok {
		re := NewRowEvent(EventAdd, *row)
		t.rowEvents.Add(&re)
		t.stamp(row.ID, now, hold)
		t.light(row)

		return t.rowEvents.Len() - 1, false, true
	}
	ev := &t.rowEvents.events[index]
	same := ev.Row.Fields.Equal(row.Fields)
	if same && ev.Kind == EventUnchanged && ev.Row.Age.Equal(row.Age) && ev.Row.Cluster == row.Cluster {
		return index, true, false
	}
	var delta DeltaRow
	if !same {
		delta = NewDeltaRow(ev.Row, *row, t.header)
	}
	if !delta.IsBlank() {
		re := NewRowEventWithDeltas(*row, delta)
		t.rowEvents.Set(index, &re)
		t.stamp(row.ID, now, hold)
		t.light(row)

		return index, true, true
	}
	if ev.Kind != EventUnchanged && hold > 0 && now.Sub(t.changedAt[row.ID]) < hold {
		t.light(row)
		if !same {
			ev.Row = *row

			return index, true, true
		}

		return index, true, false
	}
	ev.Kind, ev.Deltas, ev.Row = EventUnchanged, nil, *row
	delete(t.changedAt, row.ID)
	delete(t.lit, row.ID)

	return index, true, true
}

// light remembers the latest of a row that is highlighted, see Apply.
func (t *TableData) light(row *Row) {
	if t.lit == nil {
		t.lit = make(map[string]Row)
	}
	t.lit[row.ID] = *row
}

// remove drops the rows of ids, and what is remembered of them.
func (t *TableData) remove(ids []string) {
	for _, id := range ids {
		delete(t.changedAt, id)
		delete(t.lit, id)
	}
	t.rowEvents.DeleteBatch(ids)
}

// stamp remembers when a row changed, if rows are held highlighted.
func (t *TableData) stamp(id string, now time.Time, hold time.Duration) {
	if hold <= 0 {
		return
	}
	if t.changedAt == nil {
		t.changedAt = make(map[string]time.Time)
	}
	t.changedAt[id] = now
}

// SetField sets a field of the i-th row. Rows are shared with the tables they
// come from and are never modified in place: the fields are copied first.
func (t *TableData) SetField(i, col int, v string) {
	t.mx.Lock()
	defer t.mx.Unlock()

	re, ok := t.rowEvents.At(i)
	if !ok || col < 0 || col >= len(re.Row.Fields) || re.Row.Fields[col] == v {
		return
	}
	re.Row.Fields = re.Row.Fields.Clone()
	re.Row.Fields[col] = v
	t.rowEvents.Set(i, &re)
}

// Delete removes items in cache that are no longer valid.
func (t *TableData) Delete(newKeys sets.Set[string]) {
	t.mx.Lock()
	defer t.mx.Unlock()

	victims := make([]string, 0)
	t.rowEvents.Range(func(_ int, e RowEvent) bool {
		if newKeys.Has(e.Row.ID) {
			delete(newKeys, e.Row.ID)
		} else {
			victims = append(victims, e.Row.ID)
		}
		return true
	})

	t.rowEvents.DeleteBatch(victims)
}

// Diff checks if two tables are equal.
func (t *TableData) Diff(t2 *TableData) bool {
	if t2 == nil || t.namespace != t2.namespace || t.header.Diff(t2.header) {
		return true
	}
	idx, ok := t.header.IndexOf("AGE", true)
	if !ok {
		idx = -1
	}
	return t.rowEvents.Diff(t2.rowEvents, idx)
}
