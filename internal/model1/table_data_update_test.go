// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model1

import (
	"strconv"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/util/sets"
)

func updRows(n int, v string) Rows {
	rr := make(Rows, n)
	for i := range rr {
		id := "ns/p" + strconv.Itoa(i)
		rr[i] = Row{ID: id, Fields: Fields{id, v}}
	}

	return rr
}

func updTable(rows Rows) *TableData {
	t := NewTableData(client.PodGVR)
	t.header = Header{HeaderColumn{Name: "NAME"}, HeaderColumn{Name: "STATUS"}}
	t.Update(rows)

	return t
}

func TestTableDataUpdateSameRowsNoAlloc(t *testing.T) {
	td := updTable(updRows(2000, "Running"))
	// The first round settles the added rows.
	td.Update(updRows(2000, "Running"))
	same := updRows(2000, "Running")

	allocs := testing.AllocsPerRun(5, func() {
		td.Update(same)
	})
	assert.LessOrEqual(t, allocs, 2.0)
	for i := range 2000 {
		re, ok := td.rowEvents.At(i)
		require.True(t, ok)
		assert.Equal(t, EventUnchanged, re.Kind)
	}
}

func TestTableDataUpdateAtReportsChanges(t *testing.T) {
	td := updTable(updRows(5, "Running"))
	// Settle the rows that were just added.
	td.Update(updRows(5, "Running"))
	now := time.Now()

	next := updRows(6, "Running")
	next[2].Fields[1] = "Failed"
	next = append(next[:4], next[5:]...)

	changed, deleted := td.UpdateAt(next, now, 0)
	assert.ElementsMatch(t, []string{"ns/p2", "ns/p5"}, changed)
	assert.ElementsMatch(t, []string{"ns/p4"}, deleted)

	re, ok := td.FindRow("ns/p2")
	require.True(t, ok)
	assert.Equal(t, EventUpdate, re.Kind)
	re, _ = td.FindRow("ns/p5")
	assert.Equal(t, EventAdd, re.Kind)
	_, ok = td.FindRow("ns/p4")
	assert.False(t, ok)

	// Highlights last until the next update, like they always did.
	changed, deleted = td.UpdateAt(next, now, 0)
	assert.ElementsMatch(t, []string{"ns/p2", "ns/p5"}, changed)
	assert.Empty(t, deleted)
	re, _ = td.FindRow("ns/p2")
	assert.Equal(t, EventUnchanged, re.Kind)
}

func TestTableDataUpdateAtHold(t *testing.T) {
	td := updTable(updRows(2, "Running"))
	now := time.Now()

	next := updRows(2, "Running")
	next[1].Fields[1] = "Failed"
	td.UpdateAt(next, now, 3*time.Second)

	for i, tc := range []struct {
		at   time.Duration
		kind ResEvent
	}{{time.Second, EventUpdate}, {2 * time.Second, EventUpdate}, {3 * time.Second, EventUnchanged}} {
		td.UpdateAt(updRowsWith(next), now.Add(tc.at), 3*time.Second)
		re, _ := td.FindRow("ns/p1")
		assert.Equal(t, tc.kind, re.Kind, "step %d", i)
	}
}

func updRowsWith(rr Rows) Rows {
	out := make(Rows, len(rr))
	for i := range rr {
		out[i] = Row{ID: rr[i].ID, Fields: rr[i].Fields.Clone(), Age: rr[i].Age}
	}

	return out
}

func TestTableDataUpdateMatchesLegacy(t *testing.T) {
	// A sequence of updates ends in the same table whichever way it is made.
	seq := []Rows{updRows(4, "a"), updRows(4, "b"), updRows(3, "b"), updRows(5, "c")}
	seq[1][0].Fields[1] = "x"
	a, b := NewTableData(client.PodGVR), NewTableData(client.PodGVR)
	a.header = Header{HeaderColumn{Name: "NAME"}, HeaderColumn{Name: "STATUS"}}
	b.header = a.header
	for _, rr := range seq {
		a.Update(updRowsWith(rr))
		b.UpdateAt(updRowsWith(rr), time.Now(), 0)
	}
	assert.Equal(t, a.rowEvents.Len(), b.rowEvents.Len())
	for i := range a.rowEvents.Len() {
		x, _ := a.rowEvents.At(i)
		y, _ := b.rowEvents.At(i)
		assert.Equal(t, x.Row, y.Row)
		assert.Equal(t, x.Kind, y.Kind)
	}
}

func TestSetFieldDoesNotTouchSharedRows(t *testing.T) {
	td := updTable(updRows(3, "Running"))
	fork := td.Fork()

	fork.SetField(1, 1, "Deleting")
	re, _ := fork.rowEvents.At(1)
	assert.Equal(t, "Deleting", re.Row.Fields[1])
	re, _ = td.rowEvents.At(1)
	assert.Equal(t, "Running", re.Row.Fields[1])

	fork.SetField(-1, 1, "x")
	fork.SetField(9, 1, "x")
	fork.SetField(0, 9, "x")
}

func TestForkIsIndependent(t *testing.T) {
	td := updTable(updRows(3, "Running"))
	fork := td.Fork()
	fork.Delete(sets.New("ns/p0"))
	assert.Equal(t, 3, td.rowEvents.Len())
	assert.Equal(t, 1, fork.rowEvents.Len())
}

func TestRowEventsAtBounds(t *testing.T) {
	rr := NewRowEvents(3)
	for i := range 3 {
		rr.Add(&RowEvent{Row: Row{ID: strconv.Itoa(i)}})
	}
	_, ok := rr.At(3)
	assert.False(t, ok)
	_, ok = rr.At(-1)
	assert.False(t, ok)
	_, ok = rr.At(2)
	assert.True(t, ok)

	empty := NewRowEvents(0)
	_, ok = empty.At(0)
	assert.False(t, ok)
}

func TestFieldsEqual(t *testing.T) {
	assert.True(t, Fields{"a", "b"}.Equal(Fields{"a", "b", "c"}[:2]))
	assert.True(t, Fields(nil).Equal(Fields{}))
	assert.False(t, Fields{"a"}.Equal(Fields{"a", "b"}))
	assert.False(t, Fields{"a", "c"}.Equal(Fields{"a", "b"}))
}
