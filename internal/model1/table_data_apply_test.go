// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model1

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// diffOf tells what a table that holds prev must be told to hold next.
func diffOf(prev, next Rows) (upserts Rows, deleted []string) {
	old := make(map[string]*Row, len(prev))
	for i := range prev {
		old[prev[i].ID] = &prev[i]
	}
	kept := make(map[string]struct{}, len(next))
	for i := range next {
		kept[next[i].ID] = struct{}{}
		o, ok := old[next[i].ID]
		if !ok || o.Cluster != next[i].Cluster || !o.Age.Equal(next[i].Age) || !o.Fields.Equal(next[i].Fields) {
			upserts = append(upserts, next[i])
		}
	}
	for i := range prev {
		if _, ok := kept[prev[i].ID]; !ok {
			deleted = append(deleted, prev[i].ID)
		}
	}

	return upserts, deleted
}

func applyTable() *TableData {
	t := NewTableData(client.PodGVR)
	t.header = Header{HeaderColumn{Name: "NAME"}, HeaderColumn{Name: "STATUS"}}

	return t
}

func events(t *TableData) []RowEvent {
	var ee []RowEvent
	t.RowsRange(func(_ int, re RowEvent) bool {
		ee = append(ee, re)
		return true
	})

	return ee
}

func TestTableDataApply(t *testing.T) {
	var (
		t0   = time.Unix(1000, 0)
		row  = func(id, v string) Row { return Row{ID: id, Fields: Fields{id, v}, Age: t0} }
		hold = 10 * time.Second
	)
	uu := map[string]struct {
		hold   time.Duration
		first  Rows
		second Rows
		third  Rows
	}{
		"nothing": {},
		"add": {
			first: Rows{row("a", "1")}, second: Rows{row("a", "1"), row("b", "1")}, third: Rows{row("a", "1"), row("b", "1")},
		},
		"change": {
			first: Rows{row("a", "1"), row("b", "1")}, second: Rows{row("a", "1"), row("b", "2")}, third: Rows{row("a", "1"), row("b", "2")},
		},
		"delete": {
			first: Rows{row("a", "1"), row("b", "1")}, second: Rows{row("b", "1")}, third: Rows{row("b", "1")},
		},
		"held change": {
			hold:  hold,
			first: Rows{row("a", "1"), row("b", "1")}, second: Rows{row("a", "1"), row("b", "2")}, third: Rows{row("a", "1"), row("b", "2")},
		},
		"reorder": {
			first: Rows{row("a", "1"), row("b", "1")}, second: Rows{row("b", "1"), row("a", "1")}, third: Rows{row("b", "1"), row("a", "1"), row("c", "1")},
		},
	}
	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			full, inc := applyTable(), applyTable()
			now := t0
			var prev Rows
			for i, next := range []Rows{u.first, u.second, u.third} {
				now = now.Add(time.Second)
				want, wantDel := full.UpdateAt(next, now, u.hold)
				ups, del := diffOf(prev, next)
				got, gotDel := inc.Apply(ups, del, now, u.hold)
				assert.ElementsMatch(t, want, got, "round %d", i)
				assert.Equal(t, wantDel, gotDel, "round %d", i)
				assert.Equal(t, events(full), events(inc), "round %d", i)
				prev = next
			}
		})
	}
}

// TestTableDataApplyMatchesUpdateAt feeds random sequences of listings to a
// table by UpdateAt, and to another by Apply of what differs: they must hold,
// highlight and report the same.
func TestTableDataApplyMatchesUpdateAt(t *testing.T) {
	const (
		pool   = 14
		rounds = 60
	)
	var (
		t0     = time.Unix(1000, 0)
		values = []string{"", "Running", "Pending", "Failed"}
		ages   = []time.Time{t0, t0.Add(time.Hour)}
		cls    = []string{"", "east"}
	)
	for seed := range uint64(200) {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			var (
				rnd  = rand.New(rand.NewPCG(seed, seed*7+1)) //nolint:gosec // reproducible test data.
				hold = []time.Duration{0, 0, 3 * time.Second, 10 * time.Second}[rnd.IntN(4)]
				full = applyTable()
				inc  = applyTable()
				prev Rows
				now  = t0
			)
			for round := range rounds {
				now = now.Add(time.Duration(rnd.IntN(4)) * time.Second)
				next := make(Rows, 0, pool)
				for _, i := range rnd.Perm(pool)[:rnd.IntN(pool+1)] {
					id := fmt.Sprintf("ns/p%d", i)
					next = append(next, Row{
						ID:      id,
						Fields:  Fields{id, values[rnd.IntN(len(values))]},
						Age:     ages[rnd.IntN(len(ages))],
						Cluster: cls[rnd.IntN(len(cls))],
					})
				}
				// Most rounds change little, as listings do.
				if prev != nil && rnd.IntN(3) > 0 {
					next = tweak(rnd, prev, next)
				}
				if rnd.IntN(25) == 0 {
					full.Clear()
					inc.Clear()
					prev = nil
				}

				want, wantDel := full.UpdateAt(next, now, hold)
				ups, del := diffOf(prev, next)
				got, gotDel := inc.Apply(ups, del, now, hold)

				require.ElementsMatch(t, want, got, "round %d changed", round)
				require.Equal(t, wantDel, gotDel, "round %d deleted", round)
				require.Equal(t, events(full), events(inc), "round %d events", round)
				require.Equal(t, full.changedAt, inc.changedAt, "round %d stamps", round)
				prev = next
			}
		})
	}
}

// tweak makes next close to prev: most of prev is kept, in order.
func tweak(rnd *rand.Rand, prev, next Rows) Rows {
	out := make(Rows, 0, len(prev)+2)
	have := make(map[string]struct{})
	for i := range prev {
		if rnd.IntN(8) == 0 {
			continue
		}
		r := prev[i]
		if rnd.IntN(8) == 0 {
			r.Fields = Fields{r.ID, fmt.Sprintf("v%d", rnd.IntN(3))}
		}
		out = append(out, r)
		have[r.ID] = struct{}{}
	}
	for i := range next {
		if _, ok := have[next[i].ID]; !ok && rnd.IntN(4) == 0 {
			out = append(out, next[i])
		}
	}

	return out
}

func TestTableDataApplyIgnoresUnknownDeletes(t *testing.T) {
	td := applyTable()
	td.Apply(Rows{{ID: "a", Fields: Fields{"a", "1"}}}, nil, time.Time{}, 0)

	changed, removed := td.Apply(nil, []string{"zzz"}, time.Time{}, 0)
	assert.Empty(t, removed)
	assert.ElementsMatch(t, []string{"a"}, changed, "the added row settles")
	assert.Equal(t, 1, td.RowCount())
}

// Removal wins over an upsert of the same id, in an empty table as in any other.
func TestTableDataApplyDeleteWinsInAnEmptyTable(t *testing.T) {
	td := applyTable()

	changed, removed := td.Apply(
		Rows{{ID: "a", Fields: Fields{"a", "1"}}, {ID: "b", Fields: Fields{"b", "2"}}},
		[]string{"a"}, time.Time{}, 0,
	)
	assert.Equal(t, []string{"b"}, changed)
	assert.Empty(t, removed)
	assert.Equal(t, 1, td.RowCount())
}

func TestTableDataApplyReportsARepeatedDeleteOnce(t *testing.T) {
	td := applyTable()
	td.Apply(Rows{{ID: "a", Fields: Fields{"a", "1"}}, {ID: "b", Fields: Fields{"b", "2"}}}, nil, time.Time{}, 0)

	_, removed := td.Apply(nil, []string{"a", "a"}, time.Time{}, 0)
	assert.Equal(t, []string{"a"}, removed)
	assert.Equal(t, 1, td.RowCount())
}
