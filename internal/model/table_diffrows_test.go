// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/model1"
	"github.com/stretchr/testify/assert"
)

func TestDiffRows(t *testing.T) {
	var (
		t0 = time.Unix(1000, 0)
		r  = func(id, v string) model1.Row {
			return model1.Row{ID: id, Fields: model1.Fields{id, v}, Age: t0}
		}
		rr = func(rows ...model1.Row) model1.Rows { return rows }
	)

	uu := map[string]struct {
		prev, next       model1.Rows
		changed, deleted []string
	}{
		"empty":     {},
		"identical": {prev: rr(r("a", "1"), r("b", "2")), next: rr(r("a", "1"), r("b", "2"))},
		"add":       {prev: rr(r("a", "1")), next: rr(r("a", "1"), r("b", "2")), changed: []string{"b"}},
		"first":     {next: rr(r("a", "1"), r("b", "2")), changed: []string{"a", "b"}},
		"change":    {prev: rr(r("a", "1"), r("b", "2")), next: rr(r("a", "1"), r("b", "3")), changed: []string{"b"}},
		"delete":    {prev: rr(r("a", "1"), r("b", "2")), next: rr(r("b", "2")), deleted: []string{"a"}},
		"all gone":  {prev: rr(r("a", "1"), r("b", "2")), deleted: []string{"a", "b"}},
		"reorder":   {prev: rr(r("a", "1"), r("b", "2"), r("c", "3")), next: rr(r("c", "3"), r("a", "1"), r("b", "2"))},
		"age": {
			prev: rr(r("a", "1")), next: rr(model1.Row{ID: "a", Fields: model1.Fields{"a", "1"}, Age: t0.Add(time.Second)}),
			changed: []string{"a"},
		},
		"cluster": {
			prev: rr(r("a", "1")), next: rr(model1.Row{ID: "a", Fields: model1.Fields{"a", "1"}, Age: t0, Cluster: "east"}),
			changed: []string{"a"},
		},
		"change in the lead, delete after": {
			prev:    rr(r("a", "1"), r("b", "2"), r("c", "3")),
			next:    rr(r("a", "9"), r("c", "3")),
			changed: []string{"a"},
			deleted: []string{"b"},
		},
		"change in place": {
			prev: rr(r("a", "1"), r("b", "2")), next: rr(r("a", "9"), r("b", "2")),
			changed: []string{"a"},
		},
		"mixed": {
			prev:    rr(r("a", "1"), r("b", "2"), r("c", "3")),
			next:    rr(r("d", "4"), r("c", "9"), r("a", "1")),
			changed: []string{"d", "c"},
			deleted: []string{"b"},
		},
	}
	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			changed, deleted := diffRows(u.prev, u.next)
			var ids []string
			for i := range changed {
				ids = append(ids, changed[i].ID)
				// The row is the one of next: nothing is looked up to find it.
				j := slices.IndexFunc(u.next, func(r model1.Row) bool { return r.ID == changed[i].ID })
				assert.Equal(t, u.next[j], changed[i])
			}
			assert.Equal(t, u.changed, ids)
			assert.Equal(t, u.deleted, deleted)
		})
	}
}

// An unchanged listing is what a feed sees most: it must not pay for an index.
func TestDiffRowsUnchangedAllocatesNothing(t *testing.T) {
	rows := make(model1.Rows, 0, 1000)
	for i := range 1000 {
		id := "ns/pod-" + strconv.Itoa(i)
		rows = append(rows, model1.Row{ID: id, Fields: model1.Fields{id, "Running"}})
	}
	next := append(model1.Rows(nil), rows...)

	assert.Zero(t, testing.AllocsPerRun(10, func() { diffRows(rows, next) }))
}
