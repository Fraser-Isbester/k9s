// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model1_test

import (
	"testing"

	"github.com/derailed/k9s/internal/model1"
	"github.com/stretchr/testify/assert"
)

func TestReducers(t *testing.T) {
	var (
		all    = []bool{true, true, true}
		lacks  = []bool{true, false, true}
		nobody = []bool{false, false, false}
	)
	uu := map[string]struct {
		f       model1.AggFunc
		vals    []string
		present []bool
		e       string
	}{
		"default/agree":       {f: model1.Default, vals: []string{"a", "a", "a"}, present: all, e: "a"},
		"default/ignores-gap": {f: model1.Default, vals: []string{"a", "zzz", "a"}, present: lacks, e: "a"},
		"default/differ":      {f: model1.Default, vals: []string{"a", "b", "a"}, present: all, e: "a|b|a"},
		"default/gap":         {f: model1.Default, vals: []string{"a", "", "b"}, present: lacks, e: "a|-|b"},
		"default/blank":       {f: model1.Default, vals: []string{"a", "", "b"}, present: all, e: "a|-|b"},
		"default/nobody":      {f: model1.Default, vals: []string{"a", "b", "c"}, present: nobody, e: ""},
		"default/never-sums":  {f: model1.Default, vals: []string{"1", "2", "3"}, present: all, e: "1|2|3"},

		"same/agree":  {f: model1.AggSame, vals: []string{"ClusterIP", "ClusterIP", "ClusterIP"}, present: all, e: "ClusterIP"},
		"same/differ": {f: model1.AggSame, vals: []string{"ClusterIP", "NodePort", "ClusterIP"}, present: all, e: "ClusterIP|NodePort"},
		"same/gap":    {f: model1.AggSame, vals: []string{"ClusterIP", "NodePort", "ClusterIP"}, present: lacks, e: "ClusterIP"},

		"sum":         {f: model1.AggSum, vals: []string{"1", "2", "3"}, present: all, e: "6"},
		"sum/gap":     {f: model1.AggSum, vals: []string{"1", "20", "3"}, present: lacks, e: "4"},
		"sum/nan":     {f: model1.AggSum, vals: []string{"1", "n/a", "3"}, present: all, e: "1|n/a|3"},
		"sum/nobody":  {f: model1.AggSum, vals: []string{"1", "2", "3"}, present: nobody, e: "0"},
		"sum/spaces":  {f: model1.AggSum, vals: []string{" 1", "2 ", "3"}, present: all, e: "6"},
		"ratio":       {f: model1.AggSumRatio, vals: []string{"2/3", "1/1", "0/2"}, present: all, e: "3/6"},
		"ratio/gap":   {f: model1.AggSumRatio, vals: []string{"2/3", "9/9", "1/1"}, present: lacks, e: "3/4"},
		"ratio/nan":   {f: model1.AggSumRatio, vals: []string{"2/3", "5", "1/1"}, present: all, e: "2/3|5|1/1"},
		"ratio/slash": {f: model1.AggSumRatio, vals: []string{"2/3", "a/b", "1/1"}, present: all, e: "2/3|a/b|1/1"},

		"union":       {f: model1.AggUnion(","), vals: []string{"80/TCP,443/TCP", "443/TCP,9090/TCP", ""}, present: all, e: "80/TCP,443/TCP,9090/TCP"},
		"union/space": {f: model1.AggUnion(" "), vals: []string{"80►0 443►0", "443►0"}, present: all, e: "80►0 443►0"},
		"union/gap":   {f: model1.AggUnion(","), vals: []string{"80/TCP", "443/TCP", "80/TCP"}, present: lacks, e: "80/TCP"},
		"union/blank": {f: model1.AggUnion(","), vals: []string{"", "", ""}, present: all, e: ""},

		"nonempty":       {f: model1.AggNonEmpty, vals: []string{"", " ", "10.0.0.1"}, present: all, e: "10.0.0.1"},
		"nonempty/first": {f: model1.AggNonEmpty, vals: []string{"a", "b", "c"}, present: all, e: "a"},
		"nonempty/gap":   {f: model1.AggNonEmpty, vals: []string{"", "b", "c"}, present: lacks, e: "c"},
		"nonempty/none":  {f: model1.AggNonEmpty, vals: []string{"", "", ""}, present: all, e: ""},
	}

	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.e, u.f(u.vals, u.present))
		})
	}
}

func TestUnionHeaders(t *testing.T) {
	a := model1.Header{{Name: "NAME"}, {Name: "A"}, {Name: "AGE"}}
	b := model1.Header{{Name: "NAME"}, {Name: "CLUSTER"}, {Name: "B"}, {Name: "AGE"}}

	u, dst := model1.UnionHeaders([]model1.Header{a, b})

	names := make([]string, len(u))
	for i := range u {
		names[i] = u[i].Name
	}
	assert.Equal(t, []string{"NAME", "A", model1.ClusterRefColName, "B", "AGE"}, names)
	assert.Equal(t, []int{0, 1, 4}, dst[0])
	assert.Equal(t, []int{0, 2, 3, 4}, dst[1])
}

func TestWithClusterCol(t *testing.T) {
	hh := []model1.Header{{{Name: "NAME"}, {Name: "A"}, {Name: "AGE"}}}
	u, dst := model1.UnionHeaders(hh)

	hdr, pos := model1.WithClusterCol(u, dst, hh, 0, model1.HeaderColumn{Name: model1.ClusterColName})
	assert.Equal(t, 0, pos)
	assert.Equal(t, model1.ClusterColName, hdr[0].Name)
	assert.Equal(t, []int{1, 2, 3}, dst[0])

	u, dst = model1.UnionHeaders(hh)
	_, pos = model1.WithClusterCol(u, dst, hh, 9, model1.HeaderColumn{Name: model1.ClusterColName})
	assert.Equal(t, 2, pos, "never behind AGE")
}

func TestClusterColPos(t *testing.T) {
	uu := map[string]struct {
		hdr  model1.Header
		want int
		e    int
	}{
		"before-age":       {model1.Header{{Name: "NAME"}, {Name: "A"}, {Name: "AGE"}}, -1, 2},
		"last-without-age": {model1.Header{{Name: "NAME"}, {Name: "A"}}, -1, 2},
		"age-not-last":     {model1.Header{{Name: "NAME"}, {Name: "AGE"}, {Name: "B"}}, -1, 1},
		"view-first":       {model1.Header{{Name: "NAME"}, {Name: "A"}, {Name: "AGE"}}, 0, 0},
		"view-middle":      {model1.Header{{Name: "NAME"}, {Name: "A"}, {Name: "AGE"}}, 1, 1},
		"view-past-end":    {model1.Header{{Name: "NAME"}, {Name: "A"}}, 9, 2},
		"empty":            {nil, -1, 0},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			hh := []model1.Header{u.hdr}
			un, dst := model1.UnionHeaders(hh)
			hdr, pos := model1.WithClusterCol(un, dst, hh, u.want, model1.HeaderColumn{Name: model1.ClusterColName})
			assert.Equal(t, u.e, pos)
			assert.Equal(t, model1.ClusterColName, hdr[pos].Name)
		})
	}
}

func TestClusterColIndex(t *testing.T) {
	assert.Equal(t, -1, model1.Header{{Name: "NAME"}}.ClusterColIndex())
	assert.Equal(t, 2, model1.Header{{Name: "NAME"}, {Name: "A"}, {Name: model1.ClusterColName}, {Name: "AGE"}}.ClusterColIndex())
	assert.Equal(t, 1, model1.Header{{Name: "NAME"}, {Name: model1.ClustersColName}}.ClusterColIndex())
	// A resource with a CLUSTERS column of its own, in a table of a row per cluster.
	assert.Equal(t, 2, model1.Header{{Name: "NAME"}, {Name: model1.ClustersColName}, {Name: model1.ClusterColName}}.ClusterColIndex())
	assert.True(t, model1.Header{{Name: "NAME"}, {Name: model1.ClusterColName}}.IsClusterHeader())
	assert.False(t, model1.Header{{Name: "NAME"}}.IsClusterHeader())
}

func TestClusterCount(t *testing.T) {
	assert.Equal(t, "3", model1.ClusterCount(3, false))
	assert.Equal(t, "3?", model1.ClusterCount(3, true))
	assert.Equal(t, "0?", model1.ClusterCount(0, true))
}

func TestCapNames(t *testing.T) {
	assert.Equal(t, "a|b", model1.CapNames([]string{"a", "b"}))
	assert.Equal(t, "a|b|c|d|e", model1.CapNames([]string{"a", "b", "c", "d", "e"}))
	assert.Equal(t, "a|b|c|d|e|+1", model1.CapNames([]string{"a", "b", "c", "d", "e", "f"}))
	assert.Empty(t, model1.CapNames(nil))
}

func TestUnknownIsNotAbsent(t *testing.T) {
	present := []bool{true, false, true}

	// Absent is a dash. A cluster that is not known is a mark, and totals say they leave it out.
	assert.Equal(t, "a|-|b", model1.Default([]string{"a", "", "b"}, present))
	assert.Equal(t, "a|?|b", model1.Default([]string{"a", model1.Unknown, "b"}, present))
	assert.Equal(t, "a", model1.Default([]string{"a", model1.Unknown, "a"}, present), "what is known agrees")
	assert.Equal(t, "4", model1.AggSum([]string{"1", "", "3"}, present))
	assert.Equal(t, "4?", model1.AggSum([]string{"1", model1.Unknown, "3"}, present))
	assert.Equal(t, "3/4", model1.AggSumRatio([]string{"2/3", "", "1/1"}, present))
	assert.Equal(t, "3/4?", model1.AggSumRatio([]string{"2/3", model1.Unknown, "1/1"}, present))
}
