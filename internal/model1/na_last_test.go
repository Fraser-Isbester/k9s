// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model1_test

import (
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/model1"
	"github.com/stretchr/testify/assert"
)

func utilTable(naLast bool) *model1.TableData {
	h := model1.Header{
		{Name: "NAME"},
		{Name: "UTIL", Attrs: model1.Attrs{NALast: naLast}},
	}
	data := model1.NewTableData(client.PodGVR)
	data.SetHeader("", h)
	data.Update(model1.Rows{
		{ID: "a", Fields: model1.Fields{"a", "55%"}},
		{ID: "b", Fields: model1.Fields{"b", ""}},
		{ID: "c", Fields: model1.Fields{"c", "9%"}},
		{ID: "d", Fields: model1.Fields{"d", "n/a"}},
		{ID: "e", Fields: model1.Fields{"e", "100%"}},
	})

	return data
}

func order(data *model1.TableData) []string {
	var ids []string
	data.RowsRange(func(_ int, re model1.RowEvent) bool {
		ids = append(ids, re.Row.ID)
		return true
	})

	return ids
}

// A column that says so sorts the rows whose figure is not known last, whichever
// way it is sorted.
func TestSortUnknownFiguresLast(t *testing.T) {
	data := utilTable(true)

	data.Sort(model1.SortColumn{Name: "UTIL", ASC: false})
	assert.Equal(t, []string{"e", "a", "c"}, order(data)[:3])
	assert.ElementsMatch(t, []string{"b", "d"}, order(data)[3:])

	data.Sort(model1.SortColumn{Name: "UTIL", ASC: true})
	assert.Equal(t, []string{"c", "a", "e"}, order(data)[:3], "the figures that are known, smallest first")
	assert.ElementsMatch(t, []string{"b", "d"}, order(data)[3:], "then those that are not")
}
