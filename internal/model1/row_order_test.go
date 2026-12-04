// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model1_test

import (
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/model1"
	"github.com/stretchr/testify/assert"
)

func orderData(n int, seed int64) *model1.TableData {
	rnd := rand.New(rand.NewSource(seed)) //nolint:gosec // reproducible.
	td := model1.NewTableData(client.PodGVR)
	td.SetHeader(client.NamespaceAll, model1.Header{
		{Name: "NAMESPACE"},
		{Name: "NAME"},
		{Name: "VALID"},
		{Name: "COUNT", Attrs: model1.Attrs{MX: true}},
		{Name: "AGE", Attrs: model1.Attrs{Time: true}},
	})
	rows := make(model1.Rows, n)
	for i := range rows {
		ns := fmt.Sprintf("ns-%d", i%4)
		name := fmt.Sprintf("app-%03d", rnd.Intn(500))
		valid := ""
		if rnd.Intn(3) == 0 {
			valid = "bad"
		}
		rows[i] = model1.Row{
			ID:     ns + "/" + name + fmt.Sprint(i),
			Fields: model1.Fields{ns, name, valid, fmt.Sprint(rnd.Intn(30)), "1m"},
			Age:    time.Now().Add(-time.Duration(rnd.Intn(5000)+1) * time.Second),
		}
	}
	td.Update(rows)

	return td
}

func ids(td *model1.TableData) []string {
	var out []string
	td.RowsRange(func(_ int, re model1.RowEvent) bool {
		out = append(out, re.Row.ID)
		return true
	})

	return out
}

func TestArrangeEqualsFilterAndSort(t *testing.T) {
	filters := []string{"", "app-1", "!app-1", "ns-2", "-f app1", "a b", "[", "-l a=b"}
	for _, f := range filters {
		for _, toast := range []bool{false, true} {
			for _, sc := range []model1.SortColumn{{Name: "NAME", ASC: true}, {Name: "COUNT"}, {Name: "AGE", ASC: true}, {Name: "AGE"}, {Name: "NAMESPACE", ASC: true}} {
				td := orderData(300, 1)
				opts := model1.FilterOpts{Filter: f, Toast: toast}
				got, _, sorted := td.Arrange(opts, sc)
				assert.True(t, sorted)

				want := td.Filter(opts)
				want.Sort(sc)
				assert.Equal(t, ids(want), got, "%q toast=%v %v", f, toast, sc)

				match := td.Matcher(opts)
				var kept int
				td.RowsRange(func(_ int, re model1.RowEvent) bool {
					if match(&re) {
						kept++
					}
					return true
				})
				assert.Equal(t, len(got), kept, "matcher %q toast=%v", f, toast)
			}
		}
	}
}

func TestChangesFrom(t *testing.T) {
	prev := orderData(50, 1)
	cur := prev.Fork()
	re, _ := cur.RowAt(3)
	cur.SetField(3, 1, "other")
	cur.SetRow(0, &model1.RowEvent{Row: model1.Row{ID: "new", Fields: re.Row.Fields}})
	changed, deleted := cur.ChangesFrom(prev)
	first, _ := prev.RowAt(0)
	assert.ElementsMatch(t, []string{"new", re.Row.ID}, changed)
	assert.Equal(t, []string{first.Row.ID}, deleted)
}
