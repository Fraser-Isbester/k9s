// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package ui_test

import (
	"strings"
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/ui"
	"github.com/stretchr/testify/assert"
)

func makeClusterData() *model1.TableData {
	return model1.NewTableDataWithRows(
		client.NewGVR("test"),
		model1.Header{
			model1.HeaderColumn{Name: "NAME"},
			model1.HeaderColumn{Name: model1.ClusterColName},
		},
		model1.NewRowEventsWithEvts(
			model1.RowEvent{Row: model1.Row{ID: "a", Cluster: "ctx-a", Fields: model1.Fields{"web", "ctx-a"}}},
			model1.RowEvent{Row: model1.Row{ID: "b", Cluster: "ctx-b", Fields: model1.Fields{"web", "ctx-b"}}},
		),
	)
}

func TestTableClusterAliases(t *testing.T) {
	v := ui.NewTable(client.NewGVR("fred"))
	v.Init(makeContext())
	v.SetClusterAliases(map[string]string{"ctx-a": "prod"})

	data := makeClusterData()
	v.UpdateUI(v.Update(data, false), data)

	var got []string
	for r := 1; r < v.GetRowCount(); r++ {
		got = append(got, strings.TrimSpace(v.GetCell(r, 1).Text))
	}
	assert.ElementsMatch(t, []string{"prod", "ctx-b"}, got)
}

func TestTableTallyTitle(t *testing.T) {
	uu := map[string]struct {
		ok, total int
		want      string
		warn      bool
	}{
		"none":     {},
		"all-ok":   {ok: 3, total: 3, want: "⎈3/3"},
		"degraded": {ok: 2, total: 3, want: "⎈2/3", warn: true},
	}

	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			v := ui.NewTable(client.NewGVR("fred"))
			v.Init(makeContext())
			v.SetFleetTally(u.ok, u.total)
			v.UpdateTitle()

			ok, total := v.FleetTally()
			assert.Equal(t, u.ok, ok)
			assert.Equal(t, u.total, total)
			if u.want == "" {
				assert.NotContains(t, v.GetTitle(), "⎈")
				return
			}
			assert.Contains(t, v.GetTitle(), u.want)
		})
	}
}
