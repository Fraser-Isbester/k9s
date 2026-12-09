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

// A column that names clusters shows each in its color, leaving the padding and
// what follows a name as they are.
func TestTableClusterListIsColoredPerCluster(t *testing.T) {
	v := ui.NewTable(client.NewGVR("fred"))
	v.Init(makeContext())
	v.SetClusterColors(map[string]string{"ctx-a": "#ff0000", "ctx-b": "#00ff00"})
	v.SetClusterAliases(map[string]string{"ctx-b": "bee"})

	data := model1.NewTableDataWithRows(
		client.NewGVR("test"),
		model1.Header{
			model1.HeaderColumn{Name: "NAME", Attrs: model1.Attrs{Clusters: true}},
			model1.HeaderColumn{Name: "CLUSTERS", Attrs: model1.Attrs{Clusters: true}},
			model1.HeaderColumn{Name: "OTHER"},
		},
		model1.NewRowEventsWithEvts(
			model1.RowEvent{Row: model1.Row{ID: "a", Fields: model1.Fields{"ctx-a(*)", "ctx-a|bee  |zulu|-", "ctx-a|bee"}}},
		),
	)
	v.UpdateUI(v.Update(data, false), data)

	assert.Equal(t, "[#ff0000::]ctx-a[-::-](*)", strings.TrimSpace(v.GetCell(1, 0).Text))
	assert.Equal(t, "[#ff0000::]ctx-a[-::-]|[#00ff00::]bee[-::-]  |zulu|-", strings.TrimSpace(v.GetCell(1, 1).Text))
	assert.Equal(t, "ctx-a|bee", strings.TrimSpace(v.GetCell(1, 2).Text), "only the columns that name clusters")
}

// What a capped cell counts is not a cluster.
func TestTableCappedClusterListIsColored(t *testing.T) {
	v := ui.NewTable(client.NewGVR("fred"))
	v.Init(makeContext())
	v.SetClusterColors(map[string]string{"ctx-a": "#ff0000", "ctx-b": "#00ff00"})

	data := model1.NewTableDataWithRows(
		client.NewGVR("test"),
		model1.Header{
			model1.HeaderColumn{Name: "NAMES", Attrs: model1.Attrs{Clusters: true}},
			model1.HeaderColumn{Name: "BY", Attrs: model1.Attrs{Clusters: true}},
		},
		model1.NewRowEventsWithEvts(
			model1.RowEvent{Row: model1.Row{ID: "a", Fields: model1.Fields{"ctx-a|ctx-b +95", "ctx-a(1/1)|ctx-b(1/1) +95"}}},
		),
	)
	v.UpdateUI(v.Update(data, false), data)

	assert.Equal(t, "[#ff0000::]ctx-a[-::-]|[#00ff00::]ctx-b[-::-] +95", strings.TrimSpace(v.GetCell(1, 0).Text))
	assert.Equal(t, "[#ff0000::]ctx-a[-::-](1/1)|[#00ff00::]ctx-b[-::-](1/1) +95", strings.TrimSpace(v.GetCell(1, 1).Text))
}

func TestTableClusterNamedLikeACappedCellKeepsItsColor(t *testing.T) {
	v := ui.NewTable(client.NewGVR("fred"))
	v.Init(makeContext())
	v.SetClusterColors(map[string]string{"prod": "#ff0000", "prod + backup": "#00ff00", "east +2": "#0000ff"})

	data := model1.NewTableDataWithRows(
		client.NewGVR("test"),
		model1.Header{model1.HeaderColumn{Name: "NAMES", Attrs: model1.Attrs{Clusters: true}}},
		model1.NewRowEventsWithEvts(
			model1.RowEvent{Row: model1.Row{ID: "a", Fields: model1.Fields{"prod|prod + backup|east +2"}}},
		),
	)
	v.UpdateUI(v.Update(data, false), data)

	assert.Equal(t,
		"[#ff0000::]prod[-::-]|[#00ff00::]prod + backup[-::-]|[#0000ff::]east +2[-::-]",
		strings.TrimSpace(v.GetCell(1, 0).Text))
}
