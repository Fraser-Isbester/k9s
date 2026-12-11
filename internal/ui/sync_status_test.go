// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package ui_test

import (
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
)

func TestTableSyncStatusTitle(t *testing.T) {
	uu := map[string]struct {
		status ui.SyncStatus
		want   string
	}{
		"live": {
			status: ui.SyncStatus{TotalClusters: 100, LiveClusters: 100},
			want:   "live · 100/100",
		},
		"syncing": {
			status: ui.SyncStatus{TotalClusters: 100, LiveClusters: 42, SyncingClusters: 58, Syncing: true},
			want:   "syncing 42/100…",
		},
		"stale": {
			status: ui.SyncStatus{TotalClusters: 100, LiveClusters: 96, StaleClusters: 4},
			want:   "96/100 · 4 stale",
		},
		"stale-and-offline": {
			status: ui.SyncStatus{TotalClusters: 100, LiveClusters: 94, StaleClusters: 4, OfflineClusters: 2},
			want:   "94/100 · 4 stale · 2 offline",
		},
	}

	for name, u := range uu {
		t.Run(name, func(t *testing.T) {
			v := ui.NewTable(client.NewGVR("v1/pods"))
			v.Init(makeContext())
			v.SetSyncStatus(u.status)
			v.UpdateTitle()

			plain := tagRX.ReplaceAllString(v.GetTitle(), "")
			assert.Contains(t, plain, u.want)
		})
	}
}

// A table that is not merged across clusters tells no tally of clusters.
func TestTableSyncStatusTitleNotMerged(t *testing.T) {
	v := ui.NewTable(client.NewGVR("v1/pods"))
	v.Init(makeContext())
	v.SetSyncStatus(ui.SyncStatus{})
	v.UpdateTitle()

	plain := tagRX.ReplaceAllString(v.GetTitle(), "")
	assert.NotContains(t, plain, "live")
	assert.NotContains(t, plain, "1/1")
}

func TestTableStaleClusterDimming(t *testing.T) {
	v := ui.NewTable(client.NewGVR("v1/pods"))
	v.Init(makeContext())
	v.SetStaleClusters(map[string]bool{"ctx-b": true})

	data := makeClusterData()
	v.UpdateUI(v.Update(data, false), data)

	for r := 1; r < v.GetRowCount(); r++ {
		cluster := strings.TrimSpace(v.GetCell(r, 1).Text)
		attrs := v.GetCell(r, 0).Attributes
		if cluster == "ctx-b" {
			assert.NotZero(t, attrs&tcell.AttrDim, "stale cluster row should be dimmed")
		} else {
			assert.Zero(t, attrs&tcell.AttrDim, "live cluster row should not be dimmed")
		}
	}

	// Clearing stale clusters removes dimming on Restyle.
	assert.True(t, v.SetStaleClusters(nil))
	v.Restyle()
	for r := 1; r < v.GetRowCount(); r++ {
		assert.Zero(t, v.GetCell(r, 0).Attributes&tcell.AttrDim)
	}
}

func TestTablePaintTimeAgeFormatting(t *testing.T) {
	v := ui.NewTable(client.NewGVR("v1/pods"))
	v.Init(makeContext())

	created := time.Now().Add(-5 * time.Minute).UTC().Format(time.RFC3339)
	data := model1.NewTableDataWithRows(
		client.NewGVR("v1/pods"),
		model1.Header{
			model1.HeaderColumn{Name: "NAME"},
			model1.HeaderColumn{Name: "AGE", Attrs: model1.Attrs{Time: true}},
		},
		model1.NewRowEventsWithEvts(
			model1.RowEvent{Row: model1.Row{ID: "default/p1", Fields: model1.Fields{"p1", created}}},
			model1.RowEvent{Row: model1.Row{ID: "default/p2", Fields: model1.Fields{"p2", "12m"}}},
		),
	)
	v.UpdateUI(v.Update(data, false), data)

	age1 := strings.TrimSpace(v.GetCell(1, 1).Text)
	age2 := strings.TrimSpace(v.GetCell(2, 1).Text)
	assert.Equal(t, "5m", age1, "RFC3339 timestamp should be formatted at paint time")
	assert.Equal(t, "12m", age2, "pre-formatted age should be preserved")
}

func TestTableShowDataSkipsUnchangedSnapshot(t *testing.T) {
	v := ui.NewTable(client.NewGVR("v1/pods"))
	v.Init(makeContext())

	data := makeClusterData()
	v.ShowData(data, model.TableChange{Reset: true})
	assert.Equal(t, 3, v.GetRowCount()) // header + 2 rows

	// Empty delta should not rebuild or lose rows.
	v.ShowData(data, model.TableChange{})
	assert.Equal(t, 3, v.GetRowCount())
}
