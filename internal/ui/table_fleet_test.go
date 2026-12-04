// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package ui_test

import (
	"regexp"
	"strings"
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
)

var tagRX = regexp.MustCompile(`\[[#a-zA-Z0-9:\-]*\]`)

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
		ok, total, na, pending int
		want                   string
		warn                   bool
	}{
		"none":         {},
		"all-ok":       {ok: 3, total: 3, want: "⎈3/3"},
		"degraded":     {ok: 2, total: 3, want: "⎈2/3", warn: true},
		"only-on-east": {ok: 1, total: 1, na: 2, want: "⎈1/1 +2n/a"},
		"first-paint":  {ok: 2, total: 2, pending: 1, want: "⎈2/2 +1…"},
		"nothing-yet":  {pending: 3, want: "⎈0/0 +3…"},
		"east-is-down": {ok: 1, total: 2, na: 1, want: "⎈1/2 +1n/a", warn: true},
	}

	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			v := ui.NewTable(client.NewGVR("fred"))
			v.Init(makeContext())
			v.SetFleetTally(u.ok, u.total, u.na)
			v.SetFleetPending(u.pending)
			v.UpdateTitle()

			ok, total := v.FleetTally()
			assert.Equal(t, u.ok, ok)
			assert.Equal(t, u.total, total)
			if u.want == "" {
				assert.NotContains(t, v.GetTitle(), "⎈")
				return
			}
			assert.Equal(t, u.na, v.FleetNA())
			assert.Contains(t, tagRX.ReplaceAllString(v.GetTitle(), ""), u.want)
			// Only unhealthy clusters that have the resource warn: the warning
			// tally has no background color in its tag.
			assert.Equal(t, u.warn, strings.Contains(v.GetTitle(), "::b]⎈"), v.GetTitle())
		})
	}
}

func TestTableClusterColors(t *testing.T) {
	v := ui.NewTable(client.NewGVR("fred"))
	v.Init(makeContext())
	v.SetClusterColors(map[string]string{"ctx-a": "dodgerblue", "ctx-b": "nonesuch"})

	data := makeClusterData()
	v.UpdateUI(v.Update(data, false), data)

	byCluster := map[string]tcell.Color{}
	var names []tcell.Color
	for r := 1; r < v.GetRowCount(); r++ {
		byCluster[strings.TrimSpace(v.GetCell(r, 1).Text)] = v.GetCell(r, 1).Color
		names = append(names, v.GetCell(r, 0).Color)
	}

	assert.Equal(t, tcell.ColorDodgerBlue.TrueColor(), byCluster["ctx-a"])
	assert.NotEqual(t, tcell.ColorDodgerBlue.TrueColor(), byCluster["ctx-b"], "an unknown color is not painted")
	for _, c := range names {
		assert.NotEqual(t, tcell.ColorDodgerBlue.TrueColor(), c, "only the cluster cell is painted")
	}
}

func TestTableClusterAliasKeepsRowsSortedByWhatTheyShow(t *testing.T) {
	// ctx-b is shown as "alpha" and ctx-a as "zulu": the same object sorts by those.
	mk := func(cluster string) model1.RowEvent {
		return model1.RowEvent{Row: model1.Row{ID: client.ClusterFQN(cluster, "ns/web"), Cluster: cluster, Fields: model1.Fields{cluster, "web"}}}
	}
	v := ui.NewTable(client.NewGVR("fred"))
	v.Init(makeContext())
	v.SetClusterAliases(map[string]string{"ctx-a": "zulu", "ctx-b": "alpha"})
	v.SetSortCol("NAME", true)

	data := model1.NewTableDataWithRows(
		client.NewGVR("test"),
		model1.Header{model1.HeaderColumn{Name: model1.ClusterColName}, model1.HeaderColumn{Name: "NAME"}},
		model1.NewRowEventsWithEvts(mk("ctx-a"), mk("ctx-b")),
	)
	v.UpdateUI(v.Update(data, false), data)

	assert.Equal(t, "alpha", strings.TrimSpace(v.GetCell(1, 0).Text))
	assert.Equal(t, "zulu", strings.TrimSpace(v.GetCell(2, 0).Text))
}
