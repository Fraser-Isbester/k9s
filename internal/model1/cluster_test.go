// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model1_test

import (
	"strconv"
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/model1"
	"github.com/stretchr/testify/assert"
)

func TestRowCarriesCluster(t *testing.T) {
	r := model1.Row{
		ID:      client.ClusterFQN("east", "ns/a"),
		Cluster: "east",
		Fields:  model1.Fields{"east", "ns", "a", "app=x"},
	}

	assert.Equal(t, "east", r.Clone().Cluster)
	assert.Equal(t, r.ID, r.Clone().ID)

	c := r.Customize([]int{0, 2})
	assert.Equal(t, "east", c.Cluster)
	assert.Equal(t, r.ID, c.ID)
	assert.Equal(t, model1.Fields{"east", "a"}, c.Fields)

	l := r.Labelize([]int{0, 2}, 3, []string{"app"})
	assert.Equal(t, "east", l.Cluster)
	assert.Equal(t, r.ID, l.ID, "a labelized row keeps its identity")
}

func TestRowEventCarriesCluster(t *testing.T) {
	re := model1.NewRowEvent(model1.EventAdd, model1.Row{
		ID:      client.ClusterFQN("east", "ns/a"),
		Cluster: "east",
		Fields:  model1.Fields{"east", "a"},
	})

	assert.Equal(t, "east", re.Clone().Row.Cluster)
	assert.Equal(t, "east", re.Customize([]int{1}).Row.Cluster)
}

func TestSameObjectSortsAdjacentlyAcrossClusters(t *testing.T) {
	mk := func(cluster, id, status string) model1.RowEvent {
		return model1.NewRowEvent(model1.EventAdd, model1.Row{
			ID:      client.ClusterFQN(cluster, id),
			Cluster: cluster,
			Fields:  model1.Fields{cluster, id, status},
		})
	}
	// All rows tie on the sorted column: the object comes first, the cluster last.
	re := model1.NewRowEventsWithEvts(
		mk("west", "ns/b", "Running"),
		mk("east", "ns/b", "Running"),
		mk("west", "ns/a", "Running"),
		mk("east", "ns/c", "Running"),
		mk("east", "ns/a", "Running"),
	)
	re.Sort("", 2, false, false, false, false, true)

	var got []string
	re.Range(func(_ int, e model1.RowEvent) bool {
		got = append(got, e.Row.Fields[0]+" "+e.Row.Fields[1])
		return true
	})
	assert.Equal(t, []string{"east ns/a", "west ns/a", "east ns/b", "west ns/b", "east ns/c"}, got)
}

func TestLabelizeKeepsClusterColumn(t *testing.T) {
	h := model1.Header{
		{Name: model1.ClusterColName},
		{Name: "NAMESPACE"},
		{Name: "NAME"},
		{Name: "LABELS"},
	}
	re := model1.NewRowEvents(1)
	ev := model1.NewRowEvent(model1.EventAdd, model1.Row{
		ID:      client.ClusterFQN("east", "ns/a"),
		Cluster: "east",
		Fields:  model1.Fields{"east", "ns", "a", "app=x"},
	})
	re.Add(&ev)
	td := model1.NewTableDataFull(client.PodGVR, client.NamespaceAll, h, re)

	l := td.Labelize([]string{"app"})
	assert.Equal(t, []string{model1.ClusterColName, "NAMESPACE", "NAME", "app"}, l.ColumnNames(true))
	got, ok := l.FindRow(client.ClusterFQN("east", "ns/a"))
	assert.True(t, ok)
	assert.Equal(t, "east", got.Row.Cluster)
}

func TestLabelizeKeepsClusterColumnWhereItIs(t *testing.T) {
	h := model1.Header{
		{Name: "NAMESPACE"},
		{Name: "NAME"},
		{Name: "LABELS"},
		{Name: model1.ClusterColName},
		{Name: "AGE"},
	}
	re := model1.NewRowEvents(1)
	ev := model1.NewRowEvent(model1.EventAdd, model1.Row{
		ID:      client.ClusterFQN("east", "ns/a"),
		Cluster: "east",
		Fields:  model1.Fields{"ns", "a", "app=x", "east", "1d"},
	})
	re.Add(&ev)
	td := model1.NewTableDataFull(client.PodGVR, client.NamespaceAll, h, re)

	l := td.Labelize([]string{"app"})
	assert.Equal(t, []string{"NAMESPACE", "NAME", model1.ClusterColName, "app"}, l.ColumnNames(true))
	got, ok := l.FindRow(client.ClusterFQN("east", "ns/a"))
	assert.True(t, ok)
	assert.Equal(t, model1.Fields{"ns", "a", "east", "x"}, got.Row.Fields[len(got.Row.Fields)-4:])
}

// The cluster is a detail: a table sorts by what names its objects.
func TestDefaultSortSkipsTheClusterColumn(t *testing.T) {
	h := model1.Header{{Name: model1.ClusterColName}, {Name: "X"}}
	td := model1.NewTableDataFull(client.NewGVR("test"), "ns", h, model1.NewRowEvents(0))

	sc := td.ComputeSortCol(&config.ViewSetting{}, model1.SortColumn{}, false)
	assert.Equal(t, "X", sc.Name)
}

// The count of clusters sorts as a number, with or without the mark of what is
// not known.
func TestClustersCountSortsNumerically(t *testing.T) {
	var evts []model1.RowEvent
	for i, c := range []string{"10", "9", "100", "3?", "3"} {
		evts = append(evts, model1.NewRowEvent(model1.EventAdd, model1.Row{
			ID:     client.FQN("ns", "d"+strconv.Itoa(i)),
			Fields: model1.Fields{c},
		}))
	}
	re := model1.NewRowEventsWithEvts(evts...)
	re.Sort("", 0, false, false, false, false, true)

	var got []string
	re.Range(func(_ int, e model1.RowEvent) bool {
		got = append(got, e.Row.Fields[0])
		return true
	})
	assert.Equal(t, []string{"3", "3?", "9", "10", "100"}, got)
}

func TestTiesBreakOnTheClusterLabel(t *testing.T) {
	mk := func(cluster, label string) model1.RowEvent {
		return model1.NewRowEvent(model1.EventAdd, model1.Row{
			ID:      client.ClusterFQN(cluster, "ns/a"),
			Cluster: cluster,
			Fields:  model1.Fields{label, "Running"},
		})
	}
	// East is shown as "zulu" and west as "alpha": rows sort on what they show.
	re := model1.NewRowEventsWithEvts(mk("east", "zulu"), mk("west", "alpha"))
	re.Sort("", 1, false, false, false, false, true)

	var got []string
	re.Range(func(_ int, e model1.RowEvent) bool {
		got = append(got, e.Row.Fields[0])
		return true
	})
	assert.Equal(t, []string{"alpha", "zulu"}, got)
}
