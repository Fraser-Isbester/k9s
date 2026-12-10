// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/fleetgroup"
	"github.com/derailed/k9s/internal/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var dpRes = schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}

// deploy returns a deployment of two replicas, ready of which are ready.
func deploy(name string, ready int) *unstructured.Unstructured {
	d := fakecluster.NewObject("apps/v1", "Deployment", "default", name)
	setReady(d, ready)

	return d
}

func setReady(d *unstructured.Unstructured, ready int) {
	d.Object["spec"] = map[string]any{
		"replicas": int64(2),
		"selector": map[string]any{"matchLabels": map[string]any{"app": d.GetName()}},
		"template": map[string]any{
			"metadata": map[string]any{"labels": map[string]any{"app": d.GetName()}},
			"spec":     map[string]any{"containers": []any{map[string]any{"name": "c", "image": "busybox"}}},
		},
	}
	d.Object["status"] = map[string]any{"replicas": int64(2), "readyReplicas": int64(ready), "availableReplicas": int64(ready), "updatedReplicas": int64(ready)}
}

func groupedCtx(e *benchEnv, spec *fleetgroup.Spec) context.Context {
	return context.WithValue(e.ctx(), internal.KeyFleetGroup, spec)
}

func groupID(name string) string {
	return fleetgroup.GroupID(fleetgroup.Key{NS: "default", Name: name})
}

func TestGroupedTableFoldsTheClusters(t *testing.T) {
	e := newBenchEnv(t, "east", "west", "north")
	e.cc[0].Add(deploy("web", 2), deploy("db", 1))
	e.cc[1].Add(deploy("web", 1))
	e.cc[2].Add(deploy("web", 0))

	ta := model.NewTable(client.DpGVR)
	ta.SetNamespace(client.NamespaceAll)
	ta.SetFanoutTimings(5*time.Second, time.Minute)
	l := newSnapListener()
	ta.AddListener(l)
	ctx := groupedCtx(e, &fleetgroup.Spec{})
	waitRows(ctx, t, ta, 2)

	require.True(t, ta.Grouped())
	hdr := ta.Header()
	idx := func(n string) int {
		i, ok := hdr.IndexOf(n, true)
		require.True(t, ok, n)
		return i
	}
	assert.Equal(t, "CLUSTERS", hdr[idx("CLUSTERS")].Name)
	assert.False(t, hdr[idx("CLUSTERS")].Wide, "the count is shown")
	assert.True(t, hdr[idx("CLUSTER-NAMES")].Wide)
	assert.True(t, hdr[idx("BY-CLUSTER")].Wide)
	assert.Equal(t, "AGE", hdr[len(hdr)-1].Name, "the clusters are behind what names the object")
	assert.Less(t, idx("NAME"), idx("CLUSTERS"))
	_, ok := hdr.IndexOf("CLUSTER", true)
	assert.False(t, ok)

	web, ok := ta.FindRow(groupID("web"))
	require.True(t, ok)
	assert.Equal(t, "3", web.Row.Fields[idx("CLUSTERS")])
	assert.Equal(t, "east|west|north", web.Row.Fields[idx("CLUSTER-NAMES")])
	assert.Equal(t, "east(2/2)|west(1/2)|north(0/2)", web.Row.Fields[idx("BY-CLUSTER")])
	assert.Equal(t, "3/6", web.Row.Fields[idx("READY")])
	assert.Equal(t, "3", web.Row.Fields[idx("AVAILABLE")])
	assert.Empty(t, web.Row.Cluster)

	db, ok := ta.FindRow(groupID("db"))
	require.True(t, ok)
	assert.Equal(t, "1", db.Row.Fields[idx("CLUSTERS")])
	assert.Equal(t, "east", db.Row.Fields[idx("CLUSTER-NAMES")])

	mm, ok := ta.GroupMembers(groupID("db"))
	require.True(t, ok)
	require.Len(t, mm, 3)
	assert.Equal(t, client.ClusterFQN("east", "default/db"), mm[0].ID)

	// Without the key, the same clusters give a row each again.
	plain := model.NewTable(client.DpGVR)
	plain.SetNamespace(client.NamespaceAll)
	plain.SetFanoutTimings(5*time.Second, time.Minute)
	waitRows(e.ctx(), t, plain, 4)
	assert.False(t, plain.Grouped())
	_, ok = plain.GroupMembers(groupID("db"))
	assert.False(t, ok)
}

func TestGroupedTableIsToggledByTheKey(t *testing.T) {
	e := newBenchEnv(t, "east", "west")
	e.cc[0].Add(deploy("web", 2))
	e.cc[1].Add(deploy("web", 2))

	ta := model.NewTable(client.DpGVR)
	ta.SetNamespace(client.NamespaceAll)
	ta.SetFanoutTimings(5*time.Second, time.Minute)
	ta.AddListener(newSnapListener())
	waitRows(e.ctx(), t, ta, 2)
	require.False(t, ta.Grouped())

	waitRows(groupedCtx(e, &fleetgroup.Spec{}), t, ta, 1)
	assert.True(t, ta.Grouped())
	_, ok := ta.Header().IndexOf("CLUSTERS", true)
	assert.True(t, ok)

	waitRows(e.ctx(), t, ta, 2)
	assert.False(t, ta.Grouped())
	assert.Equal(t, "NAMESPACE", ta.Header()[0].Name)
	assert.Positive(t, ta.Header().ClusterColIndex())
}

func TestGroupedTableNeedsSeveralClusters(t *testing.T) {
	e := newBenchEnv(t, "east", "west")
	e.cc[0].Add(deploy("web", 2))
	e.cc[1].Add(deploy("web", 2))

	// A pinned table lists one cluster, and keeps its rows.
	ta := model.NewTable(client.DpGVR)
	ta.SetNamespace(client.NamespaceAll)
	ta.SetFanoutTimings(5*time.Second, time.Minute)
	ctx := context.WithValue(groupedCtx(e, &fleetgroup.Spec{}), internal.KeyClusterPin, "west")
	waitRows(ctx, t, ta, 1)

	assert.False(t, ta.Grouped())
	_, ok := ta.FindRow(client.ClusterFQN("west", "default/web"))
	assert.True(t, ok)
}

func TestGroupedTableChangesAreSmall(t *testing.T) {
	const n = 200
	e := newBenchEnv(t, "east", "west", "north")
	for _, c := range e.cc {
		for i := range n {
			c.Add(deploy(fmt.Sprintf("w%03d", i), 2))
		}
	}

	ta := model.NewTable(client.DpGVR)
	ta.SetNamespace(client.NamespaceAll)
	ta.SetFanoutTimings(time.Minute, time.Minute)
	ta.SetRefreshRate(time.Hour)
	l := newDeltaListener()
	ta.AddListener(l)
	ctx, cancel := context.WithCancel(groupedCtx(e, &fleetgroup.Spec{}))
	defer cancel()
	waitRows(ctx, t, ta, n)
	require.NoError(t, ta.Watch(ctx))
	// Subscribing to the informers makes the table refresh once more.
	time.Sleep(time.Second)

	ready := func() string {
		d := l.last.Load()
		re, ok := d.FindRow(groupID("w007"))
		if !ok {
			return ""
		}

		return strings.Join(re.Row.Fields, "|")
	}
	was := len(l.seen())
	before := ready()
	upd, ok := e.cc[1].Get(dpRes, "default", "w007")
	require.True(t, ok)
	setReady(upd, 1)
	e.cc[1].Update(upd)
	require.Eventually(t, func() bool { return ready() != before }, 30*time.Second, 5*time.Millisecond)

	assert.Contains(t, ready(), "5/6")
	cc := l.seen()[was:]
	require.NotEmpty(t, cc)
	for _, c := range cc {
		assert.False(t, c.Reset, "%+v", c)
		assert.LessOrEqual(t, len(c.Changed), 1)
		assert.Empty(t, c.Deleted)
	}

	// A deployment that goes from one cluster is a change of its row, not of the table.
	e.cc[2].Delete(dpRes, "default", "w011")
	require.Eventually(t, func() bool {
		mm, ok := ta.GroupMembers(groupID("w011"))
		return ok && mm[2].State == fleetgroup.Absent
	}, 30*time.Second, 5*time.Millisecond)
	for _, c := range l.seen()[was:] {
		assert.False(t, c.Reset, "%+v", c)
	}
}

// BenchmarkFleetGroupEvent is the cost of showing a change of a deployment on
// one cluster, in a table of the deployments of three clusters. See
// BenchmarkFleetEvent for the same without grouping.
func BenchmarkFleetGroupEvent(b *testing.B) {
	const n = 5000
	e := newBenchEnv(b, "east", "west", "north")
	for _, c := range e.cc {
		for i := range n {
			c.Add(deploy(fmt.Sprintf("w%04d", i), 2))
		}
	}

	ta := model.NewTable(client.DpGVR)
	ta.SetNamespace(client.NamespaceAll)
	ta.SetFanoutTimings(time.Minute, time.Minute)
	ta.SetRefreshRate(time.Hour)
	l := newDeltaListener()
	ta.AddListener(l)
	ctx, cancel := context.WithCancel(groupedCtx(e, &fleetgroup.Spec{}))
	defer cancel()
	waitRows(ctx, b, ta, n)
	require.NoError(b, ta.Watch(ctx))
	time.Sleep(time.Second)

	id := groupID("w0007")
	sig := func() string {
		d := l.last.Load()
		if d == nil {
			return ""
		}
		re, ok := d.FindRow(id)
		if !ok {
			return ""
		}

		return strings.Join(re.Row.Fields, "|")
	}
	victim, ok := e.cc[0].Get(dpRes, "default", "w0007")
	require.True(b, ok)

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		was := sig()
		if i%2 == 0 {
			setReady(victim, 1)
		} else {
			setReady(victim, 2)
		}
		e.cc[0].Update(victim)
		require.Eventually(b, func() bool { return sig() != was }, time.Minute, time.Millisecond)
	}
}

// A table emptied by something else than a listing gets its rows back, and not
// only those that change next: the groups it folded are forgotten with them.
func TestGroupedTableComesBackFromSetNamespace(t *testing.T) {
	e := newBenchEnv(t, "east", "west")
	e.cc[0].Add(deploy("web", 2), deploy("db", 2))
	e.cc[1].Add(deploy("web", 2), deploy("cache", 2))

	ta := model.NewTable(client.DpGVR)
	ta.SetNamespace(client.NamespaceAll)
	ta.SetFanoutTimings(5*time.Second, time.Minute)
	ctx := groupedCtx(e, &fleetgroup.Spec{})
	waitRows(ctx, t, ta, 3)

	ta.SetNamespace(client.NamespaceAll)
	require.Zero(t, ta.RowCount())
	require.False(t, ta.Grouped(), "what was folded is forgotten with the rows")

	require.NoError(t, ta.Refresh(ctx))
	assert.Equal(t, 3, ta.RowCount(), "rows that did not change are listed again")
}

// Rows of clusters that all went away are not shown as if they were current:
// the table is emptied and published, then the failure is told.
func TestGroupedTableEmptiesWhenEveryClusterIsLost(t *testing.T) {
	e := newBenchEnv(t, "east", "west")
	e.cc[0].Add(deploy("web", 2))
	e.cc[1].Add(deploy("web", 1))

	ta := model.NewTable(client.DpGVR)
	ta.SetNamespace(client.NamespaceAll)
	ta.SetFanoutTimings(time.Second, 300*time.Millisecond)
	l := newSnapListener()
	ta.AddListener(l)
	ctx := groupedCtx(e, &fleetgroup.Spec{})
	waitRows(ctx, t, ta, 1)
	require.NotNil(t, l.last.Load())
	require.Equal(t, 1, l.last.Load().RowCount())

	e.cc[0].SetReachable(false)
	e.cc[1].SetReachable(false)
	for _, s := range e.fl.Sessions() {
		s.Check()
	}
	// What the clusters had cached is kept until it expires.
	require.Eventually(t, func() bool {
		return ta.Refresh(ctx) != nil
	}, 8*time.Second, 50*time.Millisecond, "the failure is told")

	assert.Zero(t, ta.RowCount())
	_, ok := ta.GroupMembers(groupID("web"))
	assert.False(t, ok, "no group of what is not known")
	shown := l.last.Load()
	require.NotNil(t, shown)
	assert.Zero(t, shown.RowCount(), "what the views show")
	assert.NotZero(t, shown.HeaderCount(), "a view tells an empty table from one that is not loaded")
}
