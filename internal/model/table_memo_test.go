// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"context"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// tableLists counts the listings of widgets as a server rendered table.
func tableLists(c *fakecluster.Cluster) int {
	var n int
	for _, r := range c.Requests() {
		if r.Method == "GET" && strings.HasPrefix(r.Path, "/apis/example.com/v1/widgets") && strings.Contains(r.RawQuery, "includeObject") {
			n++
		}
	}

	return n
}

// metaWatches counts the watches of the metadata of widgets.
func metaWatches(c *fakecluster.Cluster) int {
	var n int
	for _, r := range c.Requests() {
		if strings.HasPrefix(r.Path, "/apis/example.com/v1/widgets") && strings.Contains(r.RawQuery, "watch=true") {
			n++
		}
	}

	return n
}

func hasRow(l *snapListener, id string) func() bool {
	return func() bool {
		d := l.last.Load()
		if d == nil {
			return false
		}
		_, ok := d.FindRow(id)

		return ok
	}
}

// A table of a custom resource is listed when a change is told, not every
// refresh.
func TestGenericTableListsOnChange(t *testing.T) {
	e := newBenchEnv(t, "solo")
	c := e.cc[0]
	c.Add(fakecluster.GenWidgets(50)...)

	ta := model.NewTable(widgetGVR)
	ta.SetNamespace(client.NamespaceAll)
	ta.SetRefreshRate(time.Second)
	l := newSnapListener()
	ta.AddListener(l)
	ctx, cancel := context.WithCancel(e.ctx())
	defer cancel()
	base := runtime.NumGoroutine()
	require.NoError(t, ta.Watch(ctx))
	eventually(t, func() bool { return ta.RowCount() == 50 }, "50 rows")
	fac := e.fl.DefaultSession().Factory()
	eventually(t, func() bool { return fac.Subscriptions() == 1 }, "a subscription")

	// The listing made before the watch synced is made again once it did, and
	// then kept.
	eventually(t, func() bool { return tableLists(c) == 2 }, "listed again once synced")
	time.Sleep(600 * time.Millisecond)
	lists := tableLists(c)
	assert.Equal(t, 2, lists, "idle tables are not listed")

	c.Add(widget("late"))
	eventually(t, hasRow(l, "default/late"), "the new object is shown")
	time.Sleep(300 * time.Millisecond)
	assert.Equal(t, lists+1, tableLists(c), "one change is one listing")
	assert.Equal(t, 1, metaWatches(c))

	cancel()
	eventually(t, func() bool { return fac.Subscriptions() == 0 }, "subscriptions dropped")
	waitGoroutines(t, base)
}

// Where the watch is refused the table is listed on the timer, silently.
func TestGenericTableWatchDenied(t *testing.T) {
	e := newBenchEnv(t, "solo")
	c := e.cc[0]
	c.Add(fakecluster.GenWidgets(5)...)
	c.Deny("watch", "widgets")

	ta := model.NewTable(widgetGVR)
	ta.SetNamespace(client.NamespaceAll)
	ta.SetRefreshRate(50 * time.Millisecond)
	l := newSnapListener()
	ta.AddListener(l)
	ctx, cancel := context.WithCancel(e.ctx())
	defer cancel()
	require.NoError(t, ta.Watch(ctx))
	eventually(t, func() bool { return ta.RowCount() == 5 }, "5 rows")

	before := tableLists(c)
	time.Sleep(500 * time.Millisecond)
	assert.GreaterOrEqual(t, tableLists(c)-before, 3, "listed on the timer")
	assert.Zero(t, e.fl.DefaultSession().Factory().Subscriptions())
	assert.Zero(t, metaWatches(c))

	c.Add(widget("late"))
	eventually(t, hasRow(l, "default/late"), "the timer shows the new object")
}

// In a fleet, the cluster that changed is listed, the others are not.
func TestGenericTableFleetListsChangedCluster(t *testing.T) {
	e := newFanEnv(t, "east", "west", "north")
	for _, c := range e.cc {
		c.Add(fakecluster.GenWidgets(10)...)
	}
	ta := e.table(widgetGVR)
	ta.SetRefreshRate(time.Hour)
	l := newSnapListener()
	ta.AddListener(l)
	ctx, cancel := context.WithCancel(e.ctx())
	defer cancel()
	base := runtime.NumGoroutine()
	require.NoError(t, ta.Watch(ctx))
	eventually(t, func() bool { return ta.RowCount() == 30 }, "30 rows")
	for n, c := range e.cc {
		eventually(t, func() bool { return metaWatches(c) == 1 }, n+" watched")
	}

	// A watch that syncs after the first listing is followed by one more.
	time.Sleep(500 * time.Millisecond)
	lists := make(map[string]int)
	for n, c := range e.cc {
		lists[n] = tableLists(c)
	}
	time.Sleep(500 * time.Millisecond)
	for n, c := range e.cc {
		assert.Equal(t, lists[n], tableLists(c), n)
	}

	w := widget("late")
	e.cc["north"].Add(w)
	eventually(t, hasRow(l, client.ClusterFQN("north", "default/late")), "north change shown")
	time.Sleep(300 * time.Millisecond)
	for n, c := range e.cc {
		want := lists[n]
		if n == "north" {
			want++
		}
		assert.Equal(t, want, tableLists(c), n)
	}

	cancel()
	for n, s := range e.fl.Sessions() {
		eventually(t, func() bool { return s.Factory().Subscriptions() == 0 }, "no subscription left in "+string(rune('0'+n)))
	}
	waitGoroutines(t, base)
}

// A watch of metadata tells when it synced, then the changes, and stops with
// its last subscription.
func TestSubscribeMeta(t *testing.T) {
	e := newBenchEnv(t, "solo")
	c := e.cc[0]
	c.Add(fakecluster.GenWidgets(20)...)
	fac := e.fl.DefaultSession().Factory()

	var keys, syncs atomic.Int64
	cancel, synced, err := fac.SubscribeMeta(widgetGVR, client.BlankNamespace, func(k string) {
		if k == "" {
			syncs.Add(1)
			return
		}
		keys.Add(1)
	})
	require.NoError(t, err)
	eventually(t, synced, "synced")
	eventually(t, func() bool { return syncs.Load() == 1 }, "told of the sync")
	assert.Zero(t, keys.Load(), "the objects that exist are not changes")

	c.Add(widget("late"))
	eventually(t, func() bool { return keys.Load() == 1 }, "told of the new object")

	cancel()
	cancel()
	assert.Zero(t, fac.Subscriptions())
	c.Add(widget("later"))
	time.Sleep(100 * time.Millisecond)
	assert.EqualValues(t, 1, keys.Load())
}

// BenchmarkGenericRefresh5k compares a refresh of a custom resource of 5k
// objects that lists the table every time, as tables did before they were told
// of changes, with one whose watch says nothing changed.
func BenchmarkGenericRefresh5k(b *testing.B) {
	e := newBenchEnv(b, "solo")
	e.cc[0].Add(fakecluster.GenWidgets(5_000)...)
	ctx := e.ctx()

	run := func(b *testing.B, ta *model.Table, ctx context.Context) {
		b.Helper()
		b.ReportAllocs()
		before := tableLists(e.cc[0])
		for range b.N {
			if err := ta.Refresh(ctx); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(tableLists(e.cc[0])-before)/float64(b.N), "lists/op")
	}

	b.Run("listed", func(b *testing.B) {
		ta := model.NewTable(widgetGVR)
		ta.SetNamespace(client.NamespaceAll)
		ta.AddListener(nopListener{})
		waitRows(ctx, b, ta, 5_000)
		run(b, ta, ctx)
	})
	b.Run("watched", func(b *testing.B) {
		ta := model.NewTable(widgetGVR)
		ta.SetNamespace(client.NamespaceAll)
		ta.AddListener(nopListener{})
		ta.SetRefreshRate(time.Hour)
		wctx, cancel := context.WithCancel(ctx)
		defer cancel()
		require.NoError(b, ta.Watch(wctx))
		waitRows(wctx, b, ta, 5_000)
		time.Sleep(time.Second)
		require.NoError(b, ta.Refresh(wctx))
		run(b, ta, wctx)
	})
}
