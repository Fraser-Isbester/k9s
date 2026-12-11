// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// feedListener keeps what a watched fleet table told: the last table, the
// last statuses, and when each cluster's rows were first seen.
type feedListener struct {
	snapListener
	began    time.Time
	mx       sync.Mutex
	statuses []model.ClusterStatus
	seenAt   map[string]time.Duration
	noData   atomic.Int32
	once     sync.Once
	first    chan struct{}
}

// painted waits for the table to be published once: Watch returns before.
func (l *feedListener) painted(t testing.TB) {
	t.Helper()

	select {
	case <-l.first:
	case <-time.After(10 * time.Second):
		t.Fatal("the table was never painted")
	}
}

func newFeedListener() *feedListener {
	return &feedListener{snapListener: *newSnapListener(), began: time.Now(), seenAt: make(map[string]time.Duration), first: make(chan struct{})}
}

func (l *feedListener) TableNoData(d *model1.TableData) {
	l.noData.Add(1)
	l.publish(d)
	l.once.Do(func() { close(l.first) })
}

func (l *feedListener) TableDataChanged(d *model1.TableData) {
	l.mx.Lock()
	d.RowsRange(func(_ int, re model1.RowEvent) bool {
		if _, ok := l.seenAt[re.Row.Cluster]; !ok {
			l.seenAt[re.Row.Cluster] = time.Since(l.began)
		}
		return true
	})
	l.mx.Unlock()
	l.publish(d)
	l.once.Do(func() { close(l.first) })
}

func (l *feedListener) TableClustersChanged(ss []model.ClusterStatus) {
	l.mx.Lock()
	l.statuses = ss
	l.mx.Unlock()
}

func (l *feedListener) state(cluster string) (model.ClusterState, bool) {
	l.mx.Lock()
	defer l.mx.Unlock()

	for i := range l.statuses {
		if l.statuses[i].Cluster == cluster {
			return l.statuses[i].State, true
		}
	}

	return 0, false
}

func (l *feedListener) seen(cluster string) (time.Duration, bool) {
	l.mx.Lock()
	defer l.mx.Unlock()

	d, ok := l.seenAt[cluster]

	return d, ok
}

func (l *feedListener) rows() int {
	d := l.last.Load()
	if d == nil {
		return 0
	}

	return d.RowCount()
}

func (l *feedListener) has(id string) bool {
	d := l.last.Load()
	if d == nil {
		return false
	}
	_, ok := d.FindRow(id)

	return ok
}

// watched returns a table of pods watched in ctx, with a listener.
func watched(t *testing.T, e *fanEnv, ctx context.Context, rate time.Duration) (*model.Table, *feedListener) {
	t.Helper()

	ta := e.table(client.PodGVR)
	ta.SetRefreshRate(rate)
	l := newFeedListener()
	ta.AddListener(l)
	require.NoError(t, ta.Watch(ctx))
	l.painted(t)

	return ta, l
}

func TestFleetProgressiveFirstPaint(t *testing.T) {
	e := newFanEnv(t, "east", "west", "slow")
	for n, c := range e.cc {
		c.Add(pod("web-" + n))
	}
	e.cc["slow"].SetLatency(2 * time.Second)
	ta := e.table(client.PodGVR)
	ta.SetFanoutTimings(5*time.Second, 30*time.Second)
	ta.SetRefreshRate(10 * time.Second)
	l := newFeedListener()
	ta.AddListener(l)
	ctx, cancel := context.WithCancel(e.ctx())
	defer cancel()

	require.NoError(t, ta.Watch(ctx))
	l.painted(t)
	assert.Less(t, time.Since(l.began), 1500*time.Millisecond, "the slow cluster holds nobody up")
	assert.True(t, l.has(client.ClusterFQN("east", "default/web-east")))
	assert.True(t, l.has(client.ClusterFQN("west", "default/web-west")))
	assert.False(t, l.has(client.ClusterFQN("slow", "default/web-slow")))
	assert.Zero(t, l.noData.Load())
	assert.Equal(t, model.ClusterPending, status(t, ta, "slow").State, "told as pending, not as failed")
	assert.Equal(t, model.ClusterOK, status(t, ta, "east").State)
	st, _ := l.state("slow")
	assert.Equal(t, model.ClusterPending, st)

	// Every answer of the slow cluster takes its latency: what it may do, its
	// cache, then its rows.
	require.Eventually(t, func() bool { return l.has(client.ClusterFQN("slow", "default/web-slow")) },
		20*time.Second, 10*time.Millisecond, "slow cluster filled in")
	d, _ := l.seen("slow")
	assert.Greater(t, d, time.Second)
	assert.Equal(t, model.ClusterOK, status(t, ta, "slow").State)
	assert.Equal(t, 3, l.rows())
}

func TestFleetFirstPaintWithNothingToShowIsNotEmpty(t *testing.T) {
	e := newFanEnv(t, "east", "slow")
	e.cc["slow"].Add(pod("web-slow"))
	e.cc["slow"].SetLatency(time.Second)
	ta := e.table(client.PodGVR)
	ta.SetFanoutTimings(5*time.Second, 30*time.Second)
	ta.SetRefreshRate(10 * time.Second)
	l := newFeedListener()
	ta.AddListener(l)
	ctx, cancel := context.WithCancel(e.ctx())
	defer cancel()

	require.NoError(t, ta.Watch(ctx))
	// East answers with nothing while slow is still out: nothing is painted.
	eventually(t, func() bool {
		for _, s := range ta.ClusterStatuses() {
			if s.Cluster == "east" && s.State == model.ClusterOK {
				return true
			}
		}
		return false
	}, "east answered")
	assert.Equal(t, model.ClusterPending, status(t, ta, "slow").State)
	assert.Zero(t, l.noData.Load(), "east has no pods but slow has not answered")
	eventually(t, func() bool { return l.has(client.ClusterFQN("slow", "default/web-slow")) }, "slow cluster shown")
}

func TestFleetEventListsOnlyItsCluster(t *testing.T) {
	e := newFanEnv(t, "east", "west", "north")
	for n, c := range e.cc {
		c.Add(pod("web-" + n))
	}
	ctx, cancel := context.WithCancel(e.ctx())
	defer cancel()
	ta, l := watched(t, e, ctx, time.Hour)
	eventually(t, func() bool { return l.rows() == 3 }, "3 rows")
	time.Sleep(300 * time.Millisecond)

	count := func() map[string]uint64 {
		m := make(map[string]uint64)
		for n := range e.cc {
			m[n], _ = ta.Fetches(n)
		}
		return m
	}
	before := count()

	w := pod("web-north")
	require.NoError(t, unstructured.SetNestedField(w.Object, "Pending", "status", "phase"))
	e.cc["north"].Update(w)
	id := client.ClusterFQN("north", "default/web-north")
	eventually(t, func() bool {
		re, ok := l.last.Load().FindRow(id)
		return ok && containsField(re.Row.Fields, "Pending")
	}, "north change shown")
	time.Sleep(300 * time.Millisecond)

	after := count()
	assert.Greater(t, after["north"], before["north"])
	assert.Equal(t, before["east"], after["east"], "east is not listed")
	assert.Equal(t, before["west"], after["west"], "west is not listed")
}

func containsField(ff model1.Fields, v string) bool {
	for _, f := range ff {
		if f == v {
			return true
		}
	}

	return false
}

func TestFleetDeadClusterDelaysNobody(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	e.cc["east"].Add(widget("w-east"))
	e.cc["west"].Add(widget("w-west"))
	ta := e.table(widgetGVR)
	ta.SetFanoutTimings(time.Second, 2*time.Second)
	ta.SetRefreshRate(300 * time.Millisecond)
	l := newFeedListener()
	ta.AddListener(l)
	ctx, cancel := context.WithCancel(e.ctx())
	defer cancel()
	require.NoError(t, ta.Watch(ctx))
	l.painted(t)
	require.Equal(t, 2, l.rows())

	// West hangs: east keeps being listed on time, and west keeps its rows.
	e.cc["west"].SetLatency(10 * time.Second)
	defer e.cc["west"].SetLatency(0)
	w := widget("w-east2")
	e.cc["east"].Add(w)
	start := time.Now()
	eventually(t, func() bool { return l.has(client.ClusterFQN("east", "default/w-east2")) }, "east new widget")
	assert.Less(t, time.Since(start), 1500*time.Millisecond)
	assert.True(t, l.has(client.ClusterFQN("west", "default/w-west")), "stale rows are kept")
	eventually(t, func() bool { return status(t, ta, "west").State == model.ClusterStale }, "west stale")

	eventually(t, func() bool { return status(t, ta, "west").State == model.ClusterFailed }, "west failed once the cache expires")
	// The feed fails first, the table is told of it next.
	eventually(t, func() bool { return !l.has(client.ClusterFQN("west", "default/w-west")) }, "west rows dropped")
	require.Error(t, status(t, ta, "west").Err, "the cluster is named with its error")

	e.cc["west"].SetLatency(0)
	eventually(t, func() bool { return l.has(client.ClusterFQN("west", "default/w-west")) }, "west recovers")
	assert.Equal(t, model.ClusterOK, status(t, ta, "west").State)
}

func TestFleetStaleThenFailedWithInformers(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	e.cc["east"].Add(pod("a"))
	e.cc["west"].Add(pod("b"))
	ta := e.table(client.PodGVR)
	ta.SetFanoutTimings(time.Second, time.Second)
	ta.SetRefreshRate(200 * time.Millisecond)
	l := newFeedListener()
	ta.AddListener(l)
	ctx, cancel := context.WithCancel(e.ctx())
	defer cancel()
	require.NoError(t, ta.Watch(ctx))
	l.painted(t)
	eventually(t, func() bool { return l.rows() == 2 }, "2 rows")

	// Informer caches never error: the health of the session tells.
	e.cc["west"].SetReachable(false)
	for range 3 {
		for _, s := range e.fl.Sessions() {
			s.Check()
		}
	}
	require.NotEqual(t, fleet.Ready, e.fl.Sessions()[1].Health())
	eventually(t, func() bool { return status(t, ta, "west").State == model.ClusterStale }, "west stale")
	assert.True(t, l.has(client.ClusterFQN("west", "default/b")))
	eventually(t, func() bool { return status(t, ta, "west").State == model.ClusterFailed }, "west failed")
	eventually(t, func() bool { return !l.has(client.ClusterFQN("west", "default/b")) }, "west rows dropped")
	assert.True(t, l.has(client.ClusterFQN("east", "default/a")))
}

func TestFleetForbiddenOnOneCluster(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	e.cc["east"].Add(widget("w-east"))
	e.cc["west"].Add(widget("w-west"))
	e.cc["west"].Forbid("widgets")
	ta := e.table(widgetGVR)
	ta.SetRefreshRate(300 * time.Millisecond)
	l := newFeedListener()
	ta.AddListener(l)
	ctx, cancel := context.WithCancel(e.ctx())
	defer cancel()
	require.NoError(t, ta.Watch(ctx))
	l.painted(t)

	assert.Equal(t, 1, l.rows())
	west := status(t, ta, "west")
	assert.Equal(t, model.ClusterDenied, west.State)
	require.Error(t, west.Err)
	assert.Equal(t, model.ClusterOK, status(t, ta, "east").State)
	for _, id := range ids(ta.Peek()) {
		c, _ := client.SplitClusterFQN(id)
		assert.Equal(t, "east", c, "nothing is attributed to west")
	}
}

// newMembersEnv dials the first dialed clusters of names, the others can be
// dialed later.
func newMembersEnv(t *testing.T, dialed int, names ...string) *fanEnv {
	t.Helper()

	e := &fanEnv{t: t, cc: make(map[string]*fakecluster.Cluster, len(names))}
	cc := make([]*fakecluster.Cluster, len(names))
	for i, n := range names {
		cc[i] = fakecluster.New(t, fakecluster.Options{Name: n})
		cc[i].AddCRD("example.com", "v1", "widgets", "Widget", true)
		e.cc[n] = cc[i]
	}
	kc := fakecluster.Kubeconfig(t, cc...)
	e.fl = fleet.New(fakecluster.Config(t, kc, names[0]), fleet.Options{})
	t.Cleanup(e.fl.Close)
	require.NoError(t, e.fl.Dial(context.Background(), names[:dialed]...))
	e.ready(t)

	return e
}

func (e *fanEnv) ready(t *testing.T) {
	t.Helper()

	for _, s := range e.fl.Sessions() {
		if s.Factory() == nil {
			continue
		}
		s.Factory().Start(client.BlankNamespace)
		require.NoError(t, s.Meta().LoadResources(s.Factory()))
	}
}

func TestFleetMembershipWhileOpen(t *testing.T) {
	e := newMembersEnv(t, 2, "east", "west", "north")
	for n, c := range e.cc {
		c.Add(pod("web-" + n))
	}
	ctx, cancel := context.WithCancel(e.ctx())
	defer cancel()
	ta, l := watched(t, e, ctx, time.Hour)
	eventually(t, func() bool { return l.rows() == 2 }, "2 rows")
	assert.Equal(t, 2, ta.Feeds())

	t.Run("a cluster joins", func(t *testing.T) {
		require.NoError(t, e.fl.Dial(context.Background(), "north"))
		e.ready(t)
		// The table may have met north before it knew its resources: it has
		// them from the next time it lists.
		ta.Kick()
		ta.ListAgain()
		eventually(t, func() bool { return l.has(client.ClusterFQN("north", "default/web-north")) }, "north shown")
		assert.Equal(t, 3, ta.Feeds())
		eventually(t, func() bool { return ta.Subscriptions() == 3 }, "subscribed")
	})

	t.Run("the primary changes", func(t *testing.T) {
		before, _ := ta.Fetches("east")
		require.NoError(t, e.fl.SetPrimary("west"))
		ta.Kick()
		time.Sleep(300 * time.Millisecond)
		assert.Equal(t, 3, l.rows())
		assert.Equal(t, 3, ta.Feeds())
		after, _ := ta.Fetches("east")
		assert.Equal(t, before, after, "feeds are not restarted")
	})

	t.Run("a cluster leaves", func(t *testing.T) {
		e.fl.Remove("west")
		eventually(t, func() bool { return !l.has(client.ClusterFQN("west", "default/web-west")) }, "west rows gone")
		assert.Equal(t, 2, ta.Feeds())
		eventually(t, func() bool { return ta.Subscriptions() == 2 }, "west subscription gone")
		assert.Len(t, ta.ClusterStatuses(), 2)
	})

	cancel()
	eventually(t, func() bool { return ta.Subscriptions() == 0 }, "subscriptions dropped")
}

func TestFleetStopLeavesNothingBehind(t *testing.T) {
	e := newFanEnv(t, "east", "west", "north", "south", "far")
	for n, c := range e.cc {
		c.Add(pod("web-" + n))
	}
	warm := e.table(client.PodGVR)
	eventually(t, func() bool { return warm.Refresh(e.ctx()) == nil && warm.RowCount() == 5 }, "informers synced")
	base := runtime.NumGoroutine()

	ctx, cancel := context.WithCancel(e.ctx())
	defer cancel()
	ta, l := watched(t, e, ctx, 100*time.Millisecond)
	eventually(t, func() bool { return l.rows() == 5 }, "5 rows")
	eventually(t, func() bool { return ta.Subscriptions() == 5 }, "subscribed")
	for _, s := range e.fl.Sessions() {
		assert.Equal(t, 1, s.Factory().Subscriptions(), s.Name())
	}

	cancel()
	eventually(t, func() bool { return ta.Subscriptions() == 0 }, "subscriptions dropped")
	for _, s := range e.fl.Sessions() {
		assert.Zero(t, s.Factory().Subscriptions(), s.Name())
	}
	waitGoroutines(t, base)
}

func TestFleetUnavailableStopsFeeds(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	for n, c := range e.cc {
		c.Add(pod("web-" + n))
	}
	ctx, cancel := context.WithCancel(e.ctx())
	defer cancel()
	ta, l := watched(t, e, ctx, time.Hour)
	eventually(t, func() bool { return l.rows() == 2 }, "2 rows")
	eventually(t, func() bool { return ta.Subscriptions() == 2 }, "subscribed")

	err := fmt.Errorf("cluster gone")
	require.Error(t, ta.Refresh(context.WithValue(ctx, internal.KeyUnavailable, err)))
	assert.Zero(t, ta.Feeds())
	eventually(t, func() bool { return ta.Subscriptions() == 0 }, "subscriptions dropped")
	assert.Zero(t, ta.RowCount())
}

func TestFleetPinSwapsFeeds(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	for n, c := range e.cc {
		c.Add(pod("web-" + n))
	}
	ctx, cancel := context.WithCancel(e.ctx())
	defer cancel()
	ta, l := watched(t, e, ctx, time.Hour)
	eventually(t, func() bool { return l.rows() == 2 }, "2 rows")

	require.NoError(t, ta.Refresh(pinned(ctx, "west")))
	assert.Equal(t, 1, ta.Feeds())
	assert.Equal(t, []string{"west"}, clusterNames(ta))
	eventually(t, func() bool { return ta.Subscriptions() == 1 }, "east subscription dropped")

	require.NoError(t, ta.Refresh(ctx))
	eventually(t, func() bool { return ta.RowCount() == 2 }, "both again")
	assert.Equal(t, 2, ta.Feeds())
}

// bigFleet is a fleet of n clusters with a few hundred pods each.
func bigFleet(t *testing.T, n, pods int) *fanEnv {
	t.Helper()

	names := make([]string, n)
	for i := range n {
		names[i] = fmt.Sprintf("c%02d", i)
	}
	e := &fanEnv{t: t, cc: make(map[string]*fakecluster.Cluster, n)}
	cc := make([]*fakecluster.Cluster, n)
	for i, name := range names {
		cc[i] = fakecluster.New(t, fakecluster.Options{Name: name})
		ps := fakecluster.GenPods(pods, 5, int64(i+1))
		for _, p := range ps {
			p.SetName(name + "-" + p.GetName())
		}
		cc[i].Add(ps...)
		e.cc[name] = cc[i]
	}
	kc := fakecluster.Kubeconfig(t, cc...)
	e.fl = fleet.New(fakecluster.Config(t, kc, names[0]), fleet.Options{})
	t.Cleanup(e.fl.Close)
	require.NoError(t, e.fl.Dial(context.Background(), names...))
	e.ready(t)

	return e
}

// feedLoops counts the goroutines that list for a feed.
func feedLoops() int {
	buf := make([]byte, 4<<20)
	buf = buf[:runtime.Stack(buf, true)]

	return strings.Count(string(buf), "model.(*clusterFeed).run")
}

func TestFleetSmoke(t *testing.T) {
	for _, n := range []int{20, 50} {
		t.Run(fmt.Sprintf("%d-clusters", n), func(t *testing.T) {
			const pods = 300
			e := bigFleet(t, n, pods)
			warm := e.table(client.PodGVR)
			warm.SetFanoutTimings(30*time.Second, time.Minute)
			wctx := e.ctx()
			require.Eventually(t, func() bool { return warm.Refresh(wctx) == nil && warm.RowCount() == n*pods }, 3*time.Minute, 100*time.Millisecond, "informers synced")
			before := runtime.NumGoroutine()
			ctx, cancel := context.WithCancel(e.ctx())
			defer cancel()

			ta := e.table(client.PodGVR)
			ta.SetFanoutTimings(10*time.Second, time.Minute)
			ta.SetRefreshRate(10 * time.Second)
			l := newFeedListener()
			ta.AddListener(l)
			require.NoError(t, ta.Watch(ctx))
			l.painted(t)
			first := time.Since(l.began)
			assert.Less(t, first, 2*time.Second, "first paint")
			assert.Positive(t, l.rows())

			if !assert.Eventually(t, func() bool { return l.rows() == n*pods }, 30*time.Second, 20*time.Millisecond, "every cluster shown") {
				for _, st := range ta.ClusterStatuses() {
					t.Logf("%s %s rows=%d err=%v", st.Cluster, st.State, st.Rows, st.Err)
				}
				t.FailNow()
			}
			assert.Equal(t, n, ta.Feeds())
			require.Eventually(t, func() bool { return ta.Subscriptions() == n }, time.Minute, 20*time.Millisecond, "one subscription per cluster")
			// A feed is a goroutine and, while it lists, one more: nothing
			// grows with the rows.
			assert.Equal(t, n, feedLoops())
			assert.Less(t, runtime.NumGoroutine()-before, 8*n, "goroutines")

			cancel()
			require.Eventually(t, func() bool { return ta.Subscriptions() == 0 && feedLoops() == 0 }, time.Minute, 20*time.Millisecond, "feeds stopped")
			t.Logf("%d clusters x %d pods: first paint with %d rows in %s", n, pods, l.rows(), first)
		})
	}
}
