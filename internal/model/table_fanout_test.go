// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var (
	widgetGVR = client.NewGVR("example.com/v1/widgets")
	widgetRes = schema.GroupVersionResource{Group: "example.com", Version: "v1", Resource: "widgets"}
	podRes    = schema.GroupVersionResource{Version: "v1", Resource: "pods"}
)

type fanEnv struct {
	t  *testing.T
	fl *fleet.Fleet
	cc map[string]*fakecluster.Cluster
}

// newFanEnv dials one fake cluster per name, each with the widgets CRD.
func newFanEnv(t *testing.T, names ...string) *fanEnv {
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
	require.NoError(t, e.fl.Dial(context.Background(), names...))
	for _, s := range e.fl.Sessions() {
		s.Factory().Start(client.BlankNamespace)
		require.NoError(t, s.Meta().LoadResources(s.Factory()))
	}

	return e
}

func (e *fanEnv) ctx() context.Context {
	ctx := context.WithValue(context.Background(), internal.KeyFleet, e.fl)
	ctx = context.WithValue(ctx, internal.KeyFactory, e.fl.DefaultSession().Factory())
	ctx = context.WithValue(ctx, internal.KeyFields, "")

	return context.WithValue(ctx, internal.KeyWithMetrics, false)
}

func (*fanEnv) table(gvr *client.GVR) *model.Table {
	ta := model.NewTable(gvr)
	ta.SetNamespace(client.NamespaceAll)
	ta.SetFanoutTimings(time.Second, 10*time.Second)

	return ta
}

func widget(name string) *unstructured.Unstructured {
	return fakecluster.NewObject("example.com/v1", "Widget", "default", name)
}

func ids(td *model1.TableData) []string {
	var ii []string
	td.RowsRange(func(_ int, re model1.RowEvent) bool {
		ii = append(ii, re.Row.ID)
		return true
	})

	return ii
}

func status(t *testing.T, ta *model.Table, cluster string) model.ClusterStatus {
	t.Helper()

	for _, s := range ta.ClusterStatuses() {
		if s.Cluster == cluster {
			return s
		}
	}
	require.FailNow(t, "no status", cluster)

	return model.ClusterStatus{}
}

func eventually(t *testing.T, f func() bool, msg string) {
	t.Helper()

	require.Eventually(t, f, 5*time.Second, 10*time.Millisecond, msg)
}

func TestFleetMergeSameNameInTwoClusters(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	e.cc["east"].Add(pod("web"), pod("east-only"))
	e.cc["west"].Add(pod("web"))
	ta := e.table(client.PodGVR)
	ctx := e.ctx()

	eventually(t, func() bool {
		return ta.Refresh(ctx) == nil && ta.RowCount() == 3
	}, "3 rows")

	td := ta.Peek()
	h := td.Header()
	require.NotEmpty(t, h)
	assert.Equal(t, "NAMESPACE", h[0].Name)
	assert.Equal(t, "NAME", h[1].Name)
	assert.True(t, h.IsClusterHeader())
	assert.Equal(t, model1.ClusterColName, h[len(h)-2].Name, "before the age")
	assert.Equal(t, "AGE", h[len(h)-1].Name)
	cc := h.ClusterColIndex()

	assert.ElementsMatch(t, []string{
		client.ClusterFQN("east", "default/web"),
		client.ClusterFQN("west", "default/web"),
		client.ClusterFQN("east", "default/east-only"),
	}, ids(td))
	td.RowsRange(func(_ int, re model1.RowEvent) bool {
		assert.Len(t, re.Row.Fields, len(h))
		assert.Equal(t, re.Row.Cluster, re.Row.Fields[cc])
		assert.Equal(t, client.ClusterFQN(re.Row.Cluster, "default/"+re.Row.Fields[1]), re.Row.ID)
		return true
	})

	sts := ta.ClusterStatuses()
	require.Len(t, sts, 2)
	assert.Equal(t, "east", sts[0].Cluster)
	assert.Equal(t, model.ClusterOK, sts[0].State)
	assert.Equal(t, 2, sts[0].Rows)
	assert.Equal(t, "west", sts[1].Cluster)
	assert.Equal(t, 1, sts[1].Rows)
}

func TestFleetMergeDelta(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	e.cc["east"].Add(pod("web"))
	e.cc["west"].Add(pod("web"))
	ta := e.table(client.PodGVR)
	// Rows stay highlighted for a refresh rate.
	ta.SetRefreshRate(200 * time.Millisecond)
	ctx := e.ctx()
	eventually(t, func() bool { return ta.Refresh(ctx) == nil && ta.RowCount() == 2 }, "2 rows")

	idE, idW := client.ClusterFQN("east", "default/web"), client.ClusterFQN("west", "default/web")
	kind := func(id string) model1.ResEvent {
		re, ok := ta.Peek().FindRow(id)
		require.True(t, ok, id)
		return re.Kind
	}
	eventually(t, func() bool { return ta.Refresh(ctx) == nil && kind(idE) == model1.EventUnchanged }, "rows settled")

	west := pod("web")
	require.NoError(t, unstructured.SetNestedField(west.Object, "Pending", "status", "phase"))
	e.cc["west"].Update(west)
	eventually(t, func() bool {
		return ta.Refresh(ctx) == nil && kind(idW) == model1.EventUpdate
	}, "west row updated")
	assert.Equal(t, model1.EventUnchanged, kind(idE), "east untouched")

	e.cc["east"].Delete(podRes, "default", "web")
	eventually(t, func() bool {
		return ta.Refresh(ctx) == nil && ta.RowCount() == 1
	}, "east row deleted")
	assert.Equal(t, []string{idW}, ids(ta.Peek()))
}

func TestFleetOfOneAndNoFleetAreUnchanged(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	e.cc["east"].Add(pod("web"))
	e.cc["west"].Add(pod("web"))

	one := fleet.New(fakecluster.Config(t, fakecluster.Kubeconfig(t, e.cc["east"]), "east"), fleet.Options{})
	t.Cleanup(one.Close)
	require.NoError(t, one.Dial(context.Background(), "east"))
	for _, s := range one.Sessions() {
		s.Factory().Start(client.BlankNamespace)
		require.NoError(t, s.Meta().LoadResources(s.Factory()))
	}

	base := context.WithValue(context.Background(), internal.KeyFactory, e.fl.DefaultSession().Factory())
	base = context.WithValue(base, internal.KeyFields, "")
	base = context.WithValue(base, internal.KeyWithMetrics, false)

	for name, ctx := range map[string]context.Context{
		"no fleet":     base,
		"fleet of one": context.WithValue(base, internal.KeyFleet, one),
	} {
		t.Run(name, func(t *testing.T) {
			ta := e.table(client.PodGVR)
			eventually(t, func() bool { return ta.Refresh(ctx) == nil && ta.RowCount() == 1 }, "row")

			td := ta.Peek()
			assert.Equal(t, []string{"default/web"}, ids(td))
			assert.False(t, td.Header().IsClusterHeader())
			_, ok := td.Header().IndexOf(model1.ClusterColName, true)
			assert.False(t, ok)
			assert.Nil(t, ta.ClusterStatuses())
			td.RowsRange(func(_ int, re model1.RowEvent) bool {
				assert.Empty(t, re.Row.Cluster)
				return true
			})
		})
	}
}

func TestFleetSlowCluster(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	e.cc["east"].Add(widget("w1"))
	e.cc["west"].Add(widget("w2"))
	ta := e.table(widgetGVR)
	ta.SetFanoutTimings(300*time.Millisecond, 10*time.Second)
	ctx := e.ctx()

	t.Run("failed without cache", func(t *testing.T) {
		e.cc["west"].SetLatency(3 * time.Second)
		defer e.cc["west"].SetLatency(0)

		start := time.Now()
		require.NoError(t, ta.Refresh(ctx))
		assert.Less(t, time.Since(start), 2*time.Second)
		assert.Equal(t, []string{client.ClusterFQN("east", "default/w1")}, ids(ta.Peek()))
		assert.Equal(t, model.ClusterOK, status(t, ta, "east").State)
		west := status(t, ta, "west")
		assert.Equal(t, model.ClusterFailed, west.State)
		assert.Error(t, west.Err)
	})

	t.Run("stale with cache", func(t *testing.T) {
		require.NoError(t, ta.Refresh(ctx))
		assert.Equal(t, 2, ta.RowCount())
		assert.Equal(t, model.ClusterOK, status(t, ta, "west").State)

		e.cc["west"].SetLatency(3 * time.Second)
		defer e.cc["west"].SetLatency(0)
		start := time.Now()
		require.NoError(t, ta.Refresh(ctx))
		assert.Less(t, time.Since(start), 2*time.Second)
		assert.Equal(t, 2, ta.RowCount(), "cached rows are kept")
		west := status(t, ta, "west")
		assert.Equal(t, model.ClusterStale, west.State)
		assert.Equal(t, 1, west.Rows)
		assert.Equal(t, model.ClusterOK, status(t, ta, "east").State)
	})
}

func TestFleetUnreachableCluster(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	e.cc["east"].Add(widget("w1"))
	e.cc["west"].Add(widget("w2"))
	ta := e.table(widgetGVR)
	ta.SetFanoutTimings(time.Second, 400*time.Millisecond)
	ctx := e.ctx()

	require.NoError(t, ta.Refresh(ctx))
	require.Equal(t, 2, ta.RowCount())

	e.cc["west"].SetReachable(false)
	require.NoError(t, ta.Refresh(ctx))
	assert.Equal(t, 2, ta.RowCount(), "rows come from the cache")
	assert.Equal(t, model.ClusterStale, status(t, ta, "west").State)

	eventually(t, func() bool {
		return ta.Refresh(ctx) == nil && ta.RowCount() == 1
	}, "cache expires")
	assert.Equal(t, model.ClusterFailed, status(t, ta, "west").State)

	e.cc["west"].SetReachable(true)
	require.NoError(t, ta.Refresh(ctx))
	assert.Equal(t, 2, ta.RowCount(), "recovered")
	assert.Equal(t, model.ClusterOK, status(t, ta, "west").State)

	// Every cluster down and nothing cached: the refresh fails.
	e.cc["east"].SetReachable(false)
	e.cc["west"].SetReachable(false)
	eventually(t, func() bool {
		return ta.Refresh(ctx) != nil
	}, "all clusters failed")
	assert.Equal(t, model.ClusterFailed, status(t, ta, "east").State)
	assert.Equal(t, model.ClusterFailed, status(t, ta, "west").State)
}

func TestFleetAllFailedButCachedIsNotAnError(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	e.cc["east"].Add(widget("w1"))
	e.cc["west"].Add(widget("w2"))
	ta := e.table(widgetGVR)
	ctx := e.ctx()
	require.NoError(t, ta.Refresh(ctx))

	e.cc["east"].SetReachable(false)
	e.cc["west"].SetReachable(false)
	require.NoError(t, ta.Refresh(ctx))
	assert.Equal(t, 2, ta.RowCount())
}

func TestFleetDeniedCluster(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	e.cc["east"].Add(pod("a"))
	e.cc["west"].Add(pod("b"))
	e.cc["west"].Deny("list", "pods")
	ta := e.table(client.PodGVR)
	ctx := e.ctx()

	require.NoError(t, ta.Refresh(ctx))
	eventually(t, func() bool {
		return ta.Refresh(ctx) == nil && ta.RowCount() == 1
	}, "east rows only")
	assert.Equal(t, model.ClusterOK, status(t, ta, "east").State)
	west := status(t, ta, "west")
	assert.Equal(t, model.ClusterDenied, west.State)
	assert.Error(t, west.Err)
}

func TestFleetCRDOnOneCluster(t *testing.T) {
	e := newFanEnv(t, "east")
	// west has no widgets CRD.
	west := fakecluster.New(t, fakecluster.Options{Name: "west"})
	kc := fakecluster.Kubeconfig(t, e.cc["east"], west)
	fl := fleet.New(fakecluster.Config(t, kc, "east"), fleet.Options{})
	t.Cleanup(fl.Close)
	require.NoError(t, fl.Dial(context.Background(), "east", "west"))
	for _, s := range fl.Sessions() {
		s.Factory().Start(client.BlankNamespace)
		require.NoError(t, s.Meta().LoadResources(s.Factory()))
	}
	e.fl = fl
	e.cc["east"].Add(widget("w1"))

	ta := e.table(widgetGVR)
	require.NoError(t, ta.Refresh(e.ctx()))
	assert.Equal(t, []string{client.ClusterFQN("east", "default/w1")}, ids(ta.Peek()))
	assert.Equal(t, model.ClusterOK, status(t, ta, "east").State)
	skipped := status(t, ta, "west")
	assert.Equal(t, model.ClusterSkipped, skipped.State)
	assert.Zero(t, west.RequestCount("/apis/example.com"), "never listed")
}

func TestFleetGenericColumnsDiffer(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	e.cc["east"].SetColumns(widgetRes, "Name", "Size", "Age")
	e.cc["west"].SetColumns(widgetRes, "Name", "Color", "Age")
	e.cc["east"].Add(widget("w1"))
	e.cc["west"].Add(widget("w2"))
	ta := e.table(widgetGVR)
	require.NoError(t, ta.Refresh(e.ctx()))

	td := ta.Peek()
	assert.Equal(t, []string{"NAMESPACE", "NAME", "SIZE", "COLOR", "CLUSTER", "AGE"}, td.ColumnNames(true))
	require.Equal(t, 2, td.RowCount())
	size, _ := td.Header().IndexOf("SIZE", true)
	color, _ := td.Header().IndexOf("COLOR", true)
	re, ok := td.FindRow(client.ClusterFQN("east", "default/w1"))
	require.True(t, ok)
	assert.Len(t, re.Row.Fields, 6)
	assert.Empty(t, re.Row.Fields[color])
	assert.Equal(t, "w1", re.Row.Fields[1])
	re, ok = td.FindRow(client.ClusterFQN("west", "default/w2"))
	require.True(t, ok)
	assert.Empty(t, re.Row.Fields[size])
	assert.Equal(t, "west", re.Row.Fields[4])
}

type statusListener struct {
	mx       sync.Mutex
	statuses [][]model.ClusterStatus
	data     atomic.Int32
}

func (*statusListener) TableNoData(*model1.TableData) {}
func (l *statusListener) TableDataChanged(*model1.TableData) {
	l.data.Add(1)
}
func (*statusListener) TableLoadFailed(error) {}
func (l *statusListener) TableClustersChanged(ss []model.ClusterStatus) {
	l.mx.Lock()
	defer l.mx.Unlock()
	l.statuses = append(l.statuses, ss)
}

func (l *statusListener) count() int {
	l.mx.Lock()
	defer l.mx.Unlock()

	return len(l.statuses)
}

func TestFleetClusterStatusListener(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	e.cc["east"].Add(widget("w1"))
	e.cc["west"].Add(widget("w2"))
	ta := e.table(widgetGVR)
	ctx := e.ctx()

	l := new(statusListener)
	legacy := new(tableListener)
	ta.AddListener(l)
	ta.AddListener(legacy)

	require.NoError(t, ta.Refresh(ctx))
	assert.Equal(t, 1, l.count(), "first statuses")
	require.NoError(t, ta.Refresh(ctx))
	require.NoError(t, ta.Refresh(ctx))
	assert.Equal(t, 1, l.count(), "no change, no event")
	assert.Equal(t, int32(3), l.data.Load())

	e.cc["west"].SetReachable(false)
	require.NoError(t, ta.Refresh(ctx))
	assert.Equal(t, 2, l.count(), "west went stale")
	last := l.statuses[1]
	require.Len(t, last, 2)
	assert.Equal(t, model.ClusterStale, last[1].State)
	assert.Equal(t, 4, legacy.count, "legacy listener still gets table events")
}

func TestFleetCustomViews(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	e.cc["east"].Add(pod("web"))
	e.cc["west"].Add(pod("web"))
	ctx := e.ctx()

	t.Run("omitted", func(t *testing.T) {
		ta := e.table(client.PodGVR)
		ta.SetViewSetting(context.Background(), &config.ViewSetting{Columns: []string{"NAMESPACE", "NAME", "STATUS"}})
		eventually(t, func() bool { return ta.Refresh(ctx) == nil && ta.RowCount() == 2 }, "rows")

		td := ta.Peek()
		h := td.Header()
		cc := h.ClusterColIndex()
		require.Positive(t, cc)
		assert.False(t, h[cc].Wide)
		assert.Equal(t, "NAMESPACE", h[0].Name)
		assert.Equal(t, "NAME", h[1].Name)
		td.RowsRange(func(_ int, re model1.RowEvent) bool {
			assert.Equal(t, re.Row.Cluster, re.Row.Fields[cc])
			assert.Equal(t, "web", re.Row.Fields[1])
			return true
		})
	})

	t.Run("named", func(t *testing.T) {
		ta := e.table(client.PodGVR)
		ta.SetViewSetting(context.Background(), &config.ViewSetting{Columns: []string{"NAMESPACE", "NAME", "CLUSTER", "STATUS"}})
		eventually(t, func() bool { return ta.Refresh(ctx) == nil && ta.RowCount() == 2 }, "rows")

		td := ta.Peek()
		h := td.Header()
		assert.Equal(t, []string{"NAMESPACE", "NAME", "CLUSTER", "STATUS"}, td.ColumnNames(false)[:4])
		assert.Equal(t, model1.ClusterColName, h[2].Name)
		td.RowsRange(func(_ int, re model1.RowEvent) bool {
			assert.Equal(t, re.Row.Cluster, re.Row.Fields[2])
			assert.Equal(t, "web", re.Row.Fields[1])
			return true
		})
	})
}

func TestFleetRoutesQualifiedPaths(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	e.cc["east"].Add(widget("only-east"))
	e.cc["west"].Add(widget("only-west"))
	e.cc["east"].Add(pod("only-east"))
	e.cc["west"].Add(pod("only-west"))
	ta := e.table(client.PodGVR)
	ctx := e.ctx()

	o, err := ta.Get(ctx, client.ClusterFQN("west", "default/only-west"))
	require.NoError(t, err)
	pwm, ok := o.(*render.PodWithMetrics)
	require.True(t, ok)
	assert.Equal(t, "only-west", pwm.Raw.GetName())

	_, err = ta.Get(ctx, client.ClusterFQN("east", "default/only-west"))
	require.Error(t, err)

	_, err = ta.Get(ctx, client.ClusterFQN("nope", "default/only-west"))
	require.Error(t, err)

	// Unqualified paths still use the factory of the context: the current context.
	_, err = ta.Get(ctx, "default/only-east")
	require.NoError(t, err)

	// A qualified path with no fleet can't be resolved.
	_, err = ta.Get(context.WithValue(context.Background(), internal.KeyFactory, e.fl.DefaultSession().Factory()), client.ClusterFQN("west", "default/only-west"))
	require.Error(t, err)

	err = e.table(widgetGVR).Delete(ctx, client.ClusterFQN("west", "default/only-west"), nil, 0)
	require.NoError(t, err)
	eventually(t, func() bool {
		_, found := e.cc["west"].Get(widgetRes, "default", "only-west")
		return !found
	}, "deleted on west")
	_, ok = e.cc["east"].Get(widgetRes, "default", "only-east")
	assert.True(t, ok)
}

func TestFleetMemberRemovedDropsRows(t *testing.T) {
	e := newFanEnv(t, "east", "west", "north")
	for n, c := range e.cc {
		c.Add(widget("w-" + n))
	}
	ta := e.table(widgetGVR)
	ctx := e.ctx()
	require.NoError(t, ta.Refresh(ctx))
	require.Equal(t, 3, ta.RowCount())

	e.fl.Remove("north")
	require.NoError(t, ta.Refresh(ctx))
	assert.Equal(t, 2, ta.RowCount())
	assert.Len(t, ta.ClusterStatuses(), 2)

	// Down to a single cluster, the table goes back to the regular path.
	e.fl.Remove("west")
	require.NoError(t, ta.Refresh(ctx))
	assert.Nil(t, ta.ClusterStatuses())
	assert.False(t, ta.Peek().Header().IsClusterHeader())
}

func TestFleetConcurrentRefreshWithFlappingSessions(t *testing.T) {
	e := newFanEnv(t, "east", "west", "north")
	for n, c := range e.cc {
		c.Add(widget("w-"+n), pod("p-"+n))
	}
	ctx := e.ctx()
	tables := []*model.Table{e.table(widgetGVR), e.table(client.PodGVR), e.table(client.NsGVR)}
	for _, ta := range tables {
		ta.SetFanoutTimings(500*time.Millisecond, 2*time.Second)
	}

	done := make(chan struct{})
	var flap sync.WaitGroup
	flap.Add(1)
	go func() {
		defer flap.Done()
		for i := 0; ; i++ {
			select {
			case <-done:
				return
			default:
			}
			c := e.cc["west"]
			c.SetReachable(i%2 == 0)
			for _, s := range e.fl.Sessions() {
				s.Check()
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()

	var wg sync.WaitGroup
	for _, ta := range tables {
		for range 3 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 15 {
					_ = ta.Refresh(ctx)
					_ = ta.Peek()
					_ = ta.ClusterStatuses()
				}
			}()
		}
	}
	wg.Wait()
	close(done)
	flap.Wait()

	e.cc["west"].SetReachable(true)
	for _, s := range e.fl.Sessions() {
		s.Check()
	}
	eventually(t, func() bool {
		return tables[0].Refresh(ctx) == nil && tables[0].RowCount() == 3
	}, "recovers")
}
