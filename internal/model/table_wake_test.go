// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"context"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/watch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	kruntime "k8s.io/apimachinery/pkg/runtime"
)

// countingFactory counts the listings of pods of a factory: what a pass lists
// besides, to tell the nodes with GPUs for one, is not a refresh of its own.
type countingFactory struct {
	*watch.Factory
	lists atomic.Int64

	mx sync.Mutex
	at []time.Time
}

// listedAt returns when the pods were listed, from the n-th listing on.
func (f *countingFactory) listedAt(n int64) []time.Time {
	f.mx.Lock()
	defer f.mx.Unlock()

	return slices.Clone(f.at[n:])
}

func (f *countingFactory) List(gvr *client.GVR, ns string, wait bool, sel labels.Selector) ([]kruntime.Object, error) {
	if gvr == client.PodGVR {
		f.mx.Lock()
		f.at = append(f.at, time.Now())
		f.mx.Unlock()
		f.lists.Add(1)
	}

	return f.Factory.List(gvr, ns, wait, sel)
}

// deltaListener counts what a table tells and keeps the last change.
type deltaListener struct {
	snapListener
	published, deltas atomic.Int64
	mx                sync.Mutex
	changes           []model.TableChange
}

func newDeltaListener() *deltaListener {
	return &deltaListener{snapListener: *newSnapListener()}
}

func (l *deltaListener) TableDataChanged(d *model1.TableData) {
	l.published.Add(1)
	l.publish(d)
}

func (l *deltaListener) TableDataDelta(d *model1.TableData, c model.TableChange) {
	l.deltas.Add(1)
	l.mx.Lock()
	l.changes = append(l.changes, c)
	l.mx.Unlock()
	l.published.Add(1)
	l.publish(d)
}

func (l *deltaListener) seen() []model.TableChange {
	l.mx.Lock()
	defer l.mx.Unlock()

	return slices.Clone(l.changes)
}

// waitGoroutines waits for the goroutines to be back to what they were, give or
// take the few that connections come and go with.
func waitGoroutines(t *testing.T, base int) {
	t.Helper()

	var cur int
	if !assert.Eventually(t, func() bool {
		cur = runtime.NumGoroutine()
		return cur <= base+3
	}, 10*time.Second, 20*time.Millisecond) {
		buf := make([]byte, 1<<20)
		t.Fatalf("goroutines: %d, started with %d\n%s", cur, base, buf[:runtime.Stack(buf, true)])
	}
}

// wakeEnv is a table of pods on a fake cluster, watched.
type wakeEnv struct {
	*benchEnv
	pods   []*unstructured.Unstructured
	factor *countingFactory
	ta     *model.Table
	l      *deltaListener
	cx     context.Context
	cancel context.CancelFunc
}

func podID(p *unstructured.Unstructured) string {
	return p.GetNamespace() + "/" + p.GetName()
}

// newWakeEnv watches n pods, refreshed every rate.
func newWakeEnv(t *testing.T, n int, rate time.Duration) *wakeEnv {
	t.Helper()

	e := &wakeEnv{benchEnv: newBenchEnv(t, "solo")}
	e.pods = fakecluster.GenPods(n, 3, 1)
	e.cc[0].Add(e.pods...)
	e.factor = &countingFactory{Factory: e.fl.DefaultSession().Factory()}
	e.ta = model.NewTable(client.PodGVR)
	e.ta.SetNamespace(client.NamespaceAll)
	e.ta.SetRefreshRate(rate)
	e.l = newDeltaListener()
	e.ta.AddListener(e.l)
	ctx, cancel := context.WithCancel(context.WithValue(e.ctx(), internal.KeyFactory, e.factor))
	e.cx, e.cancel = ctx, cancel
	t.Cleanup(cancel)
	waitRows(ctx, t, e.ta, n)
	require.NoError(t, e.ta.Watch(ctx))
	// Subscribing to informers that hold the pods makes the table refresh once.
	if rate >= time.Minute {
		e.settle(t)
	} else {
		time.Sleep(300 * time.Millisecond)
	}

	return e
}

// settle waits until the table is quiet.
func (e *wakeEnv) settle(t *testing.T) {
	t.Helper()

	var last int64 = -1
	require.Eventually(t, func() bool {
		cur := e.factor.lists.Load()
		quiet := cur == last
		last = cur

		return quiet
	}, 10*time.Second, 300*time.Millisecond, "table never settled")
}

// mutate changes the i-th pod, and returns its id.
func (e *wakeEnv) mutate(t *testing.T, i, step int) string {
	t.Helper()

	p := e.pods[i]
	upd, ok := e.cc[0].Get(podRes, p.GetNamespace(), p.GetName())
	require.True(t, ok)
	fakecluster.MutatePod(upd, step)
	e.cc[0].Update(upd)

	return podID(p)
}

func (e *wakeEnv) restarts(id string) int {
	s, _ := e.l.restarts(id)
	n, _ := strconv.Atoi(s)

	return n
}

func TestTableEventWakesWithinWindow(t *testing.T) {
	e := newWakeEnv(t, 200, time.Hour)

	id := e.mutate(t, 3, 1)
	was := e.restarts(id)
	start := time.Now()
	require.Eventually(t, func() bool { return e.restarts(id) == was+1 }, 10*time.Second, time.Millisecond)
	bound := 500 * time.Millisecond
	if raceEnabled {
		bound *= 4
	}
	assert.Less(t, time.Since(start), bound)
}

func TestTableNoPublishWhenIdle(t *testing.T) {
	e := newWakeEnv(t, 100, 100*time.Millisecond)

	// Highlights are given up a refresh rate after a change.
	time.Sleep(500 * time.Millisecond)
	before := e.l.published.Load()
	lists := e.factor.lists.Load()
	time.Sleep(time.Second)
	assert.Equal(t, before, e.l.published.Load(), "an idle table published")
	assert.Greater(t, e.factor.lists.Load(), lists, "the timer did not run")
}

func TestTableTellsWhatChanged(t *testing.T) {
	e := newWakeEnv(t, 200, time.Hour)

	first := e.l.seen()
	require.NotEmpty(t, first)
	assert.True(t, first[0].Reset, "the first publication is a reset")

	id := e.mutate(t, 5, 1)
	require.Eventually(t, func() bool {
		for _, c := range e.l.seen()[len(first):] {
			if !c.Reset && slices.Contains(c.Changed, id) && len(c.Changed) == 1 && len(c.Deleted) == 0 {
				return true
			}
		}
		return false
	}, 10*time.Second, 5*time.Millisecond, "no change for %s in %v", id, e.l.seen()[len(first):])

	gone := e.pods[6]
	e.cc[0].Delete(podRes, gone.GetNamespace(), gone.GetName())
	require.Eventually(t, func() bool {
		for _, c := range e.l.seen()[len(first):] {
			if slices.Contains(c.Deleted, podID(gone)) {
				return true
			}
		}
		return false
	}, 10*time.Second, 5*time.Millisecond)
}

func TestTableHighlightHoldsOneInterval(t *testing.T) {
	const rate = 600 * time.Millisecond
	e := newWakeEnv(t, 100, rate)

	// Let the first highlights go.
	time.Sleep(rate + 300*time.Millisecond)
	id := e.mutate(t, 1, 1)
	kind := func() model1.ResEvent {
		re, _ := e.l.last.Load().FindRow(id)
		return re.Kind
	}
	require.Eventually(t, func() bool { return kind() == model1.EventUpdate }, 5*time.Second, time.Millisecond)

	// Other changes refresh the table, the row stays highlighted.
	e.mutate(t, 2, 2)
	time.Sleep(150 * time.Millisecond)
	assert.Equal(t, model1.EventUpdate, kind())

	require.Eventually(t, func() bool { return kind() == model1.EventUnchanged }, 5*time.Second, 10*time.Millisecond, "highlight never decayed")
}

func TestTableResubscribeOnNamespaceChange(t *testing.T) {
	e := newWakeEnv(t, 90, time.Hour)
	fac := e.fl.DefaultSession().Factory()
	require.Equal(t, 1, e.ta.Subscriptions())
	require.Equal(t, 1, fac.Subscriptions())

	e.ta.SetNamespace("ns-01")
	e.ta.Kick()
	require.Eventually(t, func() bool { return e.ta.RowCount() == 30 }, 10*time.Second, 5*time.Millisecond, "namespace never listed")
	e.settle(t)
	assert.Equal(t, 1, e.ta.Subscriptions())
	assert.Equal(t, 1, fac.Subscriptions(), "the subscription of the old namespace was kept")

	p := pod("latecomer")
	p.SetNamespace("ns-01")
	e.cc[0].Add(p)
	require.Eventually(t, func() bool {
		_, ok := e.l.last.Load().FindRow("ns-01/latecomer")
		return ok
	}, 10*time.Second, 5*time.Millisecond, "the new namespace does not wake the table")
}

func TestTableKickCoalesces(t *testing.T) {
	e := newWakeEnv(t, 100, time.Hour)

	lists := e.factor.lists.Load()
	for range 1000 {
		e.ta.Kick()
	}
	time.Sleep(time.Second)
	assert.LessOrEqual(t, e.factor.lists.Load()-lists, int64(3))
	assert.Positive(t, e.factor.lists.Load()-lists)
}

// A burst of thousands of changes is refreshed a few times, not once per event,
// and the table ends up as the cluster is.
func TestTableEventBurst(t *testing.T) {
	e := newWakeEnv(t, 300, time.Hour)

	n := 5000
	if raceEnabled {
		n = 1500
	}
	lists := e.factor.lists.Load()
	start := time.Now()
	for i := range n {
		e.mutate(t, i%len(e.pods), i)
	}
	took := time.Since(start)
	e.settle(t)

	// The events reach the table long after they were sent when the machine is
	// busy, so what the burst took says nothing of how many refreshes they
	// make. What holds is that a refresh starts at least the minimum interval
	// after the previous one ended, whatever the rate of events.
	got := e.factor.lists.Load() - lists
	at := e.factor.listedAt(lists)
	require.NotEmpty(t, at)
	t.Logf("%d events over %s: %d listings over %s", n, took, got, at[len(at)-1].Sub(at[0]))
	for i := 1; i < len(at); i++ {
		assert.GreaterOrEqual(t, at[i].Sub(at[i-1]), 50*time.Millisecond, "listings %d and %d", i-1, i)
	}
	assert.LessOrEqual(t, got, int64(at[len(at)-1].Sub(at[0])/(50*time.Millisecond))+1)
	assert.Less(t, got, int64(n/20))

	fresh := model.NewTable(client.PodGVR)
	fresh.SetNamespace(client.NamespaceAll)
	require.NoError(t, fresh.Refresh(e.cx))
	want, have := fresh.Peek(), e.ta.Peek()
	require.Equal(t, want.RowCount(), have.RowCount())
	want.RowsRange(func(_ int, re model1.RowEvent) bool {
		got, ok := have.FindRow(re.Row.ID)
		if assert.True(t, ok, re.Row.ID) {
			assert.Equal(t, re.Row.Fields, got.Row.Fields, re.Row.ID)
		}
		return true
	})
}

// A table that is closed leaves nothing behind.
func TestTableStopReleasesWatchers(t *testing.T) {
	e := newWakeEnv(t, 50, 50*time.Millisecond)
	fac := e.fl.DefaultSession().Factory()
	require.Equal(t, 1, fac.Subscriptions())

	var cf *countingFactory
	open := func() (ta *model.Table, cancel context.CancelFunc) {
		ta = model.NewTable(client.PodGVR)
		ta.SetNamespace("ns-01")
		ta.SetRefreshRate(50 * time.Millisecond)
		cf = &countingFactory{Factory: fac}
		ctx, cancel := context.WithCancel(context.WithValue(e.cx, internal.KeyFactory, cf))
		require.NoError(t, ta.Watch(ctx))
		require.Eventually(t, func() bool { return ta.Subscriptions() == 1 }, 5*time.Second, 5*time.Millisecond)
		require.Equal(t, 2, fac.Subscriptions())

		return ta, cancel
	}
	// The informer of the namespace stays, once it is there.
	_, cancel := open()
	cancel()
	require.Eventually(t, func() bool { return fac.Subscriptions() == 1 }, 5*time.Second, 5*time.Millisecond)
	time.Sleep(200 * time.Millisecond)
	base := runtime.NumGoroutine()

	ta, cancel := open()
	cancel()
	require.Eventually(t, func() bool { return fac.Subscriptions() == 1 && ta.Subscriptions() == 0 }, 5*time.Second, 5*time.Millisecond, "subscriptions left")
	waitGoroutines(t, base)

	// Nothing is refreshed any more.
	time.Sleep(100 * time.Millisecond)
	lists := cf.lists.Load()
	e.mutate(t, 4, 1)
	time.Sleep(300 * time.Millisecond)
	assert.Equal(t, lists, cf.lists.Load())
}

// The timer keeps the table up to date whatever the events do.
func TestTableTimerIsKept(t *testing.T) {
	e := newWakeEnv(t, 50, 100*time.Millisecond)

	lists := e.factor.lists.Load()
	time.Sleep(time.Second)
	got := e.factor.lists.Load() - lists
	assert.GreaterOrEqual(t, got, int64(5))
	assert.LessOrEqual(t, got, int64(12))
}

// Resources that can't be watched are listed on the timer only.
func TestTableWithoutInformersPolls(t *testing.T) {
	e := newBenchEnv(t, "solo")
	e.cc[0].Add(fakecluster.GenWidgets(20)...)
	e.cc[0].Deny("watch", "widgets")

	ta := model.NewTable(widgetGVR)
	ta.SetNamespace(client.NamespaceAll)
	ta.SetRefreshRate(200 * time.Millisecond)
	ctx, cancel := context.WithCancel(e.ctx())
	defer cancel()
	waitRows(ctx, t, ta, 20)
	require.NoError(t, ta.Watch(ctx))
	time.Sleep(100 * time.Millisecond)
	assert.Zero(t, e.fl.DefaultSession().Factory().Subscriptions())

	const prefix = "/apis/example.com/v1/widgets"
	reqs := e.cc[0].RequestCount(prefix)
	time.Sleep(time.Second)
	got := e.cc[0].RequestCount(prefix) - reqs
	assert.GreaterOrEqual(t, got, 3)
	assert.LessOrEqual(t, got, 7)
}

// Every cluster of a fleet wakes the table, and the clusters that go leave no
// subscription or goroutine behind.
func TestTableFleetSubscriptions(t *testing.T) {
	e := newFanEnv(t, "east", "west", "north")
	for n, c := range e.cc {
		c.Add(pod("web-" + n))
	}
	ta := e.table(client.PodGVR)
	ta.SetRefreshRate(time.Hour)
	l := newDeltaListener()
	ta.AddListener(l)
	ctx, cancel := context.WithCancel(e.ctx())
	defer cancel()
	eventually(t, func() bool { return ta.Refresh(ctx) == nil && ta.RowCount() == 3 }, "3 rows")
	base := runtime.NumGoroutine()
	require.NoError(t, ta.Watch(ctx))

	factories := make(map[string]*watch.Factory)
	for _, s := range e.fl.Sessions() {
		factories[string(s.Name())] = s.Factory()
	}
	eventually(t, func() bool { return ta.Subscriptions() == 3 }, "3 subscriptions")
	for n, f := range factories {
		assert.Equal(t, 1, f.Subscriptions(), n)
	}

	// A change in a single cluster shows long before the timer.
	w := pod("web-north")
	require.NoError(t, unstructured.SetNestedField(w.Object, "Pending", "status", "phase"))
	e.cc["north"].Update(w)
	eventually(t, func() bool {
		re, ok := l.last.Load().FindRow(client.ClusterFQN("north", "default/web-north"))
		return ok && slices.Contains(re.Row.Fields, "Pending")
	}, "north change shown")

	e.fl.Remove("west")
	ta.Kick()
	eventually(t, func() bool { return ta.Subscriptions() == 2 }, "subscription of the removed cluster dropped")
	assert.Zero(t, factories["west"].Subscriptions())
	assert.Equal(t, 1, factories["east"].Subscriptions())

	cancel()
	eventually(t, func() bool { return ta.Subscriptions() == 0 }, "subscriptions dropped")
	assert.Zero(t, factories["east"].Subscriptions())
	assert.Zero(t, factories["north"].Subscriptions())
	waitGoroutines(t, base)
}

func TestTableSnapshot(t *testing.T) {
	e := newWakeEnv(t, 50, time.Hour)

	s := e.ta.Snapshot()
	assert.Same(t, s, e.ta.Snapshot(), "unchanged tables share their snapshot")
	assert.Equal(t, 50, s.RowCount())

	id := e.mutate(t, 2, 1)
	was := e.restarts(id)
	require.Eventually(t, func() bool { return e.restarts(id) == was+1 }, 10*time.Second, time.Millisecond)
	next := e.ta.Snapshot()
	assert.NotSame(t, s, next)
	re, ok := next.FindRow(id)
	require.True(t, ok)
	assert.Equal(t, strconv.Itoa(was+1), re.Row.Fields[restartsCol])
	old, _ := s.FindRow(id)
	assert.Equal(t, strconv.Itoa(was), old.Row.Fields[restartsCol], "a snapshot does not change")
}

// Changes, refreshes, view setting and namespace changes, and readers, all at
// once.
func TestTableConcurrentAccess(t *testing.T) {
	e := newWakeEnv(t, 100, 20*time.Millisecond)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	run := func(f func(i int)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
					f(i)
				}
			}
		}()
	}
	run(func(i int) {
		upd, ok := e.cc[0].Get(podRes, e.pods[i%100].GetNamespace(), e.pods[i%100].GetName())
		if ok {
			fakecluster.MutatePod(upd, i)
			e.cc[0].Update(upd)
		}
		time.Sleep(time.Millisecond)
	})
	run(func(int) { _ = e.ta.Refresh(e.cx); time.Sleep(5 * time.Millisecond) })
	run(func(int) {
		e.ta.SetViewSetting(e.cx, nil)
		time.Sleep(7 * time.Millisecond)
	})
	run(func(i int) {
		e.ta.SetNamespace([]string{client.NamespaceAll, "ns-01"}[i%2])
		time.Sleep(11 * time.Millisecond)
	})
	run(func(int) { _ = e.ta.Peek().RowCount(); _ = e.ta.Snapshot().RowCount(); _ = e.ta.Header() })

	time.Sleep(2 * time.Second)
	close(stop)
	wg.Wait()
	e.cancel()

	// A refresh is dropped while another one runs: try until it is not.
	e.ta.SetNamespace(client.NamespaceAll)
	require.Eventually(t, func() bool {
		return e.ta.Refresh(e.ctx()) == nil && e.ta.RowCount() == 100
	}, 5*time.Second, 10*time.Millisecond)
}
