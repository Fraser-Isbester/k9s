// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/k9s/internal/flow/source"
	"github.com/derailed/k9s/internal/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const guard = 10 * time.Second

var flowSvc = flow.ServiceRef{Namespace: "bookinfo", Name: "reviews"}

// fakeClock is a clock that moves when it is told to.
type fakeClock struct {
	mx     sync.Mutex
	now    time.Time
	timers map[*fakeTimer]struct{}
	armed  chan struct{}
}

type fakeTimer struct {
	at time.Time
	c  chan time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{
		now:    time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC),
		timers: map[*fakeTimer]struct{}{},
		armed:  make(chan struct{}, 1024),
	}
}

func (c *fakeClock) Now() time.Time {
	c.mx.Lock()
	defer c.mx.Unlock()

	return c.now
}

func (c *fakeClock) After(d time.Duration) (ch <-chan time.Time, stop func()) {
	c.mx.Lock()
	t := &fakeTimer{at: c.now.Add(d), c: make(chan time.Time, 1)}
	c.timers[t] = struct{}{}
	c.mx.Unlock()
	c.armed <- struct{}{}

	return t.c, func() {
		c.mx.Lock()
		delete(c.timers, t)
		c.mx.Unlock()
	}
}

func (c *fakeClock) pending() int {
	c.mx.Lock()
	defer c.mx.Unlock()

	return len(c.timers)
}

// blockUntil waits until n timers are armed.
func (c *fakeClock) blockUntil(t *testing.T, n int) {
	t.Helper()

	to := time.NewTimer(guard)
	defer to.Stop()
	for c.pending() < n {
		select {
		case <-c.armed:
		case <-to.C:
			require.FailNowf(t, "timers", "%d armed, wanted %d", c.pending(), n)
		}
	}
}

// advance moves the time on and fires the timers that are due.
func (c *fakeClock) advance(d time.Duration) {
	c.mx.Lock()
	defer c.mx.Unlock()

	c.now = c.now.Add(d)
	for t := range c.timers {
		if !t.at.After(c.now) {
			t.c <- c.now
			delete(c.timers, t)
		}
	}
}

// fakeFlowCluster is a cluster as the model reads it.
type fakeFlowCluster struct {
	name string

	mx      sync.Mutex
	ready   error
	pods    []flow.PodInfo
	synced  bool
	gen     uint64
	watches []func()
	cancels atomic.Int64
	subs    atomic.Int64
	mesh    string

	samples atomic.Int64
	sample  func(ctx context.Context, t source.Target) flow.Sample
	targets chan source.Target
}

func newFakeCluster(name string, pods ...string) *fakeFlowCluster {
	c := &fakeFlowCluster{name: name, synced: true, mesh: name + "-mesh", targets: make(chan source.Target, 64)}
	for _, p := range pods {
		c.pods = append(c.pods, flow.PodInfo{Name: p, Ready: true})
	}
	c.sample = func(_ context.Context, t source.Target) flow.Sample { return liveSample(&t, 10) }

	return c
}

func liveSample(t *source.Target, rps float64) flow.Sample {
	return flow.Sample{
		Cluster: t.Cluster, Basis: flow.BasisRequests, State: flow.LaneLive, Source: "prom",
		Inbound: map[string]float64{t.Cluster.MeshID: rps}, Errors: map[string]float64{},
	}
}

func (c *fakeFlowCluster) Ref() flow.ClusterRef { return flow.ClusterRef{Name: c.name} }

func (c *fakeFlowCluster) Ready() error {
	c.mx.Lock()
	defer c.mx.Unlock()

	return c.ready
}

func (c *fakeFlowCluster) Watch(_ flow.ServiceRef, fn func()) (func(), error) {
	c.mx.Lock()
	defer c.mx.Unlock()

	c.watches = append(c.watches, fn)
	c.subs.Add(1)

	return func() { c.cancels.Add(1) }, nil
}

func (c *fakeFlowCluster) Generation() any {
	c.mx.Lock()
	defer c.mx.Unlock()

	return c.gen
}

func (c *fakeFlowCluster) Membership(flow.ServiceRef) ([]flow.PodInfo, bool, error) {
	c.mx.Lock()
	defer c.mx.Unlock()

	return slices.Clone(c.pods), c.synced, nil
}

func (c *fakeFlowCluster) MeshID(context.Context) string { return c.mesh }

func (c *fakeFlowCluster) Target(svc flow.ServiceRef) source.Target {
	return source.Target{Service: svc, HasProm: true}
}

func (c *fakeFlowCluster) Sampler(client.TrafficSpec) model.FlowSampler { return c }

func (c *fakeFlowCluster) Sample(ctx context.Context, t source.Target) flow.Sample {
	c.samples.Add(1)
	select {
	case c.targets <- t:
	default:
	}

	return c.sample(ctx, t)
}

// change makes the pods what they are now and has the watches tell of it.
func (c *fakeFlowCluster) change(pods ...string) {
	c.mx.Lock()
	c.pods = nil
	for _, p := range pods {
		c.pods = append(c.pods, flow.PodInfo{Name: p, Ready: true})
	}
	fns := slices.Clone(c.watches)
	c.mx.Unlock()

	for _, fn := range fns {
		fn()
	}
}

func (c *fakeFlowCluster) setReady(err error) {
	c.mx.Lock()
	c.ready = err
	c.mx.Unlock()
}

func (c *fakeFlowCluster) bumpGeneration() {
	c.mx.Lock()
	c.gen++
	c.mx.Unlock()
}

// flowEnv is a model on fake clusters, with a fake clock.
type flowEnv struct {
	t     *testing.T
	clk   *fakeClock
	mx    sync.Mutex
	cc    []*fakeFlowCluster
	model *model.Flow
	snaps chan flow.Snapshot
	fails chan error
}

func (e *flowEnv) FlowChanged(s flow.Snapshot) { e.snaps <- s }
func (e *flowEnv) FlowFailed(err error)        { e.fails <- err }

func newFlowEnv(t *testing.T, cc ...*fakeFlowCluster) *flowEnv {
	t.Helper()

	e := &flowEnv{t: t, clk: newFakeClock(), cc: cc, snaps: make(chan flow.Snapshot, 64), fails: make(chan error, 8)}
	env := &model.FlowEnv{
		Members: func() []model.FlowCluster {
			e.mx.Lock()
			defer e.mx.Unlock()

			out := make([]model.FlowCluster, len(e.cc))
			for i, c := range e.cc {
				out[i] = c
			}

			return out
		},
		Settings: client.TrafficSpec{Interval: 5 * time.Second, Timeout: 4 * time.Second, History: 10},
		Clock:    e.clk,
	}
	e.model = model.NewFlow(env, flowSvc)
	e.model.AddListener(e)
	t.Cleanup(e.model.Stop)

	return e
}

// next returns the next snapshot, or the one after it that satisfies ok.
func (e *flowEnv) until(ok func(*flow.Snapshot) bool) flow.Snapshot {
	e.t.Helper()

	to := time.NewTimer(guard)
	defer to.Stop()
	for {
		select {
		case s := <-e.snaps:
			if ok(&s) {
				return s
			}
		case <-to.C:
			require.FailNow(e.t, "no snapshot of the wanted kind")
		}
	}
}

// settle lets the debounce of the coordinator pass, and returns the snapshot it
// publishes if it is one that satisfies ok.
func (e *flowEnv) settleUntil(ok func(*flow.Snapshot) bool) flow.Snapshot {
	e.t.Helper()

	to := time.NewTimer(guard)
	defer to.Stop()
	for {
		select {
		case s := <-e.snaps:
			if ok(&s) {
				return s
			}
		case <-to.C:
			require.FailNow(e.t, "no snapshot of the wanted kind")
		default:
			// A debounce timer waits for the clock.
			if e.clk.pending() > e.lanes()+1 {
				e.clk.advance(100 * time.Millisecond)
			} else {
				runtime.Gosched()
			}
		}
	}
}

func (e *flowEnv) lanes() int {
	e.mx.Lock()
	defer e.mx.Unlock()

	return len(e.cc)
}

func (e *flowEnv) setMembers(cc ...*fakeFlowCluster) {
	e.mx.Lock()
	e.cc = cc
	e.mx.Unlock()
}

func lane(s *flow.Snapshot, name string) *flow.Lane {
	for i := range s.Lanes {
		if s.Lanes[i].Cluster.Name == name {
			return &s.Lanes[i]
		}
	}

	return nil
}

func TestFlowPublishesEveryLane(t *testing.T) {
	a, b := newFakeCluster("alpha", "web-1", "web-2"), newFakeCluster("bravo", "web-3")
	e := newFlowEnv(t, a, b)
	e.model.Start(context.Background())

	s := e.settleUntil(func(s *flow.Snapshot) bool {
		la, lb := lane(s, "alpha"), lane(s, "bravo")
		return la != nil && lb != nil && la.State == flow.LaneLive && lb.State == flow.LaneLive
	})

	assert.Equal(t, flowSvc, s.Service)
	require.Len(t, s.Lanes, 2)
	assert.Equal(t, "alpha", s.Lanes[0].Cluster.Name, "lanes come in the order of the members")
	assert.Equal(t, "alpha-mesh", s.Lanes[0].Cluster.MeshID)
	assert.Len(t, s.Lanes[0].Pods, 2)
	assert.Equal(t, flow.Some(10), s.Lanes[0].RPS)
	assert.Equal(t, 2, s.Coverage.WithData)
	tg := <-a.targets
	assert.Equal(t, "alpha-mesh", tg.Cluster.MeshID, "the sample is asked for with the mesh ID of its own cluster")
	assert.Equal(t, "alpha", tg.Cluster.Name)
}

func TestFlowBlockedLaneDoesNotStallTheOthers(t *testing.T) {
	a, b := newFakeCluster("alpha", "web-1"), newFakeCluster("bravo", "web-2")
	release := make(chan struct{})
	entered := make(chan struct{})
	a.sample = func(ctx context.Context, t source.Target) flow.Sample {
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
		}

		return liveSample(&t, 1)
	}
	e := newFlowEnv(t, a, b)
	e.model.Start(context.Background())
	<-entered

	s := e.settleUntil(func(s *flow.Snapshot) bool {
		lb := lane(s, "bravo")
		return lb != nil && lb.State == flow.LaneLive
	})

	la := lane(&s, "alpha")
	assert.Equal(t, flow.LanePending, la.State, "the blocked lane waits for its first sample")
	assert.Len(t, la.Pods, 1, "and still knows its pods")

	close(release)
	e.settleUntil(func(s *flow.Snapshot) bool {
		l := lane(s, "alpha")
		return l != nil && l.State == flow.LaneLive
	})
}

func TestFlowSkipsATickWhileASampleIsInFlight(t *testing.T) {
	a := newFakeCluster("alpha", "web-1")
	release := make(chan struct{})
	entered := make(chan struct{}, 8)
	a.sample = func(ctx context.Context, t source.Target) flow.Sample {
		entered <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
		}

		return liveSample(&t, 1)
	}
	e := newFlowEnv(t, a)
	e.model.Start(context.Background())
	<-entered

	for range 3 {
		// The lane and the coordinator re-arm their ticks once they took theirs.
		e.clk.blockUntil(t, 2)
		e.clk.advance(5 * time.Second)
		e.clk.blockUntil(t, 2)
	}
	assert.EqualValues(t, 1, a.samples.Load(), "no second sample while the first is in flight")

	close(release)
	e.settleUntil(func(s *flow.Snapshot) bool { l := lane(s, "alpha"); return l != nil && l.State == flow.LaneLive })
	e.clk.blockUntil(t, 2)
	e.clk.advance(5 * time.Second)
	<-entered
	assert.EqualValues(t, 2, a.samples.Load(), "the next tick samples again")
}

func TestFlowPodEventAssemblesWithoutQueries(t *testing.T) {
	a := newFakeCluster("alpha", "web-1")
	e := newFlowEnv(t, a)
	e.model.Start(context.Background())
	e.settleUntil(func(s *flow.Snapshot) bool { l := lane(s, "alpha"); return l != nil && l.State == flow.LaneLive })
	before := a.samples.Load()

	a.change("web-1", "web-2")
	s := e.settleUntil(func(s *flow.Snapshot) bool { return len(lane(s, "alpha").Pods) == 2 })

	assert.Equal(t, "web-2", lane(&s, "alpha").Pods[1].Name)
	assert.Equal(t, before, a.samples.Load(), "a pod event asks nothing of Prometheus")
	assert.Equal(t, flow.LaneLive, lane(&s, "alpha").State, "the lane keeps what it read")
}

func TestFlowResubscribesWhenTheInformersAreReplaced(t *testing.T) {
	a := newFakeCluster("alpha", "web-1")
	e := newFlowEnv(t, a)
	e.model.Start(context.Background())
	e.settleUntil(func(s *flow.Snapshot) bool { l := lane(s, "alpha"); return l != nil && l.State == flow.LaneLive })
	require.EqualValues(t, 1, a.subs.Load())

	a.bumpGeneration()
	e.clk.blockUntil(t, 2)
	e.clk.advance(5 * time.Second)
	e.clk.blockUntil(t, 2)

	assert.EqualValues(t, 2, a.subs.Load(), "the lane subscribes again")
	assert.EqualValues(t, 1, a.cancels.Load(), "and drops the old subscription")
}

func TestFlowDownLaneIsNeverQueriedNorZero(t *testing.T) {
	a, b := newFakeCluster("alpha", "web-1"), newFakeCluster("bravo", "web-2")
	b.setReady(errors.New("cluster failed"))
	e := newFlowEnv(t, a, b)
	e.model.Start(context.Background())

	s := e.settleUntil(func(s *flow.Snapshot) bool {
		lb := lane(s, "bravo")
		return lb != nil && lb.State == flow.LaneDown && lane(s, "alpha").State == flow.LaneLive
	})

	lb := lane(&s, "bravo")
	assert.Equal(t, "cluster failed", lb.Reason)
	assert.False(t, lb.RPS.Known())
	assert.Zero(t, b.samples.Load(), "a cluster that is down is not queried")
	assert.Len(t, lb.Pods, 1)
	assert.Equal(t, 1, s.Coverage.WithData)
}

func TestFlowSlowAnswerKeepsTheLastGoodOneAsStale(t *testing.T) {
	a := newFakeCluster("alpha", "web-1")
	var slow atomic.Bool
	a.sample = func(_ context.Context, t source.Target) flow.Sample {
		if slow.Load() {
			return flow.Sample{Cluster: t.Cluster, Basis: flow.BasisRequests, State: flow.LanePending, Reason: "slow"}
		}

		return liveSample(&t, 7)
	}
	e := newFlowEnv(t, a)
	e.model.Start(context.Background())
	e.settleUntil(func(s *flow.Snapshot) bool { l := lane(s, "alpha"); return l != nil && l.State == flow.LaneLive })

	slow.Store(true)
	e.clk.blockUntil(t, 2)
	e.clk.advance(5 * time.Second)
	s := e.settleUntil(func(s *flow.Snapshot) bool { return lane(s, "alpha").State == flow.LaneStale })

	l := lane(&s, "alpha")
	assert.Equal(t, "slow", l.Reason)
	assert.Equal(t, flow.Some(7), l.RPS, "the last good reading stays")
	require.NotEmpty(t, l.History)
	assert.False(t, l.History[len(l.History)-1].Known(), "the missed poll is a gap in the history")
}

func TestFlowFollowsTheMembersOfTheFleet(t *testing.T) {
	a, b := newFakeCluster("alpha", "web-1"), newFakeCluster("bravo", "web-2")
	e := newFlowEnv(t, a)
	e.model.Start(context.Background())
	e.settleUntil(func(s *flow.Snapshot) bool { return len(s.Lanes) == 1 && s.Lanes[0].State == flow.LaneLive })

	e.setMembers(a, b)
	e.clk.blockUntil(t, 2)
	e.clk.advance(5 * time.Second)
	e.settleUntil(func(s *flow.Snapshot) bool { return len(s.Lanes) == 2 })

	e.setMembers(b)
	e.clk.blockUntil(t, 3)
	e.clk.advance(5 * time.Second)
	s := e.settleUntil(func(s *flow.Snapshot) bool { return len(s.Lanes) == 1 })
	assert.Equal(t, "bravo", s.Lanes[0].Cluster.Name)
	assert.EqualValues(t, 1, a.cancels.Load(), "the lane of a cluster that left lets go of its subscriptions")
}

func TestFlowTellsOfNoClusters(t *testing.T) {
	e := newFlowEnv(t)
	e.model.Start(context.Background())

	select {
	case err := <-e.fails:
		require.Error(t, err)
	case <-time.After(guard):
		require.FailNow(t, "no failure")
	}
}

func TestFlowStopLeavesNothingBehind(t *testing.T) {
	base := runtime.NumGoroutine()
	a := newFakeCluster("alpha", "web-1")
	block := make(chan struct{})
	b := newFakeCluster("bravo", "web-2")
	var finished atomic.Bool
	b.sample = func(ctx context.Context, _ source.Target) flow.Sample {
		<-ctx.Done()
		<-block
		finished.Store(true)

		return flow.Sample{}
	}
	e := newFlowEnv(t, a, b)
	e.model.Start(context.Background())
	e.model.Start(context.Background())
	e.settleUntil(func(s *flow.Snapshot) bool { l := lane(s, "alpha"); return l != nil && l.State == flow.LaneLive })
	for b.samples.Load() == 0 {
		runtime.Gosched()
	}

	stopped := make(chan struct{})
	go func() {
		e.model.Stop()
		close(stopped)
	}()
	close(block)
	<-stopped

	assert.True(t, finished.Load(), "Stop waits for the samples in flight")
	assert.EqualValues(t, 1, a.cancels.Load())
	waitGoroutines(t, base)
	e.model.Stop()
}

func TestFlowRestartsAfterStop(t *testing.T) {
	a := newFakeCluster("alpha", "web-1")
	e := newFlowEnv(t, a)
	e.model.Start(context.Background())
	e.settleUntil(func(s *flow.Snapshot) bool { l := lane(s, "alpha"); return l != nil && l.State == flow.LaneLive })
	e.model.Stop()

	e.model.Start(context.Background())
	s := e.settleUntil(func(s *flow.Snapshot) bool { l := lane(s, "alpha"); return l != nil && l.State == flow.LaneLive })

	assert.GreaterOrEqual(t, len(lane(&s, "alpha").History), 2, "the history survives a restart")
}

func TestFlowPokeSamplesNow(t *testing.T) {
	a := newFakeCluster("alpha", "web-1")
	e := newFlowEnv(t, a)
	e.model.Start(context.Background())
	e.settleUntil(func(s *flow.Snapshot) bool { l := lane(s, "alpha"); return l != nil && l.State == flow.LaneLive })
	for len(a.targets) > 0 {
		<-a.targets
	}

	e.model.Poke()

	select {
	case <-a.targets:
	case <-time.After(guard):
		require.FailNow(t, "no sample after a poke")
	}
}
