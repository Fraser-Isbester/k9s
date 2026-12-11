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
	d  time.Duration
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
	t := &fakeTimer{at: c.now.Add(d), d: d, c: make(chan time.Time, 1)}
	c.timers[t] = struct{}{}
	c.mx.Unlock()
	c.armed <- struct{}{}

	return t.c, func() {
		c.mx.Lock()
		delete(c.timers, t)
		c.mx.Unlock()
	}
}

// debounce is how long the model waits for a burst of changes to settle.
const debounce = 100 * time.Millisecond

// debouncing tells whether the model waits for a burst of changes to settle.
func (c *fakeClock) debouncing() bool {
	c.mx.Lock()
	defer c.mx.Unlock()

	for t := range c.timers {
		if t.d == debounce {
			return true
		}
	}

	return false
}

// blockUntil waits until n ticks are armed. The timers of the debounce are not
// ticks: they are let pass meanwhile, as the coordinator does not arm its tick
// again before it is done with one.
func (c *fakeClock) blockUntil(t *testing.T, n int) {
	t.Helper()

	to := time.NewTimer(guard)
	defer to.Stop()
	for c.ticks() < n {
		if c.debouncing() {
			c.advance(debounce)
			continue
		}
		select {
		case <-c.armed:
		case <-time.After(10 * time.Millisecond):
		case <-to.C:
			require.FailNowf(t, "timers", "%d ticks armed, wanted %d", c.ticks(), n)
		}
	}
}

func (c *fakeClock) ticks() int {
	c.mx.Lock()
	defer c.mx.Unlock()

	var n int
	for t := range c.timers {
		if t.d != debounce {
			n++
		}
	}

	return n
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
	binding int
	watches []func()
	cancels atomic.Int64
	subs    atomic.Int64
	mesh    string
	// meshBlock has the identity of the cluster wait for its context, and
	// meshCalls counts the times it is asked for.
	meshBlock bool
	meshCalls atomic.Int64
	// meshWait, if set, is what the identity of the cluster waits for.
	meshWait chan struct{}
	matchers string
	// memErr and watchErr make the cluster fail to tell its pods, and to
	// follow them; staleAfter is what its source serves a good answer for.
	memErr, watchErr error
	staleAfter       time.Duration
	// onReady runs, unlocked, as the cluster is asked if it is ready.
	onReady func()

	samples  atomic.Int64
	samplers atomic.Int64
	refs     atomic.Int64
	sample   func(ctx context.Context, t source.Target) flow.Sample
	targets  chan source.Target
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

func (c *fakeFlowCluster) Ref() flow.ClusterRef {
	c.refs.Add(1)

	return flow.ClusterRef{Name: c.name}
}

func (c *fakeFlowCluster) Ready() error {
	c.mx.Lock()
	hook, err := c.onReady, c.ready
	c.mx.Unlock()
	if hook != nil {
		hook()
	}

	return err
}

func (c *fakeFlowCluster) Watch(_ flow.ServiceRef, fn func()) (func(), error) {
	c.mx.Lock()
	defer c.mx.Unlock()

	if c.watchErr != nil {
		return nil, c.watchErr
	}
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

	return slices.Clone(c.pods), c.synced, c.memErr
}

func (c *fakeFlowCluster) MeshID(ctx context.Context) string {
	c.meshCalls.Add(1)
	c.mx.Lock()
	block, mesh := c.meshBlock, c.mesh
	c.mx.Unlock()
	if c.meshWait != nil {
		select {
		case <-c.meshWait:
		case <-ctx.Done():
			return ""
		}
	}
	if block {
		<-ctx.Done()

		return ""
	}

	return mesh
}

func (c *fakeFlowCluster) Target(svc flow.ServiceRef) source.Target {
	c.mx.Lock()
	defer c.mx.Unlock()

	return source.Target{Service: svc, HasProm: true, StaleAfter: c.staleAfter, Matchers: c.matchers}
}

func (c *fakeFlowCluster) MetricsBinding() any {
	c.mx.Lock()
	defer c.mx.Unlock()

	return c.binding
}

func (c *fakeFlowCluster) Sampler(client.TrafficSpec) model.FlowSampler {
	c.samplers.Add(1)

	return c
}

func (c *fakeFlowCluster) Sample(ctx context.Context, t source.Target) flow.Sample { //nolint:gocritic // a value is what the interface passes, and nothing changes it.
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

func (c *fakeFlowCluster) rebind() {
	c.mx.Lock()
	c.binding++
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

func (e *flowEnv) FlowChanged(s flow.Snapshot) { e.snaps <- s } //nolint:gocritic // the listener is told by value.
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
	t.Cleanup(func() {
		e.model.Stop()
		e.model.Wait()
	})

	return e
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
			// A debounce timer waits for the clock. It is told by its duration:
			// a tick that fired and was not taken yet leaves the count short.
			if e.clk.debouncing() {
				e.clk.advance(debounce)
			} else {
				runtime.Gosched()
			}
		}
	}
}

// tick waits until n ticks are armed, and fires them.
func (e *flowEnv) tick(n int) {
	e.t.Helper()

	e.clk.blockUntil(e.t, n)
	e.clk.advance(5 * time.Second)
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
		return la != nil && lb != nil && la.State == flow.LaneLive && lb.State == flow.LaneLive && la.Cluster.MeshID != ""
	})

	assert.Equal(t, flowSvc, s.Service)
	require.Len(t, s.Lanes, 2)
	assert.Equal(t, "alpha", s.Lanes[0].Cluster.Name, "lanes come in the order of the members")
	assert.Equal(t, "alpha-mesh", s.Lanes[0].Cluster.MeshID)
	assert.Len(t, s.Lanes[0].Pods, 2)
	assert.Equal(t, flow.Some(10), s.Lanes[0].RPS)
	assert.Equal(t, 2, s.Coverage.Live)
	tg := e.tickUntil(a, 3, func(t *source.Target) bool { return t.Cluster.MeshID != "" })
	assert.Equal(t, "alpha-mesh", tg.Cluster.MeshID, "the sample is asked for with the mesh ID of its own cluster")
	assert.Equal(t, "alpha", tg.Cluster.Name)
}

// nextTarget returns the first target a cluster is sampled with that satisfies ok.
func nextTarget(t *testing.T, c *fakeFlowCluster, ok func(*source.Target) bool) source.Target {
	t.Helper()

	tg, found := targetWithin(c, guard, ok)
	require.True(t, found, "no sample with the wanted target")

	return tg
}

// tickUntil fires the n ticks of the model until a cluster is sampled with a
// target that satisfies ok.
func (e *flowEnv) tickUntil(c *fakeFlowCluster, n int, ok func(*source.Target) bool) source.Target {
	e.t.Helper()

	for range 10 {
		if tg, found := targetWithin(c, 200*time.Millisecond, ok); found {
			return tg
		}
		e.tick(n)
	}
	require.FailNow(e.t, "no sample with the wanted target")

	return source.Target{}
}

// tickUntilClosed ticks until c is closed.
func (e *flowEnv) tickUntilClosed(c <-chan struct{}, n int) {
	e.t.Helper()

	for range 50 {
		select {
		case <-c:
			return
		case <-time.After(200 * time.Millisecond):
			e.tick(n)
		}
	}
	require.FailNow(e.t, "never asked")
}

// targetWithin returns the first target a cluster is sampled with within d that
// satisfies ok.
func targetWithin(c *fakeFlowCluster, d time.Duration, ok func(*source.Target) bool) (source.Target, bool) {
	to := time.NewTimer(d)
	defer to.Stop()
	for {
		select {
		case tg := <-c.targets:
			if ok(&tg) {
				return tg, true
			}
		case <-to.C:
			return source.Target{}, false
		}
	}
}

func TestFlowBlockedLaneDoesNotStallTheOthers(t *testing.T) {
	a, b := newFakeCluster("alpha", "web-1"), newFakeCluster("bravo", "web-2")
	release := make(chan struct{})
	entered := make(chan struct{})
	// The lane may be sampled again, as the IDs of the mesh are found.
	var once sync.Once
	a.sample = func(ctx context.Context, t source.Target) flow.Sample {
		once.Do(func() { close(entered) })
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
	// The sample that goes with the mesh ID, once it is found, is not the
	// pod event's.
	nextTarget(t, a, func(t *source.Target) bool { return t.Cluster.MeshID != "" })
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

// A sampler reads the metrics source the cluster was bound to when it was
// made: once the binding changes, the lane makes another.
func TestFlowRebuildsTheSamplerWhenTheMetricsBindingChanges(t *testing.T) {
	a := newFakeCluster("alpha", "web-1")
	e := newFlowEnv(t, a)
	e.model.Start(context.Background())
	e.settleUntil(func(s *flow.Snapshot) bool { l := lane(s, "alpha"); return l != nil && l.State == flow.LaneLive })
	e.tickUntil(a, 2, func(*source.Target) bool { return a.samples.Load() > 2 })
	require.EqualValues(t, 1, a.samplers.Load(), "the sampler is kept while the binding holds")

	a.rebind()
	e.tickUntil(a, 2, func(*source.Target) bool { return a.samplers.Load() > 1 })

	assert.EqualValues(t, 2, a.samplers.Load(), "the lane reads through a sampler of the new binding")
	assert.EqualValues(t, 1, a.subs.Load(), "the pods are still followed through the same subscription")
}

// What the old binding's source said is not what the new one says: while the
// new source has yet to answer, the lane shows nothing of the old.
func TestFlowNewMetricsBindingDropsTheOldReadings(t *testing.T) {
	a := newFakeCluster("alpha", "web-1")
	var pending atomic.Bool
	a.sample = func(_ context.Context, t source.Target) flow.Sample {
		if pending.Load() {
			return flow.Sample{Cluster: t.Cluster, Basis: flow.BasisRequests, State: flow.LanePending, Reason: "warming up"}
		}

		return liveSample(&t, 7)
	}
	e := newFlowEnv(t, a)
	e.model.Start(context.Background())
	e.settleUntil(func(s *flow.Snapshot) bool { l := lane(s, "alpha"); return l != nil && l.State == flow.LaneLive })

	pending.Store(true)
	a.rebind()
	e.clk.blockUntil(t, 2)
	e.clk.advance(5 * time.Second)
	s := e.settleUntil(func(s *flow.Snapshot) bool { return lane(s, "alpha").State != flow.LaneLive })

	l := lane(&s, "alpha")
	assert.Equal(t, flow.LanePending, l.State, "the new source has not answered yet")
	assert.False(t, l.RPS.Known(), "the old source's reading is not shown")
}

// A sample asked of the old binding's source and answered after the binding
// changed is not kept: the lane asks the new source instead.
func TestFlowAnswerOfAnUnboundSourceIsDropped(t *testing.T) {
	a := newFakeCluster("alpha", "web-1")
	const (
		live = iota
		blocked
		pending
	)
	var mode atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	a.sample = func(_ context.Context, t source.Target) flow.Sample {
		switch mode.Load() {
		case blocked:
			mode.Store(pending)
			close(entered)
			<-release
			return liveSample(&t, 9)
		case pending:
			return flow.Sample{Cluster: t.Cluster, Basis: flow.BasisRequests, State: flow.LanePending, Reason: "warming up"}
		default:
			return liveSample(&t, 7)
		}
	}
	e := newFlowEnv(t, a)
	e.model.Start(context.Background())
	e.settleUntil(func(s *flow.Snapshot) bool { l := lane(s, "alpha"); return l != nil && l.State == flow.LaneLive })

	mode.Store(blocked)
	// Released on any way out: a sample left blocked would hold the model's
	// shutdown, and the test with it.
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	// Ticked until the lane asks: the lane may not have armed its timer yet
	// when the first tick goes by, and would then never be asked.
	e.tickUntilClosed(entered, 2)
	a.rebind()
	unblock()
	e.tickUntil(a, 2, func(*source.Target) bool { return a.samplers.Load() > 1 })
	s := e.settleUntil(func(s *flow.Snapshot) bool { return lane(s, "alpha").State == flow.LanePending })

	l := lane(&s, "alpha")
	assert.False(t, l.RPS.Known(), "nothing of the old source is shown")
	assert.NotContains(t, l.History, flow.Some(9), "the old source's late answer is not in the history")
	assert.EqualValues(t, 2, a.samplers.Load(), "the new source was asked")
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
	assert.Equal(t, 1, s.Coverage.Live)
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
	assert.Eventually(t, func() bool { return a.cancels.Load() == 1 }, guard, time.Millisecond,
		"the lane of a cluster that left lets go of its subscriptions")
}

// A lane that sits in a call to its cluster does not hold the others back when
// its cluster leaves the fleet: it ends in its own time.
func TestFlowALaneThatLeftDoesNotHoldTheOthers(t *testing.T) {
	a, b := newFakeCluster("alpha", "web-1"), newFakeCluster("bravo", "web-2")
	e := newFlowEnv(t, a, b)
	e.model.Start(context.Background())
	e.settleUntil(func(s *flow.Snapshot) bool { return len(s.Lanes) == 2 })

	// Alpha's next check of its cluster hangs, as an access review may.
	release, entered := make(chan struct{}), make(chan struct{})
	var once sync.Once
	a.mx.Lock()
	a.onReady = func() {
		once.Do(func() { close(entered) })
		<-release
	}
	a.mx.Unlock()
	defer close(release)
	e.tick(3)
	<-entered

	e.setMembers(b)
	e.tick(2)
	s := e.settleUntil(func(s *flow.Snapshot) bool { return len(s.Lanes) == 1 })
	assert.Equal(t, "bravo", s.Lanes[0].Cluster.Name)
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

	// Stop is called on the thread of the screen: it must not wait for a sample
	// that is stuck, which here is held until after it returned.
	e.model.Stop()
	assert.False(t, finished.Load(), "Stop does not wait for the samples in flight")

	close(block)
	e.model.Wait()
	assert.True(t, finished.Load())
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
	s := e.settleUntil(func(s *flow.Snapshot) bool {
		l := lane(s, "alpha")
		return l != nil && l.State == flow.LaneLive && len(l.History) >= 3
	})

	h := lane(&s, "alpha").History
	assert.True(t, h[0].Known(), "the history survives a restart")
	// However many samples a run took, a gap parts what was seen before from
	// what is seen after.
	gap := slices.Index(h, flow.Measure{})
	require.Positive(t, gap, "a gap tells of the time in between: %v", h)
	require.Less(t, gap, len(h)-1, "%v", h)
	assert.True(t, h[gap-1].Known(), "%v", h)
	assert.True(t, h[gap+1].Known(), "%v", h)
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

// A restart may begin while the run that was stopped is still ending: the new
// run waits for it, off the thread that asked.
func TestFlowStartAfterStopDoesNotWaitOnTheCaller(t *testing.T) {
	a := newFakeCluster("alpha", "web-1")
	block, entered := make(chan struct{}), make(chan struct{}, 4)
	a.sample = func(_ context.Context, t source.Target) flow.Sample {
		entered <- struct{}{}
		<-block

		return liveSample(&t, 3)
	}
	e := newFlowEnv(t, a)
	e.model.Start(context.Background())
	<-entered

	e.model.Stop()
	e.model.Start(context.Background()) // returns although the old sample is stuck

	assert.EqualValues(t, 1, a.samples.Load(), "nothing runs until the old run is gone")
	close(block)
	e.settleUntil(func(s *flow.Snapshot) bool { l := lane(s, "alpha"); return l != nil && l.State == flow.LaneLive })
}

// Snapshots are numbered, in the order they are made.
func TestFlowSnapshotsAreNumbered(t *testing.T) {
	a := newFakeCluster("alpha", "web-1")
	e := newFlowEnv(t, a)
	e.model.Start(context.Background())
	first := e.settleUntil(func(s *flow.Snapshot) bool { l := lane(s, "alpha"); return l != nil && l.State == flow.LaneLive })

	a.change("web-1", "web-2")
	second := e.settleUntil(func(s *flow.Snapshot) bool { return len(lane(s, "alpha").Pods) == 2 })

	assert.Positive(t, first.Seq)
	assert.Greater(t, second.Seq, first.Seq)
}

// A mesh ID that another member reports too does not say which cluster a
// series is from: the target says so, and a member whose ID can't be told
// leaves it unverified.
func TestFlowTellsWhetherTheMeshIDIsUnique(t *testing.T) {
	uu := map[string]struct {
		a, b, c string
		want    bool
	}{
		"distinct": {a: "a", b: "b", c: "c", want: true},
		"shared":   {a: "Kubernetes", b: "Kubernetes", c: "c"},
		"unknown":  {a: "a", b: "b", c: ""},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			a, b, c := newFakeCluster("alpha", "web-1"), newFakeCluster("bravo", "web-1"), newFakeCluster("charlie", "web-1")
			a.mesh, b.mesh, c.mesh = u.a, u.b, u.c
			e := newFlowEnv(t, a, b, c)
			e.model.Start(context.Background())

			if u.want {
				// Once every ID is known, the next samples go with them.
				e.tickUntil(a, 4, func(t *source.Target) bool { return t.MeshIDUnique })
				return
			}
			// Sampled once every ID that can be told is known: never unique.
			e.settleUntil(func(s *flow.Snapshot) bool {
				la, lb := lane(s, "alpha"), lane(s, "bravo")
				return la != nil && lb != nil && la.Cluster.MeshID != "" && lb.Cluster.MeshID != ""
			})
			for len(a.targets) > 0 {
				<-a.targets
			}
			e.tick(4)
			assert.False(t, nextTarget(t, a, func(*source.Target) bool { return true }).MeshIDUnique)
		})
	}
}

// A member that has no such service is not sampled, but its identity counts:
// the ID it shares with a member that has the service can't be told apart.
func TestFlowIdentityDoesNotDependOnTheServiceBeingThere(t *testing.T) {
	a, b := newFakeCluster("alpha", "web-1"), newFakeCluster("bravo")
	a.mesh, b.mesh = "Kubernetes", "Kubernetes"
	b.memErr = &model.FlowNoService{Service: flowSvc}
	// The source names where the requests came from whatever is known of the
	// IDs when it is asked: the first sample may well be taken before they are.
	a.sample = func(_ context.Context, t source.Target) flow.Sample {
		s := liveSample(&t, 10)
		s.Inbound = map[string]float64{"Kubernetes": 10}

		return s
	}
	e := newFlowEnv(t, a, b)
	e.model.Start(context.Background())

	s := e.settleUntil(func(s *flow.Snapshot) bool {
		l := lane(s, "alpha")
		return l != nil && l.State == flow.LaneLive && len(s.Ambiguous) > 0 && len(s.Flows) > 0 && s.Flows[0].Source == flow.SourceAmbiguous
	})

	assert.Equal(t, []flow.SharedID{{MeshID: "Kubernetes", Clusters: []string{"alpha", "bravo"}}}, s.Ambiguous)
	for _, f := range s.Flows {
		assert.Equal(t, flow.SourceAmbiguous, f.Source)
	}
}

// What a member that can't be reached takes to answer is its own: the lanes
// that can be read do not wait on it, and say that its ID is not known.
func TestFlowMemberThatCannotTellItsIdentityDoesNotDelayOthers(t *testing.T) {
	a, b := newFakeCluster("alpha", "web-1"), newFakeCluster("bravo", "web-2")
	a.matchers, b.matchers = `cluster="x"`, `cluster="y"`
	b.meshBlock = true
	e := newFlowEnv(t, a, b)
	e.model.Start(context.Background())

	select {
	case <-a.targets:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "the lane waited for another member's identity")
	}
	s := e.settleUntil(func(s *flow.Snapshot) bool {
		l := lane(s, "alpha")
		return l != nil && l.State == flow.LaneLive && l.Cluster.MeshID != ""
	})
	assert.Equal(t, []string{"bravo"}, s.UnknownIDs)
}

// A member that is slow to tell its mesh ID holds no sample back, not even one
// of a cluster whose source has nothing but the IDs to tell the clusters apart
// by: the lane goes without the ID, and its sample is not cut short by a wait.
func TestFlowSlowMeshIDDoesNotDelaySamples(t *testing.T) {
	a, b := newFakeCluster("alpha", "web-1"), newFakeCluster("bravo", "web-2")
	b.meshBlock = true
	a.sample = func(ctx context.Context, t source.Target) flow.Sample {
		if err := ctx.Err(); err != nil {
			return flow.Sample{Cluster: t.Cluster, State: flow.LaneFailed, Reason: err.Error()}
		}

		return liveSample(&t, 1)
	}
	e := newFlowEnv(t, a, b)
	e.model.Start(context.Background())

	select {
	case tg := <-a.targets:
		assert.False(t, tg.MeshIDUnique, "an ID that is not known to be unique is not used")
	case <-time.After(time.Second):
		require.FailNow(t, "the sample waited for the mesh ID of another member")
	}
	e.settleUntil(func(s *flow.Snapshot) bool { l := lane(s, "alpha"); return l != nil && l.State == flow.LaneLive })
}

// A member that tells no mesh ID is asked again after a backoff that grows, not
// on every tick.
func TestFlowFailingMeshIDIsNotAskedEveryTick(t *testing.T) {
	a := newFakeCluster("alpha", "web-1")
	a.mesh = ""
	e := newFlowEnv(t, a)
	e.model.Start(context.Background())
	require.Eventually(t, func() bool { return a.meshCalls.Load() == 1 }, guard, time.Millisecond)

	// Over 40s, with the backoff at 10s then 20s: asked again at 10s and 30s.
	for range 8 {
		before := a.meshCalls.Load()
		e.tick(2)
		// A lookup the tick starts is let end before the next tick.
		for end := time.Now().Add(100 * time.Millisecond); a.meshCalls.Load() == before && time.Now().Before(end); {
			time.Sleep(time.Millisecond)
		}
		time.Sleep(time.Millisecond)
	}

	calls := a.meshCalls.Load()
	assert.LessOrEqual(t, calls, int64(4), "not asked on every tick")
	assert.GreaterOrEqual(t, calls, int64(2), "but asked again")
}

// An ID that is told after the first samples is used from the next one on, and
// that one is taken as soon as the ID is known.
func TestFlowMeshIDFoundLateIsUsedFromTheNextSample(t *testing.T) {
	a := newFakeCluster("alpha", "web-1")
	a.mesh = ""
	e := newFlowEnv(t, a)
	e.model.Start(context.Background())
	tg := nextTarget(t, a, func(*source.Target) bool { return true })
	assert.Empty(t, tg.Cluster.MeshID)
	require.Eventually(t, func() bool { return a.meshCalls.Load() == 1 }, guard, time.Millisecond)

	a.mx.Lock()
	a.mesh = "alpha-mesh"
	a.mx.Unlock()
	// It is asked again once its backoff passed, and the lane samples with it.
	var found bool
	for range 6 {
		e.tick(2)
		if tg, found = targetWithin(a, 500*time.Millisecond, func(t *source.Target) bool { return t.Cluster.MeshID != "" }); found {
			break
		}
	}
	require.True(t, found, "the ID found late is not used")
	assert.Equal(t, "alpha-mesh", tg.Cluster.MeshID)
	assert.True(t, tg.MeshIDUnique)
	e.settleUntil(func(s *flow.Snapshot) bool {
		l := lane(s, "alpha")
		return l != nil && l.Cluster.MeshID == "alpha-mesh"
	})

	// A lookup that tells nothing later does not make it unknown.
	a.mx.Lock()
	a.mesh = ""
	a.mx.Unlock()
	// A tick that is fired as the coordinator arms its next one is not for
	// it: it is asked again by one that is.
	for range 6 {
		e.tick(2)
		if waitFor(500*time.Millisecond, func() bool { return a.meshCalls.Load() >= 3 }) {
			break
		}
	}
	require.GreaterOrEqual(t, a.meshCalls.Load(), int64(3))
	e.model.Poke()
	for len(a.targets) > 0 {
		assert.Equal(t, "alpha-mesh", (<-a.targets).Cluster.MeshID)
	}
	e.settleUntil(func(s *flow.Snapshot) bool {
		l := lane(s, "alpha")
		return l != nil && l.Cluster.MeshID == "alpha-mesh"
	})
}

// What a cluster has been shown as ready when it was checked is what is read:
// the lane is handed another view of the cluster meanwhile, which may be one
// that can't be read at all.
func TestFlowReadsTheClusterThatWasChecked(t *testing.T) {
	a, b := newFakeCluster("alpha", "web-1"), newFakeCluster("alpha", "web-1")
	b.sample = func(context.Context, source.Target) flow.Sample {
		assert.Fail(t, "a cluster that was not checked was read")

		return flow.Sample{}
	}
	e := newFlowEnv(t, a)
	var once sync.Once
	a.mx.Lock()
	a.onReady = func() {
		once.Do(func() {
			// The fleet now has another view of the cluster, which the lane is
			// handed by the coordinator while it is deciding what to read.
			e.clk.blockUntil(t, 2)
			e.setMembers(b)
			e.clk.advance(5 * time.Second)
			for b.refs.Load() == 0 {
				runtime.Gosched()
			}
			for range 5000 {
				runtime.Gosched()
			}
		})
	}
	a.mx.Unlock()
	e.model.Start(context.Background())

	e.settleUntil(func(s *flow.Snapshot) bool { l := lane(s, "alpha"); return l != nil && l.State == flow.LaneLive })
	assert.Positive(t, a.samples.Load())
	assert.Zero(t, b.samples.Load())
}

// A source that goes on answering slowly is shown as stale for as long as it
// would serve what it last said, and then as what it is: not answering.
func TestFlowStaleHasItsOwnBound(t *testing.T) {
	a := newFakeCluster("alpha", "web-1")
	a.staleAfter = 12 * time.Second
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
	for _, want := range []flow.LaneState{flow.LaneStale, flow.LaneStale, flow.LaneFailed} {
		e.clk.blockUntil(t, 2)
		e.clk.advance(5 * time.Second)
		s := e.settleUntil(func(s *flow.Snapshot) bool { return lane(s, "alpha").State == want })
		l := lane(&s, "alpha")
		if want == flow.LaneFailed {
			assert.Contains(t, l.Reason, "no answer for 15s")
			assert.Contains(t, l.Reason, "slow")
			assert.False(t, l.RPS.Known(), "what was said 15s ago is not shown")
		}
	}
}

// A stale answer that is older than the source keeps one (it aged while the
// rest of its batch was awaited) is not shown: the bound holds for it too.
func TestFlowStaleAnswerPastItsBoundIsNotShown(t *testing.T) {
	a := newFakeCluster("alpha", "web-1")
	a.staleAfter = 12 * time.Second
	var clk atomic.Pointer[fakeClock]
	var age atomic.Int64
	age.Store(int64(11 * time.Second))
	a.sample = func(_ context.Context, t source.Target) flow.Sample {
		s := liveSample(&t, 7)
		s.State, s.Reason = flow.LaneStale, "prometheus: 503"
		if c := clk.Load(); c != nil {
			s.At = c.Now().Add(-time.Duration(age.Load()))
		}

		return s
	}
	e := newFlowEnv(t, a)
	clk.Store(e.clk)
	e.model.Start(context.Background())
	s := e.settleUntil(func(s *flow.Snapshot) bool { l := lane(s, "alpha"); return l != nil && l.State == flow.LaneStale })
	assert.True(t, lane(&s, "alpha").RPS.Known(), "within the bound it is shown, as stale")

	age.Store(int64(13 * time.Second))
	e.clk.blockUntil(t, 2)
	e.clk.advance(5 * time.Second)
	s = e.settleUntil(func(s *flow.Snapshot) bool { return lane(s, "alpha").State == flow.LaneFailed })
	l := lane(&s, "alpha")
	// How old exactly depends on when the sample was taken around the advance.
	assert.Regexp(t, `^no answer for 1[38]s: prometheus: 503$`, l.Reason)
	assert.False(t, l.RPS.Known())
}

// A query that failed is a failure with its reason, and the lane does not go on
// showing what it said before.
func TestFlowFailedQueryIsFailedNotNoData(t *testing.T) {
	a := newFakeCluster("alpha", "web-1")
	var fail atomic.Bool
	a.sample = func(_ context.Context, t source.Target) flow.Sample {
		if fail.Load() {
			return flow.Sample{Cluster: t.Cluster, Basis: flow.BasisRequests, State: flow.LaneFailed, Reason: "prometheus: forbidden"}
		}

		return liveSample(&t, 7)
	}
	e := newFlowEnv(t, a)
	e.model.Start(context.Background())
	e.settleUntil(func(s *flow.Snapshot) bool { l := lane(s, "alpha"); return l != nil && l.State == flow.LaneLive })

	fail.Store(true)
	e.clk.blockUntil(t, 2)
	e.clk.advance(5 * time.Second)
	s := e.settleUntil(func(s *flow.Snapshot) bool { return lane(s, "alpha").State == flow.LaneFailed })

	l := lane(&s, "alpha")
	assert.Equal(t, "prometheus: forbidden", l.Reason)
	assert.False(t, l.RPS.Known())
	assert.Equal(t, 1, s.Coverage.Failed)
}

// Why the pods can't be told is the lane's reason: not "syncing", not "no pods".
func TestFlowShowsWhyThePodsCannotBeRead(t *testing.T) {
	a, b, c := newFakeCluster("alpha", "web-1"), newFakeCluster("bravo"), newFakeCluster("charlie")
	a.memErr = errors.New("pods is forbidden: User \"x\" cannot list resource \"pods\"")
	b.watchErr = errors.New("services is forbidden")
	c.memErr = &model.FlowNoService{Service: flowSvc}
	e := newFlowEnv(t, a, b, c)
	e.model.Start(context.Background())

	s := e.settleUntil(func(s *flow.Snapshot) bool {
		return lane(s, "alpha").State == flow.LaneFailed && lane(s, "bravo").State == flow.LaneFailed && lane(s, "charlie").State == flow.LaneNoData
	})

	assert.Contains(t, lane(&s, "alpha").Reason, "pods is forbidden")
	assert.Contains(t, lane(&s, "bravo").Reason, "services is forbidden")
	assert.Equal(t, "no service bookinfo/reviews on this cluster", lane(&s, "charlie").Reason)
	assert.Zero(t, a.samples.Load()+b.samples.Load()+c.samples.Load(), "nothing is asked of a cluster that can't be followed")
}

// A sample that was asked for before the lane went down is not for the lane
// that is down now.
func TestFlowAnOutdatedSampleDoesNotOverwriteANewerState(t *testing.T) {
	a := newFakeCluster("alpha", "web-1")
	release, entered, returned := make(chan struct{}), make(chan struct{}, 2), make(chan struct{})
	// The lane may be sampled again, as its mesh ID is found.
	var once sync.Once
	a.sample = func(_ context.Context, t source.Target) flow.Sample {
		entered <- struct{}{}
		<-release
		defer once.Do(func() { close(returned) })

		return liveSample(&t, 9)
	}
	e := newFlowEnv(t, a)
	e.model.Start(context.Background())
	<-entered

	a.setReady(errors.New("cluster failed"))
	e.clk.blockUntil(t, 2)
	e.clk.advance(5 * time.Second)
	e.settleUntil(func(s *flow.Snapshot) bool { return lane(s, "alpha").State == flow.LaneDown })

	close(release)
	<-returned
	for range 200 {
		runtime.Gosched()
		e.clk.advance(flowDebounceForTest)
		select {
		case s := <-e.snaps:
			assert.Equal(t, flow.LaneDown, lane(&s, "alpha").State, "the outdated sample came back as the state of the lane")
		default:
		}
	}
}

const flowDebounceForTest = 100 * time.Millisecond

// An ID that is found after a sample was taken is not left for the next tick,
// which may be minutes away: the lanes sample again with it right then, the
// one that was reading a sample when it was found included.
func TestFlowSamplesAgainWhenAMeshIDIsFound(t *testing.T) {
	a, b := newFakeCluster("alpha", "web-1"), newFakeCluster("bravo", "web-2")
	hold := make(chan struct{})
	b.meshWait = hold
	slow := make(chan struct{})
	var first atomic.Bool
	a.sample = func(_ context.Context, t source.Target) flow.Sample {
		if first.CompareAndSwap(false, true) {
			<-slow
		}

		return liveSample(&t, 7)
	}
	e := newFlowEnv(t, a, b)
	e.model.Start(context.Background())

	// The ID of bravo is found while alpha reads its first sample.
	tg := nextTarget(t, a, func(*source.Target) bool { return true })
	assert.False(t, tg.MeshIDUnique, "bravo may report the same")
	close(hold)
	e.settleUntil(func(s *flow.Snapshot) bool { return len(s.Lanes) == 2 && len(s.UnknownIDs) == 0 })
	close(slow)

	// No tick: the clock stands still.
	tg = nextTarget(t, a, func(t *source.Target) bool { return t.MeshIDUnique })
	assert.Equal(t, "alpha-mesh", tg.Cluster.MeshID)
}

// waitFor polls ok for d at most.
func waitFor(d time.Duration, ok func() bool) bool {
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(time.Millisecond) {
		if ok() {
			return true
		}
	}

	return ok()
}

// A source that answered that it holds no series says the service carries
// nothing there: the history records a zero, the figure of a cluster that has
// drained. A cluster that has no source to ask records a gap, as it always did.
func TestFlowHistoryOfNoDataIsZeroOnlyWhereTheSourceAnswered(t *testing.T) {
	a, b := newFakeCluster("alpha", "web-1"), newFakeCluster("bravo", "web-2")
	var drained atomic.Bool
	a.sample = func(_ context.Context, t source.Target) flow.Sample {
		if drained.Load() {
			return flow.Sample{Cluster: t.Cluster, Basis: flow.BasisRequests, State: flow.LaneNoData, NoSeries: true, Reason: "no istio_requests_total in the window"}
		}

		return liveSample(&t, 7)
	}
	b.sample = func(_ context.Context, t source.Target) flow.Sample {
		if drained.Load() {
			return flow.Sample{Cluster: t.Cluster, State: flow.LaneNoData, Reason: "no Prometheus reachable for this cluster (tried: none)"}
		}

		return liveSample(&t, 3)
	}
	e := newFlowEnv(t, a, b)
	e.model.Start(context.Background())
	e.settleUntil(func(s *flow.Snapshot) bool {
		return lane(s, "alpha").State == flow.LaneLive && lane(s, "bravo").State == flow.LaneLive
	})

	drained.Store(true)
	e.clk.blockUntil(t, 2)
	e.clk.advance(5 * time.Second)
	s := e.settleUntil(func(s *flow.Snapshot) bool {
		return lane(s, "alpha").State == flow.LaneNoData && lane(s, "bravo").State == flow.LaneNoData
	})

	la, lb := lane(&s, "alpha"), lane(&s, "bravo")
	assert.True(t, la.NoSeries)
	assert.False(t, lb.NoSeries)
	assert.Equal(t, flow.Some(0), la.History[len(la.History)-1], "drained: nothing flows there")
	assert.False(t, lb.History[len(lb.History)-1].Known(), "no source: nothing is known")

	sp := s.SplitByCluster()
	assert.Empty(t, sp.Bands[0].Unread)
	assert.Equal(t, flow.StatusDrained, sp.Bands[0].Status())
	assert.NotEmpty(t, sp.Bands[1].Unread)
}

// What was read on one basis is not kept to be plotted as another's.
func TestFlowHistoryDoesNotMixBases(t *testing.T) {
	a := newFakeCluster("alpha", "web-1")
	var cpu atomic.Bool
	a.sample = func(_ context.Context, t source.Target) flow.Sample {
		if cpu.Load() {
			return flow.Sample{Cluster: t.Cluster, Basis: flow.BasisCPU, State: flow.LaneLive, CPU: flow.Some(900), At: time.Now()}
		}

		return liveSample(&t, 7)
	}
	e := newFlowEnv(t, a)
	e.model.Start(context.Background())
	e.settleUntil(func(s *flow.Snapshot) bool { return lane(s, "alpha").State == flow.LaneLive })
	e.clk.blockUntil(t, 2)
	e.clk.advance(5 * time.Second)

	cpu.Store(true)
	e.clk.blockUntil(t, 2)
	e.clk.advance(5 * time.Second)
	s := e.settleUntil(func(s *flow.Snapshot) bool { return lane(s, "alpha").Basis == flow.BasisCPU })

	l := lane(&s, "alpha")
	for _, m := range l.History {
		v, _ := m.Get()
		assert.NotEqual(t, 7.0, v, "requests are not kept next to millicores")
	}
	assert.Equal(t, flow.Some(900), l.History[len(l.History)-1])
}
