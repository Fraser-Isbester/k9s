// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/k9s/internal/flow/source"
)

// flowDebounce is how long the model waits for the lanes of a burst of changes
// to settle before it assembles what they say.
const flowDebounce = 100 * time.Millisecond

var errNoFlowClusters = errors.New("no cluster to read")

// FlowListener is told of what the traffic of a service looks like.
type FlowListener interface {
	// FlowChanged is told of a snapshot that differs from the last one.
	FlowChanged(flow.Snapshot)
	// FlowFailed is told of what keeps the model from showing anything.
	FlowFailed(error)
}

// FlowSampler reads the traffic of a service on one cluster.
type FlowSampler interface {
	Sample(ctx context.Context, t source.Target) flow.Sample
}

// FlowCluster is what a lane needs of one cluster of the fleet. A lane only
// ever reads its own cluster.
type FlowCluster interface {
	// Ref names the cluster. Its mesh ID is blank: MeshID tells it.
	Ref() flow.ClusterRef
	// Ready is nil if the cluster can be read, else why it can't.
	Ready() error
	// Watch calls fn when the service or its pods change. It never calls it
	// from the call of Watch itself.
	Watch(svc flow.ServiceRef, fn func()) (cancel func(), err error)
	// Generation is comparable, and changes when the subscriptions that were
	// made through Watch are gone with the informers they were made on.
	Generation() any
	// Membership reads the pods of the service from the caches: no query goes
	// to the cluster. synced is false while they are still filling.
	Membership(svc flow.ServiceRef) (pods []flow.PodInfo, synced bool, err error)
	// MeshID returns the mesh's own name of the cluster, blank if it can't tell.
	MeshID(ctx context.Context) string
	// Target says what to ask the cluster's metrics source.
	Target(svc flow.ServiceRef) source.Target
	// Sampler returns what reads the service on the cluster, for as long as
	// Generation does not change.
	Sampler(spec client.TrafficSpec) FlowSampler
}

// FlowClock tells time to the model, and wakes it up.
type FlowClock interface {
	Now() time.Time
	// After returns a channel that gets the time once d has passed, and a
	// function that releases the timer.
	After(d time.Duration) (c <-chan time.Time, stop func())
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

func (realClock) After(d time.Duration) (c <-chan time.Time, stop func()) {
	t := time.NewTimer(d)

	return t.C, func() { t.Stop() }
}

// FlowEnv is what the flow model needs of the application.
type FlowEnv struct {
	// Members lists the clusters of the fleet, the primary first.
	Members func() []FlowCluster
	// Settings tell how often and from which series to sample.
	Settings client.TrafficSpec
	// Clock is the real one if nil.
	Clock FlowClock
}

// Flow follows the inbound traffic of a service in every cluster of the fleet.
//
// It owns every goroutine it starts: a lane for each cluster, which watches
// the pods of the service and polls the cluster's metrics, and a coordinator
// that assembles what the lanes hold. Stop ends them all, and waits.
type Flow struct {
	env  FlowEnv
	svc  flow.ServiceRef
	spec client.TrafficSpec
	clk  FlowClock
	// sig wakes the coordinator: a lane has something new.
	sig chan struct{}

	mx        sync.Mutex
	lanes     map[string]*flowLane
	order     []string
	hist      map[string]*flow.Ring
	listeners []FlowListener
	cancel    context.CancelFunc
	done      chan struct{}
	last      *flow.Snapshot
	noCluster bool
}

// NewFlow returns a model of the traffic of a service.
func NewFlow(env *FlowEnv, svc flow.ServiceRef) *Flow {
	f := &Flow{
		env:   *env,
		svc:   svc,
		spec:  env.Settings.Normalized(),
		clk:   env.Clock,
		sig:   make(chan struct{}, 1),
		lanes: make(map[string]*flowLane),
		hist:  make(map[string]*flow.Ring),
	}
	if f.clk == nil {
		f.clk = realClock{}
	}

	return f
}

// Service is the service the model follows.
func (f *Flow) Service() flow.ServiceRef { return f.svc }

// AddListener registers a listener.
func (f *Flow) AddListener(l FlowListener) {
	f.mx.Lock()
	defer f.mx.Unlock()

	f.listeners = append(f.listeners, l)
}

// RemoveListener unregisters a listener.
func (f *Flow) RemoveListener(l FlowListener) {
	f.mx.Lock()
	defer f.mx.Unlock()

	f.listeners = slices.DeleteFunc(f.listeners, func(x FlowListener) bool { return x == l })
}

// Start has the model follow the service until ctx ends or Stop is called. It
// does nothing if it already does. A listener must not call Stop from the call
// that tells it of a snapshot.
func (f *Flow) Start(ctx context.Context) {
	f.mx.Lock()
	defer f.mx.Unlock()

	if f.done != nil {
		return
	}
	rctx, cancel := context.WithCancel(ctx)
	f.cancel, f.done, f.last = cancel, make(chan struct{}), nil
	go f.coordinate(rctx, f.done)
}

// Stop ends the model, and returns when every goroutine it started did.
func (f *Flow) Stop() {
	f.mx.Lock()
	cancel, done := f.cancel, f.done
	f.cancel, f.done = nil, nil
	f.mx.Unlock()

	if cancel != nil {
		cancel()
		<-done
	}
}

// Poke has every lane poll now, unless it is polling already.
func (f *Flow) Poke() {
	f.mx.Lock()
	defer f.mx.Unlock()

	for _, l := range f.lanes {
		nudge(l.poke)
	}
}

func nudge(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// signal tells the coordinator that there is something new to assemble.
func (f *Flow) signal() { nudge(f.sig) }

func (f *Flow) coordinate(ctx context.Context, done chan struct{}) {
	defer close(done)
	defer f.stopLanes()

	f.syncLanes(ctx)
	tick, stop := f.clk.After(f.spec.Interval)
	defer func() { stop() }()
	for {
		select {
		case <-ctx.Done():
			return
		case <-f.sig:
			if !f.settle(ctx) {
				return
			}
			f.publish()
		case <-tick:
			f.syncLanes(ctx)
			stop()
			tick, stop = f.clk.After(f.spec.Interval)
		}
	}
}

// settle waits for the lanes of a burst of changes to be done, and returns false
// if ctx ended meanwhile.
func (f *Flow) settle(ctx context.Context) bool {
	c, stop := f.clk.After(flowDebounce)
	defer stop()

	select {
	case <-ctx.Done():
		return false
	case <-c:
	}
	select {
	case <-f.sig:
	default:
	}

	return true
}

// syncLanes has a lane for every cluster of the fleet, and only those.
func (f *Flow) syncLanes(ctx context.Context) {
	cls := f.env.Members()

	f.mx.Lock()
	var (
		gone    []*flowLane
		order   = make([]string, 0, len(cls))
		changed = len(cls) != len(f.order)
	)
	keep := make(map[string]bool, len(cls))
	for _, c := range cls {
		name := c.Ref().Name
		keep[name] = true
		order = append(order, name)
		if l, ok := f.lanes[name]; ok {
			l.setCluster(c)
			continue
		}
		ring := f.hist[name]
		if ring == nil {
			ring = flow.NewRing(f.spec.History)
			f.hist[name] = ring
		}
		l := newFlowLane(f, c, ring)
		f.lanes[name] = l
		l.start(ctx)
		changed = true
	}
	for name, l := range f.lanes {
		if !keep[name] {
			gone = append(gone, l)
			delete(f.lanes, name)
			delete(f.hist, name)
			changed = true
		}
	}
	changed = changed || !slices.Equal(order, f.order)
	f.order = order
	noCluster := len(cls) == 0
	told := f.noCluster
	f.noCluster = noCluster
	f.mx.Unlock()

	for _, l := range gone {
		l.stop()
	}
	if noCluster && !told {
		f.fail(errNoFlowClusters)
	}
	if changed {
		f.signal()
	}
}

func (f *Flow) stopLanes() {
	f.mx.Lock()
	ll := make([]*flowLane, 0, len(f.lanes))
	for name, l := range f.lanes {
		ll = append(ll, l)
		delete(f.lanes, name)
	}
	f.order = nil
	f.mx.Unlock()

	for _, l := range ll {
		l.stop()
	}
}

func (f *Flow) fail(err error) {
	f.mx.Lock()
	ll := slices.Clone(f.listeners)
	f.mx.Unlock()

	for _, l := range ll {
		l.FlowFailed(err)
	}
}

// assemble joins what the lanes hold.
func (f *Flow) assemble() flow.Snapshot {
	f.mx.Lock()
	lanes := make([]*flowLane, 0, len(f.order))
	for _, name := range f.order {
		if l, ok := f.lanes[name]; ok {
			lanes = append(lanes, l)
		}
	}
	f.mx.Unlock()

	var (
		members = make([]flow.Member, 0, len(lanes))
		samples = make(map[string]flow.Sample, len(lanes))
		hist    = make(map[string]*flow.Ring, len(lanes))
	)
	for _, l := range lanes {
		v := l.view()
		members = append(members, v.member)
		if v.have {
			samples[v.member.Ref.Name] = v.sample
		}
		hist[v.member.Ref.Name] = v.hist
	}

	return flow.Assemble(f.svc, f.clk.Now(), f.spec.Interval, f.spec.Window, members, samples, hist)
}

// publish tells the listeners of what the lanes hold, if it is not what they
// were told last.
func (f *Flow) publish() {
	snap := f.assemble()

	f.mx.Lock()
	if f.last != nil && sameSnapshot(f.last, &snap) {
		f.mx.Unlock()
		return
	}
	f.last = &snap
	ll := slices.Clone(f.listeners)
	f.mx.Unlock()

	for _, l := range ll {
		l.FlowChanged(snap)
	}
}

// sameSnapshot compares two snapshots but for the time they were made at.
func sameSnapshot(a, b *flow.Snapshot) bool {
	x, y := *a, *b
	x.At, y.At = time.Time{}, time.Time{}

	return reflect.DeepEqual(x, y)
}

// laneView is what a lane holds, taken at once.
type laneView struct {
	member flow.Member
	sample flow.Sample
	have   bool
	hist   *flow.Ring
}

// flowLane follows the service on one cluster.
type flowLane struct {
	f    *Flow
	name string
	// kick says the pods or the service changed, poke that a sample is asked
	// for: both are absorbed when one is pending.
	kick, poke chan struct{}
	// inflight is set while a sample is being read: no second one is started.
	inflight atomic.Bool

	cancel context.CancelFunc
	done   chan struct{}
	// samplers are the goroutines that read samples.
	samplers sync.WaitGroup

	// What the lane watches through is owned by its goroutine.
	watchGen any
	watching bool
	unwatch  func()

	mx         sync.Mutex
	cl         FlowCluster
	sampler    FlowSampler
	samplerGen any
	mesh       string
	pods       []flow.PodInfo
	synced     bool
	// shown is what the lane tells, and good the last live sample it has.
	shown flow.Sample
	have  bool
	good  *flow.Sample
	ring  *flow.Ring
}

func newFlowLane(f *Flow, cl FlowCluster, ring *flow.Ring) *flowLane {
	return &flowLane{
		f:    f,
		name: cl.Ref().Name,
		kick: make(chan struct{}, 1),
		poke: make(chan struct{}, 1),
		cl:   cl,
		ring: ring,
	}
}

func (l *flowLane) start(ctx context.Context) {
	ctx, l.cancel = context.WithCancel(ctx)
	l.done = make(chan struct{})
	go l.run(ctx)
}

func (l *flowLane) stop() {
	l.cancel()
	<-l.done
}

// setCluster hands the lane a fresh view of its cluster. What it reads with is
// only changed when the informers it watches through were.
func (l *flowLane) setCluster(cl FlowCluster) {
	l.mx.Lock()
	l.cl = cl
	l.mx.Unlock()
}

func (l *flowLane) cluster() FlowCluster {
	l.mx.Lock()
	defer l.mx.Unlock()

	return l.cl
}

func (l *flowLane) wake() { nudge(l.kick) }

func (l *flowLane) run(ctx context.Context) {
	tick, stop := l.f.clk.After(l.f.spec.Interval)
	if l.refresh(true) {
		l.poll(ctx)
	}
	for {
		select {
		case <-ctx.Done():
			stop()
			l.release()
			return
		case <-l.kick:
			l.refresh(false)
		case <-l.poke:
			if l.refresh(true) {
				l.poll(ctx)
			}
		case <-tick:
			if l.refresh(true) {
				l.poll(ctx)
			}
			stop()
			tick, stop = l.f.clk.After(l.f.spec.Interval)
		}
	}
}

// release drops the subscriptions and waits for the samples in flight, which
// end with the context of the lane.
func (l *flowLane) release() {
	if l.unwatch != nil {
		l.unwatch()
		l.unwatch, l.watching = nil, false
	}
	l.samplers.Wait()
	close(l.done)
}

// refresh updates what the lane knows of the service from the cluster's caches:
// no query is made. It returns false if there is nothing to ask the cluster, and
// then the lane says why instead. polling is true when the lane is about to take
// a sample: a gap is kept in its history for the one that is not taken.
func (l *flowLane) refresh(polling bool) bool {
	cl := l.cluster()
	svc := l.f.svc
	if err := cl.Ready(); err != nil {
		l.dropWatch()
		// What the caches last knew of the pods is still worth showing.
		if pods, synced, merr := cl.Membership(svc); merr == nil {
			l.setMembers(pods, synced)
		}
		l.settle(flow.LaneDown, shortReason(err), polling)

		return false
	}

	// Subscribed before reading, so that what changes meanwhile is not missed.
	// A subscription that fails is tried again with the next poll.
	if gen := cl.Generation(); !l.watching || gen != l.watchGen {
		l.dropWatch()
		if cancel, err := cl.Watch(svc, l.wake); err == nil {
			l.unwatch, l.watching, l.watchGen = cancel, true, gen
		}
	}
	pods, synced, err := cl.Membership(svc)
	if err != nil {
		l.settle(flow.LaneNoData, shortReason(err), polling)

		return false
	}
	l.setMembers(pods, synced)

	return true
}

func (l *flowLane) dropWatch() {
	if l.unwatch != nil {
		l.unwatch()
	}
	l.unwatch, l.watching = nil, false
}

// setMembers keeps the pods of the service, and wakes the coordinator if they
// are not the ones it knows.
func (l *flowLane) setMembers(pods []flow.PodInfo, synced bool) {
	l.mx.Lock()
	changed := !slices.Equal(l.pods, pods) || l.synced != synced
	l.pods, l.synced = slices.Clone(pods), synced
	l.mx.Unlock()

	if changed {
		l.f.signal()
	}
}

// settle makes the lane tell that nothing can be said of the service on its
// cluster, and why. The last good sample is not kept: it is not what the
// cluster says now.
func (l *flowLane) settle(state flow.LaneState, reason string, gap bool) {
	l.mx.Lock()
	s := flow.Sample{Cluster: l.refLocked(l.cl), State: state, Reason: reason}
	changed := !l.have || !reflect.DeepEqual(l.shown, s)
	l.shown, l.have, l.good = s, true, nil
	if gap {
		l.ring.Push(flow.Measure{})
	}
	l.mx.Unlock()

	if changed {
		l.f.signal()
	}
}

func (l *flowLane) refLocked(cl FlowCluster) flow.ClusterRef {
	ref := cl.Ref()
	ref.MeshID = l.mesh

	return ref
}

// poll starts reading a sample, unless one is being read.
func (l *flowLane) poll(ctx context.Context) {
	if !l.inflight.CompareAndSwap(false, true) {
		return
	}
	cl := l.cluster()

	l.mx.Lock()
	gen := cl.Generation()
	if l.sampler == nil || l.samplerGen != gen {
		l.sampler, l.samplerGen = cl.Sampler(l.f.spec), gen
	}
	sampler := l.sampler
	l.mx.Unlock()

	l.samplers.Add(1)
	go func() {
		defer l.samplers.Done()
		defer l.inflight.Store(false)
		l.sample(ctx, cl, sampler)
	}()
}

// sample reads the cluster within the timeout of the model, and keeps what it
// found.
func (l *flowLane) sample(parent context.Context, cl FlowCluster, sampler FlowSampler) {
	ctx, cancel := context.WithTimeout(parent, l.f.spec.Timeout)
	defer cancel()

	mesh := cl.MeshID(ctx)
	t := cl.Target(l.f.svc)
	t.Cluster = cl.Ref()
	t.Cluster.MeshID = mesh
	s := sampler.Sample(ctx, t)
	if parent.Err() != nil {
		// The model was stopped: what was read is not for anyone.
		return
	}
	l.apply(cl, mesh, &s)
}

// apply keeps a sample. One that is still being answered does not replace the
// last good sample: that keeps showing, as stale. Whatever is not a good sample
// leaves a gap in the history.
func (l *flowLane) apply(cl FlowCluster, mesh string, s *flow.Sample) {
	l.mx.Lock()
	l.mesh = mesh
	s.Cluster = l.refLocked(cl)
	if s.State == flow.LaneLive && s.At.IsZero() {
		s.At = l.f.clk.Now()
	}

	shown, point := *s, flow.Measure{}
	switch s.State {
	case flow.LaneLive:
		g := *s
		l.good, point = &g, flowLoad(s)
	case flow.LanePending:
		if l.good != nil {
			shown = *l.good
			shown.State, shown.Reason = flow.LaneStale, s.Reason
		}
	case flow.LaneStale:
	default:
		l.good = nil
	}
	l.shown, l.have = shown, true
	l.ring.Push(point)
	l.mx.Unlock()

	l.f.signal()
}

// view takes what the lane holds. The history is a copy.
func (l *flowLane) view() laneView {
	l.mx.Lock()
	defer l.mx.Unlock()

	v := laneView{
		member: flow.Member{Ref: l.refLocked(l.cl), Pods: slices.Clone(l.pods), Synced: l.synced},
		sample: l.shown,
		have:   l.have,
		hist:   flow.NewRing(l.ring.Cap()),
	}
	for _, m := range l.ring.Last(l.ring.Len()) {
		v.hist.Push(m)
	}

	return v
}

// flowLoad is the figure a sample is charted by.
func flowLoad(s *flow.Sample) flow.Measure {
	switch {
	case s.Basis == flow.BasisCPU:
		return s.CPU
	case s.Inbound == nil:
		return flow.Measure{}
	}
	var total float64
	for _, v := range s.Inbound {
		if v > 0 {
			total += v
		}
	}

	return flow.Some(total)
}

// shortReason words an error for a lane, on one line.
func shortReason(err error) string {
	msg := err.Error()
	if r := []rune(msg); len(r) > 80 {
		msg = string(r[:79]) + "…"
	}

	return msg
}
