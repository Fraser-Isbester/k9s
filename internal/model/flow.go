// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"context"
	"errors"
	"fmt"
	"maps"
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

// FlowNoService is the error of a cluster that has no such service: there is
// nothing to follow there, which is not a failure to read the cluster.
type FlowNoService struct{ Service flow.ServiceRef }

// Error implements error.
func (e *FlowNoService) Error() string {
	return fmt.Sprintf("no service %s/%s on this cluster", e.Service.Namespace, e.Service.Name)
}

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
	// to the cluster. synced is false while they are still filling. An error is
	// the cause of why the pods can't be told, such as a forbidden list, and is
	// shown as it is; a *FlowNoService says the service is not there.
	Membership(svc flow.ServiceRef) (pods []flow.PodInfo, synced bool, err error)
	// MeshID returns the mesh's own name of the cluster, blank if it can't tell.
	// It is asked of every member, whatever the service and the state of the
	// member, apart from the lanes: no sample waits for it. One that can't be
	// reached answers from what is kept of it, and does not use the network.
	MeshID(ctx context.Context) string
	// Target says what to ask the cluster's metrics source.
	Target(svc flow.ServiceRef) source.Target
	// MetricsBinding is comparable, and changes when the cluster's metrics
	// source is bound to another, or to none.
	MetricsBinding() any
	// Sampler returns what reads the service on the cluster, for as long as
	// neither Generation nor MetricsBinding changes.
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
// that assembles what the lanes hold. Stop ends them all, but does not wait
// for it: a lane may sit in a call that takes its time, and Stop is called on
// the thread of the screen. Wait is for who must know they are gone.
type Flow struct {
	env  FlowEnv
	svc  flow.ServiceRef
	spec client.TrafficSpec
	clk  FlowClock
	// sig wakes the coordinator: a lane has something new.
	sig chan struct{}
	// runs counts the runs that did not end yet.
	runs sync.WaitGroup

	mx        sync.Mutex
	lanes     map[string]*flowLane
	order     []string
	hist      map[string]*flow.Ring
	listeners []FlowListener
	cancel    context.CancelFunc
	// done is closed when the last run that was started ended.
	done      chan struct{}
	last      *flow.Snapshot
	seq       uint64
	noCluster bool

	// ids are what is known of the mesh IDs of the members, by name. They are
	// looked up apart from the lanes, one lookup per member at a time, within
	// their own timeout, and for every member, whether it has the service or
	// not. A sample does not wait for them.
	idMx sync.Mutex
	ids  map[string]*flowID
}

// flowID is what is known of the mesh ID of a member.
type flowID struct {
	// id is the last ID the member told: a lookup that tells nothing does not
	// make it unknown.
	id string
	// busy is set while a lookup is in flight.
	busy bool
	// fails counts the lookups that told nothing since the last that did, and
	// retryAt is when the next one may go.
	fails   int
	retryAt time.Time
	// gen is the generation of the member the failures were seen with.
	gen any
}

// idRetryMax bounds the backoff of the lookups of a mesh ID that tell nothing.
const idRetryMax = 5 * time.Minute

// idBackoff is how long to wait before asking again for a mesh ID after fails
// lookups in a row told nothing: twice the poll interval, doubled with each,
// up to idRetryMax.
func idBackoff(interval time.Duration, fails int) time.Duration {
	d := 2 * interval
	for i := 1; i < fails && d < idRetryMax; i++ {
		d *= 2
	}

	return min(d, idRetryMax)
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
		ids:   make(map[string]*flowID),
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
// does nothing if it already does. It does not wait for a run that was stopped
// to end: the new run does, before it starts anything. A listener must not
// call Stop from the call that tells it of a snapshot.
func (f *Flow) Start(ctx context.Context) {
	f.mx.Lock()
	defer f.mx.Unlock()

	if f.cancel != nil {
		return
	}
	rctx, cancel := context.WithCancel(ctx)
	prev, done := f.done, make(chan struct{})
	f.cancel, f.done, f.last = cancel, done, nil

	f.runs.Add(1)
	go func() {
		defer f.runs.Done()
		defer close(done)

		if prev != nil {
			<-prev
			// What the lanes saw before is not joined to what they will see.
			f.breakHistory()
		}
		f.coordinate(rctx)
	}()
}

// Stop ends the model: its goroutines are told to end, and end in their own
// time. It does not block.
func (f *Flow) Stop() {
	f.mx.Lock()
	cancel := f.cancel
	f.cancel = nil
	f.mx.Unlock()

	if cancel != nil {
		cancel()
	}
}

// Wait returns when every goroutine that was started has ended. Nothing in the
// model calls it: it is for whoever needs to know that Stop is done.
func (f *Flow) Wait() { f.runs.Wait() }

// breakHistory leaves a gap in every history, as a run begins again.
func (f *Flow) breakHistory() {
	f.mx.Lock()
	defer f.mx.Unlock()

	for _, r := range f.hist {
		if r.Len() > 0 {
			r.Push(flow.Measure{})
		}
	}
}

// resample has the lanes whose last sample was asked with other IDs than are
// known now take one with these: a lane that is reading a sample takes another
// when it is done.
func (f *Flow) resample() {
	f.mx.Lock()
	lanes := slices.Collect(maps.Values(f.lanes))
	f.mx.Unlock()

	for _, l := range lanes {
		if was := l.asked.Load(); was != nil && *was != f.idsFor(l.name) {
			l.again.Store(true)
			nudge(l.redo)
		}
	}
}

// askedWith is what a sample is told of the mesh IDs.
type askedWith struct {
	id     string
	unique bool
}

func (f *Flow) idsFor(name string) askedWith {
	return askedWith{id: f.meshID(name), unique: f.meshIDUnique(name)}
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

func (f *Flow) coordinate(ctx context.Context) {
	defer f.stopLanes()

	f.identify(ctx)
	f.syncLanes(ctx)
	tick, stop := f.clk.After(f.spec.Interval)
	defer stop()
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
			f.identify(ctx)
			f.syncLanes(ctx)
			stop()
			tick, stop = f.clk.After(f.spec.Interval)
		}
	}
}

// identify looks up the mesh ID of every member that is due, each on its own:
// none waits for another, and no lane waits for any. A member whose lookup is
// in flight, or told nothing lately, is left be. The coordinator is woken when
// what is known changes, and the lanes use it from their next sample on.
func (f *Flow) identify(ctx context.Context) {
	names := map[string]bool{}
	for _, c := range f.env.Members() {
		name := c.Ref().Name
		names[name] = true
		st, due := f.idDue(name, c.Generation())
		if !due {
			continue
		}
		f.runs.Add(1)
		go func() {
			defer f.runs.Done()
			f.lookupID(ctx, c, name, st)
		}()
	}

	f.idMx.Lock()
	var gone bool
	for name := range f.ids {
		if !names[name] {
			delete(f.ids, name)
			gone = true
		}
	}
	f.idMx.Unlock()
	if gone {
		f.signal()
	}
}

// idDue marks a lookup of the mesh ID of a member in flight, if one is due.
func (f *Flow) idDue(name string, gen any) (*flowID, bool) {
	f.idMx.Lock()
	defer f.idMx.Unlock()

	st, ok := f.ids[name]
	if !ok {
		st = &flowID{gen: gen}
		f.ids[name] = st
	}
	if st.gen != gen {
		// The member was dialed again: what failed before may not now.
		st.gen, st.fails, st.retryAt = gen, 0, time.Time{}
	}
	if st.busy || f.clk.Now().Before(st.retryAt) {
		return nil, false
	}
	st.busy = true

	return st, true
}

// lookupID asks a member for its mesh ID within the timeout of the model, and
// keeps what it tells. One that tells nothing is asked again after a backoff.
func (f *Flow) lookupID(ctx context.Context, c FlowCluster, name string, st *flowID) {
	cctx, cancel := context.WithTimeout(ctx, f.spec.Timeout)
	defer cancel()
	id := c.MeshID(cctx)

	f.idMx.Lock()
	st.busy = false
	if ctx.Err() != nil || f.ids[name] != st {
		// Stopped, or the member left meanwhile: the answer is for no one.
		f.idMx.Unlock()
		return
	}
	var found bool
	if id == "" {
		st.fails++
		st.retryAt = f.clk.Now().Add(idBackoff(f.spec.Interval, st.fails))
	} else {
		found = st.id != id
		st.id, st.fails, st.retryAt = id, 0, time.Time{}
	}
	f.idMx.Unlock()

	if found {
		// Every lane samples again with it, and not at its next tick, which
		// may be minutes away: whether the IDs of the others are unique
		// depends on it too. What is shown meanwhile says it.
		f.resample()
		f.signal()
	}
}

// meshID is the mesh ID of a member, blank if it is not known.
func (f *Flow) meshID(name string) string {
	f.idMx.Lock()
	defer f.idMx.Unlock()

	return f.idOfLocked(name)
}

func (f *Flow) idOfLocked(name string) string {
	if st, ok := f.ids[name]; ok {
		return st.id
	}

	return ""
}

// meshIDUnique verifies that no other member reports the mesh ID of name as its
// own. A member whose ID is not known is not verified: it may report the same.
func (f *Flow) meshIDUnique(name string) bool {
	f.mx.Lock()
	order := slices.Clone(f.order)
	f.mx.Unlock()

	f.idMx.Lock()
	defer f.idMx.Unlock()

	mine := f.idOfLocked(name)
	if mine == "" {
		return false
	}
	for _, n := range order {
		if n == name {
			continue
		}
		if id := f.idOfLocked(n); id == "" || id == mine {
			return false
		}
	}

	return true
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

	// A lane that left is told to end, and not waited for: it may sit in a call
	// to its cluster that takes its time, and the others are not held for it.
	// Its history left with it.
	for _, l := range gone {
		f.runs.Add(1)
		go func() {
			defer f.runs.Done()
			l.stop()
		}()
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
// were told last. The snapshots are numbered, so that one that is told late can
// be told from a newer one.
func (f *Flow) publish() {
	snap := f.assemble()

	f.mx.Lock()
	if f.last != nil && sameSnapshot(f.last, &snap) {
		f.mx.Unlock()
		return
	}
	f.seq++
	snap.Seq = f.seq
	f.last = &snap
	ll := slices.Clone(f.listeners)
	f.mx.Unlock()

	for _, l := range ll {
		l.FlowChanged(snap)
	}
}

// sameSnapshot compares two snapshots but for the time they were made at and
// their number.
func sameSnapshot(a, b *flow.Snapshot) bool {
	x, y := *a, *b
	x.At, y.At = time.Time{}, time.Time{}
	x.Seq, y.Seq = 0, 0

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
	// redo says the lane may have to sample again, see again: it may say so
	// more than once for one sample.
	redo chan struct{}
	// inflight is set while a sample is being read: no second one is started.
	inflight atomic.Bool
	// again is set when what a sample is asked with changed: the one being
	// read, if any, is followed by another. asked is what the last one was
	// asked with, nil before the first.
	again atomic.Bool
	asked atomic.Pointer[askedWith]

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
	samplerGen samplerGen
	pods       []flow.PodInfo
	synced     bool
	// epoch changes whenever the lane settles on a state of its own, such as
	// down: a sample that began before it is not about the lane any more.
	epoch uint64
	// shown is what the lane tells, and good the last live sample it has.
	shown flow.Sample
	have  bool
	good  *flow.Sample
	ring  *flow.Ring
	// ringBasis is the basis of the figures in the ring, none before there are any.
	ringBasis flow.Basis
}

// samplerGen tells what a sampler of a lane was made for.
type samplerGen struct {
	conn, metrics any
}

func newFlowLane(f *Flow, cl FlowCluster, ring *flow.Ring) *flowLane {
	return &flowLane{
		f:    f,
		name: cl.Ref().Name,
		kick: make(chan struct{}, 1),
		poke: make(chan struct{}, 1),
		redo: make(chan struct{}, 1),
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
	l.pollNow(ctx)
	for {
		select {
		case <-ctx.Done():
			stop()
			l.release()
			return
		case <-l.kick:
			l.refresh(l.cluster(), false)
		case <-l.poke:
			l.pollNow(ctx)
		case <-l.redo:
			// Only if no sample was started since it was asked for.
			if l.again.Load() {
				l.pollNow(ctx)
			}
		case <-tick:
			l.pollNow(ctx)
			stop()
			tick, stop = l.f.clk.After(l.f.spec.Interval)
		}
	}
}

// pollNow reads the cluster that was checked, and no other: what the lane is
// handed may change meanwhile.
func (l *flowLane) pollNow(ctx context.Context) {
	cl := l.cluster()
	if l.refresh(cl, true) {
		l.poll(ctx, cl)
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
func (l *flowLane) refresh(cl FlowCluster, polling bool) bool {
	svc := l.f.svc
	if err := cl.Ready(); err != nil {
		l.dropWatch()
		// What the caches last knew of the pods is still worth showing.
		if pods, synced, merr := cl.Membership(svc); merr == nil {
			l.setMembers(pods, synced)
		}
		l.settle(flow.LaneDown, flow.Reason(err), polling)

		return false
	}

	// Subscribed before reading, so that what changes meanwhile is not missed.
	// A subscription that fails is tried again with the next poll, and is told
	// as what it is: a lane that can't follow its pods says why.
	if gen := cl.Generation(); !l.watching || gen != l.watchGen {
		l.dropWatch()
		cancel, err := cl.Watch(svc, l.wake)
		if err != nil {
			l.settle(flow.LaneFailed, "pods and service: "+flow.Reason(err), polling)

			return false
		}
		l.unwatch, l.watching, l.watchGen = cancel, true, gen
	}
	pods, synced, err := cl.Membership(svc)
	if err != nil {
		state := flow.LaneFailed
		var none *FlowNoService
		if errors.As(err, &none) {
			state = flow.LaneNoData
		}
		l.settle(state, flow.Reason(err), polling)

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
// cluster says now. A sample that was being read is not for the lane as it is
// now either.
func (l *flowLane) settle(state flow.LaneState, reason string, gap bool) {
	l.mx.Lock()
	s := flow.Sample{Cluster: l.refLocked(l.cl), State: state, Reason: reason}
	changed := !l.have || !reflect.DeepEqual(l.shown, s)
	l.shown, l.have, l.good = s, true, nil
	l.epoch++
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
	ref.MeshID = l.f.meshID(ref.Name)

	return ref
}

// poll starts reading a sample from cl, unless one is being read.
func (l *flowLane) poll(ctx context.Context, cl FlowCluster) {
	if !l.inflight.CompareAndSwap(false, true) {
		return
	}
	// This one is asked with what is known now.
	l.again.Store(false)

	l.mx.Lock()
	gen, epoch := samplerGen{conn: cl.Generation(), metrics: cl.MetricsBinding()}, l.epoch
	if l.sampler == nil || l.samplerGen != gen {
		// The last good reading came from the old binding's source, not one
		// the new sampler reads: it must not show as this lane's stale answer.
		if l.sampler != nil && l.samplerGen.metrics != gen.metrics {
			l.good = nil
		}
		l.sampler, l.samplerGen = cl.Sampler(l.f.spec), gen
	}
	sampler := l.sampler
	l.mx.Unlock()

	l.samplers.Add(1)
	go func() {
		defer l.samplers.Done()
		kept := l.sample(ctx, cl, sampler, gen.metrics, epoch)
		l.inflight.Store(false)
		// Told only now, so that whoever acts on what was kept can have the
		// lane sample again: a poll while this one was in flight is dropped.
		if kept {
			l.f.signal()
		}
		if l.again.Load() {
			nudge(l.redo)
		}
	}()
}

// sample reads the cluster within the timeout of the model, and keeps what it
// found. It goes with the mesh IDs known now and waits for none: an ID that is
// not known, or not known to be unique, does not tell the clusters of a shared
// source apart, and the source then refuses to.
func (l *flowLane) sample(parent context.Context, cl FlowCluster, sampler FlowSampler, binding any, epoch uint64) bool {
	ctx, cancel := context.WithTimeout(parent, l.f.spec.Timeout)
	defer cancel()

	t := cl.Target(l.f.svc)
	t.Cluster = cl.Ref()
	with := l.f.idsFor(t.Cluster.Name)
	l.asked.Store(&with)
	if l.f.idsFor(t.Cluster.Name) != with {
		// An ID was found as this was read, before there was anything to
		// compare it with: this sample is followed by one that has it.
		l.again.Store(true)
	}
	t.Cluster.MeshID, t.MeshIDUnique = with.id, with.unique
	s := sampler.Sample(ctx, t)
	if parent.Err() != nil {
		// The model was stopped: what was read is not for anyone.
		return false
	}
	if cl.MetricsBinding() != binding {
		// The source was unbound as it answered: ask the one bound now.
		l.again.Store(true)
		return false
	}

	return l.apply(cl, &s, epoch, t.StaleAfter)
}

// apply keeps a sample, unless the lane settled on something else since it
// was asked for. One that is still being answered does not replace the last
// good sample: that keeps showing, as stale, for as long as the source would
// serve it. Whatever is not a good sample leaves a gap in the history. It says
// whether it kept the sample; the caller tells of it.
func (l *flowLane) apply(cl FlowCluster, s *flow.Sample, epoch uint64, staleAfter time.Duration) bool {
	l.mx.Lock()
	if epoch != l.epoch {
		l.mx.Unlock()
		return false
	}
	s.Cluster = l.refLocked(cl)
	now := l.f.clk.Now()
	if s.State == flow.LaneLive && s.At.IsZero() {
		s.At = now
	}
	if staleAfter <= 0 {
		staleAfter = 4 * l.f.spec.Interval
	}

	// What is pushed to the history, which the chart through time reads (see
	// flow.Snapshot.Split): a figure only when the lane was read, a gap when
	// it was not, whatever the reason. The one exception is a source that
	// answered and holds no series of the service, which is a zero: the
	// service carries nothing there.
	shown, point := *s, flow.Measure{}
	switch s.State {
	case flow.LaneLive:
		g := *s
		l.good, point = &g, s.Load()
		if point.Known() {
			// Figures of another basis are not figures of this one: what was
			// kept would be plotted as if it was.
			if l.ringBasis != flow.BasisNone && l.ringBasis != s.Basis {
				l.ring.Reset()
			}
			l.ringBasis = s.Basis
		}
	case flow.LanePending:
		shown = l.pendingLocked(s, now, staleAfter)
	case flow.LaneStale:
		// The source serves its last answer for staleAfter and no longer. One
		// that got that old while the rest of the batch was awaited is past it.
		if age := now.Sub(s.At); !s.At.IsZero() && age >= staleAfter {
			l.good, shown = nil, unanswered(s, age)
			break
		}
		g := *s
		l.good = &g
	case flow.LaneNoData:
		l.good = nil
		if s.NoSeries {
			point = flow.Some(0)
		}
	default:
		l.good = nil
	}
	l.shown, l.have = shown, true
	l.ring.Push(point)
	l.mx.Unlock()

	return true
}

// pendingLocked is what a lane shows while the source is still answering: its
// last good sample as stale while that is within the bound the source itself
// keeps, and else what has become of it.
func (l *flowLane) pendingLocked(s *flow.Sample, now time.Time, bound time.Duration) flow.Sample {
	g := l.good
	if g == nil {
		return *s
	}
	if age := now.Sub(g.At); age >= bound {
		l.good = nil

		return unanswered(s, age)
	}
	shown := *g
	shown.State, shown.Reason = flow.LaneStale, s.Reason

	return shown
}

// unanswered is the lane of a source whose last good answer is older than it
// keeps one: s says why it has no newer.
func unanswered(s *flow.Sample, age time.Duration) flow.Sample {
	return flow.Sample{
		Cluster: s.Cluster, Basis: s.Basis, State: flow.LaneFailed, Source: s.Source,
		Reason: fmt.Sprintf("no answer for %s: %s", age.Round(time.Second), s.Reason),
	}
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
