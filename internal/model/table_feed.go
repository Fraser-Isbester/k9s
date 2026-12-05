// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/slogs"
)

type (
	syncKey       struct{}
	firstPaintKey struct{}
)

// syncMode returns a context that asks a table to list its clusters, and wait
// for them, before it merges them.
func syncMode(ctx context.Context) context.Context {
	return context.WithValue(ctx, syncKey{}, true)
}

func isSync(ctx context.Context) bool {
	b, _ := ctx.Value(syncKey{}).(bool)

	return b
}

// firstPaint returns a context that asks a table to wait for the first of its
// clusters to answer.
func firstPaint(ctx context.Context) context.Context {
	return context.WithValue(ctx, firstPaintKey{}, true)
}

func isFirstPaint(ctx context.Context) bool {
	b, _ := ctx.Value(firstPaintKey{}).(bool)

	return b
}

// feedPart is what a feed holds of its cluster: what it listed last, or what it
// kept of what it listed before. It is never modified once published.
type feedPart struct {
	state     ClusterState
	err       error
	fetchedAt time.Time
	header    model1.Header
	rows      model1.Rows
	// epoch tells what the rows were listed for.
	epoch string
	// ver changes when the rows of the part do, and hver when its header does.
	ver, hver uint64
	// delta tells how the rows differ from those of the version it applies to.
	// It is nil when the part has no such version to speak of.
	delta *delta
}

// delta is what changed between two versions of the rows of a feed: the rows
// added or changed, and the ids of those removed.
type delta struct {
	// from is the version the delta applies to.
	from             uint64
	changed, deleted []string
}

// contributes returns true if the part has rows to show.
func (p *feedPart) contributes() bool {
	return p.state == ClusterOK || p.state == ClusterStale
}

func (p *feedPart) status(cluster string) ClusterStatus {
	st := ClusterStatus{Cluster: cluster, State: p.state, Err: p.err}
	if p.contributes() {
		st.Rows, st.FetchedAt = len(p.rows), p.fetchedAt
	}

	return st
}

// syncPoll is how often a feed looks whether its caches are filled.
const syncPoll = 10 * time.Millisecond

// clusterFeed lists a resource on a cluster, on its own: when the cluster tells
// of changes, and every refresh rate anyway. A cluster that is slow or down
// holds up no other, and a change in one is listed and merged on its own.
type clusterFeed struct {
	t    *Table
	name fleet.ClusterName
	sess *fleet.Session
	// render is the render cache of the cluster, owned by its listings.
	render clusterRender
	// wake asks the feed to list again.
	wake chan struct{}
	part atomic.Pointer[feedPart]
	// cached tells that the resource is read from a cache, of the namespace
	// cacheNS: owned by run.
	cached  bool
	cacheNS string

	// seq numbers the listings by when they began, and committed is the last
	// one whose result was kept: a listing is never replaced by an older one.
	seq atomic.Uint64
	mx  sync.Mutex
	// good is what was last listed without error.
	good      *feedPart
	committed uint64

	// loop is the goroutine that lists on events and on the timer.
	lmx    sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
}

func newFeed(t *Table, s *fleet.Session) *clusterFeed {
	return &clusterFeed{
		t:      t,
		name:   s.Name(),
		sess:   s,
		render: clusterRender{rc: model1.NewRenderCache()},
		wake:   make(chan struct{}, 1),
	}
}

// nudge asks the feed to list again.
func (f *clusterFeed) nudge() {
	select {
	case f.wake <- struct{}{}:
	default:
	}
}

// start makes the feed list on its own until ctx ends or the feed is stopped.
func (f *clusterFeed) start(ctx context.Context) {
	f.lmx.Lock()
	defer f.lmx.Unlock()

	select {
	case <-f.sess.Done():
		return
	default:
	}
	if f.done != nil {
		select {
		case <-f.done:
		default:
			return
		}
		f.cancel()
	}
	lctx, cancel := context.WithCancel(ctx)
	f.cancel, f.done = cancel, make(chan struct{})
	go f.run(lctx, f.done)
}

// stop ends the feed, and returns when its goroutine did.
func (f *clusterFeed) stop() {
	f.lmx.Lock()
	cancel, done := f.cancel, f.done
	f.cancel, f.done = nil, nil
	f.lmx.Unlock()

	if cancel != nil {
		cancel()
		<-done
	}
}

func stopFeeds(feeds []*clusterFeed) {
	for _, f := range feeds {
		f.stop()
	}
}

func (f *clusterFeed) run(ctx context.Context, done chan struct{}) {
	defer close(done)

	cw := &changeWatch{
		t:    f.t,
		subs: make(map[subKey]func()),
		want: func(ctx context.Context) map[subKey]*client.GVR { return f.t.wantedFrom(ctx, f.sess) },
		kick: f.nudge,
		gate: new(changeGate),
	}
	defer cw.close()
	f.render.src.gate.Store(cw.gate)
	defer f.render.src.gate.CompareAndSwap(cw.gate, nil)

	slow := time.NewTimer(0)
	defer slow.Stop()
	var (
		took time.Duration
		end  time.Time
	)
	for {
		// Subscribed before listing, so what changes meanwhile is not missed.
		cw.update(ctx)
		f.cacheNS, f.cached = "", false
		for k := range cw.subs {
			if k.gvr == f.t.gvr.String() && !k.meta {
				f.cacheNS, f.cached = k.ns, true
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-f.sess.Done():
			f.t.Kick()
			return
		case <-slow.C:
		case <-f.wake:
			if !settle(ctx, f.wake, took, end) {
				return
			}
		}

		if f.part.Load() == nil {
			timeout, _ := f.t.fanoutTimings()
			f.awaitSync(ctx, timeout)
		}
		began := time.Now()
		changed := f.refresh(ctx)
		took, end = time.Since(began), time.Now()
		if changed {
			f.t.Kick()
		}

		if !slow.Stop() {
			select {
			case <-slow.C:
			default:
			}
		}
		slow.Reset(f.t.refreshRate)
	}
}

// refresh lists the cluster and keeps the outcome. It tells if what the feed
// holds changed.
func (f *clusterFeed) refresh(ctx context.Context) bool {
	t := f.t
	timeout, ttl := t.fanoutTimings()
	t.mx.RLock()
	vs := t.vs
	t.mx.RUnlock()
	listVS, _ := render.WithoutClusterCol(vs)
	ns := t.data.GetNamespace()
	epoch := t.feedEpoch(ctx, vs, ns)

	seq := f.seq.Add(1)
	r := t.fetchCluster(ctx, f.sess, &f.render, vs != nil, listVS, ns, timeout)
	if ctx.Err() != nil {
		return false
	}
	changed := f.commit(seq, &r, epoch, ttl, time.Now())
	select {
	case t.fan.sig <- struct{}{}:
	default:
	}

	return changed
}

// awaitSync waits, for no longer than timeout, for the cache of the resource
// to hold what the cluster has: a cache that has not been filled yet answers
// that there is nothing, and the first answer of a cluster is what is painted.
func (f *clusterFeed) awaitSync(ctx context.Context, timeout time.Duration) {
	fac := f.sess.Factory()
	if fac == nil || !f.cached {
		return
	}
	ns := f.cacheNS
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	tick := time.NewTicker(syncPoll)
	defer tick.Stop()
	for {
		if ok, err := fac.HasSynced(f.t.gvr, ns); err != nil || ok {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// commit keeps the outcome of a listing, unless a later one was kept already.
// A listing that fails leaves the rows of the last good one for ttl; one that
// finds the resource missing or forbidden leaves nothing.
func (f *clusterFeed) commit(seq uint64, r *fetched, epoch string, ttl time.Duration, now time.Time) bool {
	f.mx.Lock()
	defer f.mx.Unlock()

	if seq < f.committed {
		return false
	}
	f.committed = seq
	if f.good != nil && (now.Sub(f.good.fetchedAt) > ttl || f.good.epoch != epoch) {
		f.good = nil
	}

	p := &feedPart{err: r.err, epoch: epoch}
	switch {
	case r.err == nil:
		p.state, p.fetchedAt, p.header, p.rows = ClusterOK, now, r.header, r.rows
		f.good = p
	case r.skipped:
		f.good = nil
		p.state = ClusterSkipped
	case r.denied:
		f.good = nil
		p.state = ClusterDenied
	case f.good != nil:
		p.state, p.fetchedAt, p.header, p.rows = ClusterStale, f.good.fetchedAt, f.good.header, f.good.rows
	default:
		p.state = ClusterFailed
	}

	prev := f.part.Load()
	if prev == nil {
		p.ver, p.hver = nextVersion(), nextVersion()
	} else {
		p.ver, p.hver = prev.ver, prev.hver
		both := prev.contributes() && p.contributes()
		switch {
		case !prev.contributes() && !p.contributes():
		case both && prev.epoch == p.epoch:
			if changed, deleted := diffRows(prev.rows, p.rows); len(changed)+len(deleted) == 0 {
				p.rows = prev.rows
			} else {
				p.delta = &delta{from: prev.ver, changed: changed, deleted: deleted}
				p.ver = nextVersion()
			}
		default:
			p.ver = nextVersion()
		}
		if both && !prev.header.Diff(p.header) {
			p.header = prev.header
		} else if p.contributes() || prev.contributes() {
			p.hver = nextVersion()
		}
	}
	if p.state == ClusterFailed || p.state == ClusterStale {
		slog.Debug("Cluster listing failed",
			slogs.GVR, f.t.gvr,
			slogs.Cluster, string(f.name),
			slogs.Error, p.err,
		)
	}
	f.part.Store(p)

	if prev == nil || p.ver != prev.ver {
		return true
	}
	a, b := prev.status(""), p.status("")

	return !a.same(&b)
}

// versions numbers the rows and headers of the parts of every feed: a feed that
// is started again for a session does not begin where the one it replaces did,
// or what was kept of the old one would be taken for what the new one lists.
var versions atomic.Uint64

func nextVersion() uint64 {
	return versions.Add(1)
}

// diffRows returns the ids of the rows of next that are new or differ from
// those of prev, and the ids of the rows of prev that next lacks, in one pass.
// The order of the rows is not looked at: a table keeps the rows where they are.
func diffRows(prev, next model1.Rows) (changed, deleted []string) {
	// A listing mostly returns the rows it returned before, in the same order:
	// those are compared in place, and only what follows the first row out of
	// place pays for an index.
	lead := 0
	for lead < len(prev) && lead < len(next) && prev[lead].ID == next[lead].ID {
		if rowDiffers(&prev[lead], &next[lead]) {
			changed = append(changed, next[lead].ID)
		}
		lead++
	}
	if lead == len(prev) && lead == len(next) {
		return changed, nil
	}

	index := make(map[string]int, len(prev))
	for i := range prev {
		index[prev[i].ID] = i
	}
	seen := make([]bool, len(prev))
	for i := range next {
		n := &next[i]
		j, ok := index[n.ID]
		if !ok {
			changed = append(changed, n.ID)
			continue
		}
		seen[j] = true
		if i < lead {
			continue // Compared in place already.
		}
		if rowDiffers(&prev[j], n) {
			changed = append(changed, n.ID)
		}
	}
	for i := range prev {
		if !seen[i] && index[prev[i].ID] == i {
			deleted = append(deleted, prev[i].ID)
		}
	}

	return changed, deleted
}

// rowDiffers tells whether a table would paint n differently from o.
func rowDiffers(o, n *model1.Row) bool {
	return o.Cluster != n.Cluster || !o.Age.Equal(n.Age) || !o.Fields.Equal(n.Fields)
}

// take hands over the feeds. Guarded by mx.
func (fs *fanState) take() []*clusterFeed {
	feeds := make([]*clusterFeed, 0, len(fs.feeds))
	for _, f := range fs.feeds {
		feeds = append(feeds, f)
	}
	fs.feeds = nil

	return feeds
}

// goLive tells the feeds of the table to list on their own, until ctx ends.
func (fs *fanState) goLive(ctx context.Context) *liveRun {
	fs.mx.Lock()
	defer fs.mx.Unlock()

	if fs.run == nil || fs.run.ctx != ctx {
		fs.run = &liveRun{ctx: ctx}
	}

	return fs.run
}

// endLive stops the feeds, unless the table is watched again meanwhile.
func (fs *fanState) endLive(run *liveRun) {
	fs.mx.Lock()
	var feeds []*clusterFeed
	if fs.run == run {
		fs.run = nil
		feeds = fs.take()
	}
	fs.mx.Unlock()

	stopFeeds(feeds)
}

// watched tells if the feeds list on their own.
func (fs *fanState) watched() bool {
	fs.mx.Lock()
	defer fs.mx.Unlock()

	return fs.run != nil
}

// reconcileFeeds returns the feeds of the sessions, in order. It stops the
// feeds of the clusters that are not listed anymore, and starts those that
// are not running if the table is watched.
func (fs *fanState) reconcileFeeds(t *Table, ss []*fleet.Session) []*clusterFeed {
	fs.mx.Lock()
	if fs.feeds == nil {
		fs.feeds = make(map[fleet.ClusterName]*clusterFeed, len(ss))
	}
	keep := make(map[fleet.ClusterName]*fleet.Session, len(ss))
	for _, s := range ss {
		keep[s.Name()] = s
	}
	var gone []*clusterFeed
	for n, f := range fs.feeds {
		if s, ok := keep[n]; !ok || s != f.sess {
			gone = append(gone, f)
			delete(fs.feeds, n)
		}
	}
	feeds := make([]*clusterFeed, len(ss))
	for i, s := range ss {
		f, ok := fs.feeds[s.Name()]
		if !ok {
			f = newFeed(t, s)
			fs.feeds[s.Name()] = f
		}
		feeds[i] = f
	}
	run := fs.run
	fs.mx.Unlock()

	stopFeeds(gone)
	if run != nil {
		for _, f := range feeds {
			f.start(run.ctx)
		}
	}

	return feeds
}
