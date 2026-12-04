// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"context"
	"log/slog"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/slogs"
)

const (
	// leadDelay is how long an idle table waits for the other changes of a
	// burst to arrive before it refreshes.
	leadDelay = 10 * time.Millisecond
	// minInterval is the least time between two refreshes asked for by changes,
	// and maxInterval how long it grows to when a refresh is slow.
	minInterval = 50 * time.Millisecond
	maxInterval = 150 * time.Millisecond
)

// TableChange tells what a published table differs in from the one published
// before it.
type TableChange struct {
	// Reset is set when the table has to be taken as a whole: its first
	// publication, a new header, namespace or view setting, or too many rows
	// changed to be worth listing.
	Reset bool
	// Changed holds the ids of the rows that were added or changed, and Deleted
	// the ids of those that were removed. Both are empty on a Reset.
	Changed, Deleted []string
}

// TableDeltaListener is optionally implemented by table listeners that apply
// changes incrementally. They are told of data through TableDataDelta instead
// of TableDataChanged. Empty tables are still told through TableNoData.
type TableDeltaListener interface {
	// TableDataDelta notifies the model data changed, and how.
	TableDataDelta(*model1.TableData, TableChange)
}

// subscriber is what a factory offers to be woken by changes of the objects it
// watches, see watch.Factory.
type subscriber interface {
	Subscribe(gvr *client.GVR, ns string, fn func(key string)) (cancel func(), err error)
	// SubscribeMeta is told of the changes of the objects from a watch of their
	// metadata, once it synced, and with an empty key when it did.
	SubscribeMeta(gvr *client.GVR, ns string, fn func(key string)) (cancel func(), synced func() bool, err error)
	// Generation changes when the factory drops its informers, and the
	// subscriptions with them.
	Generation() uint64
}

// subKey identifies a subscription: what is watched, where, and which life of
// the factory it was made in.
type subKey struct {
	f   subscriber
	gvr string
	ns  string
	gen uint64
	// meta is set for a watch of the metadata of the objects.
	meta bool
}

// pendingChange accumulates what changed in the table since it was last
// published. Guarded by Table.pendMx.
type pendingChange struct {
	reset            bool
	changed, deleted map[string]struct{}
}

// Kick asks the table updater for a refresh. Calls made while one is already
// asked for are absorbed, so it is cheap to call it for every event.
func (t *Table) Kick() {
	select {
	case t.wake <- struct{}{}:
	default:
	}
}

// note records what a reconciliation changed.
func (t *Table) note(changed, deleted []string) {
	t.version.Add(1)
	if len(changed)+len(deleted) == 0 {
		return
	}
	limit := t.data.RowCount() / 4

	t.pendMx.Lock()
	defer t.pendMx.Unlock()

	p := &t.pend
	if p.reset {
		return
	}
	if len(changed)+len(deleted)+len(p.changed)+len(p.deleted) > limit {
		p.reset, p.changed, p.deleted = true, nil, nil
		return
	}
	if p.changed == nil {
		p.changed, p.deleted = make(map[string]struct{}), make(map[string]struct{})
	}
	for _, id := range changed {
		p.changed[id] = struct{}{}
		delete(p.deleted, id)
	}
	for _, id := range deleted {
		p.deleted[id] = struct{}{}
		delete(p.changed, id)
	}
}

// noteReset records that the table has to be taken as a whole.
func (t *Table) noteReset() {
	t.version.Add(1)

	t.pendMx.Lock()
	t.pend = pendingChange{reset: true}
	t.pendMx.Unlock()
}

// takeChange returns what changed since the last call.
func (t *Table) takeChange() TableChange {
	t.pendMx.Lock()
	p := t.pend
	t.pend = pendingChange{}
	t.pendMx.Unlock()

	chg := TableChange{Reset: p.reset}
	for id := range p.changed {
		chg.Changed = append(chg.Changed, id)
	}
	for id := range p.deleted {
		chg.Deleted = append(chg.Deleted, id)
	}

	return chg
}

// refreshInterval returns the least time between two refreshes asked for by
// changes, given how long the last one took: the slower, the sparser.
func refreshInterval(took time.Duration) time.Duration {
	return min(max(4*took, minInterval), maxInterval)
}

// settle waits before a refresh asked for by a change: briefly for the rest of
// a burst when the table was idle, until the minimum interval since the last
// refresh passed when it was not. Changes that come meanwhile are absorbed:
// the refresh that follows sees what they are about, so a change is shown
// within the interval whatever the rate of changes. It returns false if ctx
// ended.
func (t *Table) settle(ctx context.Context) bool {
	return settle(ctx, t.wake, time.Duration(t.passTook.Load()), time.Unix(0, t.passEnd.Load()))
}

// settle waits before a refresh asked for through wake, given how long the last
// one took and when it ended.
func settle(ctx context.Context, wake <-chan struct{}, took time.Duration, end time.Time) bool {
	wait := max(leadDelay, refreshInterval(took)-time.Since(end))
	tm := time.NewTimer(wait)
	defer tm.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-tm.C:
	}
	select {
	case <-wake:
	default:
	}

	return true
}

// listNamespace returns the namespace the table is listed in.
func (t *Table) listNamespace() string {
	ns := client.CleanseNamespace(t.data.GetNamespace())
	if client.IsClusterScoped(ns) {
		return client.BlankNamespace
	}

	return ns
}

// changeWatch keeps a table woken by what it lists. Each updater has its own,
// so one that is stopping can't drop what the next one subscribed to.
type changeWatch struct {
	t    *Table
	subs map[subKey]func()
	// want tells what to watch, and kick is called when it changes.
	want func(context.Context) map[subKey]*client.GVR
	kick func()
	// gate counts the changes the watches of metadata tell of.
	gate *changeGate
}

// update subscribes to the informers the listing of the table reads from, on
// every cluster it lists, and drops the subscriptions that no longer apply.
// What can't be subscribed to is left to the timer.
func (w *changeWatch) update(ctx context.Context) {
	want := w.want(ctx)
	for k, cancel := range w.subs {
		if _, ok := want[k]; ok {
			continue
		}
		w.drop(k, cancel)
	}
	for k, gvr := range want {
		if _, ok := w.subs[k]; ok {
			continue
		}
		var (
			cancel func()
			err    error
		)
		if k.meta {
			var synced func() bool
			cancel, synced, err = k.f.SubscribeMeta(gvr, k.ns, func(key string) {
				if key != "" {
					w.gate.events.Add(1)
				}
				w.kick()
			})
			if err == nil {
				w.gate.add(k, synced)
			}
		} else {
			cancel, err = k.f.Subscribe(gvr, k.ns, func(string) { w.kick() })
		}
		if err != nil {
			// Not retried until what is watched changes: the timer covers it.
			slog.Debug("Unable to watch resource", slogs.GVR, gvr, slogs.Namespace, k.ns, slogs.Error, err)
		}
		w.subs[k] = cancel
		w.t.nsubs.Add(1)
	}
}

// close drops every subscription.
func (w *changeWatch) close() {
	for k, cancel := range w.subs {
		w.drop(k, cancel)
	}
}

func (w *changeWatch) drop(k subKey, cancel func()) {
	if cancel != nil {
		cancel()
	}
	delete(w.subs, k)
	if k.meta {
		w.gate.remove(k)
	}
	w.t.nsubs.Add(-1)
}

// wanted returns what the table is to watch in ctx.
func (t *Table) wanted(ctx context.Context) map[subKey]*client.GVR {
	if err, ok := ctx.Value(internal.KeyUnavailable).(error); ok && err != nil {
		return nil
	}
	if t.instance != "" {
		return nil
	}

	if t.fanoutSessions(ctx) != nil {
		// Each cluster of a fleet is watched by its own feed.
		return nil
	}
	want := make(map[subKey]*client.GVR)
	if f, ok := ctx.Value(internal.KeyFactory).(dao.Factory); ok {
		t.wantFrom(ctx, f, want)
	}

	return want
}

// wantedFrom returns what the table is to watch on a cluster of a fleet, if it
// is ready and has the resource.
func (t *Table) wantedFrom(ctx context.Context, s *fleet.Session) map[subKey]*client.GVR {
	want := make(map[subKey]*client.GVR)
	f := s.Factory()
	if f == nil || s.Health() != fleet.Ready {
		return want
	}
	if _, err := s.Meta().MetaFor(t.gvr); err != nil {
		return want
	}
	t.wantFrom(ctx, f, want)

	return want
}

// wantFrom adds what the table lists from a factory to want, if the factory
// can tell of changes and the resource is fed by informers.
func (t *Table) wantFrom(ctx context.Context, f dao.Factory, want map[subKey]*client.GVR) {
	sub, ok := f.(subscriber)
	if !ok {
		return
	}
	meta := resourceMeta(t.gvr)
	w, ok := meta.DAO.(dao.Watched)
	if !ok {
		return
	}
	meta.DAO.Init(f, t.gvr)

	ns := t.listNamespace()
	gen := sub.Generation()
	for _, g := range w.WatchedGVRs(ctx) {
		n := ns
		if g.AllNamespaces {
			n = client.BlankNamespace
		}
		want[subKey{f: sub, gvr: g.GVR.String(), ns: n, gen: gen, meta: g.Metadata}] = g.GVR
	}
}
