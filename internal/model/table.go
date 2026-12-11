// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	backoff "github.com/cenkalti/backoff/v4"
	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/slogs"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
)

const initRefreshRate = 300 * time.Millisecond

// TableListener represents a table model listener.
type TableListener interface {
	// TableNoData notifies listener no data was found.
	TableNoData(*model1.TableData)

	// TableDataChanged notifies the model data changed.
	TableDataChanged(*model1.TableData)

	// TableLoadFailed notifies the load failed.
	TableLoadFailed(error)
}

// Table represents a table model.
type Table struct {
	gvr           *client.GVR
	data          *model1.TableData
	listeners     []TableListener
	inUpdate      int32
	refreshRate   time.Duration
	instance      string
	labelSelector labels.Selector
	mx            sync.RWMutex
	vs            *config.ViewSetting
	// retryBound caps a single backoff retry cycle. Zero means default.
	retryBound time.Duration
	// fanoutTimeout and staleTTL tune fleet fan-out. Zero means derived from
	// the refresh rate.
	fanoutTimeout, staleTTL time.Duration
	fan                     fanState
	// reconcileMx serializes reconciliations: they may be asked for by the
	// updater and by view setting changes at once, and the render cache has
	// one owner at a time.
	reconcileMx sync.Mutex
	// rc holds the rows of the objects last listed, and epoch what they
	// were rendered for. Owned by reconcile.
	rc    *model1.RenderCache
	src   listSource
	epoch string

	// wake asks the updater for a refresh, see Kick.
	wake chan struct{}
	// passTook is how long the last refresh of the updater took, in ns, and
	// passEnd when it ended, in ns since the epoch.
	passTook, passEnd atomic.Int64
	// nsubs is how many informers the updaters are woken by.
	nsubs atomic.Int32
	// pend is what changed since the table was last published, and version
	// counts the changes made to the data. Both are fed by reconciliations.
	pendMx  sync.Mutex
	pend    pendingChange
	version atomic.Uint64
	// published tells what listeners were last given: held by whoever refreshes.
	published bool
	pubNS     string
	pubHdr    model1.Header
	// failed is set when listeners were told that loading failed, or loading
	// owed is set when a refresh that had to be published was dropped.
	owed atomic.Bool
	// failed between publications: what follows is published whatever changed.
	failed atomic.Bool
	// snap is the immutable table snapshot published atomically for zero-lock UI reads.
	snap       atomic.Pointer[TableSnapshot]
	lastSyncSt atomic.Pointer[SyncStatus]
}

// NewTable returns a new table model.
func NewTable(gvr *client.GVR) *Table {
	td := model1.NewTableData(gvr)
	t := &Table{
		gvr:         gvr,
		data:        td,
		refreshRate: 2 * time.Second,
		rc:          model1.NewRenderCache(),
		wake:        make(chan struct{}, 1),
		fan:         fanState{sig: make(chan struct{}, 1)},
	}
	t.snap.Store(&TableSnapshot{
		Version:   0,
		Data:      td.Fork(),
		UpdatedAt: time.Now(),
	})

	return t
}

func (t *Table) SetViewSetting(ctx context.Context, vs *config.ViewSetting) {
	t.mx.Lock()
	t.vs = vs
	t.mx.Unlock()

	if ctx != context.Background() {
		// Non-blocking: publish syncing state immediately and wake the background updater.
		t.markSyncing()
		t.Kick()
	}
}

// SetLabelSelector sets the labels selector.
func (t *Table) SetLabelSelector(sel labels.Selector) {
	t.mx.Lock()
	defer t.mx.Unlock()

	t.labelSelector = sel
}

// GetLabelSelector sets the labels selector.
func (t *Table) GetLabelSelector() labels.Selector {
	t.mx.Lock()
	defer t.mx.Unlock()

	return t.labelSelector
}

// SetInstance sets a single entry table.
func (t *Table) SetInstance(path string) {
	t.instance = path
}

// AddListener adds a new model listener.
func (t *Table) AddListener(l TableListener) {
	t.mx.Lock()
	defer t.mx.Unlock()

	t.listeners = append(t.listeners, l)
}

// RemoveListener delete a listener from the list.
func (t *Table) RemoveListener(l TableListener) {
	victim := -1
	for i, lis := range t.listeners {
		if lis == l {
			victim = i
			break
		}
	}

	if victim >= 0 {
		t.mx.Lock()
		t.listeners = append(t.listeners[:victim], t.listeners[victim+1:]...)
		t.mx.Unlock()
	}
}

// Watch initiates model updates without blocking on network or cache sync:
// it immediately publishes a snapshot with Syncing: true and starts the
// background updater goroutine.
func (t *Table) Watch(ctx context.Context) error {
	if err, ok := ctx.Value(internal.KeyUnavailable).(error); ok && err != nil {
		t.resetFanout()
		t.emptyData(nil)
		t.noteReset()
		return err
	}
	t.fan.goLive(ctx)
	t.publishInitialSyncing(ctx)
	go t.updater(ctx)

	return nil
}

// Refresh updates the table content.
func (t *Table) Refresh(ctx context.Context) error {
	return t.refresh(syncMode(ctx), true)
}

// Get returns a resource instance if found, else an error.
func (t *Table) Get(ctx context.Context, path string) (runtime.Object, error) {
	meta, path, err := getRoutedMeta(ctx, t.gvr, path)
	if err != nil {
		return nil, err
	}

	return meta.DAO.Get(ctx, path)
}

// Delete deletes a resource.
func (t *Table) Delete(ctx context.Context, path string, propagation *metav1.DeletionPropagation, grace dao.Grace) error {
	meta, path, err := getRoutedMeta(ctx, t.gvr, path)
	if err != nil {
		return err
	}

	nuker, ok := meta.DAO.(dao.Nuker)
	if !ok {
		return fmt.Errorf("no nuker for %q", meta.DAO.GVR())
	}

	return nuker.Delete(ctx, path, propagation, grace)
}

// GetNamespace returns the model namespace.
func (t *Table) GetNamespace() string {
	return t.data.GetNamespace()
}

// SetNamespace sets up model namespace.
func (t *Table) SetNamespace(ns string) {
	t.emptyData(&ns)
	t.noteReset()
}

// InNamespace checks if current namespace matches desired namespace.
func (t *Table) InNamespace(ns string) bool {
	return t.data.GetNamespace() == ns && !t.data.Empty()
}

// SetRefreshRate sets model refresh duration.
func (t *Table) SetRefreshRate(d time.Duration) {
	t.refreshRate = d
}

// ClusterWide checks if resource is scope for all namespaces.
func (t *Table) ClusterWide() bool {
	return client.IsClusterWide(t.data.GetNamespace())
}

// Empty returns true if no model data.
func (t *Table) Empty() bool {
	return t.data.Empty()
}

// RowCount returns the row count.
func (t *Table) RowCount() int {
	return t.data.RowCount()
}

// Peek returns model data.
func (t *Table) Peek() *model1.TableData {
	t.mx.RLock()
	defer t.mx.RUnlock()

	return t.data.Fork()
}

// LoadSnapshot returns the latest immutable TableSnapshot with zero locks.
func (t *Table) LoadSnapshot() *TableSnapshot {
	return t.snap.Load()
}

// SyncStatus returns the latest SyncStatus with zero locks.
func (t *Table) SyncStatus() SyncStatus {
	if s := t.snap.Load(); s != nil {
		return s.SyncStatus
	}
	return SyncStatus{}
}

// Snapshot returns the table as of its last change. It is shared: callers must
// not modify it, Peek returns a table of their own.
func (t *Table) Snapshot() *model1.TableData {
	v := t.version.Load()
	if s := t.snap.Load(); s != nil && s.Version == v {
		return s.Data
	}
	data := t.Peek()
	t.publishSnapshot(v, data, t.ClusterStatuses(), false)

	return data
}

func (t *Table) publishInitialSyncing(ctx context.Context) {
	ss := t.fanoutSessions(ctx)
	var statuses []ClusterStatus
	if len(ss) > 0 {
		statuses = make([]ClusterStatus, len(ss))
		for i, s := range ss {
			statuses[i] = ClusterStatus{Cluster: string(s.Name()), State: ClusterPending}
		}
	}
	// A table that is not merged across clusters has no clusters to count:
	// it is only told to be syncing.
	t.publishSnapshot(t.version.Load(), t.Peek(), statuses, true)
}

func (t *Table) markSyncing() {
	cur := t.snap.Load()
	if cur == nil {
		return
	}
	next := *cur
	next.SyncStatus.Syncing = true
	next.UpdatedAt = time.Now()
	t.snap.Store(&next)
	t.maybeFireSyncStatus(next.SyncStatus)
}

func (t *Table) publishSnapshot(ver uint64, data *model1.TableData, statuses []ClusterStatus, forceSyncing bool) {
	now := time.Now()
	var (
		syncSt   SyncStatus
		staleSet map[string]struct{}
	)
	if len(statuses) > 0 {
		syncSt, staleSet = syncStatusFromClusters(statuses, now)
	} else {
		// Not merged across clusters: there is no tally of clusters to tell,
		// not even 1/1, which would read as one cluster on a fleet-wide view.
		syncSt = SyncStatus{LastDeltaAt: now}
	}
	if forceSyncing {
		syncSt.Syncing = true
	}
	snap := &TableSnapshot{
		Version:    ver,
		Data:       data,
		SyncStatus: syncSt,
		Clusters:   statuses,
		StaleSet:   staleSet,
		UpdatedAt:  now,
	}
	t.snap.Store(snap)
	t.maybeFireSyncStatus(syncSt)
}

// publishStatus tells how the clusters are doing over the table that is
// already published: its rows and version are left as they are. A table of one
// cluster has no statuses of its own: what it was told as, loading included,
// stands until its rows are published.
func (t *Table) publishStatus() {
	cur := t.snap.Load()
	statuses := t.ClusterStatuses()
	if cur == nil {
		return
	}
	if len(statuses) == 0 {
		// A table of one cluster that was marked syncing for a change that
		// moved no row, a sort say, has no rows to publish to settle it.
		if cur.SyncStatus.Syncing {
			next := *cur
			next.SyncStatus.Syncing, next.UpdatedAt = false, time.Now()
			t.snap.Store(&next)
			t.maybeFireSyncStatus(next.SyncStatus)
		}
		return
	}
	now := time.Now()
	st, stale := syncStatusFromClusters(statuses, cur.SyncStatus.LastDeltaAt)
	if cur.SyncStatus.Equal(st) {
		return
	}
	next := *cur
	next.SyncStatus, next.Clusters, next.StaleSet, next.UpdatedAt = st, statuses, stale, now
	t.snap.Store(&next)
	t.maybeFireSyncStatus(st)
}

func (t *Table) maybeFireSyncStatus(st SyncStatus) {
	if prev := t.lastSyncSt.Load(); prev != nil && prev.Equal(st) {
		return
	}
	cp := st
	t.lastSyncSt.Store(&cp)

	t.mx.RLock()
	ll := t.listeners
	t.mx.RUnlock()
	for _, l := range ll {
		if sl, ok := l.(SyncStatusListener); ok {
			sl.TableSyncStatusChanged(st)
		}
	}
}

// FindRow returns a copy of the row of the given id, if the table has it.
func (t *Table) FindRow(id string) (model1.RowEvent, bool) {
	re, ok := t.data.FindRow(id)
	if !ok {
		return model1.RowEvent{}, false
	}

	return re.Clone(), true
}

// Header returns a copy of the table header.
func (t *Table) Header() model1.Header {
	return t.data.GetHeader().Clone()
}

func (t *Table) updater(ctx context.Context) {
	bf := backoff.NewExponentialBackOff()
	bound := t.retryBound
	if bound <= 0 {
		bound = maxReaderRetryInterval
	}
	bf.InitialInterval, bf.MaxElapsedTime = initRefreshRate, bound
	cw := &changeWatch{t: t, subs: make(map[subKey]func()), gate: new(changeGate), want: t.wanted, kick: t.Kick}
	defer cw.close()
	t.src.gate.Store(cw.gate)
	defer t.src.gate.CompareAndSwap(cw.gate, nil)
	run := t.fan.goLive(ctx)
	defer t.fan.endLive(run)

	// The timer is the safety net: it brings the table up to date at least every
	// refresh rate. Fire immediately on start so Watch() stays non-blocking while
	// initial data loads right away.
	slow := time.NewTimer(0)
	defer slow.Stop()
	first := true
	for {
		cw.update(ctx)
		select {
		case <-ctx.Done():
			return
		case <-slow.C:
		case <-t.wake:
			if !first && !t.settle(ctx) {
				return
			}
		}

		began := time.Now()
		// The first refresh waits, here and not in Watch, for the first of
		// the clusters to answer: a table that is loading is not an empty one.
		force, rctx := first, ctx
		if first {
			rctx = firstPaint(ctx)
		}
		first = false
		err := backoff.Retry(func() error {
			if err := t.refresh(rctx, force); err != nil {
				slog.Error("Refresh failed", slogs.GVR, t.gvr, slogs.Error, err)
				return err
			}
			return nil
		}, backoff.WithContext(bf, ctx))
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			// Keep the loop alive: the next tick retries and the table
			// recovers on its own once listing succeeds again.
			slog.Warn("Reconciler gave up, will retry", slogs.Error, err)
			t.failed.Store(true)
			t.fireTableLoadFailed(err)
		}
		t.passTook.Store(int64(time.Since(began)))
		t.passEnd.Store(time.Now().UnixNano())

		if !slow.Stop() {
			select {
			case <-slow.C:
			default:
			}
		}
		slow.Reset(t.refreshRate)
	}
}

// refresh brings the table up to date and tells the listeners if it changed, or
// always if force is set.
func (t *Table) refresh(ctx context.Context, force bool) error {
	if !atomic.CompareAndSwapInt32(&t.inUpdate, 0, 1) {
		slog.Debug("Dropping update...")
		// Whoever is refreshing may have listed before what woke us up, and
		// what it publishes may be nothing: a refresh that was to be published
		// anyway still is.
		if force {
			t.owed.Store(true)
		}
		t.Kick()
		return nil
	}
	defer atomic.StoreInt32(&t.inUpdate, 0)

	if err := t.reconcile(ctx); err != nil {
		t.publishEmptied()
		t.failed.Store(true)
		t.publishStatus()
		return err
	}
	// How the clusters are doing is told whether or not their rows changed: a
	// cluster turns stale, or ends its first list, without a row moving.
	if t.fan.holding.Load() {
		t.publishStatus()
		return nil
	}
	chg, ok := t.changes(force)
	if !ok {
		t.publishStatus()
		return nil
	}
	data := t.Peek()
	// The snapshot keeps a fork of its own: the listeners decorate theirs.
	t.publishSnapshot(t.version.Load(), data.Fork(), t.ClusterStatuses(), false)
	if data.RowCount() == 0 {
		t.fireNoData(data)
	} else {
		t.fireTableChanged(data, chg)
	}

	return nil
}

// changes returns what changed since the table was last published, and tells
// if it is to be published again. Owned by refresh.
func (t *Table) changes(force bool) (TableChange, bool) {
	chg := t.takeChange()
	hdr, ns := t.data.GetHeader(), t.data.GetNamespace()
	// An empty table is always told: views take the first as still loading
	// and say there is nothing only from the second.
	if owed := t.owed.Swap(false); owed || t.data.RowCount() == 0 || force || !t.published || t.failed.Load() || ns != t.pubNS || hdr.Diff(t.pubHdr) {
		chg = TableChange{Reset: true}
	}
	if !chg.Reset && len(chg.Changed)+len(chg.Deleted) == 0 {
		return chg, false
	}
	t.published, t.pubNS, t.pubHdr = true, ns, hdr
	t.failed.Store(false)

	return chg, true
}

func (t *Table) list(ctx context.Context, a dao.Accessor) ([]runtime.Object, error) {
	factory, ok := ctx.Value(internal.KeyFactory).(dao.Factory)
	if !ok {
		return nil, fmt.Errorf("expected Factory in context but got %T", ctx.Value(internal.KeyFactory))
	}
	a.Init(factory, t.gvr)

	ctx, err := soleClusterSelector(ctx, factory)
	if err != nil {
		return nil, err
	}
	ctx = context.WithValue(ctx, internal.KeyLabels, t.listSelector(ctx))

	return a.List(ctx, t.listNamespace())
}

// soleClusterSelector resolves, for a listing of one cluster, the selector the
// object of a group has there. A fleet that shrank to one cluster under a view
// of a group's children is listed this way: without it the view would show
// everything in the namespace as if it hung from the object. A cluster that
// is none of the group's is refused, not listed whole.
func soleClusterSelector(ctx context.Context, f dao.Factory) (context.Context, error) {
	sels, ok := ctx.Value(internal.KeyClusterSelectors).(internal.ClusterSelectors)
	if !ok {
		return ctx, nil
	}
	if _, done := ctx.Value(internal.KeyClusterSelector).(labels.Selector); done {
		return ctx, nil
	}
	var cluster string
	if c := f.Client(); c != nil {
		cluster = c.ActiveContext()
	}
	selector, ok := sels[cluster]
	if !ok {
		return ctx, fmt.Errorf("cluster %q has none of what was selected", cluster)
	}
	sel, err := selector()
	if err != nil {
		return ctx, err
	}

	return context.WithValue(ctx, internal.KeyClusterSelector, sel), nil
}

// listSelector returns the labels a listing selects by. What the user filtered
// by has the last word, else the one a cluster of a group has of its own, see
// internal.ClusterSelector.
func (t *Table) listSelector(ctx context.Context) labels.Selector {
	sel := t.GetLabelSelector()
	if cs, ok := ctx.Value(internal.KeyClusterSelector).(labels.Selector); ok && cs != nil && (sel == nil || sel.Empty()) {
		return cs
	}

	return sel
}

func (t *Table) reconcile(ctx context.Context) error {
	t.reconcileMx.Lock()
	defer t.reconcileMx.Unlock()

	if err, ok := ctx.Value(internal.KeyUnavailable).(error); ok && err != nil {
		// What can't be served from its own cluster is never served from another.
		t.resetFanout()
		t.emptyData(nil)
		t.noteReset()

		return err
	}
	if ss := t.fanoutSessions(ctx); ss != nil {
		return t.reconcileFleet(ctx, ss)
	}
	t.resetFanout()

	var (
		oo  []runtime.Object
		err error
	)
	t.mx.RLock()
	vs := t.vs
	t.mx.RUnlock()
	meta := resourceMeta(t.gvr)
	if vs != nil {
		meta.DAO.SetIncludeObject(true)
	}
	ctx = context.WithValue(ctx, internal.KeyLabels, t.GetLabelSelector())
	if t.instance == "" {
		oo, err = t.listMemoized(ctx, meta.DAO, &t.src, vs != nil)
	} else {
		o, e := t.Get(ctx, t.instance)
		oo, err = []runtime.Object{o}, e
	}
	if err != nil {
		return err
	}
	meta.Renderer.SetViewSetting(vs)
	if e := renderEpoch(ctx, t.data.GetNamespace(), vs, t.instance); e != t.epoch {
		t.rc.Invalidate()
		t.epoch = e
	}

	changed, deleted, err := t.data.RenderCached(ctx, meta.Renderer, oo, t.rc, time.Now(), t.refreshRate)
	if err != nil {
		return err
	}
	t.note(changed, deleted)

	return nil
}

// renderEpoch identifies what the rows of a table are rendered for besides the
// objects: rows rendered for another epoch are not to be reused.
func renderEpoch(ctx context.Context, ns string, vs *config.ViewSetting, instance string) string {
	var b strings.Builder
	b.WriteString(ns)
	b.WriteByte(0)
	b.WriteString(instance)
	b.WriteByte(0)
	if vs != nil {
		b.WriteByte(1)
		for _, c := range vs.Columns {
			b.WriteString(c)
			b.WriteByte(0)
		}
	}
	path, _ := ctx.Value(internal.KeyPath).(string)
	b.WriteString(path)
	for _, k := range []internal.ContextKey{internal.KeyWithMetrics, internal.KeyHasMetrics, internal.KeyPodCounting} {
		fmt.Fprintf(&b, "|%v", ctx.Value(k))
	}

	return b.String()
}

func (t *Table) fireTableChanged(data *model1.TableData, chg TableChange) {
	var ll []TableListener
	t.mx.RLock()
	ll = t.listeners
	t.mx.RUnlock()

	for _, l := range ll {
		if dl, ok := l.(TableDeltaListener); ok {
			dl.TableDataDelta(data, chg)
			continue
		}
		l.TableDataChanged(data)
	}
}

func (t *Table) fireNoData(data *model1.TableData) {
	var ll []TableListener
	t.mx.RLock()
	ll = t.listeners
	t.mx.RUnlock()

	for _, l := range ll {
		l.TableNoData(data)
	}
}

// EmptiedListener is implemented by the listeners that are to be told that a
// table was emptied because its data could no longer be had, so that what they
// show is not taken for current. Others are told as of a table with no data.
type EmptiedListener interface {
	// TableEmptied notifies listener the table was emptied by a failure.
	TableEmptied(*model1.TableData)
}

func (t *Table) fireEmptied(data *model1.TableData) {
	var ll []TableListener
	t.mx.RLock()
	ll = t.listeners
	t.mx.RUnlock()

	for _, l := range ll {
		if e, ok := l.(EmptiedListener); ok {
			e.TableEmptied(data)
			continue
		}
		l.TableNoData(data)
	}
}

func (t *Table) fireTableLoadFailed(err error) {
	var ll []TableListener
	t.mx.RLock()
	ll = t.listeners
	t.mx.RUnlock()

	for _, l := range ll {
		l.TableLoadFailed(err)
	}
}
