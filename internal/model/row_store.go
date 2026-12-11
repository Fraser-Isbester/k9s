// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/fleetgroup"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/watch"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
)

// EventKind identifies the type of an incremental ObjectEvent.
type EventKind uint8

const (
	// EventAdd indicates a newly created object.
	EventAdd EventKind = iota
	// EventUpdate indicates an updated object.
	EventUpdate
	// EventDelete indicates a deleted object.
	EventDelete
	// EventReset indicates a full resync/replacement for a cluster.
	EventReset
)

// ObjectEvent carries a single object mutation from the watch layer into RowStore.
type ObjectEvent struct {
	Cluster string
	Key     string
	Kind    EventKind
	Object  runtime.Object
}

// WatchEventSubscriber matches watch.Factory.SubscribeEvents from internal/watch.
type WatchEventSubscriber interface {
	SubscribeEvents(gvr *client.GVR, ns string, fn func(watch.ObjectEvent)) (cancel func(), err error)
}

// Scope unifies single-cluster and multi-cluster table views:
// a single cluster is simply a 1-element fleet.
type Scope struct {
	GVR           *client.GVR
	Namespace     string
	Clusters      []string
	Qualified     bool // true when rows carry cluster-qualified IDs and a CLUSTER column
	Instance      string
	LabelSelector labels.Selector
	ViewSetting   *config.ViewSetting
	GroupSpec     *fleetgroup.Spec
}

// IsFleet reports whether this scope spans multiple clusters or is explicitly qualified.
func (s *Scope) IsFleet() bool {
	return s.Qualified || len(s.Clusters) > 1
}

type objKey struct {
	cluster string
	key     string
}

type clusterStateUpdate struct {
	cluster string
	state   ClusterState
	err     error
}

// RowStore is a single-writer, event-driven reactive store for table rows.
// It consumes coalesced ObjectEvent deltas in O(1) per changed object (no full-table
// list+diff on every event) and publishes immutable TableSnapshot values via
// atomic.Pointer so UI reads require zero locks.
type RowStore struct {
	scope    Scope
	renderer model1.Renderer
	hold     time.Duration

	// Single-writer coalescing queue: producers push under qmx (O(1) map write)
	// and signal wake without blocking. The writer goroutine drains in batches.
	qmx    sync.Mutex
	queue  map[objKey]ObjectEvent
	states []clusterStateUpdate
	wake   chan struct{}

	// Published immutable snapshot (zero-lock read path).
	snap atomic.Pointer[TableSnapshot]

	// Lifecycle management.
	lmx    sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}

	// Writer-owned mutable state (never touched outside the writer goroutine).
	data         *model1.TableData
	header       model1.Header
	clusterState map[string]ClusterStatus
	// ids is the id each object was rendered with, by its key. Owned by the writer.
	ids          map[objKey]string
	clusterOrder []string
	version      uint64
	lastDeltaAt  time.Time
	onSnapshot   func(*TableSnapshot, TableChange)
}

// NewRowStore creates a RowStore for the given unified Scope and Renderer.
// An initial snapshot with Syncing: true is published immediately so callers
// can read Snapshot() / SyncStatus() without blocking.
func NewRowStore(scope *Scope, renderer model1.Renderer, onSnapshot func(*TableSnapshot, TableChange)) *RowStore {
	td := model1.NewTableData(scope.GVR)
	td.Reset(scope.Namespace)
	var hdr model1.Header
	if renderer != nil {
		hdr = renderer.Header(scope.Namespace)
		if scope.IsFleet() && len(hdr) > 0 {
			hdr = withSingleClusterCol(hdr)
		}
		td.SetHeader(scope.Namespace, hdr)
	}

	clusters := slices.Clone(scope.Clusters)
	if len(clusters) == 0 {
		clusters = []string{""}
	}
	cstate := make(map[string]ClusterStatus, len(clusters))
	statuses := make([]ClusterStatus, len(clusters))
	for i, c := range clusters {
		cs := ClusterStatus{Cluster: c, State: ClusterPending}
		cstate[c] = cs
		statuses[i] = cs
	}

	st, staleSet := syncStatusFromClusters(statuses, time.Time{})
	rs := &RowStore{
		scope:        *scope,
		renderer:     renderer,
		hold:         2 * time.Second,
		queue:        make(map[objKey]ObjectEvent),
		wake:         make(chan struct{}, 1),
		data:         td,
		header:       hdr,
		clusterState: cstate,
		clusterOrder: clusters,
		onSnapshot:   onSnapshot,
	}
	rs.snap.Store(&TableSnapshot{
		Version:    0,
		Data:       td.Fork(),
		SyncStatus: st,
		Clusters:   statuses,
		StaleSet:   staleSet,
		UpdatedAt:  time.Now(),
	})

	return rs
}

// BindWatchFactory subscribes the RowStore to a watch.Factory's ObjectEvent stream
// for the given cluster, translating watch.ObjectEvent into coalesced RowStore deltas.
func (rs *RowStore) BindWatchFactory(cluster string, sub WatchEventSubscriber) (func(), error) {
	return sub.SubscribeEvents(rs.scope.GVR, rs.scope.Namespace, func(ev watch.ObjectEvent) {
		var kind EventKind
		switch ev.Type {
		case watch.EventAdd:
			kind = EventAdd
		case watch.EventUpdate:
			kind = EventUpdate
		case watch.EventDelete:
			kind = EventDelete
		}
		rs.Push(ObjectEvent{
			Cluster: cluster,
			Key:     ev.Key,
			Kind:    kind,
			Object:  ev.Object,
		})
	})
}

// Start launches the single-writer goroutine. It never blocks on network/cache sync.
func (rs *RowStore) Start(ctx context.Context) {
	rs.lmx.Lock()
	defer rs.lmx.Unlock()

	if rs.done != nil {
		return
	}
	wctx, cancel := context.WithCancel(ctx)
	rs.cancel = cancel
	rs.done = make(chan struct{})
	go rs.run(wctx, rs.done)
}

// Stop terminates the writer goroutine and waits for it to exit cleanly.
func (rs *RowStore) Stop() {
	rs.lmx.Lock()
	cancel, done := rs.cancel, rs.done
	rs.cancel, rs.done = nil, nil
	rs.lmx.Unlock()

	if cancel != nil {
		cancel()
		<-done
	}
}

// Snapshot returns the latest immutable TableSnapshot with zero locks.
func (rs *RowStore) Snapshot() *TableSnapshot {
	return rs.snap.Load()
}

// SyncStatus returns the latest SyncStatus with zero locks.
func (rs *RowStore) SyncStatus() SyncStatus {
	if s := rs.snap.Load(); s != nil {
		return s.SyncStatus
	}
	return SyncStatus{}
}

// Push enqueues a single ObjectEvent into the coalescing queue (non-blocking).
// Multiple updates to the same (Cluster, Key) before the writer drains coalesce
// in O(1), keeping only the latest event.
func (rs *RowStore) Push(ev ObjectEvent) {
	rs.qmx.Lock()
	rs.queue[objKey{cluster: ev.Cluster, key: ev.Key}] = ev
	rs.qmx.Unlock()
	rs.signal()
}

// PushBatch enqueues multiple ObjectEvents into the coalescing queue.
func (rs *RowStore) PushBatch(evs []ObjectEvent) {
	if len(evs) == 0 {
		return
	}
	rs.qmx.Lock()
	for i := range evs {
		ev := evs[i]
		rs.queue[objKey{cluster: ev.Cluster, key: ev.Key}] = ev
	}
	rs.qmx.Unlock()
	rs.signal()
}

// SetClusterState records a cluster health/sync state transition (non-blocking).
func (rs *RowStore) SetClusterState(cluster string, state ClusterState, err error) {
	rs.qmx.Lock()
	rs.states = append(rs.states, clusterStateUpdate{cluster: cluster, state: state, err: err})
	rs.qmx.Unlock()
	rs.signal()
}

func (rs *RowStore) signal() {
	select {
	case rs.wake <- struct{}{}:
	default:
	}
}

func (rs *RowStore) drain() ([]ObjectEvent, []clusterStateUpdate) {
	rs.qmx.Lock()
	var evs []ObjectEvent
	if len(rs.queue) > 0 {
		evs = make([]ObjectEvent, 0, len(rs.queue))
		for _, ev := range rs.queue {
			evs = append(evs, ev)
		}
		clear(rs.queue)
	}
	var sts []clusterStateUpdate
	if len(rs.states) > 0 {
		sts = rs.states
		rs.states = nil
	}
	rs.qmx.Unlock()

	return evs, sts
}

func (rs *RowStore) run(ctx context.Context, done chan struct{}) {
	defer close(done)

	for {
		select {
		case <-ctx.Done():
			return
		case <-rs.wake:
			evs, sts := rs.drain()
			if len(evs) == 0 && len(sts) == 0 {
				continue
			}
			rs.applyBatch(evs, sts)
		}
	}
}

func (rs *RowStore) applyBatch(evs []ObjectEvent, sts []clusterStateUpdate) {
	now := time.Now()
	qualified := rs.scope.IsFleet()

	var (
		upserts model1.Rows
		deleted []string
	)
	for i := range evs {
		ev := &evs[i]
		ok := objKey{cluster: ev.Cluster, key: ev.Key}
		if ev.Kind == EventDelete {
			// The row is deleted by the id it was rendered with, which is not
			// always its key: a namespace is "team" to its informer and
			// "-/team" to its renderer.
			id, known := rs.ids[ok]
			if !known {
				id = ev.Key
				if qualified && ev.Cluster != "" {
					id = client.ClusterFQN(ev.Cluster, id)
				}
			}
			delete(rs.ids, ok)
			deleted = append(deleted, id)
			continue
		}
		if ev.Object == nil || rs.renderer == nil {
			continue
		}
		var row model1.Row
		if err := rs.renderer.Render(ev.Object, rs.scope.Namespace, &row); err != nil {
			continue
		}
		if row.ID == "" {
			row.ID = ev.Key
		}
		if qualified && ev.Cluster != "" {
			ff := make(model1.Fields, len(row.Fields)+1)
			ff[0] = ev.Cluster
			copy(ff[1:], row.Fields)
			row.Fields = ff
			row.ID = client.ClusterFQN(ev.Cluster, row.ID)
			row.Cluster = ev.Cluster
		}
		if rs.ids == nil {
			rs.ids = make(map[objKey]string)
		}
		rs.ids[ok] = row.ID
		upserts = append(upserts, row)
	}

	var changed, removed []string
	if len(upserts) > 0 || len(deleted) > 0 {
		if len(rs.header) == 0 && rs.renderer != nil {
			rs.header = rs.renderer.Header(rs.scope.Namespace)
			if qualified && len(rs.header) > 0 {
				rs.header = withSingleClusterCol(rs.header)
			}
			rs.data.SetHeader(rs.scope.Namespace, rs.header)
		}
		changed, removed = rs.data.Apply(upserts, deleted, now, rs.hold)
		if len(changed)+len(removed) > 0 {
			rs.lastDeltaAt = now
		}
	}

	stateChanged := rs.applyClusterStates(sts, now)

	if len(changed) == 0 && len(removed) == 0 && !stateChanged {
		return
	}

	statuses := make([]ClusterStatus, len(rs.clusterOrder))
	for i, c := range rs.clusterOrder {
		statuses[i] = rs.clusterState[c]
	}
	syncSt, staleSet := syncStatusFromClusters(statuses, rs.lastDeltaAt)

	rs.version++
	snap := &TableSnapshot{
		Version:    rs.version,
		Data:       rs.data.Fork(),
		SyncStatus: syncSt,
		Clusters:   statuses,
		StaleSet:   staleSet,
		UpdatedAt:  now,
	}
	rs.snap.Store(snap)

	if rs.onSnapshot != nil {
		rs.onSnapshot(snap, TableChange{Changed: changed, Deleted: removed})
	}
}

// applyClusterStates records the cluster states a batch carries and reports
// whether any of them differs from what was known.
func (rs *RowStore) applyClusterStates(sts []clusterStateUpdate, now time.Time) bool {
	changed := false
	for _, su := range sts {
		prev, exists := rs.clusterState[su.cluster]
		if !exists {
			rs.clusterOrder = append(rs.clusterOrder, su.cluster)
		}
		next := ClusterStatus{
			Cluster:   su.cluster,
			State:     su.state,
			Err:       su.err,
			FetchedAt: now,
		}
		if !exists || !prev.same(&next) {
			rs.clusterState[su.cluster] = next
			changed = true
		}
	}

	return changed
}

func withSingleClusterCol(h model1.Header) model1.Header {
	if h.ClusterColIndex() >= 0 {
		return h
	}
	out := make(model1.Header, 0, len(h)+1)
	out = append(out, model1.HeaderColumn{Name: model1.ClusterColName})
	out = append(out, h...)
	return out
}
