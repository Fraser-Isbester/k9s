// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/fleetgroup"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
)

var (
	errNotReady   = errors.New("cluster is not ready")
	errNoResource = errors.New("resource not available on this cluster")
)

// ClusterState tracks how a cluster contributed to a merged table.
type ClusterState int

const (
	// ClusterOK means the cluster was listed on the last refresh.
	ClusterOK ClusterState = iota
	// ClusterStale means the cluster could not be listed, its last good rows
	// are shown instead.
	ClusterStale
	// ClusterFailed means the cluster could not be listed and has no rows to
	// show.
	ClusterFailed
	// ClusterSkipped means the cluster does not know the resource.
	ClusterSkipped
	// ClusterDenied means the user may not list the resource on the cluster.
	ClusterDenied
	// ClusterPending means the cluster has not been listed yet.
	ClusterPending
)

// String returns the state name.
func (s ClusterState) String() string {
	switch s {
	case ClusterOK:
		return "OK"
	case ClusterStale:
		return "Stale"
	case ClusterFailed:
		return "Failed"
	case ClusterSkipped:
		return "Skipped"
	case ClusterDenied:
		return "Denied"
	case ClusterPending:
		return "Pending"
	}

	return "Unknown"
}

// ClusterStatus reports how a cluster contributed to a merged table.
type ClusterStatus struct {
	Cluster   string
	State     ClusterState
	Err       error
	Rows      int
	FetchedAt time.Time
}

// same returns true if two statuses read the same. The fetch time is left out:
// it changes on every refresh.
func (s *ClusterStatus) same(o *ClusterStatus) bool {
	if s.Cluster != o.Cluster || s.State != o.State || s.Rows != o.Rows {
		return false
	}
	if s.Err == nil || o.Err == nil {
		return s.Err == nil && o.Err == nil
	}

	return s.Err.Error() == o.Err.Error()
}

// ClusterStatusListener is optionally implemented by table listeners that want
// to know how each cluster fares in a merged table.
type ClusterStatusListener interface {
	// TableClustersChanged notifies the per cluster statuses changed.
	TableClustersChanged([]ClusterStatus)
}

// clusterRender holds the rows a cluster's objects were last rendered to.
type clusterRender struct {
	// busy is held while a listing uses the cache. A listing that outlives its
	// deadline is left to finish on its own: the next one, if it can't have the
	// cache, renders everything instead.
	busy  sync.Mutex
	rc    *model1.RenderCache
	epoch string
}

// fanState tracks the state of a table merged across a fleet.
type fanState struct {
	mx sync.Mutex
	// feeds lists each cluster of the merge, guarded by mx. run is set while the
	// table is watched: feeds list on their own then.
	feeds    map[fleet.ClusterName]*clusterFeed
	run      *liveRun
	statuses []ClusterStatus
	// sig tells a table waiting on its first paint that a feed has news.
	sig chan struct{}
	// holding is set while no cluster has answered: there is nothing to show,
	// and what is not shown yet is not empty.
	holding atomic.Bool
	// emptied tells that the table was emptied by a failure and is not published
	// yet.
	emptied atomic.Bool
	// mg is owned by reconcile.
	mg merger
	// grp folds the clusters into a row per object, see applyGrouped. It is
	// owned by reconcile, and is nil unless the table is grouped.
	grp atomic.Pointer[fleetgroup.Grouper]
}

// liveRun is a watch of the table: what the feeds run under.
type liveRun struct {
	ctx context.Context
}

// ClusterStatuses returns the per cluster statuses, in fleet order. It is nil
// unless the table is merged across a fleet.
func (t *Table) ClusterStatuses() []ClusterStatus {
	t.fan.mx.Lock()
	defer t.fan.mx.Unlock()

	if t.fan.statuses == nil {
		return nil
	}

	return append([]ClusterStatus(nil), t.fan.statuses...)
}

// IsClusterResource returns true if gvr is listed from the Kubernetes API, or
// from what each cluster's session holds. Other resources k9s makes up
// (contexts, aliases, helm...) are tagged as such in the resource metadata and
// can't be merged across clusters.
func IsClusterResource(gvr *client.GVR) bool {
	res, err := dao.MetaFor(nil).MetaFor(gvr)
	if err != nil {
		return true
	}

	return dao.IsK8sMeta(res) || dao.IsFleetWide(gvr)
}

// HasGroupSpec returns true if the renderer of gvr tells how the rows of an
// object on several clusters are folded into one, see model1.GroupSpecer.
func HasGroupSpec(gvr *client.GVR) bool {
	_, ok := resourceMeta(gvr).Renderer.(model1.GroupSpecer)

	return ok
}

// clusterPin returns the cluster the context pins the table to, if any.
func clusterPin(ctx context.Context) string {
	pin, _ := ctx.Value(internal.KeyClusterPin).(string)

	return pin
}

// fanoutSessions returns the sessions to list when the table is to be merged
// across a fleet, or nil for the regular, single cluster path. A context that
// pins the table to a cluster narrows the sessions down to that one, rows are
// still qualified so later actions route correctly. A pin that names no
// session yields an empty, non nil, slice.
func (t *Table) fanoutSessions(ctx context.Context) []*fleet.Session {
	fl, ok := ctx.Value(internal.KeyFleet).(*fleet.Fleet)
	if !ok || fl == nil || t.instance != "" || !IsClusterResource(t.gvr) {
		return nil
	}
	ss := fl.Sessions()
	if len(ss) < 2 {
		return nil
	}
	if sels, ok := ctx.Value(internal.KeyClusterSelectors).(internal.ClusterSelectors); ok && clusterPin(ctx) == "" {
		// The clusters of a group, in fleet order. One that is not there is not
		// listed, but is no reason to list another.
		out := make([]*fleet.Session, 0, len(sels))
		for _, s := range ss {
			if _, ok := sels[string(s.Name())]; ok {
				out = append(out, s)
			}
		}

		return out
	}
	if pin := clusterPin(ctx); pin != "" {
		for _, s := range ss {
			if string(s.Name()) == pin {
				return []*fleet.Session{s}
			}
		}

		return []*fleet.Session{}
	}

	return ss
}

// resetFanout forgets everything about a previous merge, and stops its feeds.
func (t *Table) resetFanout() {
	t.fan.mx.Lock()
	changed := t.fan.statuses != nil
	t.fan.statuses = nil
	feeds := t.fan.take()
	t.fan.mx.Unlock()

	stopFeeds(feeds)
	t.fan.holding.Store(false)
	t.fan.mg = merger{}
	t.dropGrouper()
	if changed {
		t.fireClustersChanged(nil)
	}
}

// emptyData empties the table, and makes it the table of ns if one is given.
// It is where a table is emptied but by listing: the groups folded from the rows
// it held go with them, or the rows that did not change would never come back.
func (t *Table) emptyData(ns *string) {
	t.fan.grp.Store(nil)
	if ns != nil {
		t.data.Reset(*ns)
		return
	}
	t.data.Clear()
}

// emptyForFailure empties a table whose clusters all failed: what it holds is
// not what they have now, and is not to be shown as if it were. The header is
// kept, for a view to tell an empty table from one that is not loaded yet, and
// refresh publishes it before it reports the failure.
func (t *Table) emptyForFailure(ns string) {
	if t.data.Empty() {
		return
	}
	hdr := t.data.GetHeader().Clone()
	t.emptyData(nil)
	t.data.SetHeader(ns, hdr)
	t.noteReset()
	t.fan.emptied.Store(true)
}

// publishEmptied tells the listeners of a table that was emptied by a failure.
func (t *Table) publishEmptied() {
	if !t.fan.emptied.Swap(false) {
		return
	}
	if _, ok := t.changes(true); ok {
		t.fireEmptied(t.Peek())
	}
}

// dropGrouper forgets the groups: the table holds rows that are not theirs, and
// is emptied.
func (t *Table) dropGrouper() {
	if t.fan.grp.Swap(nil) == nil {
		return
	}
	t.data.Clear()
	t.noteReset()
}

func (t *Table) fanoutTimings() (timeout, ttl time.Duration) {
	rate := t.refreshRate
	if timeout = t.fanoutTimeout; timeout <= 0 {
		timeout = max(rate*8/10, time.Second)
	}
	if ttl = t.staleTTL; ttl <= 0 {
		ttl = 5 * rate
	}

	return timeout, ttl
}

// fetched is the outcome of listing one cluster.
type fetched struct {
	header  model1.Header
	rows    model1.Rows
	err     error
	skipped bool
	denied  bool
}

// reconcileFleet merges what the feeds of the clusters hold behind a cluster
// column. A cluster that is slow, unreachable or forbidden never fails the
// table: it keeps its last good rows, if any, and one that has not answered yet
// is left out. A table that is not watched lists the clusters itself, in
// parallel, and waits for them.
func (t *Table) reconcileFleet(ctx context.Context, ss []*fleet.Session) error {
	if len(ss) == 0 {
		t.resetFanout()

		return fmt.Errorf("unknown cluster %q", clusterPin(ctx))
	}
	feeds := t.fan.reconcileFeeds(t, ss)
	switch {
	case !t.fan.watched() || isSync(ctx):
		fetchAll(ctx, feeds)
	case isFirstPaint(ctx):
		t.awaitFirst(ctx, feeds)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	return t.mergeFeeds(ctx, feeds)
}

// fetchAll lists every cluster and waits for them all.
func fetchAll(ctx context.Context, feeds []*clusterFeed) {
	var wg sync.WaitGroup
	for _, f := range feeds {
		wg.Add(1)
		go func() {
			defer wg.Done()
			f.refresh(ctx)
		}()
	}
	wg.Wait()
}

// firstGrace is how long a table that has a cluster to show waits for the
// others, so those that answer together are painted together.
const firstGrace = 100 * time.Millisecond

// awaitFirst waits until a cluster has rows to show, or all of them answered,
// and then briefly for the others.
func (t *Table) awaitFirst(ctx context.Context, feeds []*clusterFeed) {
	var (
		grace   <-chan time.Time
		graceTm *time.Timer
	)
	defer func() {
		if graceTm != nil {
			graceTm.Stop()
		}
	}()
	for {
		some, all := answered(feeds)
		if all {
			return
		}
		if some && graceTm == nil {
			graceTm = time.NewTimer(firstGrace)
			grace = graceTm.C
		}
		select {
		case <-ctx.Done():
			return
		case <-grace:
			return
		case <-t.fan.sig:
		}
	}
}

// answered tells if some cluster has rows to show, and if all have answered.
func answered(feeds []*clusterFeed) (some, all bool) {
	all = true
	for _, f := range feeds {
		p := f.part.Load()
		if p == nil {
			all = false
			continue
		}
		some = some || p.contributes()
	}

	return some, all
}

// mergeFeeds merges what the feeds hold into the table.
func (t *Table) mergeFeeds(ctx context.Context, feeds []*clusterFeed) error {
	t.mx.RLock()
	vs := t.vs
	t.mx.RUnlock()
	_, pos := render.WithoutClusterCol(vs)
	ns := t.data.GetNamespace()
	epoch := t.feedEpoch(ctx, vs, ns)

	in, statuses, pending := collectParts(feeds, epoch)
	t.updateStatuses(statuses)

	if len(in) == 0 {
		if pending == 0 {
			t.emptyForFailure(ns)

			return noClusterData(t.gvr, statuses)
		}
		// Whatever the table holds is not about the clusters it lists now.
		t.fan.grp.Store(nil)
		if !t.data.Empty() {
			t.emptyData(nil)
			t.noteReset()
		}
		t.fan.holding.Store(true)

		return nil
	}

	if spec := groupSpec(ctx); spec != nil && len(feeds) > 1 && clusterPin(ctx) == "" {
		return t.applyGrouped(ns, pos, spec, in, statuses, pending)
	}
	// A table that was grouped has rows of another kind than those merged.
	t.dropGrouper()

	return t.applyMerged(ns, pos, in, pending)
}

// groupSpec returns what the table is to be folded by, or nil if each cluster
// keeps its rows.
func groupSpec(ctx context.Context) *fleetgroup.Spec {
	spec, _ := ctx.Value(internal.KeyFleetGroup).(*fleetgroup.Spec)

	return spec
}

// collectParts returns what the feeds hold for an epoch, and how each cluster
// fares. pending counts the clusters with nothing to offer yet.
func collectParts(feeds []*clusterFeed, epoch string) (in []mergeIn, statuses []ClusterStatus, pending int) {
	in = make([]mergeIn, 0, len(feeds))
	statuses = make([]ClusterStatus, len(feeds))
	for i, f := range feeds {
		name := string(f.name)
		p := f.part.Load()
		if p != nil && p.epoch != epoch {
			// Listed for something else than what the table shows now.
			p = nil
			f.nudge()
		}
		if p == nil {
			statuses[i] = ClusterStatus{Cluster: name, State: ClusterPending}
			pending++
			continue
		}
		statuses[i] = p.status(name)
		if p.contributes() {
			in = append(in, mergeIn{clusterPart: clusterPart{name: name, header: p.header, rows: p.rows}, ver: p.ver, hver: p.hver, delta: p.delta})
		}
	}

	return in, statuses, pending
}

// applyMerged merges the parts behind a cluster column, at index pos, into the
// table.
func (t *Table) applyMerged(ns string, pos int, in []mergeIn, pending int) error {
	hdr, rows := t.fan.mg.merge(in, pos)
	if len(hdr) == 0 {
		return fmt.Errorf("no data found for resource %s", t.gvr)
	}
	changed, deleted := t.data.UpdateAt(rows, time.Now(), t.refreshRate)
	t.data.SetHeader(ns, hdr)
	t.note(changed, deleted)
	t.fan.holding.Store(pending > 0 && t.data.RowCount() == 0)

	return nil
}

// applyGrouped folds the parts into a row per object, with the cluster column
// at index pos, and brings the table up to date with what changed.
func (t *Table) applyGrouped(ns string, pos int, base *fleetgroup.Spec, in []mergeIn, statuses []ClusterStatus, pending int) error {
	spec := t.foldSpec(base, pos)
	names := make([]string, len(statuses))
	parts := make([]fleetgroup.Part, len(statuses))
	for i := range statuses {
		names[i] = statuses[i].Cluster
		parts[i] = fleetgroup.Part{Cluster: names[i], State: fleetgroup.PartUnknown}
	}
	for i := range in {
		k := slices.Index(names, in[i].name)
		p := &parts[k]
		p.State = fleetgroup.PartListed
		if statuses[k].State == ClusterStale {
			p.State = fleetgroup.PartStale
		}
		p.Header, p.Rows, p.Ver, p.HVer = in[i].header, in[i].rows, in[i].ver, in[i].hver
		if d := in[i].delta; d != nil {
			p.Delta = &fleetgroup.Delta{From: d.from, Changed: d.changed, Deleted: d.deleted}
		}
	}

	g := t.fan.grp.Load()
	if g == nil || !g.Spec().Same(spec) {
		// Whatever the table holds was not folded the same way.
		g, t.fan.mg = fleetgroup.New(spec, names), merger{}
		t.fan.grp.Store(g)
		t.data.Clear()
		t.noteReset()
	}
	out := g.Update(parts)
	if len(out.Header) == 0 {
		return fmt.Errorf("no data found for resource %s", t.gvr)
	}
	if out.Reset {
		t.data.Clear()
	}
	changed, deleted := t.data.Apply(out.Upserts, out.Deleted, time.Now(), t.refreshRate)
	t.data.SetHeader(ns, out.Header)
	if out.Reset {
		t.noteReset()
	} else {
		t.note(changed, deleted)
	}
	t.fan.holding.Store(pending > 0 && t.data.RowCount() == 0)

	return nil
}

// foldSpec makes what the clusters are folded by out of what the view asks for
// and what the renderer of the resource knows of it.
func (t *Table) foldSpec(base *fleetgroup.Spec, pos int) fleetgroup.Spec {
	// A negative pos is left as it is: a table of objects starts with what
	// names them, see model1.ClusterColPos.
	spec := fleetgroup.Spec{GroupSpec: base.GroupSpec, ClusterPos: pos, Aliases: base.Aliases}
	if gs, ok := resourceMeta(t.gvr).Renderer.(model1.GroupSpecer); ok {
		// By column name, not by what the header of a cluster has: what comes out
		// can not depend on which cluster is listed first.
		g := gs.GroupSpec()
		if spec.Aggs == nil {
			spec.Aggs = g.Aggs
		}
		if spec.Breakdown == "" {
			spec.Breakdown = g.Breakdown
		}
	}

	return spec
}

// feedEpoch identifies what the rows of the feeds are listed for.
func (t *Table) feedEpoch(ctx context.Context, vs *config.ViewSetting, ns string) string {
	e := renderEpoch(ctx, ns, vs, "")
	if sel := t.GetLabelSelector(); sel != nil {
		e += "|" + sel.String()
	}
	if sels, ok := ctx.Value(internal.KeyClusterSelectors).(internal.ClusterSelectors); ok {
		names := make([]string, 0, len(sels))
		for c := range sels {
			names = append(names, c)
		}
		slices.Sort(names)
		// What each selects is asked at every listing: only which are listed
		// tells one feed from another.
		e += "|" + strings.Join(names, ",")
	}

	return e
}

func noClusterData(gvr *client.GVR, statuses []ClusterStatus) error {
	var errs []error
	for i := range statuses {
		s := &statuses[i]
		if s.Err != nil && s.State != ClusterSkipped {
			errs = append(errs, fmt.Errorf("%s: %w", s.Cluster, s.Err))
		}
	}
	if len(errs) == 0 {
		return fmt.Errorf("resource %s is not available on any cluster", gvr)
	}

	return errors.Join(errs...)
}

// fetchCluster lists and renders the resource on a cluster, within timeout.
// It owns a DAO and renderer of its own, and renders into a scratch table, so
// clusters never share state. A listing that outlives the deadline is left to
// finish on its own and its result discarded.
func (t *Table) fetchCluster(
	ctx context.Context, s *fleet.Session, cr *clusterRender, includeObj bool, vs *config.ViewSetting, ns string, timeout time.Duration,
) fetched {
	factory := s.Factory()
	if s.Health() != fleet.Ready || factory == nil {
		err := s.Err()
		if err == nil {
			err = errNotReady
		}
		return fetched{err: err}
	}
	if _, err := s.Meta().MetaFor(t.gvr); err != nil {
		return fetched{skipped: true, err: errNoResource}
	}

	var selector internal.ClusterSelector
	if sels, ok := ctx.Value(internal.KeyClusterSelectors).(internal.ClusterSelectors); ok {
		if selector, ok = sels[string(s.Name())]; !ok {
			return fetched{skipped: true, err: errNoResource}
		}
	}

	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	done := make(chan fetched, 1)
	go func() {
		lctx := cctx
		if selector != nil {
			// Asked here, where the deadline of the listing bounds it.
			sel, err := selector()
			if err != nil {
				// What the object of the cluster selects is not known: the
				// cluster is shown failing, and nothing is listed in its place.
				// One the user may not read is denied, like its listing would be:
				// what was listed of it before is not kept.
				done <- fetched{err: err, denied: isDenied(err)}

				return
			}
			lctx = context.WithValue(cctx, internal.KeyClusterSelector, sel)
		}
		done <- t.listCluster(lctx, s, factory, cr, includeObj, vs, ns)
	}()
	select {
	case r := <-done:
		return r
	case <-cctx.Done():
		return fetched{err: fmt.Errorf("listing timed out: %w", cctx.Err())}
	}
}

func (t *Table) listCluster(ctx context.Context, s *fleet.Session, factory dao.Factory, cr *clusterRender, includeObj bool, vs *config.ViewSetting, ns string) fetched {
	ctx = context.WithValue(ctx, internal.KeyFactory, factory)
	if conn := s.Conn(); conn != nil {
		// Metrics availability is a property of the cluster, not of the current context.
		if _, ok := ctx.Value(internal.KeyWithMetrics).(bool); ok {
			ctx = context.WithValue(ctx, internal.KeyWithMetrics, conn.HasMetrics())
		}
		if _, ok := ctx.Value(internal.KeyHasMetrics).(bool); ok {
			ctx = context.WithValue(ctx, internal.KeyHasMetrics, conn.HasMetrics())
		}
	}

	meta := resourceMeta(t.gvr)
	if includeObj {
		meta.DAO.SetIncludeObject(true)
	}
	meta.Renderer.SetViewSetting(vs)

	oo, err := listWhole(ctx, factory, t.gvr, t.listNamespace(), func() ([]runtime.Object, error) {
		return t.list(ctx, meta.DAO)
	})
	if err != nil {
		return fetched{err: err, denied: isDenied(err)}
	}
	var rc *model1.RenderCache
	if cr.busy.TryLock() {
		defer cr.busy.Unlock()
		if e := renderEpoch(ctx, ns, vs, ""); e != cr.epoch {
			cr.rc.Invalidate()
			cr.epoch = e
		}
		rc = cr.rc
	}
	rows, hdr, err := model1.RenderRows(ns, meta.Renderer, oo, rc, time.Now(), t.refreshRate)
	if err != nil {
		return fetched{err: err}
	}
	if len(hdr) == 0 {
		return fetched{err: fmt.Errorf("no data found for resource %s", t.gvr)}
	}

	return fetched{header: hdr, rows: rows}
}

// errNotSynced tells that the cache of a cluster did not fill in time.
var errNotSynced = errors.New("the cluster is still loading")

// listWhole lists a resource of one cluster, and takes no cache that is
// still filling for all the cluster holds: its rows are not the cluster's, and
// none is not a cluster without the object. Such a cache is waited for, for as
// long as the listing may take, and read again. What is read from no cache is
// as whole as it gets.
func listWhole(ctx context.Context, f dao.Factory, gvr *client.GVR, ns string, list func() ([]runtime.Object, error)) ([]runtime.Object, error) {
	for {
		// Asked before the read as well as after: only a cache that was synced
		// before it, and is the same one after, was read whole. One that
		// synced meanwhile was not, nor one made anew under the read, its
		// predecessor stopped.
		before, whole := readState(f, gvr, ns)
		oo, err := list()
		if err != nil {
			return nil, err
		}
		after, _ := readState(f, gvr, ns)
		if after == before && (after == nil || whole) {
			return oo, nil
		}
		if !awaitCache(ctx, f, gvr, ns) {
			return nil, errNotSynced
		}
	}
}

// readState names the cache a listing of ns read the resource from, nil when
// it read from none, and tells if that cache is synced.
func readState(f dao.Factory, gvr *client.GVR, ns string) (cache any, synced bool) {
	s, ok := f.(interface {
		ReadState(gvr *client.GVR, ns string) (any, bool)
	})
	if !ok {
		return nil, false
	}

	return s.ReadState(gvr, ns)
}

// awaitCache waits for the cache of a resource to sync, until ctx ends.
func awaitCache(ctx context.Context, f dao.Factory, gvr *client.GVR, ns string) bool {
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		if ctx.Err() != nil {
			return false
		}
		if cache, synced := readState(f, gvr, ns); cache == nil || synced {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-tick.C:
		}
	}
}

func isDenied(err error) bool {
	if apierrors.IsForbidden(err) {
		return true
	}
	msg := err.Error()

	return strings.Contains(msg, "access denied") || strings.Contains(msg, "not authorized")
}

// updateStatuses records the statuses and tells interested listeners if they
// changed.
func (t *Table) updateStatuses(statuses []ClusterStatus) {
	t.fan.mx.Lock()
	changed := len(t.fan.statuses) != len(statuses)
	for i := 0; !changed && i < len(statuses); i++ {
		changed = !t.fan.statuses[i].same(&statuses[i])
	}
	t.fan.statuses = statuses
	t.fan.mx.Unlock()

	if changed {
		t.fireClustersChanged(append([]ClusterStatus(nil), statuses...))
	}
}

func (t *Table) fireClustersChanged(statuses []ClusterStatus) {
	for _, l := range t.getListeners() {
		if cl, ok := l.(ClusterStatusListener); ok {
			cl.TableClustersChanged(statuses)
		}
	}
}

// ----------------------------------------------------------------------------
// Merge...

// clusterPart is what a cluster contributes to a merged table.
type clusterPart struct {
	name   string
	header model1.Header
	rows   model1.Rows
}

// mergeHeaders returns the header of a merged table, and where each column of
// each part goes in it. The header is the union of the cluster headers in first
// seen order, topped with the cluster column (see model1.ClusterColPos, which pos is;
// clusterPos is negative if the view setting did not name one). A column a cluster lacks is left blank.
func mergeHeaders(parts []clusterPart, clusterPos int) (hdr model1.Header, dst [][]int, pos int) {
	hh := headersOf(parts)
	merged, maps := model1.UnionHeaders(hh)
	hdr, pos = model1.WithClusterCol(merged, maps, hh, clusterPos, model1.HeaderColumn{Name: model1.ClusterColName})

	return hdr, maps, pos
}

func headersOf(parts []clusterPart) []model1.Header {
	hh := make([]model1.Header, len(parts))
	for i := range parts {
		hh[i] = parts[i].header
	}

	return hh
}

// qualify returns the rows of a part as rows of the merged table, of width
// columns, tagged with their cluster.
func qualify(p clusterPart, dst []int, pos, width int) model1.Rows {
	rows := make(model1.Rows, 0, len(p.rows))
	for _, r := range p.rows {
		ff := make(model1.Fields, width)
		for i, v := range r.Fields {
			if i >= len(dst) {
				break
			}
			ff[dst[i]] = v
		}
		ff[pos] = p.name
		rows = append(rows, model1.Row{
			ID:      client.ClusterFQN(p.name, r.ID),
			Fields:  ff,
			Age:     r.Age,
			Cluster: p.name,
		})
	}

	return rows
}

// mergeIn is a part along with the versions of what it holds.
type mergeIn struct {
	clusterPart
	// ver changes when the rows of the part do, and hver when its header does.
	ver, hver uint64
	// delta tells how the rows differ from those of an earlier version, if it can.
	delta *delta
}

// merger merges parts incrementally: the header is kept for as long as the
// headers of the parts are, and the rows of a part until they change.
type merger struct {
	key  []mergeKey
	cpos int
	hdr  model1.Header
	dst  [][]int
	pos  int
	gen  uint64
	qual map[string]qualified
}

type mergeKey struct {
	name string
	hver uint64
}

// qualified holds the rows of a part as of a version, in the merged table of a
// generation.
type qualified struct {
	gen, ver uint64
	rows     model1.Rows
}

// merge returns the merged table of the parts, that gives the same as
// mergeClusters.
func (m *merger) merge(in []mergeIn, clusterPos int) (model1.Header, model1.Rows) {
	key := make([]mergeKey, len(in))
	for i := range in {
		key[i] = mergeKey{name: in[i].name, hver: in[i].hver}
	}
	if m.hdr == nil || clusterPos != m.cpos || !slices.Equal(key, m.key) {
		parts := make([]clusterPart, len(in))
		for i := range in {
			parts[i] = in[i].clusterPart
		}
		m.hdr, m.dst, m.pos = mergeHeaders(parts, clusterPos)
		m.key, m.cpos = key, clusterPos
		m.gen++
	}

	var total int
	for i := range in {
		total += len(in[i].rows)
	}
	var (
		rows = make(model1.Rows, 0, total)
		qual = make(map[string]qualified, len(in))
	)
	for k := range in {
		p := &in[k]
		q, ok := m.qual[p.name]
		if !ok || q.gen != m.gen || q.ver != p.ver {
			q = qualified{gen: m.gen, ver: p.ver, rows: qualify(p.clusterPart, m.dst[k], m.pos, len(m.hdr))}
		}
		qual[p.name] = q
		rows = append(rows, q.rows...)
	}
	m.qual = qual

	return m.hdr.Clone(), rows
}

// ----------------------------------------------------------------------------
// Single object routing...

// routeToCluster directs a cluster qualified path to the factory of the
// cluster it names, and returns the plain path. Unqualified paths are left
// alone. A group row has no cluster: it is refused, see client.GroupRowError.
func routeToCluster(ctx context.Context, path string) (routed context.Context, plain string, err error) {
	if client.IsGroupFQN(path) {
		// A row standing for several clusters has none to go to: never the current context.
		return ctx, client.GroupPath(path), &client.GroupRowError{ID: path}
	}
	cluster, p := client.SplitClusterFQN(path)
	if cluster == "" {
		return ctx, path, nil
	}
	fl, ok := ctx.Value(internal.KeyFleet).(*fleet.Fleet)
	if !ok || fl == nil {
		return ctx, p, fmt.Errorf("no fleet to resolve cluster %q", cluster)
	}
	s, ok := fl.Get(fleet.ClusterName(cluster))
	if !ok {
		return ctx, p, fmt.Errorf("unknown cluster %q", cluster)
	}
	f := s.Factory()
	if f == nil {
		return ctx, p, fmt.Errorf("cluster %q is not connected", cluster)
	}

	return context.WithValue(ctx, internal.KeyFactory, f), p, nil
}

// getRoutedMeta returns the resource metadata, bound to the factory of the
// cluster a qualified path names, along with the plain path.
func getRoutedMeta(ctx context.Context, gvr *client.GVR, path string) (ResourceMeta, string, error) {
	ctx, path, err := routeToCluster(ctx, path)
	if err != nil {
		return ResourceMeta{}, path, err
	}
	meta, err := getMeta(ctx, gvr)

	return meta, path, err
}

// ----------------------------------------------------------------------------
// Group rows...

// Grouped tells if the table holds a row per object, standing for the clusters
// that have it, in place of a row per cluster.
func (t *Table) Grouped() bool {
	return t.fan.grp.Load() != nil
}

// GroupMembers tells what each cluster, in fleet order, holds of the object a
// group row stands for. It tells if the table has such a row.
func (t *Table) GroupMembers(id string) ([]fleetgroup.Member, bool) {
	g := t.fan.grp.Load()
	if g == nil {
		return nil, false
	}

	return g.Members(id)
}
