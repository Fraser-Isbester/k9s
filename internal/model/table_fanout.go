// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/slogs"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// clusterRefName is what a resource's own CLUSTER column is called in a merged
// table, so it can't be mistaken for the fleet's cluster column.
const clusterRefName = "CLUSTER-REF"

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

// clusterCache holds the last good fetch of a cluster.
type clusterCache struct {
	header    model1.Header
	rows      model1.Rows
	fetchedAt time.Time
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
	mx       sync.Mutex
	cache    map[fleet.ClusterName]clusterCache
	renders  map[fleet.ClusterName]*clusterRender
	statuses []ClusterStatus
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

// isClusterResource returns true if gvr is listed from the Kubernetes API, or
// from what each cluster's session holds. Other resources k9s makes up
// (contexts, aliases, helm...) are tagged as such in the resource metadata and
// can't be merged across clusters.
func isClusterResource(gvr *client.GVR) bool {
	res, err := dao.MetaFor(nil).MetaFor(gvr)
	if err != nil {
		return true
	}

	return dao.IsK8sMeta(res) || dao.IsFleetWide(gvr)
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
	if !ok || fl == nil || t.instance != "" || !isClusterResource(t.gvr) {
		return nil
	}
	ss := fl.Sessions()
	if len(ss) < 2 {
		return nil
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

// resetFanout forgets everything about a previous merge.
func (t *Table) resetFanout() {
	t.fan.mx.Lock()
	changed := t.fan.statuses != nil
	t.fan.cache, t.fan.renders, t.fan.statuses = nil, nil, nil
	t.fan.mx.Unlock()

	if changed {
		t.fireClustersChanged(nil)
	}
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
	header   model1.Header
	rows     model1.Rows
	err      error
	skipped  bool
	denied   bool
	notReady bool
}

// reconcileFleet lists the resource on every cluster in parallel, and merges
// the results behind a cluster column. A cluster that is slow, unreachable or
// forbidden never fails the table: it keeps its last good rows, if any.
func (t *Table) reconcileFleet(ctx context.Context, ss []*fleet.Session) error {
	if len(ss) == 0 {
		t.resetFanout()

		return fmt.Errorf("unknown cluster %q", clusterPin(ctx))
	}
	timeout, ttl := t.fanoutTimings()
	t.mx.RLock()
	vs := t.vs
	t.mx.RUnlock()
	listVS, pos := render.WithoutClusterCol(vs)
	ns := t.data.GetNamespace()

	renders := t.clusterRenders(ss)
	results := make([]fetched, len(ss))
	var wg sync.WaitGroup
	for i, s := range ss {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = t.fetchCluster(ctx, s, renders[i], vs != nil, listVS, ns, timeout)
		}()
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return err
	}

	parts, statuses := t.collect(ss, results, ttl, time.Now())
	t.updateStatuses(statuses)
	if len(parts) == 0 {
		return noClusterData(t.gvr, statuses)
	}

	hdr, rows := mergeClusters(parts, pos)
	if len(hdr) == 0 {
		return fmt.Errorf("no data found for resource %s", t.gvr)
	}
	changed, deleted := t.data.UpdateAt(rows, time.Now(), t.refreshRate)
	t.data.SetHeader(ns, hdr)
	t.note(changed, deleted)

	return nil
}

// clusterRenders returns the render cache of each session, in order.
func (t *Table) clusterRenders(ss []*fleet.Session) []*clusterRender {
	t.fan.mx.Lock()
	defer t.fan.mx.Unlock()

	if t.fan.renders == nil {
		t.fan.renders = make(map[fleet.ClusterName]*clusterRender, len(ss))
	}
	live := make(map[fleet.ClusterName]struct{}, len(ss))
	rr := make([]*clusterRender, len(ss))
	for i, s := range ss {
		live[s.Name()] = struct{}{}
		cr, ok := t.fan.renders[s.Name()]
		if !ok {
			cr = &clusterRender{rc: model1.NewRenderCache()}
			t.fan.renders[s.Name()] = cr
		}
		rr[i] = cr
	}
	for n := range t.fan.renders {
		if _, ok := live[n]; !ok {
			delete(t.fan.renders, n)
		}
	}

	return rr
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
		return fetched{notReady: true, err: err}
	}
	if _, err := s.Meta().MetaFor(t.gvr); err != nil {
		return fetched{skipped: true, err: errNoResource}
	}

	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	done := make(chan fetched, 1)
	go func() {
		done <- t.listCluster(cctx, s, factory, cr, includeObj, vs, ns)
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
		// Metrics availability is a property of the cluster, not of the primary.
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

	oo, err := t.list(ctx, meta.DAO)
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

func isDenied(err error) bool {
	if apierrors.IsForbidden(err) {
		return true
	}
	msg := err.Error()

	return strings.Contains(msg, "access denied") || strings.Contains(msg, "not authorized")
}

// collect folds the fetch results into the per cluster cache, and returns what
// each cluster contributes to the merged table along with the statuses.
func (t *Table) collect(ss []*fleet.Session, results []fetched, ttl time.Duration, now time.Time) (parts []clusterPart, statuses []ClusterStatus) {
	t.fan.mx.Lock()
	defer t.fan.mx.Unlock()

	if t.fan.cache == nil {
		t.fan.cache = make(map[fleet.ClusterName]clusterCache, len(ss))
	}
	live := make(map[fleet.ClusterName]struct{}, len(ss))
	for _, s := range ss {
		live[s.Name()] = struct{}{}
	}
	for n := range t.fan.cache {
		if _, ok := live[n]; !ok {
			delete(t.fan.cache, n)
		}
	}

	for i, s := range ss {
		name, r := s.Name(), results[i]
		st := ClusterStatus{Cluster: string(name), Err: r.err}
		c, cached := t.fan.cache[name]
		if cached && now.Sub(c.fetchedAt) > ttl {
			delete(t.fan.cache, name)
			cached = false
		}

		switch {
		case r.err == nil:
			c = clusterCache{header: r.header, rows: r.rows, fetchedAt: now}
			t.fan.cache[name] = c
			st.State, st.Rows, st.FetchedAt = ClusterOK, len(c.rows), now
			parts = append(parts, clusterPart{name: string(name), header: c.header, rows: c.rows})
		case r.skipped:
			delete(t.fan.cache, name)
			st.State = ClusterSkipped
		case r.denied:
			delete(t.fan.cache, name)
			st.State = ClusterDenied
		case cached:
			st.State, st.Rows, st.FetchedAt = ClusterStale, len(c.rows), c.fetchedAt
			parts = append(parts, clusterPart{name: string(name), header: c.header, rows: c.rows})
		default:
			st.State = ClusterFailed
		}
		if st.State == ClusterFailed || st.State == ClusterStale {
			slog.Debug("Cluster listing failed",
				slogs.GVR, t.gvr,
				slogs.Cluster, st.Cluster,
				slogs.Error, st.Err,
			)
		}
		statuses = append(statuses, st)
	}

	return parts, statuses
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
	t.mx.RLock()
	ll := t.listeners
	t.mx.RUnlock()

	for _, l := range ll {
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

// mergeClusters merges per cluster tables into one. The header is the union of
// the cluster headers in first seen order, topped with the cluster column
// (at index clusterPos if the view setting named it). Rows are qualified with
// their cluster. A column a cluster lacks is left blank.
func mergeClusters(parts []clusterPart, clusterPos int) (model1.Header, model1.Rows) {
	var (
		merged model1.Header
		index  = make(map[string]int)
		maps   = make([][]int, len(parts))
	)
	for k, p := range parts {
		maps[k] = make([]int, len(p.header))
		seen := make(map[string]int, len(p.header))
		for i, c := range p.header {
			if c.Name == model1.ClusterColName {
				c.Name = clusterRefName
			}
			occ := seen[c.Name]
			seen[c.Name]++
			key := fmt.Sprintf("%s#%d", c.Name, occ)
			idx, ok := index[key]
			if !ok {
				idx = len(merged)
				index[key] = idx
				merged = append(merged, c)
			}
			maps[k][i] = idx
		}
	}
	merged, maps = ageLast(merged, maps, parts)

	pos := 0
	if clusterPos > 0 {
		pos = min(clusterPos, len(merged))
	}
	if ai, ok := merged.IndexOf("AGE", true); ok && ai == len(merged)-1 && ageIsLast(parts) {
		pos = min(pos, ai)
	}
	hdr := make(model1.Header, 0, len(merged)+1)
	hdr = append(hdr, merged[:pos]...)
	hdr = append(hdr, model1.HeaderColumn{Name: model1.ClusterColName})
	hdr = append(hdr, merged[pos:]...)

	var total int
	for _, p := range parts {
		total += len(p.rows)
	}
	rows := make(model1.Rows, 0, total)
	for k, p := range parts {
		for _, r := range p.rows {
			ff := make(model1.Fields, len(hdr))
			for i, v := range r.Fields {
				if i >= len(maps[k]) {
					break
				}
				idx := maps[k][i]
				if idx >= pos {
					idx++
				}
				ff[idx] = v
			}
			ff[pos] = p.name
			rows = append(rows, model1.Row{
				ID:      client.ClusterFQN(p.name, r.ID),
				Fields:  ff,
				Age:     r.Age,
				Cluster: p.name,
			})
		}
	}

	return hdr, rows
}

// ageIsLast returns true if every header that has an AGE column ends with it.
func ageIsLast(parts []clusterPart) bool {
	for _, p := range parts {
		if i, ok := p.header.IndexOf("AGE", true); ok && i != len(p.header)-1 {
			return false
		}
	}

	return true
}

// ageLast keeps AGE the last column of the union, as it is in every cluster:
// columns only some clusters have must not end up behind it.
func ageLast(h model1.Header, maps [][]int, parts []clusterPart) (header model1.Header, remapped [][]int) {
	ai, ok := h.IndexOf("AGE", true)
	if !ok || ai == len(h)-1 || !ageIsLast(parts) {
		return h, maps
	}
	perm := make([]int, len(h))
	out := make(model1.Header, 0, len(h))
	for i, c := range h {
		if i == ai {
			continue
		}
		perm[i] = len(out)
		out = append(out, c)
	}
	perm[ai] = len(out)
	out = append(out, h[ai])
	for _, m := range maps {
		for i, idx := range m {
			m[i] = perm[idx]
		}
	}

	return out, maps
}

// ----------------------------------------------------------------------------
// Single object routing...

// routeToCluster directs a cluster qualified path to the factory of the
// cluster it names, and returns the plain path. Unqualified paths are left
// alone.
func routeToCluster(ctx context.Context, path string) (routed context.Context, plain string, err error) {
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
