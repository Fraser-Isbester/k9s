// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/ui"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

var (
	_ model.ClusterStatusListener = (*Browser)(nil)
	_ model.SyncStatusListener    = (*Browser)(nil)
)

// tally counts the clusters of a merged table that are healthy, out of the
// clusters that have the resource. The clusters that do not have it, and those
// that are not listed yet, are counted apart: they are not unhealthy.
func tally(statuses []model.ClusterStatus) (ok, total, na, pending int) {
	for i := range statuses {
		switch statuses[i].State {
		case model.ClusterOK:
			ok++
		case model.ClusterSkipped:
			na++
		case model.ClusterPending:
			pending++
		}
	}

	return ok, len(statuses) - na - pending, na, pending
}

// The health checker, see checkFleet, owns what happens to a cluster as a whole:
// it tells when a cluster goes down, and when it is back. A table only speaks
// of what the checker can't know: the user may not list the resource on a
// cluster, or listing it fails on a cluster that is otherwise fine. A cluster
// that has no such resource is no fault at all: it is told by the tally.

// isFault returns true if a cluster state, in a table of a cluster that is
// otherwise ready, is one the user has to be told about.
func isFault(s model.ClusterState) bool {
	return s == model.ClusterFailed || s == model.ClusterDenied
}

// faultMsg words, in a sentence, what is wrong with a resource on a cluster.
func (a *App) faultMsg(res string, st *model.ClusterStatus) string {
	cluster := a.clusterLabel(st.Cluster)
	if st.State == model.ClusterDenied {
		return fmt.Sprintf("%s: not allowed to list %s", cluster, res)
	}
	msg := fmt.Sprintf("%s: unable to list %s", cluster, res)
	if st.Err != nil {
		msg += ": " + shorten(st.Err.Error())
	}

	return msg
}

// outOfReach returns true if an error says the cluster as a whole can't be
// reached, rather than what was asked of it: the api server did not answer, or
// answered that it is not there to.
func outOfReach(err error) bool {
	var st apierrors.APIStatus
	if !errors.As(err, &st) {
		return true
	}
	switch st.Status().Code {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

// isReady returns true if the health checker finds a cluster fine.
func (a *App) isReady(cluster string) bool {
	if a.fleet == nil {
		return false
	}
	s, ok := a.fleet.Get(fleet.ClusterName(cluster))

	return ok && s.Health() == fleet.Ready
}

// newFaults returns the statuses of a resource that just became a fault worth
// telling. A fault is only reported once, until the resource is seen healthy
// again on the cluster: this holds across tables of the same resource.
func (a *App) newFaults(res string, statuses []model.ClusterStatus) []model.ClusterStatus {
	a.fleetMx.Lock()
	defer a.fleetMx.Unlock()

	if a.faults == nil {
		a.faults = make(map[string]model.ClusterState)
	}
	var out []model.ClusterStatus
	for i := range statuses {
		st := statuses[i]
		key := st.Cluster + "/" + res
		switch {
		case st.State == model.ClusterOK:
			delete(a.faults, key)
		case !isFault(st.State):
			// Stale, skipped: nothing to tell.
		case st.State == model.ClusterFailed && (!a.isReady(st.Cluster) || outOfReach(st.Err)):
			// The cluster is down, or going down: the health checker tells.
		default:
			if prev, ok := a.faults[key]; !ok || prev != st.State {
				a.faults[key] = st.State
				out = append(out, st)
			}
		}
	}

	return out
}

// TableClustersChanged updates the fleet tally in the title, dims rows from
// stale/reconnecting clusters, and tells the user of what is wrong with the
// resource on a cluster that is otherwise fine.
func (b *Browser) TableClustersChanged(statuses []model.ClusterStatus) {
	ok, total, na, pending := tally(statuses)
	b.SetFleetTally(ok, total, na)
	b.SetFleetPending(pending)

	var stale map[string]bool
	for i := range statuses {
		if statuses[i].State == model.ClusterStale || statuses[i].State == model.ClusterFailed {
			if stale == nil {
				stale = make(map[string]bool)
			}
			stale[statuses[i].Cluster] = true
		}
	}
	staleChanged := b.SetStaleClusters(stale)

	if b.app.IsRunning() && b.app.flashFn == nil {
		if staleChanged {
			go b.app.QueueUpdateDraw(func() {
				b.Restyle()
				b.UpdateTitle()
			})
		} else {
			go b.app.QueueUpdateDraw(b.UpdateTitle)
		}
	}

	for _, st := range b.app.newFaults(b.GVR().R(), statuses) {
		b.app.flashLater(model.FlashWarn, b.app.faultMsg(b.GVR().R(), &st))
	}
}

// TableSyncStatusChanged updates the table's real-time sync status chrome
// without blocking or flashing errors while clusters are connecting or churning.
func (b *Browser) TableSyncStatusChanged(s model.SyncStatus) {
	b.SetSyncStatus(ui.SyncStatus{
		TotalClusters:   s.TotalClusters,
		LiveClusters:    s.LiveClusters,
		SyncingClusters: s.SyncingClusters,
		StaleClusters:   s.StaleClusters,
		OfflineClusters: s.OfflineClusters,
		LastDeltaAt:     s.LastDeltaAt,
		Syncing:         s.Syncing,
	})
	if b.app.IsRunning() && b.app.flashFn == nil {
		go b.app.QueueUpdateDraw(b.UpdateTitle)
	}
}
