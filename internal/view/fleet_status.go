// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"fmt"

	"github.com/derailed/k9s/internal/model"
)

var _ model.ClusterStatusListener = (*Browser)(nil)

// tally counts the clusters of a merged table that are healthy, out of all the
// clusters the table merges.
func tally(statuses []model.ClusterStatus) (ok, total int) {
	for i := range statuses {
		if statuses[i].State == model.ClusterOK {
			ok++
		}
	}

	return ok, len(statuses)
}

// isFault returns true if a cluster state is one the user has to be told about.
func isFault(s model.ClusterState) bool {
	return s == model.ClusterFailed || s == model.ClusterDenied || s == model.ClusterSkipped
}

// faultMsg words what happened to a cluster, briefly.
func faultMsg(st *model.ClusterStatus) string {
	msg := fmt.Sprintf("Cluster %s is %s", st.Cluster, st.State)
	if st.Err != nil {
		msg += ": " + shorten(st.Err.Error())
	}

	return msg
}

// newFaults returns the statuses that just became a fault. A cluster is only
// reported once, until it is seen healthy again: this holds across tables.
func (a *App) newFaults(statuses []model.ClusterStatus) []model.ClusterStatus {
	a.fleetMx.Lock()
	defer a.fleetMx.Unlock()

	if a.faults == nil {
		a.faults = make(map[string]model.ClusterState)
	}
	var out []model.ClusterStatus
	for i := range statuses {
		st := statuses[i]
		switch {
		case isFault(st.State):
			if prev, ok := a.faults[st.Cluster]; !ok || prev != st.State {
				a.faults[st.Cluster] = st.State
				out = append(out, st)
			}
		case st.State == model.ClusterOK:
			delete(a.faults, st.Cluster)
		}
	}

	return out
}

// TableClustersChanged updates the fleet tally in the title, and tells the user
// of a cluster that just went bad.
func (b *Browser) TableClustersChanged(statuses []model.ClusterStatus) {
	b.SetFleetTally(tally(statuses))
	if b.app.IsRunning() && b.app.flashFn == nil {
		go b.app.QueueUpdateDraw(b.UpdateTitle)
	}

	// One message per bad cluster, naming the cluster, its state and why.
	for _, st := range b.app.newFaults(statuses) {
		b.app.flashLater(model.FlashWarn, faultMsg(&st))
	}
}
