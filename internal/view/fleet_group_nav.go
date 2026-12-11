// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

// GroupEnterFunc is what Enter does on a row that stands for an object on
// several clusters.
type GroupEnterFunc func(app *App, g groupTarget)

// errNoSelector is why a cluster of a group is not listed: the object it has
// could not be read, so what it selects is not known.
var errNoSelector = errors.New("object not read")

// groupOf resolves a group row of the table of a view, and tells the user if it
// has no cluster to go to.
func (a *App) groupOf(tm any, id string) (groupTarget, bool) {
	g, ok := groupTargetOf(tm, id)
	if !ok || len(g.Members) == 0 {
		a.Flash().Errf("%s is on no cluster anymore", strings.TrimPrefix(client.GroupPath(id), client.ClusterScope+"/"))

		return groupTarget{}, false
	}

	return g, true
}

// selectorOf tells what hangs from the object of a member: the labels that
// select it. A selector that selects nothing is no error: the object has no
// children on that cluster.
type selectorOf func(m member) (labels.Selector, error)

// clusterSelectors tells how each member of a group is listed: by the selector
// of its own object, asked when the member is listed and not before, so that
// opening the view waits on no cluster. A member that can't tell is listed
// failing, with the reason: what another cluster's object selects is never
// used in its place.
func clusterSelectors(g groupTarget, f selectorOf) internal.ClusterSelectors {
	sels := make(internal.ClusterSelectors, len(g.Members))
	for _, m := range g.Members {
		// One read of a cluster at a time: a listing that gave up on a slow
		// one does not start another behind it.
		var busy atomic.Bool
		sels[m.Cluster] = func() (labels.Selector, error) {
			if !busy.CompareAndSwap(false, true) {
				return nil, fmt.Errorf("%w: still being read", errNoSelector)
			}
			defer busy.Store(false)
			sel, err := f(m)
			if err != nil {
				return nil, fmt.Errorf("%w: %w", errNoSelector, err)
			}

			return sel, nil
		}
	}

	return sels
}

// groupChildrenCtx is the context of a view of what hangs from the object of a
// group: it lists the clusters of the group, each by the selector of its own
// object. Like the view of a cluster's object, it carries the plain path.
func groupChildrenCtx(path string, sels internal.ClusterSelectors) ContextFunc {
	return func(ctx context.Context) context.Context {
		ctx = context.WithValue(ctx, internal.KeyPath, path)
		ctx = context.WithValue(ctx, internal.KeyFields, "")

		return context.WithValue(ctx, internal.KeyClusterSelectors, sels)
	}
}

// groupChildrenView makes v a view of what hangs from the object of a group, on
// every cluster that has it.
func groupChildrenView(g groupTarget, v ResourceViewer, f selectorOf) {
	v.SetContextFn(groupChildrenCtx(g.Path, clusterSelectors(g, f)))
	ownNamespaceOf(v, g.Path)
}

// showGroupChildren shows what hangs from the object of a group, on every
// cluster that has it.
func showGroupChildren(app *App, g groupTarget, v ResourceViewer, f selectorOf) {
	groupChildrenView(g, v, f)
	if err := app.inject(v, false); err != nil {
		app.Flash().Err(err)
	}
}

// showGroupPods shows the pods of an object on every cluster that has it.
func showGroupPods(app *App, g groupTarget, f selectorOf) {
	showGroupChildren(app, g, NewPod(client.PodGVR), f)
}

// showGroupReplicasets shows the replica sets of an object on every cluster
// that has it.
func showGroupReplicasets(app *App, g groupTarget, f selectorOf) {
	showGroupChildren(app, g, NewReplicaSet(client.RsGVR), f)
}

// workloadSelector returns the selector of a label selector of a workload.
func workloadSelector(sel *metav1.LabelSelector) (labels.Selector, error) {
	return metav1.LabelSelectorAsSelector(sel)
}

// ----------------------------------------------------------------------------
// Reading one cluster at a time...

// showMembers opens a view of the object of a group on the first cluster that
// has it, which steps to the other clusters with tab and backtab. mk makes the model of
// the view of the object, given its cluster qualified path.
func showMembers(app *App, title string, g groupTarget, mk func(path string) model.ResourceViewer) {
	have := g.have()
	if len(have) == 0 {
		app.Flash().Errf("%s is on no cluster that answers", strings.TrimPrefix(g.Path, client.ClusterScope+"/"))
		return
	}
	cur := newMemberCursor(have)
	v := NewLiveView(app, title, mk(cur.Current().Path))
	v.stepThrough(cur, mk)
	if err := app.inject(v, false); err != nil {
		app.Flash().Err(err)
	}
}

// describeGroup describes the object of a group, on one cluster at a time.
func describeGroup(app *App, gvr *client.GVR, g groupTarget) {
	showMembers(app, "Describe", g, func(path string) model.ResourceViewer {
		return model.NewDescribe(gvr, path)
	})
}

// yamlGroup shows the YAML of the object of a group, on one cluster at a time.
func yamlGroup(app *App, gvr *client.GVR, g groupTarget) {
	showMembers(app, yamlAction, g, func(path string) model.ResourceViewer {
		return model.NewYAML(gvr, path)
	})
}

// stepKeys binds the keys that step a view of an object of a group from one
// cluster to the next.
func (v *LiveView) stepKeys() {
	v.actions.Bulk(ui.KeyMap{
		tcell.KeyBacktab: ui.NewKeyAction("Prev Cluster", v.stepCmd(-1), true),
		tcell.KeyTab:     ui.NewKeyAction("Next Cluster", v.stepCmd(1), true),
	})
}
