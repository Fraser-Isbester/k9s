// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao

import (
	"context"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
)

var (
	_ Watched = (*Table)(nil)
	_ Watched = (*Workload)(nil)
	_ Watched = (*Resource)(nil)
	_ Watched = (*Node)(nil)
	_ Watched = (*Rbac)(nil)
	_ Watched = (*Policy)(nil)
	_ Watched = (*Subject)(nil)
)

// WatchedGVR is a resource a listing reads from the informers.
type WatchedGVR struct {
	GVR *client.GVR
	// AllNamespaces is set when the resource is read across all namespaces,
	// whatever namespace the table is in.
	AllNamespaces bool
	// Metadata is set when the listing asks the api server for the objects, and
	// a watch of their metadata tells when it is worth doing.
	Metadata bool
}

// Watched is implemented by accessors whose List is fed by informers alone: a
// change of one of the resources they name may change the list. Accessors that
// don't implement it, or name nothing, are listed on a timer only.
type Watched interface {
	// WatchedGVRs returns what a List in ctx reads. The first is the resource
	// the accessor lists, in the namespace it is asked to.
	WatchedGVRs(ctx context.Context) []WatchedGVR
}

// WatchedGVRs returns the resource the accessor lists.
func (r *Resource) WatchedGVRs(context.Context) []WatchedGVR {
	r.mx.RLock()
	defer r.mx.RUnlock()

	if r.gvr == nil {
		return nil
	}

	return []WatchedGVR{{GVR: r.gvr}}
}

// WatchedGVRs returns nodes, and the pods that are counted per node.
func (n *Node) WatchedGVRs(ctx context.Context) []WatchedGVR {
	ww := n.Resource.WatchedGVRs(ctx)
	if counting, _ := ctx.Value(internal.KeyPodCounting).(bool); counting && len(ww) > 0 {
		ww = append(ww, WatchedGVR{GVR: client.PodGVR, AllNamespaces: true})
	}

	return ww
}

// WatchedGVRs returns the resource the accessor lists as a server rendered
// table. A change of an object of the resource is what changes the table.
func (t *Table) WatchedGVRs(context.Context) []WatchedGVR {
	t.mx.RLock()
	defer t.mx.RUnlock()

	if t.gvr == nil {
		return nil
	}

	return []WatchedGVR{{GVR: t.gvr, Metadata: true}}
}

// WatchedGVRs returns nothing: a workload is made of several resources.
func (*Workload) WatchedGVRs(context.Context) []WatchedGVR { return nil }

// WatchedGVRs returns nothing: what is listed depends on the bindings of a
// role, or on a role of a binding, that no one resource stands for.
func (*Rbac) WatchedGVRs(context.Context) []WatchedGVR { return nil }

// WatchedGVRs returns nothing, see Rbac.
func (*Policy) WatchedGVRs(context.Context) []WatchedGVR { return nil }

// WatchedGVRs returns nothing, see Rbac.
func (*Subject) WatchedGVRs(context.Context) []WatchedGVR { return nil }
