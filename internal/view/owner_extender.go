// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/k9s/internal/ui/dialog"
	"github.com/derailed/tcell/v2"
	"github.com/go-errors/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// OwnerExtender adds owner actions to a given viewer.
type OwnerExtender struct {
	ResourceViewer
}

// NewOwnerExtender returns a new extender.
func NewOwnerExtender(r ResourceViewer) ResourceViewer {
	v := &OwnerExtender{ResourceViewer: r}
	v.AddBindKeysFn(v.bindKeys)

	return v
}

func (v *OwnerExtender) bindKeys(aa *ui.KeyActions) {
	aa.Add(ui.KeyShiftJ, ui.NewKeyActionWithOpts("Jump Owner", v.ownerCmd, ui.ActionOpts{Visible: true, Groups: ui.GroupFirst}))
}

func (v *OwnerExtender) ownerCmd(evt *tcell.EventKey) *tcell.EventKey {
	path := v.GetTable().GetSelectedItem()
	if path == "" {
		return evt
	}
	if client.IsGroupFQN(path) {
		// What owns the object is read from the first cluster that has it.
		g, ok := v.App().groupOf(v.GetTable().GetModel(), path)
		if !ok {
			return nil
		}
		if have := g.have(); len(have) > 0 {
			path = have[0].Path
		}
	}

	if err := v.findOwnerFor(path); err != nil {
		slog.Warn("Unable to jump to owner of resource",
			slogs.FQN, v.App().displayPath(path),
			slogs.Error, err,
		)
		v.App().Flash().Warnf("Unable to jump owner: %s", err)
	}
	return nil
}

func (v *OwnerExtender) findOwnerFor(path string) error {
	res, ref, err := v.App().accessorFor(v.GVR(), path)
	if err != nil {
		return err
	}

	ctx := context.WithValue(v.defaultCtx(), internal.KeyFactory, ref.Factory)
	o, err := res.Get(ctx, ref.Path)
	if err != nil {
		return err
	}

	u, ok := v.asUnstructuredObject(o)
	if !ok {
		return errors.Errorf("unsupported object type: %t", o)
	}

	ns, _ := client.Namespaced(ref.Path)
	ownerReferences := u.GetOwnerReferences()
	if len(ownerReferences) == 1 {
		return v.jumpOwner(ref.Cluster, ns, &ownerReferences[0])
	} else if len(ownerReferences) > 1 {
		owners := make([]string, 0, len(ownerReferences))
		for idx, ownerRef := range ownerReferences {
			owners = append(owners, fmt.Sprintf("%d: %s", idx, ownerRef.Kind))
		}

		d := v.App().Styles.Dialog()
		dialog.ShowSelection(&d, v.App().Content.Pages, "Jump To", owners, func(index int) {
			if index >= 0 {
				err = v.jumpOwner(ref.Cluster, ns, &ownerReferences[index])
			}
		})
		return err
	}

	return errors.Errorf("no owner found")
}

func (v *OwnerExtender) jumpOwner(cluster, ns string, owner *metav1.OwnerReference) error {
	gv, err := schema.ParseGroupVersion(owner.APIVersion)
	if err != nil {
		return err
	}

	meta, err := v.App().resMetaOf(cluster)
	if err != nil {
		return err
	}
	gvr, namespaced, found := meta.GVK2GVR(gv, owner.Kind)
	if !found {
		return errors.Errorf("unsupported GVK: %s/%s", owner.APIVersion, owner.Kind)
	}

	var ownerFQN string
	if namespaced {
		ownerFQN = client.FQN(ns, owner.Name)
	} else {
		ownerFQN = client.FQN(client.ClusterScope, owner.Name)
	}

	// The owner lives in the cluster of what it owns.
	v.App().gotoResource(gvr.String(), client.ClusterFQN(cluster, ownerFQN), false, true)
	return nil
}

func (v *OwnerExtender) defaultCtx() context.Context {
	return v.App().fleetCtx(context.WithValue(context.Background(), internal.KeyFactory, v.App().factory))
}

func (*OwnerExtender) asUnstructuredObject(o runtime.Object) (*unstructured.Unstructured, bool) {
	switch v := o.(type) {
	case *unstructured.Unstructured:
		return v, true
	case *render.PodWithMetrics:
		return v.Raw, true
	default:
		return nil, false
	}
}
