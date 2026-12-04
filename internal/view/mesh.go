// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"log/slog"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/istio"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/derailed/k9s/internal/ui"
)

// Mesh presents the clusters of the fleet and what they are to the Istio mesh.
type Mesh struct {
	ResourceViewer
}

// NewMesh returns a new viewer.
func NewMesh(gvr *client.GVR) ResourceViewer {
	m := Mesh{ResourceViewer: NewBrowser(gvr)}
	m.GetTable().SetEnterFn(m.showIstiod)
	m.SetContextFn(m.meshContext)
	m.AddBindKeysFn(m.bindKeys)
	m.GetTable().SetSortCol("CLUSTER", true)

	return &m
}

func (*Mesh) bindKeys(aa *ui.KeyActions) {
	// A cluster is not something to act on from here.
	aa.Delete(ui.KeyShiftA)
}

// meshContext hands the model the clusters to ask.
func (m *Mesh) meshContext(ctx context.Context) context.Context {
	return istio.WithEnv(ctx, m.App().istioEnv())
}

// showIstiod shows the pods of the Istio root namespace of a cluster.
func (*Mesh) showIstiod(app *App, _ ui.Tabular, _ *client.GVR, cluster string) {
	v := NewPod(client.PodGVR)
	v.SetContextFn(pinned(cluster, nil))
	if err := app.Config.SetActiveNamespace(app.istioRootNS()); err != nil {
		slog.Error("Unable to set active namespace during show istio pods", slogs.Error, err)
	}
	if err := app.inject(v, false); err != nil {
		app.Flash().Err(err)
	}
}

// hasSynced tells if what the view lists is ready to be. What k9s makes up
// does not come from informers: it always is.
func (b *Browser) hasSynced() (bool, error) {
	b.mx.RLock()
	meta := b.meta
	b.mx.RUnlock()
	if meta != nil && !dao.IsK8sMeta(meta) {
		return true, nil
	}

	f, err := b.app.sessionFactory(b.Pin())
	if err != nil {
		return false, err
	}

	return f.HasSynced(b.GVR(), b.GetNamespace())
}
