// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/ui"
)

// CRD represents a crd viewer.
type CRD struct {
	ResourceViewer
}

// NewCRD returns a new viewer.
func NewCRD(gvr *client.GVR) ResourceViewer {
	s := CRD{
		ResourceViewer: NewOwnerExtender(NewBrowser(gvr)),
	}
	s.GetTable().SetEnterFn(s.showCRD)

	return &s
}

func (*CRD) showCRD(app *App, _ ui.Tabular, _ *client.GVR, path string) {
	cluster, plain := clusterOf(path)
	_, crd := client.Namespaced(plain)
	if cluster == "" {
		app.gotoResource(crd, "", false, true)
		return
	}
	// The definition is the one of its row's cluster: so are the resources it
	// declares, and the other clusters don't have to know them.
	gvr, err := app.crdGVR(cluster, crd)
	if err != nil {
		app.Flash().Err(err)
		return
	}
	app.gotoResource(gvr.String(), client.ClusterFQN(cluster, ""), false, true)
}
