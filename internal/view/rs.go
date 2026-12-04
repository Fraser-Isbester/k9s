// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"fmt"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/k9s/internal/ui/dialog"
	"github.com/derailed/tcell/v2"
)

// ReplicaSet presents a replicaset viewer.
type ReplicaSet struct {
	ResourceViewer
}

// NewReplicaSet returns a new viewer.
func NewReplicaSet(gvr *client.GVR) ResourceViewer {
	r := ReplicaSet{
		ResourceViewer: NewOwnerExtender(
			NewVulnerabilityExtender(
				NewBrowser(gvr),
			),
		),
	}
	r.AddBindKeysFn(r.bindKeys)
	r.GetTable().SetEnterFn(r.showPods)

	return &r
}

func (r *ReplicaSet) bindKeys(aa *ui.KeyActions) {
	aa.Bulk(ui.KeyMap{
		tcell.KeyCtrlL: ui.NewKeyAction("Rollback", r.rollbackCmd, true),
	})
}

func (*ReplicaSet) showPods(app *App, _ ui.Tabular, _ *client.GVR, path string) {
	f, plain, err := app.factoryFor(path)
	if err != nil {
		app.Flash().Err(err)
		return
	}
	var drs dao.ReplicaSet
	rs, err := drs.Load(f, plain)
	if err != nil {
		app.Flash().Err(err)
		return
	}

	showPodsFromSelector(app, path, rs.Spec.Selector)
}

func (r *ReplicaSet) rollbackCmd(evt *tcell.EventKey) *tcell.EventKey {
	path := r.GetTable().GetSelectedItem()
	if path == "" {
		return evt
	}
	if r.App().refuseReadOnly("rollback", path) {
		return nil
	}

	msg := fmt.Sprintf("Rollback %s %s?", r.GVR(), r.App().displayPath(path))

	d := r.App().Styles.Dialog()
	dialog.ShowConfirm(&d, r.App().Content.Pages, "Rollback", msg, func() {
		ref, err := r.App().mutate("rollback", path)
		if err != nil {
			r.App().Flash().Err(err)
			return
		}
		r.App().Flash().Infof("Rolling back %s %s", r.GVR(), r.App().displayPath(path))
		var drs dao.ReplicaSet
		drs.Init(ref.Factory, r.GVR())
		if err := drs.Rollback(ref.Path); err != nil {
			r.App().Flash().Err(err)
		} else {
			r.App().Flash().Infof("%s successfully rolled back", r.App().displayPath(path))
		}
		r.Refresh()
	}, func() {})

	return nil
}
