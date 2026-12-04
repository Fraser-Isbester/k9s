// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
)

// ServiceAccount represents a serviceaccount viewer.
type ServiceAccount struct {
	ResourceViewer
}

// NewServiceAccount returns a new viewer.
func NewServiceAccount(gvr *client.GVR) ResourceViewer {
	s := ServiceAccount{
		ResourceViewer: NewOwnerExtender(NewBrowser(gvr)),
	}
	s.AddBindKeysFn(s.bindKeys)
	s.SetContextFn(s.subjectCtx)

	return &s
}

func (s *ServiceAccount) bindKeys(aa *ui.KeyActions) {
	aa.Bulk(ui.KeyMap{
		ui.KeyU:        ui.NewKeyAction("UsedBy", s.refCmd, true),
		tcell.KeyEnter: ui.NewKeyAction("Rules", s.policyCmd, true),
	})
}

func (*ServiceAccount) subjectCtx(ctx context.Context) context.Context {
	return context.WithValue(ctx, internal.KeySubjectKind, sa)
}

func (s *ServiceAccount) refCmd(evt *tcell.EventKey) *tcell.EventKey {
	return scanSARefs(evt, s.App(), s.GetTable(), client.SaGVR)
}

func (s *ServiceAccount) policyCmd(evt *tcell.EventKey) *tcell.EventKey {
	path := s.GetTable().GetSelectedItem()
	if path == "" {
		return evt
	}
	r, err := s.App().ref(path)
	if err != nil {
		s.App().Flash().Err(err)
		return nil
	}
	pol := NewPolicy(s.App(), sa, r.Path)
	pol.SetContextFn(pinned(r.Cluster, pol.subjectCtx))
	if err := s.App().inject(pol, false); err != nil {
		s.App().Flash().Err(err)
	}

	return nil
}

func scanSARefs(evt *tcell.EventKey, a *App, t *Table, gvr *client.GVR) *tcell.EventKey {
	path := t.GetSelectedItem()
	if path == "" {
		return evt
	}

	f, plain, err := a.factoryFor(path)
	if err != nil {
		a.Flash().Err(err)
		return nil
	}
	cluster, _ := clusterOf(path)
	ctx := context.Background()
	refs, err := dao.ScanForSARefs(refContext(gvr, plain, true)(ctx), f)
	if err != nil {
		a.Flash().Err(err)
		return nil
	}
	if len(refs) == 0 {
		a.Flash().Warnf("No references found at this time for %s::%s. Check again later!", gvr, a.displayPath(path))
		return nil
	}
	a.Flash().Infof("Viewing references for %s::%s", gvr, a.displayPath(path))
	view := NewReference(client.RefGVR)
	view.SetContextFn(pinned(cluster, refContext(gvr, plain, false)))
	if err := a.inject(view, false); err != nil {
		a.Flash().Err(err)
	}

	return nil
}
