// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/ui"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
)

// Service represents a service viewer.
type Service struct {
	ResourceViewer
}

// NewService returns a new viewer.
func NewService(gvr *client.GVR) ResourceViewer {
	s := Service{
		ResourceViewer: NewPortForwardExtender(
			NewOwnerExtender(
				NewTrafficExtender(NewFlowExtender(NewLogsExtender(NewBrowser(gvr), nil))),
			),
		),
	}
	s.GetTable().SetEnterFn(s.showPods)
	s.GetTable().SetGroupEnterFn(s.showGroupPods)

	return &s
}

// Protocol...

func (s *Service) showPods(a *App, _ ui.Tabular, _ *client.GVR, path string) {
	showServicePods(a, s.GVR(), path)
}

// showServicePods shows the pods a service selects, on the cluster it is of.
func showServicePods(a *App, gvr *client.GVR, path string) {
	f, plain, err := a.factoryFor(path)
	if err != nil {
		a.Flash().Err(err)
		return
	}
	var res dao.Service
	res.Init(f, gvr)

	svc, err := res.GetInstance(plain)
	if err != nil {
		a.Flash().Err(err)
		return
	}
	if svc.Spec.Type == v1.ServiceTypeExternalName {
		a.Flash().Warnf("No matching pods. Service %s is an external service.", a.displayPath(path))
		return
	}
	if svc.Spec.Selector == nil {
		a.Flash().Warnf("No matching pods. Service %s does not provide any selectors", a.displayPath(path))
		return
	}

	showPods(a, path, labels.SelectorFromSet(svc.Spec.Selector), "")
}

// showGroupPods shows the pods a service selects, on every cluster that has it.
func (s *Service) showGroupPods(a *App, g groupTarget) {
	showGroupPods(a, g, func(m member) (labels.Selector, error) {
		svc, err := serviceOn(a, s.GVR(), m.Path)
		if err != nil {
			return nil, err
		}
		if svc.Spec.Type == v1.ServiceTypeExternalName || svc.Spec.Selector == nil {
			return labels.Nothing(), nil
		}

		return labels.SelectorFromSet(svc.Spec.Selector), nil
	})
}

// serviceOn reads the service a cluster qualified path names.
func serviceOn(a *App, gvr *client.GVR, path string) (*v1.Service, error) {
	f, plain, err := a.factoryFor(path)
	if err != nil {
		return nil, err
	}
	var res dao.Service
	res.Init(f, gvr)

	return res.GetInstance(plain)
}
