// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/ui"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/labels"
)

// StatefulSet represents a statefulset viewer.
type StatefulSet struct {
	ResourceViewer
}

// NewStatefulSet returns a new viewer.
func NewStatefulSet(gvr *client.GVR) ResourceViewer {
	var s StatefulSet
	s.ResourceViewer = NewPortForwardExtender(
		NewVulnerabilityExtender(
			NewRestartExtender(
				NewScaleExtender(
					NewImageExtender(
						NewOwnerExtender(
							NewLogsExtender(NewBrowser(gvr), s.logOptions),
						),
					),
				),
			),
		),
	)
	s.ResourceViewer = NewDriftExtender(s.ResourceViewer)
	s.GetTable().SetEnterFn(s.showPods)
	s.GetTable().SetGroupEnterFn(func(app *App, g groupTarget) { showGroupPods(app, g, s.selectorOf) })

	return &s
}

func (s *StatefulSet) logOptions(path string, prev bool) (*dao.LogOptions, error) {
	sts, err := s.getInstance(path)
	if err != nil {
		return nil, err
	}

	return podLogOptions(s.App(), client.PlainPath(path), prev, &sts.ObjectMeta, &sts.Spec.Template.Spec), nil
}

func (s *StatefulSet) showPods(app *App, _ ui.Tabular, _ *client.GVR, path string) {
	i, err := s.getInstance(path)
	if err != nil {
		app.Flash().Err(err)
		return
	}

	showPodsFromSelector(app, path, i.Spec.Selector)
}

// selectorOf returns what the stateful set of a cluster selects.
func (s *StatefulSet) selectorOf(m member) (labels.Selector, error) {
	i, err := s.getInstance(m.Path)
	if err != nil {
		return nil, err
	}

	return workloadSelector(i.Spec.Selector)
}

func (s *StatefulSet) getInstance(path string) (*appsv1.StatefulSet, error) {
	f, plain, err := s.App().factoryFor(path)
	if err != nil {
		return nil, err
	}
	var sts dao.StatefulSet

	return sts.GetInstance(f, plain)
}
