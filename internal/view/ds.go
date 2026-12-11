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

// DaemonSet represents a daemon set custom viewer.
type DaemonSet struct {
	ResourceViewer
}

// NewDaemonSet returns a new viewer.
func NewDaemonSet(gvr *client.GVR) ResourceViewer {
	var d DaemonSet
	d.ResourceViewer = NewPortForwardExtender(
		NewVulnerabilityExtender(
			NewRestartExtender(
				NewImageExtender(
					NewOwnerExtender(
						NewLogsExtender(NewBrowser(gvr), d.logOptions),
					),
				),
			),
		),
	)
	d.ResourceViewer = NewDriftExtender(d.ResourceViewer)
	d.GetTable().SetEnterFn(d.showPods)
	d.GetTable().SetGroupEnterFn(func(app *App, g groupTarget) { showGroupPods(app, g, d.selectorOf) })

	return &d
}

func (d *DaemonSet) showPods(app *App, _ ui.Tabular, _ *client.GVR, path string) {
	ds, err := d.getInstance(path)
	if err != nil {
		d.App().Flash().Err(err)
		return
	}

	showPodsFromSelector(app, path, ds.Spec.Selector)
}

func (d *DaemonSet) logOptions(path string, prev bool) (*dao.LogOptions, error) {
	ds, err := d.getInstance(path)
	if err != nil {
		return nil, err
	}

	return podLogOptions(d.App(), client.PlainPath(path), prev, &ds.ObjectMeta, &ds.Spec.Template.Spec), nil
}

// selectorOf returns what the daemon set of a cluster selects.
func (d *DaemonSet) selectorOf(m member) (labels.Selector, error) {
	ds, err := d.getInstance(m.Path)
	if err != nil {
		return nil, err
	}

	return workloadSelector(ds.Spec.Selector)
}

func (d *DaemonSet) getInstance(fqn string) (*appsv1.DaemonSet, error) {
	f, plain, err := d.App().factoryFor(fqn)
	if err != nil {
		return nil, err
	}
	var ds dao.DaemonSet
	ds.Init(f, client.DsGVR)

	return ds.GetInstance(plain)
}
