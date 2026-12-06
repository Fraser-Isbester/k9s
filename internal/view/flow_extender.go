// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"errors"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
)

// FlowExtender adds the action that shows where the traffic of a service comes
// in to a viewer of services.
type FlowExtender struct {
	ResourceViewer
}

// NewFlowExtender returns a new extender.
func NewFlowExtender(r ResourceViewer) ResourceViewer {
	v := &FlowExtender{ResourceViewer: r}
	v.AddBindKeysFn(v.bindKeys)

	return v
}

func (v *FlowExtender) bindKeys(aa *ui.KeyActions) {
	// Bound outside a fleet too, with no hint: the key says why it can't work
	// instead of doing nothing.
	aa.Add(ui.KeyShiftI, ui.NewKeyAction("Inbound", v.flowCmd, v.App().isFleet()))
}

func (v *FlowExtender) flowCmd(evt *tcell.EventKey) *tcell.EventKey {
	if !v.App().isFleet() {
		v.App().Flash().Err(errFlowNeedsFleet)
		return nil
	}
	path := v.GetTable().GetSelectedItem()
	if path == "" {
		return evt
	}

	return showFlow(v.App(), path)
}

// showFlow shows the inbound traffic of the service of a row, whose path may
// carry the cluster it belongs to: the view is of the service in every cluster
// of the fleet.
func showFlow(app *App, path string) *tcell.EventKey {
	_, plain := clusterOf(path)
	ns, name := client.Namespaced(plain)
	if ns == "" || name == "" {
		app.Flash().Err(errFlowNeedsService)
		return nil
	}

	// The view flashes the refusals of its own: once is enough.
	err := app.inject(NewFlowOf(client.FlowGVR, flow.ServiceRef{Namespace: ns, Name: name}), false)
	if err != nil && !errors.Is(err, errFlowNeedsFleet) {
		app.Flash().Err(err)
	}

	return nil
}
