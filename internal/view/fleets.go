// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"log/slog"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
)

// Fleets presents the fleets of the config.
type Fleets struct {
	ResourceViewer
}

// NewFleets returns a new viewer.
func NewFleets(gvr *client.GVR) ResourceViewer {
	f := Fleets{ResourceViewer: NewBrowser(gvr)}
	f.GetTable().SetEnterFn(f.useFleet)
	f.SetContextFn(f.catalogContext)
	f.AddBindKeysFn(f.bindKeys)
	f.GetTable().SetSortCol("NAME", true)

	return &f
}

func (f *Fleets) bindKeys(aa *ui.KeyActions) {
	// A fleet is defined from the contexts of a session, not from here.
	aa.Delete(ui.KeyShiftA)
	hintEnter(aa, "Use")
	aa.Add(tcell.KeyCtrlD, ui.NewKeyAction("Delete", f.deleteCmd, true))
}

func (f *Fleets) catalogContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, internal.KeyFleetCatalog, render.FleetCatalog(f.App().fleetCatalog))
}

// useFleet makes the fleet under the cursor the session's.
func (f *Fleets) useFleet(app *App, _ ui.Tabular, _ *client.GVR, name string) {
	slog.Debug("Using fleet", slogs.FQN, name)
	if err := useContext(app, "fleet:"+name); err != nil {
		app.Flash().Err(err)
		return
	}
	app.clearHistory()
	f.Refresh()
}

func (f *Fleets) deleteCmd(evt *tcell.EventKey) *tcell.EventKey {
	name := f.GetTable().GetSelectedItem()
	if name == "" {
		return evt
	}
	if err := f.App().removeFleet(name); err != nil {
		f.App().Flash().Err(err)
	}

	return nil
}

// hintEnter tells what enter does on the rows of a view that opens them, which
// the menu leaves out for the views that list resources.
func hintEnter(aa *ui.KeyActions, what string) {
	if a, ok := aa.Get(tcell.KeyEnter); ok {
		a.Description, a.Opts.Visible = what, true
		aa.Add(tcell.KeyEnter, a)
	}
}
