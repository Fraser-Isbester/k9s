// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/derailed/k9s/internal/agent/watch"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
)

// watchProvider is an optional interface that App may implement to expose
// watches across multiple agent sessions. When absent, Watches falls back
// to App.agentWatch.
type watchProvider interface {
	listWatches() []*render.WatchEntry
	cancelWatch(id string) error
}

// Watches presents active background watches as a first-class table view.
type Watches struct {
	ResourceViewer
}

// NewWatches returns a new watches viewer.
func NewWatches(gvr *client.GVR) ResourceViewer {
	w := Watches{ResourceViewer: NewBrowser(gvr)}
	w.GetTable().SetEnterFn(w.describeRow)
	w.SetContextFn(w.watchContext)
	w.AddBindKeysFn(w.bindKeys)
	w.GetTable().SetSortCol("ID", true)

	return &w
}

func (w *Watches) bindKeys(aa *ui.KeyActions) {
	aa.Delete(ui.KeyShiftA)
	hintEnter(aa, "Describe")
	aa.Add(ui.KeyD, ui.NewKeyAction("Describe", w.describeCmd, true))
	aa.Add(tcell.KeyCtrlD, ui.NewKeyAction("Cancel", w.cancelCmd, true))
}

func (w *Watches) watchContext(ctx context.Context) context.Context {
	return render.WithWatchCatalog(ctx, w.listEntries)
}

func (w *Watches) listEntries() []*render.WatchEntry {
	app := w.App()
	if app == nil {
		return nil
	}
	if p, ok := any(app).(watchProvider); ok {
		return p.listWatches()
	}
	if app.agentWatch == nil {
		return nil
	}

	infos := app.agentWatch.List()
	entries := make([]*render.WatchEntry, 0, len(infos))
	now := time.Now()
	for i := range infos {
		entries = append(entries, watchInfoToEntry(&infos[i], now))
	}

	return entries
}

func (w *Watches) cancelCmd(evt *tcell.EventKey) *tcell.EventKey {
	id := w.GetTable().GetSelectedItem()
	if id == "" {
		return evt
	}
	app := w.App()
	if app == nil {
		return nil
	}

	var err error
	if p, ok := any(app).(watchProvider); ok {
		err = p.cancelWatch(id)
	} else if app.agentWatch != nil {
		if !app.agentWatch.Cancel(id) {
			err = fmt.Errorf("watch %q not found", id)
		}
	} else {
		err = fmt.Errorf("no watch manager active")
	}
	if err != nil {
		app.Flash().Err(err)
		return nil
	}
	app.Flash().Infof("Canceled watch %s", id)
	w.Refresh()

	return nil
}

func (w *Watches) describeRow(app *App, _ ui.Tabular, _ *client.GVR, id string) {
	if id == "" || app == nil {
		return
	}
	w.openDescribe(app, id)
}

func (w *Watches) describeCmd(evt *tcell.EventKey) *tcell.EventKey {
	id := w.GetTable().GetSelectedItem()
	if id == "" {
		return evt
	}
	app := w.App()
	if app == nil {
		return nil
	}
	w.openDescribe(app, id)

	return nil
}

func (w *Watches) openDescribe(app *App, id string) {
	var body string
	if wi := w.findWatchInfo(app, id); wi != nil {
		body = formatWatchDescribe(wi, time.Now())
	} else {
		for _, e := range w.listEntries() {
			if e.ID == id {
				body = formatWatchEntryDescribe(e)
				break
			}
		}
	}
	if body == "" {
		app.Flash().Errf("Watch %q not found", id)
		return
	}
	details := NewDetails(app, "Watch", id, contentYAML, true).Update(body)
	if err := app.inject(details, false); err != nil {
		app.Flash().Err(err)
	}
}

func (*Watches) findWatchInfo(app *App, id string) *watch.WatchInfo {
	if app == nil || app.agentWatch == nil {
		return nil
	}
	infos := app.agentWatch.List()
	for i := range infos {
		if infos[i].ID == id {
			return &infos[i]
		}
	}
	return nil
}

func formatWatchDescribe(wi *watch.WatchInfo, now time.Time) string {
	var b strings.Builder
	fmt.Fprintf(&b, "ID:        %s\n", wi.ID)
	if wi.Label != "" {
		fmt.Fprintf(&b, "Label:     %s\n", wi.Label)
	}
	fmt.Fprintf(&b, "Kind:      %s\n", wi.Kind)
	cluster := wi.Cluster
	if cluster == "" {
		cluster = "*"
	}
	fmt.Fprintf(&b, "Cluster:   %s\n", cluster)
	fmt.Fprintf(&b, "On Fire:   %s\n", wi.OnFire)
	if wi.Namespace != "" {
		fmt.Fprintf(&b, "Namespace: %s\n", wi.Namespace)
	}
	if wi.Resource != "" {
		fmt.Fprintf(&b, "Resource:  %s\n", wi.Resource)
	}
	if wi.Name != "" {
		fmt.Fprintf(&b, "Name:      %s\n", wi.Name)
	}
	if wi.Condition != "" {
		fmt.Fprintf(&b, "Condition: %s\n", wi.Condition)
	}
	if wi.Reason != "" {
		fmt.Fprintf(&b, "Reason:    %s\n", wi.Reason)
	}
	if wi.Expr != "" {
		fmt.Fprintf(&b, "PromQL:    %s\n", wi.Expr)
		fmt.Fprintf(&b, "Threshold: %s %g\n", wi.Op, wi.Value)
	}
	if wi.For > 0 {
		fmt.Fprintf(&b, "For:       %s\n", wi.For)
	}
	if wi.Timeout > 0 {
		fmt.Fprintf(&b, "Timeout:   %s\n", wi.Timeout)
	}
	if !wi.CreatedAt.IsZero() {
		fmt.Fprintf(&b, "Created:   %s\n", wi.CreatedAt.Format(time.RFC3339))
	}
	if !wi.ExpiresAt.IsZero() {
		rem := wi.ExpiresAt.Sub(now)
		remStr := "expired"
		if rem > 0 {
			remStr = rem.Truncate(time.Second).String()
		}
		fmt.Fprintf(&b, "Expires:   %s (%s)\n", wi.ExpiresAt.Format(time.RFC3339), remStr)
	}

	return b.String()
}

func formatWatchEntryDescribe(e *render.WatchEntry) string {
	var b strings.Builder
	fmt.Fprintf(&b, "ID:      %s\n", e.ID)
	if e.Label != "" {
		fmt.Fprintf(&b, "Label:   %s\n", e.Label)
	}
	fmt.Fprintf(&b, "Kind:    %s\n", e.Kind)
	fmt.Fprintf(&b, "Cluster: %s\n", e.Cluster)
	fmt.Fprintf(&b, "Target:  %s\n", e.Target)
	fmt.Fprintf(&b, "On Fire: %s\n", e.Action)
	fmt.Fprintf(&b, "Expires: %s\n", e.Expires)

	return b.String()
}

func watchInfoToEntry(wi *watch.WatchInfo, now time.Time) *render.WatchEntry {
	target := formatWatchTarget(wi)
	expires := "-"
	if !wi.ExpiresAt.IsZero() {
		rem := wi.ExpiresAt.Sub(now)
		if rem <= 0 {
			expires = "expired"
		} else {
			expires = rem.Truncate(time.Second).String()
		}
	}
	cluster := wi.Cluster
	if cluster == "" {
		cluster = "*"
	}

	return &render.WatchEntry{
		ID:      wi.ID,
		Label:   wi.Label,
		Kind:    string(wi.Kind),
		Cluster: cluster,
		Target:  target,
		Action:  string(wi.OnFire),
		Expires: expires,
	}
}

func formatWatchTarget(wi *watch.WatchInfo) string {
	switch wi.Kind {
	case watch.KindPromQL:
		if wi.Expr != "" {
			return fmt.Sprintf("%s %s %g", wi.Expr, wi.Op, wi.Value)
		}
		return "-"
	default:
		var parts []string
		if wi.Namespace != "" {
			parts = append(parts, wi.Namespace)
		}
		if wi.Resource != "" {
			parts = append(parts, wi.Resource)
		}
		if wi.Name != "" {
			parts = append(parts, wi.Name)
		}
		base := strings.Join(parts, "/")
		if wi.Reason != "" {
			if base != "" {
				return base + " (" + wi.Reason + ")"
			}
			return wi.Reason
		}
		if wi.Condition != "" {
			if base != "" {
				return base + " (" + wi.Condition + ")"
			}
			return wi.Condition
		}
		if base == "" {
			return "-"
		}
		return base
	}
}
