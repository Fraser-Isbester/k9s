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
	w.SetContextFn(w.watchContext)
	w.AddBindKeysFn(w.bindKeys)
	w.GetTable().SetSortCol("ID", true)

	return &w
}

func (w *Watches) bindKeys(aa *ui.KeyActions) {
	aa.Delete(ui.KeyShiftA)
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
