// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"sync/atomic"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/istio"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
)

// Traffic presents the services of the fleet, where traffic to them can go
// across the clusters, and whether failover is set up the same everywhere.
type Traffic struct {
	ResourceViewer

	onlyFlagged atomic.Bool
	stats       istio.TrafficStats
}

// NewTraffic returns a new viewer.
func NewTraffic(gvr *client.GVR) ResourceViewer {
	t := Traffic{ResourceViewer: NewBrowser(gvr)}
	t.GetTable().SetEnterFn(t.showService)
	t.GetTable().SetCountFn(t.countText)
	t.SetContextFn(t.trafficContext)
	t.AddBindKeysFn(t.bindKeys)
	// What is flagged first.
	t.GetTable().SetSortCol("FLAGS", false)

	return &t
}

// Init initializes the viewer. Traffic is for fleets.
func (t *Traffic) Init(ctx context.Context) error {
	app, err := extractApp(ctx)
	if err != nil {
		return err
	}
	if len(app.meshMembers()) < 2 {
		app.Flash().Err(istio.ErrTrafficNeedsFleet)
		return istio.ErrTrafficNeedsFleet
	}

	return t.ResourceViewer.Init(ctx)
}

func (t *Traffic) bindKeys(aa *ui.KeyActions) {
	aa.Delete(ui.KeyShiftA)
	hintEnter(aa, "Services")
	aa.Bulk(ui.KeyMap{
		ui.KeyD: ui.NewKeyAction("Diff", t.diffCmd, true),
		ui.KeyT: ui.NewKeyAction("Toggle Flagged Only", t.toggleCmd, true),
		// Not a hint: the header has no room for another one next to the logo, and
		// the key is the one the services have, where it is shown.
		ui.KeyShiftI: ui.NewKeyAction("Inbound", t.flowCmd, false),
	})
}

// trafficContext hands the model the clusters to read, and what to show.
func (t *Traffic) trafficContext(ctx context.Context) context.Context {
	ctx = istio.WithEnv(ctx, t.App().istioEnv())

	return istio.WithTraffic(ctx, &istio.TrafficOpts{
		OnlyFlagged: t.onlyFlagged.Load(),
		Stats:       &t.stats,
	})
}

// countText is what the title counts: the services that are flagged out of
// all of them, and the clusters that could not be read.
func (t *Traffic) countText(_ int64) string {
	flagged, total, failed := t.stats.Snapshot()
	txt := fmt.Sprintf("%d/%d", flagged, total)
	if len(failed) > 0 {
		txt += " !" + strings.Join(failed, ",")
	}

	return txt
}

func (t *Traffic) toggleCmd(*tcell.EventKey) *tcell.EventKey {
	on := !t.onlyFlagged.Load()
	t.onlyFlagged.Store(on)
	if on {
		t.App().Flash().Info("Showing flagged services only")
	} else {
		t.App().Flash().Info("Showing all services")
	}
	t.Start()

	return nil
}

// showService shows the merged table of services, down to the service.
func (*Traffic) showService(app *App, _ ui.Tabular, _ *client.GVR, path string) {
	app.gotoResource(serviceCmd(path), "", false, true)
}

// serviceCmd is the command that shows a service of the fleet, whose row
// path is that of the traffic view: the merged services, in its namespace,
// filtered to its name.
func serviceCmd(path string) string {
	ns, name := client.Namespaced(path)

	return fmt.Sprintf("%s %s /(^|\\s)%s(\\s|$)", client.SvcGVR, ns, regexp.QuoteMeta(name))
}

// flowCmd shows where the traffic of the selected service comes in.
func (t *Traffic) flowCmd(evt *tcell.EventKey) *tcell.EventKey {
	path := t.GetTable().GetSelectedItem()
	if path == "" {
		return evt
	}

	return showFlow(t.App(), path)
}

func (t *Traffic) diffCmd(evt *tcell.EventKey) *tcell.EventKey {
	path := t.GetTable().GetSelectedItem()
	if path == "" {
		return evt
	}
	app := t.App()
	ns, name := client.Namespaced(path)

	ctx, cancel := context.WithTimeout(context.Background(), diffTimeout)
	defer cancel()
	out, err := istio.TrafficDiffOf(ctx, app.istioEnv(), ns, name)
	if err != nil {
		app.Flash().Err(err)
		return nil
	}
	details := NewDetails(app, "Diff", path, contentYAML, true).Update(out)
	if err := app.inject(details, false); err != nil {
		app.Flash().Err(err)
	}

	return nil
}

// TrafficExtender adds a traffic action to a viewer of services.
type TrafficExtender struct {
	ResourceViewer
}

// NewTrafficExtender returns a new extender.
func NewTrafficExtender(r ResourceViewer) ResourceViewer {
	v := &TrafficExtender{ResourceViewer: r}
	v.AddBindKeysFn(v.bindKeys)

	return v
}

func (v *TrafficExtender) bindKeys(aa *ui.KeyActions) {
	if !v.App().isFleet() {
		return
	}
	aa.Add(ui.KeyShiftT, ui.NewKeyAction("Traffic", v.trafficCmd, true))
}

func (v *TrafficExtender) trafficCmd(evt *tcell.EventKey) *tcell.EventKey {
	app := v.App()
	if !app.isFleet() {
		app.Flash().Err(istio.ErrTrafficNeedsFleet)
		return nil
	}
	path := v.GetTable().GetSelectedItem()
	if path == "" {
		return evt
	}
	_, plain := clusterOf(path)
	app.gotoResource(fmt.Sprintf("%s %s", client.TrafficGVR, trafficFilter(plain)), "", false, true)

	return nil
}

// trafficFilter is the arguments of the traffic command that show a service:
// its namespace, and a filter on its name.
func trafficFilter(plain string) string {
	ns, name := client.Namespaced(plain)

	return fmt.Sprintf("%s /(^|\\s)%s(\\s|$)", ns, regexp.QuoteMeta(name))
}
