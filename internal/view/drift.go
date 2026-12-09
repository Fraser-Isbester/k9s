// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/drift"
	"github.com/derailed/k9s/internal/istio"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
)

const diffTimeout = 15 * time.Second

// Drift presents the workloads of the fleet and where they differ from one
// cluster to the next.
type Drift struct {
	ResourceViewer

	kinds       []string
	onlyDrifted atomic.Bool
	stats       istio.DriftStats
}

// NewDrift returns a new viewer.
func NewDrift(gvr *client.GVR) ResourceViewer {
	return newDrift(gvr, nil)
}

// newDrift returns a viewer on the given kinds of workloads, all if none.
func newDrift(gvr *client.GVR, kinds []string) *Drift {
	d := Drift{ResourceViewer: NewBrowser(gvr), kinds: kinds}
	d.GetTable().SetEnterFn(d.showWorkload)
	d.GetTable().SetCountFn(d.countText)
	d.SetContextFn(d.driftContext)
	d.AddBindKeysFn(d.bindKeys)
	// What drifts first.
	d.GetTable().SetSortCol("DRIFT", false)

	return &d
}

// Init initializes the viewer. Drift is for fleets.
func (d *Drift) Init(ctx context.Context) error {
	app, err := extractApp(ctx)
	if err != nil {
		return err
	}
	if len(app.meshMembers()) < 2 {
		app.Flash().Err(istio.ErrNeedsFleet)
		return istio.ErrNeedsFleet
	}

	return d.ResourceViewer.Init(ctx)
}

func (d *Drift) bindKeys(aa *ui.KeyActions) {
	aa.Delete(ui.KeyShiftA)
	hintEnter(aa, "Workloads")
	aa.Bulk(ui.KeyMap{
		ui.KeyD: ui.NewKeyAction("Diff", d.diffCmd, true),
		ui.KeyT: ui.NewKeyAction("Toggle Drifted Only", d.toggleCmd, true),
	})
}

// driftContext hands the model the clusters to compare, and what to compare.
func (d *Drift) driftContext(ctx context.Context) context.Context {
	ctx = istio.WithEnv(ctx, d.App().istioEnv())

	return istio.WithDrift(ctx, &istio.DriftOpts{
		Kinds:       d.kinds,
		OnlyDrifted: d.onlyDrifted.Load(),
		Stats:       &d.stats,
	})
}

// countText is what the title counts: the workloads that drift out of all of
// them, and the clusters that could not be read.
func (d *Drift) countText(_ int64) string {
	drifted, total, failed := d.stats.Snapshot()
	txt := fmt.Sprintf("%d/%d", drifted, total)
	if len(failed) > 0 {
		txt += " !" + strings.Join(failed, ",")
	}

	return txt
}

func (d *Drift) toggleCmd(*tcell.EventKey) *tcell.EventKey {
	on := !d.onlyDrifted.Load()
	d.onlyDrifted.Store(on)
	if on {
		d.App().Flash().Info("Showing drifted workloads only")
	} else {
		d.App().Flash().Info("Showing all workloads")
	}
	d.Start()

	return nil
}

// showWorkload shows the merged table of the kind, down to the workload.
func (*Drift) showWorkload(app *App, _ ui.Tabular, _ *client.GVR, path string) {
	line, err := workloadCmd(path)
	if err != nil {
		app.Flash().Err(err)
		return
	}
	app.gotoResource(line, "", false, true)
}

// workloadCmd is the command that shows a workload of the fleet, whose row
// path is that of the drift view: the merged table of its kind, in its
// namespace, filtered to its name.
func workloadCmd(path string) (string, error) {
	gvr, fqn, ok := parsePath(path)
	if !ok {
		return "", fmt.Errorf("unable to parse path: %q", path)
	}
	ns, name := client.Namespaced(fqn)

	return fmt.Sprintf("%s %s /(^|\\s)%s(\\s|$)", gvr, ns, regexp.QuoteMeta(name)), nil
}

func (d *Drift) diffCmd(evt *tcell.EventKey) *tcell.EventKey {
	path := d.GetTable().GetSelectedItem()
	if path == "" {
		return evt
	}
	app := d.App()
	gvr, fqn, ok := parsePath(path)
	if !ok {
		app.Flash().Errf("Unable to parse path: %q", path)
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), diffTimeout)
	defer cancel()
	out, err := istio.DiffOf(ctx, app.istioEnv(), gvr, fqn)
	if err != nil {
		app.Flash().Err(err)
		return nil
	}
	details := NewDetails(app, "Diff", fqn, contentYAML, true).Update(out)
	if err := app.inject(details, false); err != nil {
		app.Flash().Err(err)
	}

	return nil
}

// DriftExtender adds a drift action to a viewer of workloads.
type DriftExtender struct {
	ResourceViewer
}

// NewDriftExtender returns a new extender.
func NewDriftExtender(r ResourceViewer) ResourceViewer {
	v := &DriftExtender{ResourceViewer: r}
	v.AddBindKeysFn(v.bindKeys)

	return v
}

func (v *DriftExtender) bindKeys(aa *ui.KeyActions) {
	if !v.App().isFleet() {
		return
	}
	aa.Add(ui.KeyShiftD, ui.NewKeyActionWithOpts("Drift", v.driftCmd, ui.ActionOpts{Visible: true, Groups: ui.GroupPass}))
}

func (v *DriftExtender) driftCmd(evt *tcell.EventKey) *tcell.EventKey {
	app := v.App()
	if !app.isFleet() {
		app.Flash().Err(istio.ErrNeedsFleet)
		return nil
	}
	kind, ok := kindOf(v.GVR())
	if !ok {
		return evt
	}
	d := newDrift(client.DriftGVR, []string{kind})
	if err := app.inject(d, false); err != nil {
		app.Flash().Err(err)
	}

	return nil
}

func kindOf(gvr *client.GVR) (string, bool) {
	for _, k := range drift.Kinds {
		if g, ok := istio.GVROf(k); ok && g == gvr {
			return k, true
		}
	}

	return "", false
}
