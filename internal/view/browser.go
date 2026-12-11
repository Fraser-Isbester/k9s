// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config/data"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/k9s/internal/ui/dialog"
	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/derailed/tcell/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/sets"
)

// Browser represents a generic resource browser.
type Browser struct {
	*Table

	// gfit is which columns of a table of groups the screen has no room for.
	gfit groupFit
	// drawW is the width the table had when it was last drawn, inside its frame.
	drawW atomic.Int32

	namespaces    map[int]string
	meta          *metav1.APIResource
	accessor      dao.Accessor
	contextFn     ContextFunc
	cancelFn      context.CancelFunc
	mx            sync.RWMutex
	updating      bool
	frames        latest[tableFrame]
	pend          pending
	actionsLoaded atomic.Bool
	firstView     atomic.Int32
	// quiet holds back the next "Viewing" flash, so a message that must stay visible is not covered.
	quiet atomic.Bool
	// ownNS is the namespace the view lists in, if it is not the active one.
	ownNS    string
	hasOwnNS bool
}

// NewBrowser returns a new browser.
func NewBrowser(gvr *client.GVR) ResourceViewer {
	return &Browser{
		Table: NewTable(gvr),
	}
}

func (b *Browser) setUpdating(f bool) {
	b.mx.Lock()
	defer b.mx.Unlock()
	b.updating = f
}

func (b *Browser) getUpdating() bool {
	b.mx.RLock()
	defer b.mx.RUnlock()
	return b.updating
}

// quietNextView holds back the "Viewing" flash of the next first paint.
func (b *Browser) quietNextView() { b.quiet.Store(true) }

// SetCommand sets the current command.
func (b *Browser) SetCommand(i *cmd.Interpreter) {
	b.GetTable().SetCommand(i)
}

// Init watches all running pods in given namespace.
func (b *Browser) Init(ctx context.Context) error {
	app, err := extractApp(ctx)
	if err != nil {
		return err
	}

	b.meta, err = app.metaFor(b.GVR(), b.Pin())
	if err != nil {
		return err
	}
	colorerFn := model1.DefaultColorer
	if r, ok := model.NewRenderer(b.GVR()); ok {
		colorerFn = r.ColorerFunc()
	}
	b.GetTable().SetColorerFn(colorerFn)
	b.GetTable().SetFitFn(b.fitGroups)

	if e := b.Table.Init(ctx); e != nil {
		return e
	}
	ns := client.CleanseNamespace(b.app.Config.ActiveNamespace())
	if own, ok := b.ownNamespace(); ok {
		ns = client.CleanseNamespace(own)
	}
	if dao.IsK8sMeta(b.meta) && b.app.ConOK() {
		if e := b.app.canListAnywhere(ns, b.GVR()); e != nil {
			return e
		}
	}
	if b.App().IsRunning() {
		b.app.CmdBuff().Reset()
	}
	b.SetReadOnly(b.app.Config.IsReadOnly())
	b.SetNoIcon(b.app.Config.K9s.UI.NoIcons)
	b.SetFullGVR(b.app.Config.K9s.UI.UseFullGVRTitle)
	if slices.Contains(singleClusterGVRs, b.GVR()) {
		b.SetClusterTag(b.clusterTag)
	}
	b.SetClusterAliases(b.app.Config.FleetSelection().Aliases)
	b.SetClusterColors(b.app.Config.FleetSelection().Colors)

	known := actionNames(b.Actions())
	b.bindKeys(b.Actions())
	for _, f := range b.bindKeysFn {
		f(b.Actions())
	}
	b.guardGroupRows(b.Actions(), known)
	b.accessor, err = dao.AccessorFor(b.app.factory, b.GVR())
	if err != nil {
		return err
	}

	b.setNamespace(ns)
	row, _ := b.GetSelection()
	if row == 0 && b.GetRowCount() > 0 {
		b.Select(1, 0)
	}
	b.GetModel().SetRefreshRate(b.App().Config.K9s.RefreshDuration())

	b.CmdBuff().SetSuggestionFn(b.suggestFilter())

	return nil
}

// InCmdMode checks if prompt is active.
func (b *Browser) InCmdMode() bool {
	return b.CmdBuff().InCmdMode()
}

func (b *Browser) suggestFilter() model.SuggestionFunc {
	return func(s string) (entries sort.StringSlice) {
		if s == "" {
			if b.App().filterHistory.Empty() {
				return
			}
			return b.App().filterHistory.List()
		}

		for _, h := range b.App().filterHistory.List() {
			if s == h {
				continue
			}
			if strings.HasPrefix(h, s) {
				entries = append(entries, strings.Replace(h, s, "", 1))
			}
		}
		return
	}
}

func (b *Browser) bindKeys(aa *ui.KeyActions) {
	aa.Bulk(ui.KeyMap{
		tcell.KeyEscape: ui.NewSharedKeyAction("Filter Reset", b.resetCmd, false),
		ui.KeyQ:         ui.NewSharedKeyAction("Filter Reset", b.resetCmd, false),
		tcell.KeyEnter:  ui.NewSharedKeyAction("Filter", b.filterCmd, false),
		tcell.KeyHelp:   ui.NewSharedKeyAction("Help", b.helpCmd, false),
	})
}

// SetOwnNamespace has the view list in a namespace of its own. The namespace is
// not made the active one: it is not a choice of the user, and it may not even
// exist on the cluster the active namespace is read from.
func (b *Browser) SetOwnNamespace(ns string) {
	b.mx.Lock()
	defer b.mx.Unlock()

	b.ownNS, b.hasOwnNS = ns, true
}

// ownNamespace returns the namespace of the view, if it has one of its own.
func (b *Browser) ownNamespace() (string, bool) {
	b.mx.RLock()
	defer b.mx.RUnlock()

	return b.ownNS, b.hasOwnNS
}

// SetInstance sets a single instance view. An instance of another cluster
// pins the view to that cluster.
func (b *Browser) SetInstance(path string) {
	if cluster, plain := clusterOf(path); cluster != "" {
		b.pinTo(cluster)
		path = plain
	}
	b.GetModel().SetInstance(path)
}

// clusterTag names the cluster a view that lists one cluster only is about: the
// one it is pinned to, else the current context.
func (b *Browser) clusterTag() string {
	if pin := b.Pin(); pin != "" && b.app.multiCluster() {
		return b.app.clusterLabel(pin)
	}

	return b.app.currentTag()
}

// pinTo pins the view to a cluster: the table lists that cluster only, and
// the rows it hands out carry the cluster.
func (b *Browser) pinTo(cluster string) {
	b.mx.RLock()
	meta := b.meta
	b.mx.RUnlock()
	b.setPin(cluster, meta == nil || dao.IsK8sMeta(meta) || dao.IsFleetWide(b.GVR()))
}

// Start initializes browser updates.
func (b *Browser) Start() {
	ns := b.app.Config.ActiveNamespace()
	if n := b.GetModel().GetNamespace(); !client.IsClusterScoped(n) {
		ns = n
	}
	// A view of its own namespace does not make it the active one.
	if _, own := b.ownNamespace(); !own {
		if err := b.app.switchNS(ns); err != nil {
			slog.Error("Unable to switch namespace", slogs.Error, err)
		}
	}

	b.Stop()
	b.firstView.Store(0) // Reset first view counter on each start
	b.actionsLoaded.Store(false)
	b.GetModel().AddListener(b)
	b.Table.Start()
	b.CmdBuff().AddListener(b)
	// The table appears before its first rows do: its menu is the one of
	// its rows from the start, not the one of the filter until they come.
	b.refreshActions()
	ctx := b.prepareContext()
	if _, ok := ctx.Value(internal.KeyUnavailable).(error); ok {
		// Nothing of the cluster is left to show, nor to act on.
		b.Clear()
		b.SelectTable.ClearMarks()
	}
	if err := b.GetModel().Watch(ctx); err != nil {
		if ctx.Err() != nil || b.app.isFleet() {
			slog.Debug("Watcher start deferred", slogs.GVR, b.GVR(), slogs.Error, err)
			return
		}
		go func() {
			select {
			case <-ctx.Done():
				return
			case <-time.After(500 * time.Millisecond):
			}
			b.app.QueueUpdateDraw(func() {
				b.App().Flash().Errf("Watcher failed for %s -- %s", b.GVR(), err)
			})
		}()
	}
}

// Stop terminates browser updates.
func (b *Browser) Stop() {
	b.mx.Lock()
	if b.cancelFn != nil {
		b.cancelFn()
		b.cancelFn = nil
	}
	b.mx.Unlock()
	b.GetModel().RemoveListener(b)
	b.CmdBuff().RemoveListener(b)
	b.Table.Stop()
}

func (b *Browser) SetFilter(s string, wipe bool) {
	b.CmdBuff().SetText(s, "", wipe)
}

func (b *Browser) SetLabelSelector(sel labels.Selector, wipe bool) {
	if sel != nil {
		b.CmdBuff().SetText(sel.String(), "", wipe)
	}
	b.GetModel().SetLabelSelector(sel)
}

// BufferChanged indicates the buffer was changed.
func (*Browser) BufferChanged(_, _ string) {}

// BufferCompleted indicates input was accepted.
func (b *Browser) BufferCompleted(text, _ string) {
	if internal.IsLabelSelector(text) {
		if sel, err := ui.ExtractLabelSelector(text); err == nil {
			b.GetModel().SetLabelSelector(sel)
		}
	} else {
		b.GetModel().SetLabelSelector(labels.Everything())
	}
}

// BufferActive indicates the buff activity changed.
func (b *Browser) BufferActive(state bool, _ model.BufferKind) {
	if state {
		return
	}
	// Never block the UI thread on a synchronous model Refresh. Immediately
	// re-render the current snapshot; if a label selector was entered, refresh
	// asynchronously in the background.
	if internal.IsLabelSelector(b.CmdBuff().GetText()) {
		ctx := b.GetContext()
		go func() {
			if err := b.GetModel().Refresh(ctx); err != nil && ctx.Err() == nil {
				slog.Error("Model refresh failed",
					slogs.GVR, b.GVR(),
					slogs.Error, err,
				)
			}
		}()
	}
	mdata := b.GetModel().Peek()
	b.gfit.invalidate()
	b.Decorate(mdata, b.hasMetrics())
	b.app.QueueUpdateDraw(func() {
		if b.getUpdating() {
			return
		}
		b.setUpdating(true)
		defer b.setUpdating(false)
		b.ShowData(mdata, model.TableChange{Reset: true})
		if b.GetRowCount() > 1 {
			b.App().filterHistory.Push(b.CmdBuff().GetText())
		}
	})
}

func (b *Browser) prepareContext() context.Context {
	ctx := b.defaultContext()

	b.mx.Lock()
	if b.cancelFn != nil {
		b.cancelFn()
	}
	ctx, b.cancelFn = context.WithCancel(ctx)
	b.mx.Unlock()

	if b.contextFn != nil {
		ctx = b.contextFn(ctx)
	}
	if path, ok := ctx.Value(internal.KeyPath).(string); ok && path != "" {
		b.Path = path
	}
	if cluster, ok := ctx.Value(internal.KeyClusterPin).(string); ok && cluster != "" {
		b.pinTo(cluster)
	}
	if cluster := b.Pin(); cluster != "" {
		// What is not merged across clusters is read from the pinned one.
		f, err := b.app.sessionFactory(cluster)
		if err != nil {
			ctx = unavailable(ctx, err)
		} else {
			ctx = context.WithValue(ctx, internal.KeyFactory, f)
		}
		ctx = context.WithValue(ctx, internal.KeyClusterPin, cluster)
	}
	b.mx.Lock()
	b.SetContext(ctx)
	b.mx.Unlock()

	return ctx
}

// hasMetrics tells if the table has CPU and MEM columns worth showing. A table
// merged across clusters has them if any cluster it lists has metrics, each row
// being rendered with its own cluster's: it is not up to the current context alone.
func (b *Browser) hasMetrics() bool {
	if pin := b.Pin(); pin != "" && b.app.fleet != nil {
		if s, ok := b.app.fleet.Get(fleet.ClusterName(pin)); ok && s.Conn() != nil {
			return s.Conn().HasMetrics()
		}

		return false
	}
	if b.app.Conn().HasMetrics() {
		return true
	}
	if b.meta == nil || !dao.IsK8sMeta(b.meta) || !b.app.isFleet() {
		return false
	}

	return slices.ContainsFunc(b.app.fleet.Ready(), func(s *fleet.Session) bool {
		return s.Conn() != nil && s.Conn().HasMetrics()
	})
}

func (b *Browser) refresh() {
	b.Start()
}

// Name returns the component name.
func (b *Browser) Name() string { return b.meta.Kind }

// SetContextFn populates a custom context.
func (b *Browser) SetContextFn(f ContextFunc) { b.contextFn = f }

// GetContextFn returns the current context function.
func (b *Browser) GetContextFn() ContextFunc { return b.contextFn }

// GetTable returns the underlying table.
func (b *Browser) GetTable() *Table { return b.Table }

// Aliases returns all available aliases.
func (b *Browser) Aliases() sets.Set[string] {
	return aliases(b.meta, b.app.command.AliasesFor(client.NewGVRFromMeta(b.meta)))
}

// ----------------------------------------------------------------------------
// Model Protocol...

// TableNoData notifies view no data is available.
func (b *Browser) TableNoData(mdata *model1.TableData) {
	var cancel context.CancelFunc
	b.mx.RLock()
	cancel = b.cancelFn
	b.mx.RUnlock()

	if !b.app.ConOK() || cancel == nil || !b.app.IsRunning() {
		return
	}
	// Skip warning on first view (likely during initialization)
	if b.firstView.Load() == 0 || mdata.HeaderCount() == 0 {
		b.firstView.Add(1)
		return
	}

	// While clusters are still connecting or syncing, never flash an error or
	// misleading "no resources found" warning.
	if b.FleetPending() > 0 || b.SyncStatus().Syncing {
		return
	}

	// While the informer cache hasn't synced yet, show a neutral status
	// instead of a misleading "no resources found" warning.
	if synced, err := b.hasSynced(); !synced {
		b.app.QueueUpdateDraw(func() {
			if err != nil {
				b.app.Flash().Warnf("Unable to sync %s: %s", b.GVR(), err)
				return
			}
			b.app.Flash().Infof("Synchronizing %s in %q namespace...", b.GVR(), client.PrintNamespace(b.GetNamespace()))
		})
		return
	}

	b.gfit.invalidate()
	b.Decorate(mdata, b.hasMetrics())
	b.pend.note(model.TableChange{Reset: true})
	b.frames.publish(&tableFrame{mdata: mdata, noData: true}, b.app.QueueUpdateDraw, b.showFrame)
}

// TableEmptied notifies view the table was emptied because its data could no
// longer be had. What it shows is not held back while the cluster is down or
// the table is still loading, or the rows it shows would pass for current.
func (b *Browser) TableEmptied(mdata *model1.TableData) {
	b.mx.RLock()
	cancel := b.cancelFn
	b.mx.RUnlock()

	if cancel == nil || !b.app.IsRunning() {
		b.pend.note(model.TableChange{Reset: true})
		return
	}
	b.gfit.invalidate()
	b.Decorate(mdata, b.hasMetrics())
	b.pend.note(model.TableChange{Reset: true})
	b.frames.publish(&tableFrame{mdata: mdata, noData: true}, b.app.QueueUpdateDraw, b.showFrame)
}

// TableDataChanged notifies view new data is available.
func (b *Browser) TableDataChanged(mdata *model1.TableData) {
	b.TableDataDelta(mdata, model.TableChange{Reset: true})
}

// TableDataDelta notifies view new data is available, and what changed in it.
func (b *Browser) TableDataDelta(mdata *model1.TableData, chg model.TableChange) {
	var cancel context.CancelFunc
	b.mx.RLock()
	cancel = b.cancelFn
	b.mx.RUnlock()

	if cancel == nil || !b.app.IsRunning() {
		// What is missed is not told again: show it all next time.
		b.pend.note(model.TableChange{Reset: true})
		return
	}

	if chg.Reset {
		b.gfit.invalidate()
	}
	b.Decorate(mdata, b.hasMetrics())
	b.pend.note(chg)
	b.frames.publish(&tableFrame{mdata: mdata}, b.app.QueueUpdateDraw, b.showFrame)
}

// showFrame paints a frame. It runs on the UI goroutine.
func (b *Browser) showFrame(f *tableFrame) {
	if b.getUpdating() {
		return
	}
	b.setUpdating(true)
	defer b.setUpdating(false)

	if f.noData {
		if b.GetColumnCount() == 0 {
			switch {
			case b.GVR() == client.FlGVR:
				b.app.Flash().Warn("No fleets saved: make one with :fleet save <name>")
			case client.IsClusterScoped(b.GetNamespace()):
				b.app.Flash().Warnf("No resources found for %s", b.GVR())
			default:
				b.app.Flash().Warnf("No resources found for %s in %q namespace", b.GVR(), client.PrintNamespace(b.GetNamespace()))
			}
		}
	} else if quiet := b.quiet.Swap(false); b.GetColumnCount() == 0 && !quiet {
		if client.IsClusterScoped(b.GetNamespace()) {
			b.app.Flash().Infof("Viewing %s...", b.GVR())
		} else {
			b.app.Flash().Infof("Viewing %s in namespace %s", b.GVR(), client.PrintNamespace(b.GetNamespace()))
		}
	}
	b.refreshActions()
	b.ShowData(f.mdata, b.pend.take())
}

// TableLoadFailed notifies view something went south.
func (b *Browser) TableLoadFailed(err error) {
	b.app.QueueUpdateDraw(func() {
		b.app.Flash().Err(err)
		b.App().ClearStatus(false)
	})
}

// ----------------------------------------------------------------------------
// Actions...

func (b *Browser) nsWarpCmd(*tcell.EventKey) *tcell.EventKey {
	path := b.GetTable().GetSelectedItem()
	if path == "" {
		return nil
	}

	if client.IsGroupFQN(path) {
		// The namespace is the fleet's, whichever cluster has the object.
		ns, _ := client.Namespaced(path)
		b.App().gotoResource(b.GVR().String()+" "+ns, "", true, true)

		return nil
	}
	f, plain, err := b.app.factoryFor(path)
	if err != nil {
		b.app.Flash().Err(err)
		return nil
	}
	o, err := f.Get(b.GVR(), plain, true, nil)
	if err != nil {
		return nil
	}
	u, ok := o.(*unstructured.Unstructured)
	if !ok {
		return nil
	}
	b.App().gotoResource(b.GVR().String()+" "+u.GetNamespace(), "", true, true)

	return nil
}

func (b *Browser) viewCmd(evt *tcell.EventKey) *tcell.EventKey {
	path := b.GetSelectedItem()
	if path == "" {
		return evt
	}

	if client.IsGroupFQN(path) {
		if g, ok := b.app.groupOf(b.GetModel(), path); ok {
			yamlGroup(b.app, b.GVR(), g)
		}

		return nil
	}
	v := NewLiveView(b.app, yamlAction, model.NewYAML(b.GVR(), path))
	if err := v.app.inject(v, false); err != nil {
		v.app.Flash().Err(err)
	}

	return nil
}

func (b *Browser) helpCmd(evt *tcell.EventKey) *tcell.EventKey {
	if b.CmdBuff().InCmdMode() {
		return nil
	}

	return evt
}

func (b *Browser) resetCmd(evt *tcell.EventKey) *tcell.EventKey {
	if !b.CmdBuff().InCmdMode() {
		hasFilter := !b.CmdBuff().Empty()
		b.CmdBuff().ClearText(false)
		if hasFilter {
			b.GetModel().SetLabelSelector(labels.Everything())
			b.Refresh()
		}
		return b.App().PrevCmd(evt)
	}

	b.CmdBuff().Reset()
	if internal.IsLabelSelector(b.CmdBuff().GetText()) {
		b.Start()
	}
	b.Refresh()

	return nil
}

func (b *Browser) filterCmd(evt *tcell.EventKey) *tcell.EventKey {
	if !b.CmdBuff().IsActive() {
		return evt
	}

	b.CmdBuff().SetActive(false)
	if internal.IsLabelSelector(b.CmdBuff().GetText()) {
		b.Start()
		return nil
	}
	b.Refresh()

	return nil
}

func (b *Browser) enterCmd(evt *tcell.EventKey) *tcell.EventKey {
	path := b.GetSelectedItem()
	if b.filterCmd(evt) == nil || path == "" {
		return nil
	}
	// Before anything of a resource, for none is meant for a row of every cluster.
	if client.IsGroupFQN(path) {
		b.enterGroup(path)

		return nil
	}

	// Check for custom jump rules first
	if rule, ok := b.App().CustomJumps().GetRule(b.GVR()); ok {
		if err := customJump(b.app, b.GVR(), path, rule); err != nil {
			b.app.Flash().Errf("Custom jump failed: %s", err)
		}
		return nil
	}

	// Fall back to default behavior
	f := describeResource
	if b.enterFn != nil {
		f = b.enterFn
	}
	f(b.app, b.GetModel(), b.GVR(), path)

	return nil
}

// enterGroup does what the view makes of Enter on a row that stands for an
// object on several clusters: it drills down to what that object has on all of
// them, or else describes it.
func (b *Browser) enterGroup(path string) {
	g, ok := b.app.groupOf(b.GetModel(), path)
	if !ok {
		return
	}
	if b.groupEnterFn != nil {
		b.groupEnterFn(b.app, g)

		return
	}
	describeGroup(b.app, b.GVR(), g)
}

func (b *Browser) refreshCmd(*tcell.EventKey) *tcell.EventKey {
	b.app.Flash().Info("Refreshing...")
	b.refresh()

	return nil
}

func (b *Browser) deleteCmd(evt *tcell.EventKey) *tcell.EventKey {
	selections := b.GetSelectedItems()
	if len(selections) == 0 {
		return evt
	}
	if b.app.refuseReadOnly("delete", selections...) {
		return nil
	}

	b.Stop()
	defer b.Start()
	{
		msg := fmt.Sprintf("Delete %s %s?", b.GVR().R(), b.app.displayPath(selections[0]))
		if len(selections) > 1 {
			msg = fmt.Sprintf("Delete %d marked %s?", len(selections), b.GVR())
			if n := len(b.app.groupByCluster(selections)); n > 1 {
				msg += fmt.Sprintf(" (across %d clusters)", n)
			}
			if hidden := b.countHiddenMarks(selections); hidden > 0 {
				msg += fmt.Sprintf(" (%d currently hidden by filter)", hidden)
			}
		}
		if !dao.IsK8sMeta(b.meta) {
			b.simpleDelete(selections, msg)
			return nil
		}
		b.resourceDelete(selections, msg)
	}

	return nil
}

// countHiddenMarks returns the number of marked items not visible in the current filtered view.
func (b *Browser) countHiddenMarks(selections []string) int {
	if b.CmdBuff().Empty() {
		return 0
	}
	filtered := b.GetTable().GetFilteredData()
	var hidden int
	for _, sel := range selections {
		if _, ok := filtered.FindRow(sel); ok {
			continue
		}
		if _, ok := filtered.FindRow(client.PlainPath(sel)); !ok {
			hidden++
		}
	}
	return hidden
}

func (b *Browser) describeCmd(evt *tcell.EventKey) *tcell.EventKey {
	path := b.GetSelectedItem()
	if path == "" {
		return evt
	}
	describeResource(b.app, b.GetModel(), b.GVR(), path)

	return nil
}

func (b *Browser) editCmd(evt *tcell.EventKey) *tcell.EventKey {
	path := b.GetSelectedItem()
	if path == "" {
		return evt
	}

	b.Stop()
	defer b.Start()
	if err := editRes(b.app, b.GVR(), path); err != nil {
		b.App().Flash().Err(err)
	}

	return nil
}

func editRes(app *App, gvr *client.GVR, path string) error {
	if path == "" {
		return fmt.Errorf("nothing selected %q", path)
	}
	ref, err := app.mutate("edit", path)
	if err != nil {
		return err
	}
	opts, err := editOpts(&ref, gvr)
	if err != nil {
		return err
	}
	if ok, err := ref.Conn.CanI(opts.ns, gvr, opts.name, client.PatchAccess); !ok || err != nil {
		return fmt.Errorf("current user can't edit resource %s", gvr)
	}
	if err := runK(app, &opts.shellOpts); err != nil {
		app.Flash().Errf("Edit command failed: %s", err)
	}

	return nil
}

type editSpec struct {
	shellOpts
	ns, name string
}

// editOpts returns what it takes to edit a resource of a cluster.
func editOpts(ref *rowRef, gvr *client.GVR) (*editSpec, error) {
	ns, n := client.Namespaced(ref.Path)
	if n == "" {
		return nil, fmt.Errorf("missing resource name in path %q", ref.Path)
	}
	if client.IsClusterScoped(ns) {
		ns = client.BlankNamespace
	}
	args := make([]string, 0, 10)
	args = append(args, "edit", gvr.FQN(n))
	if ns != client.BlankNamespace {
		args = append(args, "-n", ns)
	}

	return &editSpec{
		shellOpts: shellOpts{clear: true, args: args, context: ref.Context},
		ns:        ns,
		name:      n,
	}, nil
}

func (b *Browser) switchNamespaceCmd(evt *tcell.EventKey) *tcell.EventKey {
	i, err := strconv.Atoi(string(evt.Rune()))
	if err != nil {
		slog.Error("Unable to convert keystroke", slogs.Error, err)
		return nil
	}
	ns := b.namespaces[i]

	if err := b.app.canListAnywhere(ns, b.GVR()); err != nil {
		b.App().Flash().Err(err)
		return nil
	}

	if err := b.app.switchNS(ns); err != nil {
		b.App().Flash().Err(err)
		return nil
	}
	b.mx.Lock()
	b.hasOwnNS = false
	b.mx.Unlock()
	b.setNamespace(ns)
	if client.IsClusterScoped(ns) {
		b.app.Flash().Infof("Viewing %s...", b.GVR())
	} else {
		b.app.Flash().Infof("Viewing %s in namespace `%s`...", b.GVR(), client.PrintNamespace(ns))
	}
	b.refresh()
	b.UpdateTitle()
	b.SelectRow(1, 0, true)
	b.app.CmdBuff().Reset()
	if err := b.app.Config.SetActiveNamespace(b.GetModel().GetNamespace()); err != nil {
		slog.Error("Unable to set active namespace during ns switch", slogs.Error, err)
	}

	return nil
}

// ----------------------------------------------------------------------------
// Helpers...

func (b *Browser) setNamespace(ns string) {
	ns = client.CleanseNamespace(ns)
	if b.GetModel().InNamespace(ns) {
		return
	}
	if !b.meta.Namespaced {
		ns = client.ClusterScope
	}
	b.GetModel().SetNamespace(ns)
	b.GetTable().ClearMarks()
}

func (b *Browser) defaultContext() context.Context {
	ctx := context.Background()
	withMetrics := false
	if f, err := b.app.sessionFactory(b.Pin()); err != nil {
		ctx = unavailable(ctx, err)
	} else {
		ctx = context.WithValue(ctx, internal.KeyFactory, f)
		withMetrics = f.Client().HasMetrics()
	}
	ctx = context.WithValue(ctx, internal.KeyGVR, b.GVR())
	ctx = context.WithValue(ctx, internal.KeyPath, b.Path)
	// Model contexts carry the fleet, to merge the tables of every cluster and
	// to route the actions on their rows.
	ctx = b.app.fleetCtx(ctx)
	if internal.IsLabelSelector(b.CmdBuff().GetText()) {
		if sel, err := ui.ExtractLabelSelector(b.CmdBuff().GetText()); err == nil {
			ctx = context.WithValue(ctx, internal.KeyLabels, sel)
		}
	}
	ns := b.App().Config.ActiveNamespace()
	if own, ok := b.ownNamespace(); ok {
		ns = own
	}
	ctx = context.WithValue(ctx, internal.KeyNamespace, client.CleanseNamespace(ns))
	ctx = context.WithValue(ctx, internal.KeyWithMetrics, withMetrics)

	return ctx
}

// unavailable makes a context that no table can list from: it names why.
func unavailable(ctx context.Context, err error) context.Context {
	ctx = context.WithValue(ctx, internal.KeyFactory, nil)

	return context.WithValue(ctx, internal.KeyUnavailable, err)
}

func (b *Browser) refreshActions() {
	if top := b.App().Content.Top(); top != nil && top.Name() != b.Name() {
		return
	}
	aa := ui.NewKeyActionsFromMap(ui.KeyMap{
		ui.KeyC:        ui.NewKeyActionWithOpts("Copy", b.cpCmd, ui.ActionOpts{Groups: ui.GroupPass}),
		tcell.KeyEnter: ui.NewKeyActionWithOpts("View", b.enterCmd, ui.ActionOpts{Groups: ui.GroupFleet}),
		tcell.KeyCtrlR: ui.NewKeyActionWithOpts("Refresh", b.refreshCmd, ui.ActionOpts{Groups: ui.GroupPass}),
	})

	if b.app.ConOK() {
		b.namespaceActions(aa)
		if !b.app.Config.IsReadOnly() {
			if client.Can(b.meta.Verbs, "edit") {
				aa.Add(ui.KeyE, ui.NewKeyActionWithOpts("Edit", b.editCmd,
					ui.ActionOpts{
						Visible:   true,
						Dangerous: true,
					}))
			}
			if client.Can(b.meta.Verbs, "delete") {
				aa.Add(tcell.KeyCtrlD, ui.NewKeyActionWithOpts("Delete", b.deleteCmd,
					ui.ActionOpts{
						Visible:   true,
						Dangerous: true,
					}))
			}
		} else {
			b.Actions().ClearDanger()
		}
	}
	if !dao.IsK9sMeta(b.meta) {
		aa.Add(ui.KeyY, ui.NewKeyActionWithOpts(yamlAction, b.viewCmd, ui.ActionOpts{Visible: true, Groups: ui.GroupFirst}))
		aa.Add(ui.KeyD, ui.NewKeyActionWithOpts("Describe", b.describeCmd, ui.ActionOpts{Visible: true, Groups: ui.GroupFirst}))
	}
	b.groupActions(aa)
	for _, f := range b.bindKeysFn {
		f(aa)
	}
	b.guardGroupRows(aa, nil)
	b.Actions().Merge(aa)

	if !b.actionsLoaded.Load() {
		// pluginActions no-ops without a live connection: don't cache until one actually loads.
		connOK := b.app.Conn() != nil && b.app.Conn().ConnectionOK()
		if err := pluginActions(b, b.Actions()); err != nil {
			slog.Warn("Plugins load failed", slogs.Error, err)
			b.app.Logo().Warn("Plugins load failed!")
		}
		if err := hotKeyActions(b, b.Actions()); err != nil {
			slog.Warn("Hotkeys load failed", slogs.Error, err)
			b.app.Logo().Warn("HotKeys load failed!")
		}
		if connOK {
			b.actionsLoaded.Store(true)
		}
	}
	b.app.Menu().HydrateMenu(b.Hints())
}

func (b *Browser) namespaceActions(aa *ui.KeyActions) {
	if !b.meta.Namespaced || b.GetTable().Path != "" {
		return
	}
	onGroups := func(d string, f ui.ActionHandler, visible bool) ui.KeyAction {
		return ui.NewKeyActionWithOpts(d, f, ui.ActionOpts{Visible: visible, Groups: ui.GroupPass})
	}
	aa.Add(ui.KeyN, onGroups("Copy Namespace", b.cpNsCmd, false))
	if b.meta.Namespaced {
		aa.Add(ui.KeyW, onGroups("Warp To Namespace", b.nsWarpCmd, true))
	}

	b.namespaces = make(map[int]string, data.MaxFavoritesNS)
	var index int
	if ok, _ := b.app.Conn().CanI(client.NamespaceAll, client.NsGVR, "", client.ListAccess); ok {
		aa.Add(ui.Key0, onGroups(client.NamespaceAll, b.switchNamespaceCmd, true))
		b.namespaces[0] = client.NamespaceAll
		index = 1
	}
	favNamespaces := b.app.Config.FavNamespaces()
	for _, ns := range favNamespaces {
		if ns == client.NamespaceAll {
			continue
		}
		if numKey, ok := ui.NumKeys[index]; ok {
			aa.Add(numKey, onGroups(ns, b.switchNamespaceCmd, true))
			b.namespaces[index] = ns
			index++
		} else {
			slog.Warn("No number key available for favorite namespace. Skipping...",
				slogs.Namespace, ns,
				slogs.Index, index,
				slogs.Max, len(favNamespaces),
			)
			break
		}
	}
}

func (b *Browser) simpleDelete(selections []string, msg string) {
	d := b.app.Styles.Dialog()
	dialog.ShowConfirm(&d, b.app.Content.Pages, "Confirm Delete", msg, func() {
		if dao.IsFleetWide(b.GVR()) {
			// What a cluster holds is deleted through the cluster that holds it.
			b.ShowDeleted()
			if errs := b.deleteRows(selections, nil, dao.DefaultGrace); len(errs) > 0 {
				b.app.Flash().Errf("Delete failed with `%s", joinErrs(errs))
			}
			b.refresh()
			return
		}
		if !b.app.currentOnly("delete", selections...) {
			return
		}
		b.ShowDeleted()
		if len(selections) > 1 {
			b.app.Flash().Infof("Delete %d marked %s", len(selections), b.GVR().R())
		} else {
			b.app.Flash().Infof("Delete resource %s %s", b.GVR(), b.app.displayPath(selections[0]))
		}
		for _, sel := range selections {
			nuker, ok := b.accessor.(dao.Nuker)
			if !ok {
				b.app.Flash().Errf("Invalid nuker %T", b.accessor)
				continue
			}
			if err := nuker.Delete(context.Background(), client.PlainPath(sel), nil, dao.DefaultGrace); err != nil {
				b.app.Flash().Errf("Delete failed with `%s", err)
				continue
			}
			if err := b.app.factory.DeleteForwarder(client.PlainPath(sel)); err != nil {
				b.app.Flash().Err(err)
			}
			b.GetTable().DeleteMark(sel)
		}
		b.refresh()
	}, func() {})
}

// deleteRows deletes rows, each on the cluster it lives on. A cluster that
// fails, or may not be written to, is reported while the others carry on.
func (b *Browser) deleteRows(selections []string, propagation *metav1.DeletionPropagation, grace dao.Grace) []error {
	done, errs := b.app.perRow("delete", selections, func(r rowRef, sel string) error {
		if err := b.GetModel().Delete(b.defaultContext(), sel, propagation, grace); err != nil {
			return err
		}

		return r.Factory.DeleteForwarder(r.Path)
	})
	// What failed stays marked: it is still there to retry.
	for _, sel := range done {
		b.GetTable().DeleteMark(sel)
	}

	return errs
}

func (b *Browser) resourceDelete(selections []string, msg string) {
	okFn := func(propagation *metav1.DeletionPropagation, force bool) {
		b.ShowDeleted()
		if len(selections) > 1 {
			b.app.Flash().Infof("Delete %d marked %s", len(selections), b.GVR())
		} else {
			b.app.Flash().Infof("Delete resource %s %s", b.GVR(), b.app.displayPath(selections[0]))
		}
		grace := dao.DefaultGrace
		if force {
			grace = dao.ForceGrace
		}
		errs := b.deleteRows(selections, propagation, grace)
		if len(errs) > 0 {
			b.app.Flash().Errf("Delete failed with `%s", joinErrs(errs))
		}
		b.refresh()
	}
	d := b.app.Styles.Dialog()
	dialog.ShowDelete(&d, b.app.Content.Pages, msg, okFn, func() {})
}
