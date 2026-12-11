// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"log/slog"
	"path/filepath"
	"regexp"
	"strings"
	"sync"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/derailed/tcell/v2"
)

// Table represents a table viewer.
type Table struct {
	*ui.Table

	app     *App
	enterFn EnterFunc
	// groupEnterFn is what Enter does on a row that stands for an object on
	// several clusters. Without one, it describes the object.
	groupEnterFn GroupEnterFunc
	envFn        EnvFunc
	bindKeysFn   []BindKeysFunc
	command      *cmd.Interpreter

	pinMx sync.RWMutex
	// pin is the cluster the table is pinned to, blank if it is not.
	pin string
	// pinPaths is true if the rows of a pinned table are resource paths that
	// the table must qualify with the pin when it hands them out.
	pinPaths bool
}

// NewTable returns a new viewer.
func NewTable(gvr *client.GVR) *Table {
	t := Table{
		Table: ui.NewTable(gvr),
	}
	t.envFn = t.defaultEnv

	return &t
}

// Init initializes the component.
func (t *Table) Init(ctx context.Context) (err error) {
	if t.app, err = extractApp(ctx); err != nil {
		return err
	}
	if t.app.Conn() != nil {
		ctx = context.WithValue(ctx, internal.KeyHasMetrics, t.app.Conn().HasMetrics())
	}
	ctx = context.WithValue(ctx, internal.KeyStyles, t.app.Styles)
	ctx = context.WithValue(ctx, internal.KeyViewConfig, t.app.CustomView())
	t.Table.Init(ctx)
	if !t.app.Config.K9s.UI.Reactive {
		if err := t.app.RefreshCustomViews(); err != nil {
			slog.Warn("CustomViews load failed", slogs.Error, err)
			t.app.Logo().Warn("Views load failed!")
		}
		if err := t.app.RefreshCustomJumps(); err != nil {
			slog.Warn("CustomJumps load failed", slogs.Error, err)
		}
	}
	t.SetInputCapture(t.keyboard)
	t.bindKeys()
	t.GetModel().SetRefreshRate(t.app.Config.K9s.RefreshDuration())
	t.CmdBuff().AddListener(t)

	return nil
}

// SetCommand sets the current command.
func (t *Table) SetCommand(i *cmd.Interpreter) {
	t.command = i
}

var stripHeaderRX = regexp.MustCompile(`\[.+\](\w+)\[.+\]`)

// HeaderIndex returns index of a given column or false if not found.
func (t *Table) HeaderIndex(colName string) (int, bool) {
	for i := range t.GetColumnCount() {
		h := t.GetCell(0, i)
		if h == nil {
			continue
		}
		s := h.Text
		if mm := stripHeaderRX.FindStringSubmatch(s); len(mm) == 2 {
			s = mm[1]
		}
		if s == colName {
			return i, true
		}
	}

	return 0, false
}

// SendKey sends a keyboard event (testing only!).
func (t *Table) SendKey(evt *tcell.EventKey) {
	t.app.Prompt().SendKey(evt)
}

func (t *Table) keyboard(evt *tcell.EventKey) *tcell.EventKey {
	key := evt.Key()

	// Handle Shift+Left/Right for column selection
	if evt.Modifiers()&tcell.ModShift != 0 {
		if key == tcell.KeyLeft {
			t.Table.SelectPrevColumn()
			return nil
		}
		if key == tcell.KeyRight {
			t.Table.SelectNextColumn()
			return nil
		}
	}

	if key == tcell.KeyUp || key == tcell.KeyDown {
		return evt
	}

	if a, ok := t.Actions().Get(ui.AsKey(evt)); ok && !t.app.Content.IsTopDialog() {
		return a.Action(evt)
	}

	return evt
}

// Name returns the table name.
func (t *Table) Name() string { return t.GVR().R() }

// AddBindKeysFn adds additional key bindings.
func (t *Table) AddBindKeysFn(f BindKeysFunc) {
	t.bindKeysFn = append(t.bindKeysFn, f)
}

// SetEnvFn sets a function to pull viewer env vars for plugins.
func (t *Table) SetEnvFn(f EnvFunc) { t.envFn = f }

// EnvFn returns an plugin env function if available.
func (t *Table) EnvFn() EnvFunc {
	return t.envFn
}

// Pin returns the cluster the table is pinned to, blank if it is not.
func (t *Table) Pin() string {
	t.pinMx.RLock()
	defer t.pinMx.RUnlock()

	return t.pin
}

// setPin pins the table to a cluster. A table that lists resources and is not
// fed qualified rows by the model has them qualified on the way out.
func (t *Table) setPin(cluster string, qualify bool) {
	t.pinMx.Lock()
	defer t.pinMx.Unlock()

	t.pin, t.pinPaths = cluster, qualify
}

// qualify qualifies a path with the cluster the table is pinned to, unless it
// is qualified already.
func (t *Table) qualify(p string) string {
	t.pinMx.RLock()
	pin, ok := t.pin, t.pinPaths
	t.pinMx.RUnlock()
	if pin == "" || !ok || p == "" {
		return p
	}
	if c, _ := clusterOf(p); c != "" || client.IsGroupFQN(p) {
		return p
	}

	return client.ClusterFQN(pin, p)
}

// QualifiedPath returns the path of the parent a child table hangs from,
// qualified with the cluster it lives in.
func (t *Table) QualifiedPath() string {
	t.pinMx.RLock()
	pin := t.pin
	t.pinMx.RUnlock()
	if c, _ := clusterOf(t.Path); c != "" || pin == "" || t.Path == "" {
		return t.Path
	}

	return client.ClusterFQN(pin, t.Path)
}

// GetSelectedItem returns the selected row path. The path of a row of a table
// that is merged across clusters, or pinned to one, names its cluster.
func (t *Table) GetSelectedItem() string {
	return t.qualify(t.Table.GetSelectedItem())
}

// GetSelectedItems returns the marked rows, or else the selected one.
func (t *Table) GetSelectedItems() []string {
	// What an action is about to act on, and its confirmation counts, must be
	// rows that still exist.
	if t.GetModel() != nil {
		data := t.GetModel().Peek()
		t.PruneMarks(func(id string) bool {
			_, ok := data.FindRow(id)
			return ok
		})
	}
	items := t.Table.GetSelectedItems()
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = t.qualify(it)
	}

	return out
}

// GetSelectedRow returns the entire selected row or nil if nothing selected.
func (t *Table) GetSelectedRow(path string) *model1.Row {
	if r := t.Table.GetSelectedRow(path); r != nil {
		return r
	}
	if c, p := clusterOf(path); c != "" {
		return t.Table.GetSelectedRow(p)
	}

	return nil
}

// DeleteMark delete a marked item.
func (t *Table) DeleteMark(k string) {
	t.Table.DeleteMark(k)
	if t.Pin() != "" {
		t.Table.DeleteMark(client.PlainPath(k))
	}
}

// RowCluster returns the cluster a row belongs to: the one its path names, else
// the one the view is pinned to, else blank for the current context. It is what every
// consumer of a selected row, qualified or not, asks.
func (t *Table) RowCluster(path string) string {
	if c, _ := clusterOf(path); c != "" {
		return c
	}

	return t.Pin()
}

// RowPath returns the path of a row qualified with the cluster the row belongs to.
func (t *Table) RowPath(path string) string {
	if path == "" {
		return path
	}
	if c, _ := clusterOf(path); c != "" {
		return path
	}

	return client.ClusterFQN(t.Pin(), path)
}

// rowConfig returns the configuration of the connection to the cluster the
// row of a path belongs to.
func (t *Table) rowConfig(path string) (*client.Config, error) {
	if client.IsGroupFQN(path) {
		// What runs on a row is told the context, the cluster and the name of
		// it: a row of several clusters has none.
		return nil, &client.GroupRowError{ID: path}
	}
	return t.app.rowConfig(client.ClusterFQN(t.RowCluster(path), client.PlainPath(path)))
}

func (t *Table) defaultEnv() (Env, error) {
	path := t.GetSelectedItem()
	row := t.GetSelectedRow(path)
	cfg, err := t.rowConfig(path)
	if err != nil {
		return nil, err
	}
	env := defaultEnv(cfg, path, t.GetModel().Peek().Header(), row)
	env["FILTER"] = t.CmdBuff().GetText()
	if env["FILTER"] == "" {
		env["NAMESPACE"], env["FILTER"] = client.Namespaced(path)
	}
	env["RESOURCE_GROUP"] = t.GVR().G()
	env["RESOURCE_VERSION"] = t.GVR().V()
	env["RESOURCE_NAME"] = t.GVR().R()

	return env, nil
}

// App returns the current app handle.
func (t *Table) App() *App {
	return t.app
}

// Start runs the component.
func (t *Table) Start() {
	t.Stop()
	t.CmdBuff().AddListener(t)
	t.Styles().AddListener(t.Table)
	cmds := []string{t.Table.GVR().String()}
	if t.command != nil {
		if t.command.GetLine() != t.Table.GVR().String() {
			cmds = append(cmds, t.command.GetLine())
		}
		for _, a := range t.command.Aliases() {
			cmds = append(cmds, a)
		}
	}
	t.App().CustomView().AddListeners(t.Table, cmds...)
}

// Stop terminates the component.
func (t *Table) Stop() {
	t.CmdBuff().RemoveListener(t)
	t.Styles().RemoveListener(t.Table)
	t.App().CustomView().RemoveListener(t.Table)
}

// SetEnterFn specifies the default enter behavior.
func (t *Table) SetEnterFn(f EnterFunc) {
	t.enterFn = f
}

// SetGroupEnterFn specifies what Enter does on a row of an object on several
// clusters.
func (t *Table) SetGroupEnterFn(f GroupEnterFunc) {
	t.groupEnterFn = f
}

// SetExtraActionsFn specifies custom keyboard behavior.
func (*Table) SetExtraActionsFn(BoostActionsFunc) {}

// BufferCompleted indicates input was accepted.
func (t *Table) BufferCompleted(text, _ string) {
	t.app.QueueUpdateDraw(func() {
		t.Filter(text)
	})
}

// BufferChanged indicates the buffer was changed.
func (*Table) BufferChanged(_, _ string) {}

// BufferActive indicates the buff activity changed.
func (t *Table) BufferActive(state bool, k model.BufferKind) {
	t.app.BufferActive(state, k)
	if !state {
		// Narrowed here, by what was typed, before the next key is read: told
		// only by the buffer, a moment later, the filter would send back to
		// the first row a cursor the user has moved since.
		if t.GetModel() != nil {
			t.Filter(t.CmdBuff().GetText())
		}
		t.app.SetFocus(t)
	}
}

func (t *Table) saveCmd(*tcell.EventKey) *tcell.EventKey {
	if path, err := saveTable(t.app.Config.K9s.ContextScreenDumpDir(), t.GVR().R(), t.app.displayPath(t.QualifiedPath()), t.GetFilteredData()); err != nil {
		t.app.Flash().Err(err)
	} else {
		t.app.Flash().Infof("File saved successfully: %q", render.Truncate(filepath.Base(path), 50))
	}

	return nil
}

func (t *Table) bindKeys() {
	t.Actions().Bulk(ui.KeyMap{
		ui.KeyHelp:             ui.NewKeyAction("Help", t.App().helpCmd, true),
		ui.KeySpace:            ui.NewSharedKeyAction("Mark", t.markCmd, false),
		tcell.KeyCtrlSpace:     ui.NewSharedKeyAction("Mark Range", t.markSpanCmd, false),
		tcell.KeyCtrlBackslash: ui.NewSharedKeyAction("Marks Clear", t.clearMarksCmd, false),
		tcell.KeyCtrlS:         ui.NewSharedKeyAction("Save", t.saveCmd, false),
		ui.KeySlash:            ui.NewSharedKeyAction("Filter Mode", t.activateCmd, false),
		tcell.KeyCtrlZ:         ui.NewKeyAction("Toggle Faults", t.toggleFaultCmd, false),
		tcell.KeyCtrlW:         ui.NewKeyAction("Toggle Wide", t.toggleWideCmd, false),
		ui.KeyShiftN:           ui.NewKeyAction("Sort Name", t.SortColCmd(nameCol, true), false),
		ui.KeyShiftA:           ui.NewKeyAction("Sort Age", t.SortColCmd(ageCol, true), false),
		ui.KeyShiftS:           ui.NewKeyAction("Sort Status", t.SortColCmd(statusCol, true), false),
		ui.KeyShiftO:           ui.NewKeyAction("Sort Selected Column", t.sortSelectedColumnCmd, false),
	})
}

func (t *Table) toggleFaultCmd(*tcell.EventKey) *tcell.EventKey {
	t.ToggleToast()
	return nil
}

func (t *Table) toggleWideCmd(*tcell.EventKey) *tcell.EventKey {
	t.ToggleWide()
	return nil
}

func (t *Table) sortSelectedColumnCmd(*tcell.EventKey) *tcell.EventKey {
	t.Table.SortSelectedColumn()
	return nil
}

func (t *Table) cpCmd(evt *tcell.EventKey) *tcell.EventKey {
	paths := t.GetSelectedItems()
	if len(paths) == 0 {
		return evt
	}

	names := make([]string, 0, len(paths))
	for _, path := range paths {
		_, n := client.Namespaced(path)
		names = append(names, n)
	}

	text := strings.Join(names, "\n")
	if err := clipboardWrite(text); err != nil {
		t.app.Flash().Err(err)
		return nil
	}

	if len(names) > 1 {
		t.app.Flash().Infof("%d resource names copied to clipboard...", len(names))
	} else {
		t.app.Flash().Info("Resource name copied to clipboard...")
	}

	return nil
}

func (t *Table) cpNsCmd(evt *tcell.EventKey) *tcell.EventKey {
	paths := t.GetSelectedItems()
	if len(paths) == 0 {
		return evt
	}

	namespaces := make([]string, 0, len(paths))
	for _, path := range paths {
		ns, _ := client.Namespaced(path)
		namespaces = append(namespaces, ns)
	}

	text := strings.Join(namespaces, "\n")
	if err := clipboardWrite(text); err != nil {
		t.app.Flash().Err(err)
		return nil
	}

	if len(namespaces) > 1 {
		t.app.Flash().Infof("%d resource namespaces copied to clipboard...", len(namespaces))
	} else {
		t.app.Flash().Info("Resource namespace copied to clipboard...")
	}

	return nil
}

func (t *Table) markCmd(*tcell.EventKey) *tcell.EventKey {
	t.ToggleMark()
	t.Restyle()

	return nil
}

func (t *Table) markSpanCmd(*tcell.EventKey) *tcell.EventKey {
	t.SpanMark()
	t.Restyle()

	return nil
}

func (t *Table) clearMarksCmd(*tcell.EventKey) *tcell.EventKey {
	t.ClearMarks()
	t.Restyle()

	return nil
}

func (t *Table) activateCmd(evt *tcell.EventKey) *tcell.EventKey {
	if t.app.InCmdMode() {
		return evt
	}
	t.App().ResetPrompt(t.CmdBuff())

	return evt
}
