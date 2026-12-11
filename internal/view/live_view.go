// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/config/data"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
	"github.com/sahilm/fuzzy"
	"k8s.io/apimachinery/pkg/labels"
)

const (
	liveViewTitleFmt = "[fg:bg:b] %s([hilite:bg:b]%s[fg:bg:-])[fg:bg:-] "
	yamlAction       = "YAML"
)

// LiveView represents a live text viewer.
type LiveView struct {
	*tview.Flex

	title                     string
	model                     model.ResourceViewer
	text                      *tview.TextView
	actions                   *ui.KeyActions
	app                       *App
	cmdBuff                   *model.FishBuff
	currentRegion, maxRegions int
	cancel                    context.CancelFunc
	fullScreen                bool
	managedField              bool
	autoRefresh               bool
	// members is where the view of the object of a group is, if it is one: the
	// model of it is made again for the cluster it steps to.
	members *memberCursor
	modelOf func(path string) model.ResourceViewer
	// step counts the clusters the view stepped to. Only the model of the
	// cluster it is on has a say: it is read and written on the UI routine.
	step uint64
}

// NewLiveView returns a live viewer.
func NewLiveView(app *App, title string, m model.ResourceViewer) *LiveView {
	v := LiveView{
		Flex:          tview.NewFlex(),
		text:          tview.NewTextView(),
		app:           app,
		title:         title,
		actions:       ui.NewKeyActions(),
		currentRegion: 0,
		maxRegions:    0,
		cmdBuff:       model.NewFishBuff('/', model.FilterBuffer),
		model:         m,
		autoRefresh:   app.Config.K9s.LiveViewAutoRefresh,
	}
	v.AddItem(v.text, 0, 1, true)

	return &v
}

func (*LiveView) SetCommand(*cmd.Interpreter)            {}
func (*LiveView) SetFilter(string, bool)                 {}
func (*LiveView) SetLabelSelector(labels.Selector, bool) {}

// Init initializes the viewer.
func (v *LiveView) Init(_ context.Context) error {
	if v.title != "" {
		v.SetBorder(true)
	}
	v.text.SetScrollable(true).SetWrap(true).SetRegions(true)
	v.text.SetDynamicColors(true)
	v.text.SetHighlightColor(tcell.ColorOrange)
	v.SetTitleColor(tcell.ColorAqua)
	v.SetInputCapture(v.keyboard)
	v.SetBorderPadding(0, 0, 1, 1)
	v.updateTitle()

	v.app.Styles.AddListener(v)
	v.StylesChanged(v.app.Styles)
	v.setFullScreen(v.app.Config.K9s.UI.DefaultsToFullScreen)

	v.app.Prompt().SetModel(v.cmdBuff)
	v.cmdBuff.AddListener(v)

	v.bindKeys()
	v.SetInputCapture(v.keyboard)
	if v.model != nil {
		v.listen()
	}

	return nil
}

// InCmdMode checks if prompt is active.
func (v *LiveView) InCmdMode() bool {
	return v.cmdBuff.InCmdMode()
}

// ResourceFailed notifies when there is an issue.
func (v *LiveView) ResourceFailed(err error) {
	v.showFailure(err)
}

func (v *LiveView) showFailure(err error) {
	v.text.SetTextAlign(tview.AlignCenter)
	x, _, w, _ := v.GetRect()
	v.text.SetText(cowTalk(err.Error(), x+w))
}

// ResourceChanged notifies when the filter changes.
func (v *LiveView) ResourceChanged(lines []string, matches fuzzy.Matches) {
	v.app.QueueUpdateDraw(func() { v.showLines(lines, matches) })
}

// showLines shows what the model has, on the UI routine.
func (v *LiveView) showLines(lines []string, matches fuzzy.Matches) {
	v.text.SetTextAlign(tview.AlignLeft)
	v.currentRegion, v.maxRegions = 0, len(matches)

	if v.text.GetText(true) == "" {
		v.text.ScrollToBeginning()
	}

	lines = linesWithRegions(lines, matches)
	v.text.SetText(colorizeYAML(v.app.Styles.Views().Yaml, strings.Join(lines, "\n")))
	v.text.Highlight()
	if v.currentRegion < v.maxRegions {
		v.text.Highlight("search_" + strconv.Itoa(v.currentRegion))
		v.text.ScrollToHighlight()
	}
	v.updateTitle()
}

// memberListener hands the view what the model of one cluster says, for as long
// as the view is on that cluster. The model of a cluster the view stepped away
// from may still be answering: what it says then is of another cluster than the
// title names, and is dropped. A model is never asked to forget its listener,
// which it may be going through on another routine.
type memberListener struct {
	v    *LiveView
	step uint64
}

// ResourceChanged implements model.ResourceViewerListener.
func (l memberListener) ResourceChanged(lines []string, matches fuzzy.Matches) {
	l.v.app.QueueUpdateDraw(func() { l.changed(lines, matches) })
}

// ResourceFailed implements model.ResourceViewerListener.
func (l memberListener) ResourceFailed(err error) {
	l.v.app.QueueUpdateDraw(func() { l.failed(err) })
}

// changed shows what the model has if the view is still on its cluster. It
// runs on the UI routine, like failed.
func (l memberListener) changed(lines []string, matches fuzzy.Matches) {
	if l.step == l.v.step {
		l.v.showLines(lines, matches)
	}
}

func (l memberListener) failed(err error) {
	if l.step == l.v.step {
		l.v.showFailure(err)
	}
}

// listen has the view hear its model.
func (v *LiveView) listen() {
	if v.members != nil {
		v.model.AddListener(memberListener{v: v, step: v.step})

		return
	}
	v.model.AddListener(v)
}

// BufferChanged indicates the buffer was changed.
func (*LiveView) BufferChanged(_, _ string) {}

// BufferCompleted indicates input was accepted.
func (v *LiveView) BufferCompleted(_, _ string) {
	// On the UI routine: the buffer tells from one of its own a moment after
	// a key, and the model is another once the user has stepped to the next
	// cluster.
	// What the buffer holds by then is asked, not what it told of: the user
	// may have typed on, or cleared it, since.
	v.app.QueueUpdateDraw(func() {
		v.model.Filter(v.cmdBuff.GetText())
	})
}

// BufferActive indicates the buff activity changed.
func (v *LiveView) BufferActive(state bool, k model.BufferKind) {
	v.app.BufferActive(state, k)
}

func (v *LiveView) bindKeys() {
	v.actions.Bulk(ui.KeyMap{
		tcell.KeyEnter:  ui.NewSharedKeyAction("Filter", v.filterCmd, false),
		tcell.KeyEscape: ui.NewKeyAction("Back", v.resetCmd, false),
		ui.KeyQ:         ui.NewKeyAction("Back", v.resetCmd, false),
		tcell.KeyCtrlS:  ui.NewKeyAction("Save", v.saveCmd, false),
		ui.KeyC:         ui.NewKeyAction("Copy", cpCmd(v.app.Flash(), v.text), true),
		ui.KeyF:         ui.NewKeyAction("Toggle FullScreen", v.toggleFullScreenCmd, true),
		ui.KeyR:         ui.NewKeyAction("Toggle Auto-Refresh", v.toggleRefreshCmd, true),
		ui.KeyN:         ui.NewKeyAction("Next Match", v.nextCmd, true),
		ui.KeyShiftN:    ui.NewKeyAction("Prev Match", v.prevCmd, true),
		ui.KeySlash:     ui.NewSharedKeyAction("Filter Mode", v.activateCmd, false),
		tcell.KeyDelete: ui.NewSharedKeyAction("Erase", v.eraseCmd, false),
	})

	if !v.app.Config.IsReadOnly() {
		v.actions.Add(ui.KeyE, ui.NewKeyAction("Edit", v.editCmd, true))
	}
	if v.title == yamlAction {
		v.actions.Add(ui.KeyM, ui.NewKeyAction("Toggle ManagedFields", v.toggleManagedCmd, true))
	}
	if v.members != nil && v.members.Len() > 1 {
		v.stepKeys()
	}
	if _, ok := v.model.(model.EncDecResourceViewer); ok {
		v.actions.Add(ui.KeyX, ui.NewKeyAction("Toggle Decode", v.toggleEncodedDecodedCmd, true))
	}
}

func (v *LiveView) toggleEncodedDecodedCmd(evt *tcell.EventKey) *tcell.EventKey {
	m, ok := v.model.(model.EncDecResourceViewer)
	if !ok {
		return evt
	}

	m.Toggle()
	v.Start()
	return nil
}

func (v *LiveView) editCmd(evt *tcell.EventKey) *tcell.EventKey {
	path := v.model.GetPath()
	if path == "" {
		return evt
	}
	v.Stop()
	defer v.Start()
	if err := editRes(v.app, v.model.GVR(), path); err != nil {
		v.app.Flash().Err(err)
	}

	return nil
}

// ToggleRefreshCmd is used for pausing the refreshing of data on config map and secrets.
func (v *LiveView) toggleRefreshCmd(*tcell.EventKey) *tcell.EventKey {
	v.autoRefresh = !v.autoRefresh
	if v.autoRefresh {
		v.Start()
		v.app.Flash().Info("Auto-refresh is enabled")
		return nil
	}
	v.Stop()
	v.app.Flash().Info("Auto-refresh is disabled")

	return nil
}

func (v *LiveView) keyboard(evt *tcell.EventKey) *tcell.EventKey {
	if a, ok := v.actions.Get(ui.AsKey(evt)); ok {
		return a.Action(evt)
	}

	return evt
}

// StylesChanged notifies the skin changed.
func (v *LiveView) StylesChanged(s *config.Styles) {
	v.SetBackgroundColor(s.BgColor())
	v.text.SetTextColor(s.FgColor())
	v.SetBorderFocusColor(s.Frame().Border.FocusColor.Color())
}

// Actions returns menu actions.
func (v *LiveView) Actions() *ui.KeyActions {
	return v.actions
}

// Name returns the component name.
func (v *LiveView) Name() string { return v.title }

// Start starts the view updater.
func (v *LiveView) Start() {
	if v.autoRefresh {
		var ctx context.Context
		ctx, v.cancel = context.WithCancel(v.defaultCtx())

		// A model that can't be read at all tells no listener: it is shown
		// here, or the pane would stay blank.
		if err := v.model.Watch(ctx); err != nil {
			slog.Error("LiveView watcher failed", slogs.Error, err)
			v.showFailure(err)
		}
		return
	}
	if err := v.model.Refresh(v.defaultCtx()); err != nil {
		slog.Error("LiveView refresh failed", slogs.Error, err)
		v.showFailure(err)
	}
}

func (v *LiveView) defaultCtx() context.Context {
	ctx := context.WithValue(context.Background(), internal.KeyFactory, v.app.factory)

	return v.app.fleetCtx(ctx)
}

// Stop terminates the updater.
func (v *LiveView) Stop() {
	if v.cancel != nil {
		v.cancel()
		v.cancel = nil
	}
	v.app.Styles.RemoveListener(v)
}

// Hints returns menu hints.
func (v *LiveView) Hints() model.MenuHints {
	return v.actions.Hints()
}

// ExtraHints returns additional hints.
func (*LiveView) ExtraHints() map[string]string {
	return nil
}

func (v *LiveView) toggleManagedCmd(evt *tcell.EventKey) *tcell.EventKey {
	if v.app.InCmdMode() {
		return evt
	}

	v.managedField = !v.managedField
	v.model.SetOptions(v.defaultCtx(), map[string]bool{model.ManagedFieldsOpts: v.managedField})

	v.app.Flash().Info("toggled managed fields")
	return nil
}

func (v *LiveView) toggleFullScreenCmd(evt *tcell.EventKey) *tcell.EventKey {
	if v.app.InCmdMode() {
		return evt
	}

	v.setFullScreen(!v.fullScreen)

	return nil
}

func (v *LiveView) setFullScreen(isFullScreen bool) {
	v.fullScreen = isFullScreen
	v.SetFullScreen(isFullScreen)
	v.SetBorder(!isFullScreen)
	if isFullScreen {
		v.SetBorderPadding(0, 0, 0, 0)
	} else {
		v.SetBorderPadding(0, 0, 1, 1)
	}
}

func (v *LiveView) nextCmd(evt *tcell.EventKey) *tcell.EventKey {
	if v.cmdBuff.Empty() {
		return evt
	}

	v.currentRegion++
	if v.currentRegion >= v.maxRegions {
		v.currentRegion = 0
	}
	v.text.Highlight("search_" + strconv.Itoa(v.currentRegion))
	v.text.ScrollToHighlight()
	v.updateTitle()

	return nil
}

func (v *LiveView) prevCmd(evt *tcell.EventKey) *tcell.EventKey {
	if v.cmdBuff.Empty() {
		return evt
	}

	v.currentRegion--
	if v.currentRegion < 0 {
		v.currentRegion = v.maxRegions - 1
	}
	v.text.Highlight("search_" + strconv.Itoa(v.currentRegion))
	v.text.ScrollToHighlight()
	v.updateTitle()

	return nil
}

func (v *LiveView) filterCmd(*tcell.EventKey) *tcell.EventKey {
	v.model.Filter(v.cmdBuff.GetText())
	v.cmdBuff.SetActive(false)
	v.updateTitle()

	return nil
}

func (v *LiveView) activateCmd(evt *tcell.EventKey) *tcell.EventKey {
	if v.app.InCmdMode() {
		return evt
	}
	v.app.ResetPrompt(v.cmdBuff)

	return nil
}

func (v *LiveView) eraseCmd(*tcell.EventKey) *tcell.EventKey {
	if !v.cmdBuff.IsActive() {
		return nil
	}
	v.cmdBuff.Delete()

	return nil
}

func (v *LiveView) resetCmd(evt *tcell.EventKey) *tcell.EventKey {
	if !v.cmdBuff.InCmdMode() {
		v.cmdBuff.Reset()
		return v.app.PrevCmd(evt)
	}

	if v.cmdBuff.GetText() != "" {
		v.model.ClearFilter()
	}
	v.cmdBuff.SetActive(false)
	v.cmdBuff.Reset()
	v.updateTitle()

	return nil
}

// saveName names the file the view is saved to: it is safe to use as one.
func (v *LiveView) saveName() string {
	path := v.app.displayPath(v.model.GetPath())

	return data.SanitizeFileName(fmt.Sprintf("%s--%s", strings.Replace(path, "/", "-", 1), strings.ToLower(v.title)))
}

func (v *LiveView) saveCmd(*tcell.EventKey) *tcell.EventKey {
	name := v.saveName()
	if _, err := saveYAML(v.app.Config.K9s.ContextScreenDumpDir(), name, sanitizeEsc(v.text.GetText(true))); err != nil {
		v.app.Flash().Err(err)
	} else {
		v.app.Flash().Infof("File %q saved successfully!", name)
	}

	return nil
}

func (v *LiveView) updateTitle() {
	if v.title == "" {
		return
	}
	var fmat string
	if v.model != nil {
		fmat = fmt.Sprintf(liveViewTitleFmt, v.title, v.pathTag())
	}

	var (
		buff   = v.cmdBuff.GetText()
		styles = v.app.Styles.Frame()
	)
	if buff == "" {
		v.SetTitle(ui.SkinTitle(fmat, &styles))
		return
	}

	if v.maxRegions > 0 {
		buff += fmt.Sprintf("[%d:%d]", v.currentRegion+1, v.maxRegions)
	}
	fmat += fmt.Sprintf(ui.SearchFmt, buff)
	v.SetTitle(ui.SkinTitle(fmat, &styles))
}

// pathTag names what the view is of. For the object of a group, it tells the
// cluster too, and which of the clusters that have it that is.
func (v *LiveView) pathTag() string {
	if v.members == nil {
		return v.app.displayPath(v.model.GetPath())
	}
	cluster, plain := clusterOf(v.model.GetPath())

	return fmt.Sprintf("%s @%s · %s", plain, v.app.clusterLabel(cluster), v.members.Tag())
}

// stepThrough makes the view one of the object of a group: it is of the cluster
// the cursor is on, and steps to the others. mk makes the model of the view,
// given the path of the object on a cluster.
func (v *LiveView) stepThrough(c *memberCursor, mk func(path string) model.ResourceViewer) {
	v.members, v.modelOf = c, mk
}

// stepCmd steps the view to the object of the next cluster, or the previous.
func (v *LiveView) stepCmd(d int) ui.ActionHandler {
	return func(evt *tcell.EventKey) *tcell.EventKey {
		if v.app.InCmdMode() {
			return evt
		}
		m := v.members.Step(d)
		if v.cancel != nil {
			v.cancel()
			v.cancel = nil
		}
		// What is shown is of the cluster left: nothing of it stays under the
		// name of the next, should that one have nothing to show.
		v.step++
		v.text.Clear()
		v.model = v.modelOf(m.Path)
		// Searched for before it is heard and started: what it first tells
		// is then already narrowed, and nothing unsearched can come after.
		if text := v.cmdBuff.GetText(); text != "" {
			v.model.Filter(text)
		}
		v.listen()
		if v.managedField {
			v.model.SetOptions(v.defaultCtx(), map[string]bool{model.ManagedFieldsOpts: true})
		}
		v.updateTitle()
		v.Start()

		return nil
	}
}
