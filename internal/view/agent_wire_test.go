// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/agenttest"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/config/mock"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/labels"
)

// fakeView is a view that only takes the focus.
type fakeView struct {
	*tview.Box
	name string
}

func (v *fakeView) Name() string             { return v.name }
func (*fakeView) Init(context.Context) error { return nil }
func (*fakeView) Start()                     {}
func (*fakeView) Stop()                      {}
func (*fakeView) Hints() model.MenuHints {
	return model.MenuHints{{Mnemonic: "x", Description: "View"}}
}
func (*fakeView) ExtraHints() map[string]string                              { return nil }
func (*fakeView) InCmdMode() bool                                            { return false }
func (*fakeView) SetFilter(string, bool)                                     {}
func (*fakeView) SetLabelSelector(labels.Selector, bool)                     {}
func (*fakeView) SetCommand(*cmd.Interpreter)                                {}
func (v *fakeView) Draw(screen tcell.Screen)                                 { v.Box.DrawForSubclass(screen, v) }
func (*fakeView) InputHandler() func(*tcell.EventKey, func(tview.Primitive)) { return nil }

// uiPump stands for the UI event loop: what is posted runs when the test says.
type uiPump struct{ ch chan func() }

func newPump() *uiPump { return &uiPump{ch: make(chan func(), 16)} }

func (u *uiPump) post(f func()) { u.ch <- f }

func (u *uiPump) run(t *testing.T) {
	t.Helper()
	select {
	case f := <-u.ch:
		f()
	case <-time.After(5 * time.Second):
		t.Fatal("nothing was posted to the UI")
	}
}

type wireEnv struct {
	t     *testing.T
	app   *App
	conv  *agenttest.Conversation
	pump  *uiPump
	mx    sync.Mutex
	msgs  []string
	opens int
}

func (e *wireEnv) flashed() []string {
	e.mx.Lock()
	defer e.mx.Unlock()

	return append([]string(nil), e.msgs...)
}

func newWireEnv(t *testing.T, withAgent bool) *wireEnv {
	t.Helper()
	cfg := mock.NewMockConfig(t)
	if withAgent {
		cfg.K9s.Agent = &config.Agent{Provider: config.AgentProviderAnthropic, Model: "m"}
	}
	e := &wireEnv{t: t, conv: agenttest.NewConversation(testInfo()), pump: newPump()}
	a := NewApp(cfg)
	a.flashFn = func(_ model.FlashLevel, m string) {
		e.mx.Lock()
		e.msgs = append(e.msgs, m)
		e.mx.Unlock()
	}
	a.agentQueue = func(func()) {}
	a.agentUI = e.pump.post
	require.NoError(t, a.Init("v0.0.0", 10))
	e.app = a
	t.Cleanup(a.closeAgent)

	return e
}

func (e *wireEnv) open() {
	e.t.Helper()
	e.app.SetAgentOpener(func(context.Context, agent.Deps) (agent.Conversation, error) {
		e.opens++

		return e.conv, nil
	})
}

func (e *wireEnv) size(w, h int) {
	e.app.agentBody.SetRect(0, 0, w, h)
}

func (e *wireEnv) push(name string) *fakeView {
	v := &fakeView{Box: tview.NewBox(), name: name}
	e.app.Content.Push(v)

	return v
}

func (e *wireEnv) ctrlX() {
	e.t.Helper()
	k := tcell.NewEventKey(tcell.KeyCtrlX, 0, tcell.ModCtrl)
	assert.Nil(e.t, e.app.keyboard(k))
}

func TestAppWithoutOpenerOrConfigIsUnchanged(t *testing.T) {
	e := newWireEnv(t, false)

	assert.Equal(t, 14, e.app.GetActions().Len())
	_, ok := e.app.GetActions().Get(tcell.KeyCtrlX)
	assert.False(t, ok)
	assert.Nil(t, e.app.agentBody)
	assert.Same(t, e.app.Content, e.app.bodyView())
	assert.False(t, e.app.agentFocused())
}

func TestAppWithoutOpenerHasNoKey(t *testing.T) {
	e := newWireEnv(t, true)
	_, ok := e.app.GetActions().Get(tcell.KeyCtrlX)
	assert.False(t, ok)
}

func TestAppWithAgentBindsCtrlX(t *testing.T) {
	e := newWireEnv(t, true)
	e.open()
	k, ok := e.app.GetActions().Get(tcell.KeyCtrlX)
	require.True(t, ok)
	assert.Equal(t, "Agent", k.Description)
	assert.Equal(t, 16, e.app.GetActions().Len())
	assert.NotNil(t, e.app.agentBody)
	assert.Nil(t, e.app.agentPanel, "nothing is made before it is asked for")
	assert.Zero(t, e.opens)
}

func TestCtrlXShowsFocusesAndHides(t *testing.T) {
	e := newWireEnv(t, true)
	e.open()
	e.push("pods")
	e.size(160, 40)

	e.ctrlX()
	require.NotNil(t, e.app.agentPanel)
	assert.Equal(t, 1, e.opens)
	assert.True(t, e.app.agentBody.shown)
	assert.True(t, e.app.agentFocused())

	// Ctrl-X while the panel has the keyboard hides it.
	e.ctrlX()
	assert.False(t, e.app.agentBody.shown)
	assert.False(t, e.app.agentFocused())

	// And brings it back, with the same conversation.
	e.ctrlX()
	assert.True(t, e.app.agentFocused())
	assert.Equal(t, 1, e.opens)
}

func TestCtrlXFromTheViewsFocusesAPanelThatIsShown(t *testing.T) {
	e := newWireEnv(t, true)
	e.open()
	e.push("pods")
	e.size(160, 40)
	e.ctrlX()
	e.app.agentEscape()
	assert.True(t, e.app.agentBody.shown)
	assert.False(t, e.app.agentFocused())

	e.ctrlX()
	assert.True(t, e.app.agentBody.shown)
	assert.True(t, e.app.agentFocused())
}

func TestEscapeReturnsToTheViewsOrHides(t *testing.T) {
	e := newWireEnv(t, true)
	e.open()
	v := e.push("pods")
	e.size(160, 40)
	e.ctrlX()
	e.app.agentEscape()
	assert.True(t, e.app.agentBody.shown, "beside the views, Esc only gives them the keyboard")
	assert.True(t, v.HasFocus())

	e.size(80, 24)
	e.ctrlX()
	assert.True(t, e.app.agentBody.takeover())
	e.app.agentEscape()
	assert.False(t, e.app.agentBody.shown, "over the views, Esc takes the panel away")
	assert.True(t, v.HasFocus())
}

func TestPushedViewsDoNotStealTheFocusFromThePanel(t *testing.T) {
	e := newWireEnv(t, true)
	e.open()
	e.push("pods")
	e.size(160, 40)
	e.ctrlX()
	require.True(t, e.app.agentFocused())

	v := e.push("deploy")
	assert.True(t, e.app.agentFocused())
	assert.False(t, v.HasFocus())

	e.app.agentEscape()
	assert.True(t, v.HasFocus(), "the view pushed meanwhile gets the keyboard back")
}

func (e *wireEnv) click(x, y int) {
	e.t.Helper()
	e.app.agentBody.MouseHandler()(tview.MouseLeftClick, tcell.NewEventMouse(x, y, tcell.Button1, tcell.ModNone), func(p tview.Primitive) {
		e.app.SetFocus(p)
	})
}

func (e *wireEnv) menuText() string {
	var b strings.Builder
	m := e.app.Menu()
	for r := range m.GetRowCount() {
		for c := range m.GetColumnCount() {
			b.WriteString(m.GetCell(r, c).Text + " ")
		}
	}

	return b.String()
}

func TestMouseFocusPinsTheMenuAsTheKeysDo(t *testing.T) {
	e := newWireEnv(t, true)
	e.open()
	v := e.push("pods")
	e.size(160, 40)
	drawLines(t, e.app.agentBody, 160, 40)
	e.app.showAgent(false)
	drawLines(t, e.app.agentBody, 160, 40)
	require.False(t, e.app.agentFocused())
	assert.NotContains(t, e.menuText(), "Back")

	e.click(150, 10)
	assert.True(t, e.app.agentFocused(), "a click in the panel gives it the keyboard")
	assert.Contains(t, e.menuText(), "Back", "and its keys are the ones the menu shows")

	e.click(10, 10)
	assert.False(t, e.app.agentFocused())
	assert.True(t, v.HasFocus())
	assert.NotContains(t, e.menuText(), "Back", "back to the keys of the view")
}

func TestKeysTypedInThePanelReachTheInput(t *testing.T) {
	e := newWireEnv(t, true)
	e.open()
	e.push("pods")
	e.size(160, 40)
	e.ctrlX()

	var hit []string
	spy := func(name string) ui.ActionHandler {
		return func(*tcell.EventKey) *tcell.EventKey {
			hit = append(hit, name)

			return nil
		}
	}
	e.app.AddActions(ui.NewKeyActionsFromMap(ui.KeyMap{
		ui.KeyHelp:         ui.NewKeyAction("Help", spy("?"), false),
		ui.KeySlash:        ui.NewKeyAction("Filter", spy("/"), false),
		ui.KeyColon:        ui.NewKeyAction("Cmd", spy(":"), false),
		ui.KeyDash:         ui.NewKeyAction("Last", spy("-"), false),
		ui.KeyLeftBracket:  ui.NewKeyAction("Back", spy("["), false),
		ui.KeyRightBracket: ui.NewKeyAction("Fwd", spy("]"), false),
		tcell.KeyCtrlC:     ui.NewKeyAction("Quit", spy("quit"), false),
	}))

	for _, r := range "?:/-[]" {
		evt := tcell.NewEventKey(tcell.KeyRune, r, tcell.ModNone)
		got := e.app.keyboard(evt)
		require.NotNil(t, got, "%q was taken by the application", r)
		e.app.agentPanel.InputHandler()(got, func(tview.Primitive) {})
	}
	assert.Empty(t, hit)
	assert.Equal(t, "?:/-[]", e.app.agentPanel.in.Text())

	assert.Nil(t, e.app.keyboard(tcell.NewEventKey(tcell.KeyCtrlC, 0, tcell.ModCtrl)))
	assert.Equal(t, []string{"quit"}, hit, "Ctrl-C still quits")

	// With the views focused, the same keys are the application's.
	e.app.agentEscape()
	hit = nil
	for _, r := range "?:/-[]" {
		e.app.keyboard(tcell.NewEventKey(tcell.KeyRune, r, tcell.ModNone))
	}
	assert.Len(t, hit, 6)
}

func TestAgentCommand(t *testing.T) {
	e := newWireEnv(t, true)
	e.open()
	e.push("pods")
	e.size(160, 40)

	e.app.agentCmd(cmd.NewInterpreter("agent"))
	assert.True(t, e.app.agentFocused())

	e.app.agentCmd(cmd.NewInterpreter("agent new"))
	assert.True(t, e.conv.Closed())
	assert.Equal(t, 2, e.opens)
	assert.True(t, e.app.agentFocused())

	e.app.agentCmd(cmd.NewInterpreter("agent bogus"))
	assert.Contains(t, e.flashed()[len(e.flashed())-1], "usage: agent")
}

func TestAgentCommandTrust(t *testing.T) {
	e := newWireEnv(t, true)
	e.open()
	e.push("pods")
	e.size(160, 40)
	e.app.Config.SetFleetSelection(config.FleetSelection{
		Contexts: []string{"prod-use1"},
		Aliases:  map[string]string{"prod-use1": "use1"},
	})

	e.app.agentCmd(cmd.NewInterpreter("agent trust use1"))
	assert.Equal(t, map[string]bool{"prod-use1": true}, e.conv.AutoApproved())
	assert.Contains(t, e.flashed()[len(e.flashed())-1], "without asking")

	e.app.agentCmd(cmd.NewInterpreter("agent untrust use1"))
	assert.Empty(t, e.conv.AutoApproved())

	e.app.agentCmd(cmd.NewInterpreter("agent trust prod-use1"))
	e.app.agentCmd(cmd.NewInterpreter("agent untrust all"))
	assert.Empty(t, e.conv.AutoApproved())

	e.app.agentCmd(cmd.NewInterpreter("agent trust"))
	assert.Contains(t, e.flashed()[len(e.flashed())-1], "usage: agent")
}

func TestAgentCommandWithoutOpener(t *testing.T) {
	e := newWireEnv(t, true)
	e.size(160, 40)
	e.app.agentCmd(cmd.NewInterpreter("agent"))
	assert.Equal(t, []string{errAgentMissing}, e.flashed())
	assert.Nil(t, e.app.agentPanel)
}

func TestAgentOpenerFailureShowsTheProblem(t *testing.T) {
	e := newWireEnv(t, true)
	e.app.SetAgentOpener(agenttest.Opener(nil, assert.AnError))
	e.push("pods")
	e.size(160, 40)
	e.ctrlX()
	require.NotNil(t, e.app.agentPanel)
	assert.Nil(t, e.app.agentPanel.Conversation())
	assert.Contains(t, joined(drawLines(t, e.app.agentPanel, 70, 20)), assert.AnError.Error())
}

func askAsync(a *App, ctx context.Context, ap *agent.Approval) <-chan agent.Decision {
	out := make(chan agent.Decision, 1)
	go func() {
		d, _ := panelApprover{a}.Approve(ctx, ap)
		out <- d
	}()

	return out
}

func scaleApproval(trust bool) *agent.Approval {
	return &agent.Approval{
		Tool:     "scale",
		Action:   agent.Action{Verb: "scale", Object: "deploy default/api → 3", Cluster: "prod-use1", Mutating: true},
		Summary:  "replicas 2 → 3",
		Detail:   "-  replicas: 2\n+  replicas: 3",
		CanTrust: trust,
	}
}

func (e *wireEnv) dialogKey(k tcell.Key) {
	e.t.Helper()
	d := e.app.Main.GetPrimitive("agent-approval")
	require.NotNil(e.t, d)
	d.InputHandler()(tcell.NewEventKey(k, 0, tcell.ModNone), func(tview.Primitive) {})
}

func TestApprovalDenyWithEsc(t *testing.T) {
	e := newWireEnv(t, true)
	e.open()
	e.push("pods")
	e.size(160, 40)
	e.ctrlX()

	got := askAsync(e.app, context.Background(), scaleApproval(true))
	e.pump.run(t)
	assert.True(t, e.app.Main.IsTopDialog())

	// While the dialog is up, application keys do nothing.
	k := tcell.NewEventKey(tcell.KeyRune, '?', tcell.ModNone)
	assert.Same(t, k, e.app.keyboard(k))

	e.dialogKey(tcell.KeyEscape)
	assert.Equal(t, agent.Deny, <-got)
	assert.False(t, e.app.Main.IsTopDialog())
	assert.True(t, e.app.agentFocused(), "the panel has the keyboard again")
}

func TestApprovalApproveOnceAndTrust(t *testing.T) {
	uu := map[string]struct {
		tabs int
		want agent.Decision
	}{
		"once":  {1, agent.ApproveOnce},
		"trust": {2, agent.ApproveContext},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			e := newWireEnv(t, true)
			e.open()
			e.push("pods")
			e.size(160, 40)
			e.ctrlX()

			got := askAsync(e.app, context.Background(), scaleApproval(true))
			e.pump.run(t)
			for range u.tabs {
				e.dialogKey(tcell.KeyTab)
			}
			time.Sleep(350 * time.Millisecond)
			e.dialogKey(tcell.KeyEnter)
			assert.Equal(t, u.want, <-got)
		})
	}
}

func TestApprovalWithoutTrustOffersTwoButtons(t *testing.T) {
	e := newWireEnv(t, true)
	e.open()
	e.push("pods")
	e.size(160, 40)
	e.ctrlX()

	got := askAsync(e.app, context.Background(), scaleApproval(false))
	e.pump.run(t)
	e.dialogKey(tcell.KeyTab)
	e.dialogKey(tcell.KeyTab)
	time.Sleep(350 * time.Millisecond)
	e.dialogKey(tcell.KeyEnter)
	assert.Equal(t, agent.Deny, <-got, "two Tabs wrap around to Deny")
}

func TestApprovalCanceledTakesTheDialogDown(t *testing.T) {
	e := newWireEnv(t, true)
	e.open()
	e.push("pods")
	e.size(160, 40)
	e.ctrlX()

	ctx, cancel := context.WithCancel(context.Background())
	got := askAsync(e.app, ctx, scaleApproval(true))
	e.pump.run(t)
	require.True(t, e.app.Main.IsTopDialog())

	cancel()
	e.pump.run(t)
	assert.Equal(t, agent.Deny, <-got)
	assert.False(t, e.app.Main.IsTopDialog())
}

func TestApprovalAlreadyCanceledShowsNothing(t *testing.T) {
	e := newWireEnv(t, true)
	e.open()
	e.size(160, 40)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	got := askAsync(e.app, ctx, scaleApproval(true))
	assert.Equal(t, agent.Deny, <-got)
	for len(e.pump.ch) > 0 {
		e.pump.run(t)
	}
	assert.False(t, e.app.Main.IsTopDialog())
}

func TestApprovalBringsUpAHiddenPanel(t *testing.T) {
	e := newWireEnv(t, true)
	e.open()
	e.push("pods")
	e.size(160, 40)
	e.ctrlX()
	e.ctrlX() // hidden
	require.False(t, e.app.agentBody.shown)

	got := askAsync(e.app, context.Background(), scaleApproval(true))
	e.pump.run(t)
	assert.True(t, e.app.agentBody.shown)
	assert.Contains(t, e.flashed()[len(e.flashed())-1], "awaits your approval")

	e.dialogKey(tcell.KeyEscape)
	assert.Equal(t, agent.Deny, <-got)
}

func TestApprovalInTakeoverReturnsToThePanel(t *testing.T) {
	e := newWireEnv(t, true)
	e.open()
	e.push("pods")
	e.size(80, 24)
	e.ctrlX()
	e.ctrlX()
	require.False(t, e.app.agentBody.shown)

	got := askAsync(e.app, context.Background(), scaleApproval(true))
	e.pump.run(t)
	e.dialogKey(tcell.KeyEscape)
	assert.Equal(t, agent.Deny, <-got)
	assert.True(t, e.app.agentFocused())
}

func TestCloseAgentReleasesTheConversation(t *testing.T) {
	e := newWireEnv(t, true)
	e.open()
	e.push("pods")
	e.size(160, 40)
	e.ctrlX()
	e.app.closeAgent()
	assert.True(t, e.conv.Closed())
	assert.Nil(t, e.app.agentPanel)
	assert.False(t, e.app.agentFocused())
}

// panelKey sends a key to the panel, as the application does when it has the keyboard.
func (e *wireEnv) panelKey(k tcell.Key) {
	e.t.Helper()
	require.True(e.t, e.app.agentFocused())
	e.app.agentPanel.InputHandler()(tcell.NewEventKey(k, 0, tcell.ModNone), func(tview.Primitive) {})
}

// working opens the panel beside a view and starts a turn.
func (e *wireEnv) working() *fakeView {
	e.t.Helper()
	e.open()
	v := e.push("pods")
	e.size(160, 40)
	e.ctrlX()
	e.app.agentPanel.submit("go")
	require.True(e.t, e.app.agentPanel.Busy())

	return v
}

func TestEscWhileATurnRunsGivesTheKeyboardBack(t *testing.T) {
	e := newWireEnv(t, true)
	v := e.working()

	e.panelKey(tcell.KeyEscape)
	assert.True(t, v.HasFocus())
	assert.False(t, e.app.agentFocused())
	assert.True(t, e.app.agentBody.shown, "the panel stays in sight")
	assert.True(t, e.app.agentPanel.Busy(), "and the turn goes on")
	assert.Zero(t, e.conv.Cancels())
}

func TestStopKeyStopsTheTurnAndKeepsTheKeyboard(t *testing.T) {
	e := newWireEnv(t, true)
	e.working()
	assert.Contains(t, strings.ToLower(e.menuText()), strings.ToLower(tcell.KeyNames[agentStopKey]), "the menu says how to stop")

	e.panelKey(agentStopKey)
	assert.Equal(t, 1, e.conv.Cancels())
	assert.True(t, e.app.agentFocused())
}

func TestStopKeyWhenIdleDoesNothing(t *testing.T) {
	e := newWireEnv(t, true)
	e.open()
	e.push("pods")
	e.size(160, 40)
	e.ctrlX()
	assert.NotContains(t, strings.ToLower(e.menuText()), strings.ToLower(tcell.KeyNames[agentStopKey]))

	e.panelKey(agentStopKey)
	assert.Zero(t, e.conv.Cancels())
	assert.True(t, e.app.agentFocused())
}

func TestApprovalTakesTheFocusFromTheViewsWhileTheTurnRuns(t *testing.T) {
	e := newWireEnv(t, true)
	v := e.working()
	e.panelKey(tcell.KeyEscape)
	require.True(t, v.HasFocus())

	got := askAsync(e.app, context.Background(), scaleApproval(true))
	e.pump.run(t)
	assert.True(t, e.app.Main.IsTopDialog())
	assert.False(t, v.HasFocus(), "the dialog has the keyboard")

	e.dialogKey(tcell.KeyEscape)
	assert.Equal(t, agent.Deny, <-got)
	assert.True(t, v.HasFocus(), "and gives it back to the views")
	assert.Zero(t, e.conv.Cancels())
}
