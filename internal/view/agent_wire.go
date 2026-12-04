// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/k9s/internal/ui/dialog"
	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
)

const (
	errAgentUnset   = "agent not configured: add k9s.agent to config.yaml (see the Agent section of the README)"
	errAgentMissing = "the agent is not available in this build"
	agentUsage      = "usage: agent [new | trust <context> | untrust <context|all>]"
)

// agentState is what the app keeps of the agent panel. The panel and its
// conversation are made the first time they are asked for.
type agentState struct {
	agentOpen   agent.Opener
	agentPanel  *agentPanel
	agentBody   *agentSplit
	agentCancel context.CancelFunc

	// agentQueue and agentUI replace the UI event loop. Tests set them.
	agentQueue func(func())
	agentUI    func(func())
}

// SetAgentOpener sets how conversations are made. Without one, or without
// k9s.agent in the configuration, the app has no agent panel and no key for it.
func (a *App) SetAgentOpener(op agent.Opener) {
	a.agentOpen = op
	a.bindAgentKeys()
}

// agentConfigured tells whether the configuration has an agent section, valid or not.
func (a *App) agentConfigured() bool {
	return a.Config.K9s.AgentConfig() != nil || a.Config.K9s.AgentError() != nil
}

func (a *App) bindAgentKeys() {
	if a.agentOpen == nil || !a.agentConfigured() {
		return
	}
	a.AddActions(ui.NewKeyActionsFromMap(ui.KeyMap{
		tcell.KeyCtrlX: ui.NewSharedKeyAction("Agent", a.agentToggleCmd, false),
	}))
}

// bodyView returns what takes the room between the header and the crumbs.
func (a *App) bodyView() tview.Primitive {
	if !a.agentConfigured() {
		return a.Content
	}
	a.agentBody = newAgentSplit(a.Content, nil)
	a.agentBody.moved = a.agentMoved

	return a.agentBody
}

// agentFocused tells whether the panel is up and has the keyboard.
func (a *App) agentFocused() bool {
	return a.agentPanel != nil && a.agentBody != nil && a.agentBody.shown && a.agentPanel.HasFocus()
}

// agentTyping tells whether a key is for the panel: everything typed there
// is text, whatever the application would make of it. Quitting stays.
func (a *App) agentTyping(evt *tcell.EventKey) bool {
	if !a.agentFocused() {
		return false
	}
	switch evt.Key() {
	case tcell.KeyCtrlX, tcell.KeyCtrlC:
		return false
	default:
		return true
	}
}

// focusContent gives the focus to a view, unless the panel has it: the view
// is on top all the same, and gets the focus back with the panel's Esc.
func (a *App) focusContent(c model.Component) {
	if a.agentFocused() {
		return
	}
	a.SetFocus(c)
}

func (a *App) agentToggleCmd(evt *tcell.EventKey) *tcell.EventKey {
	if a.InCmdMode() {
		return evt
	}
	switch {
	case a.agentBody == nil:
	case !a.agentBody.shown:
		a.showAgent(true)
	case !a.agentFocused():
		a.focusAgent()
	default:
		a.hideAgent()
	}

	return nil
}

func (a *App) agentFlash(l model.FlashLevel, msg string) {
	if a.flashFn != nil {
		a.flashFn(l, msg)

		return
	}
	a.Flash().SetMessage(l, msg)
}

func (a *App) agentQ(f func()) {
	if a.agentQueue != nil {
		a.agentQueue(f)

		return
	}
	a.QueueUpdateDraw(f)
}

// agentOnUI runs f on the UI goroutine, in order with what was queued before.
func (a *App) agentOnUI(f func()) {
	if a.agentUI != nil {
		a.agentUI(f)

		return
	}
	a.Application.QueueUpdateDraw(f)
}

// showAgent brings the panel up, making it first if need be.
func (a *App) showAgent(focus bool) {
	if a.agentBody == nil || !a.ensureAgent() {
		return
	}
	a.agentBody.shown = true
	if focus || a.agentBody.takeover() {
		a.focusAgent()
	}
}

func (a *App) focusAgent() {
	a.agentBody.panelFocus = true
	a.SetFocus(a.agentPanel)
	a.Menu().Pin(a.agentPanel.Hints())
}

// agentMoved is what a click does to the menu, which the keys do in focusAgent
// and focusViews: the focus itself was given by the click.
func (a *App) agentMoved(toPanel bool) {
	if toPanel && a.agentPanel != nil {
		a.Menu().Pin(a.agentPanel.Hints())

		return
	}
	a.Menu().Pin(nil)
	if top := a.Content.Top(); top != nil {
		a.Menu().HydrateMenu(top.Hints())
	}
}

// focusViews gives the keyboard back to the views.
func (a *App) focusViews() {
	if a.agentBody != nil {
		a.agentBody.panelFocus = false
	}
	a.Menu().Pin(nil)
	if top := a.Content.Top(); top != nil {
		a.SetFocus(top)
		a.Menu().HydrateMenu(top.Hints())
	}
}

// hideAgent takes the panel off the screen. The conversation goes on.
func (a *App) hideAgent() {
	if a.agentBody == nil {
		return
	}
	a.agentBody.shown = false
	a.focusViews()
}

// agentEscape is Esc in an idle panel: back to the views, or away if they are not in sight.
func (a *App) agentEscape() {
	if a.agentBody.takeover() {
		a.hideAgent()

		return
	}
	a.focusViews()
}

// agentCycle is Ctrl-O: the next width of the panel.
func (a *App) agentCycle() {
	a.agentBody.preset = (a.agentBody.preset + 1) % numPresets
	a.agentFlash(model.FlashInfo, "agent panel: "+a.agentBody.preset.String())
	if a.agentBody.takeover() {
		a.focusAgent()
	}
}

// ensureAgent makes the panel, with a conversation or with the reason there is none.
func (a *App) ensureAgent() bool {
	if a.agentPanel != nil {
		return true
	}
	if !a.agentConfigured() {
		a.agentFlash(model.FlashErr, errAgentUnset)

		return false
	}
	if a.agentOpen == nil {
		a.agentFlash(model.FlashErr, errAgentMissing)

		return false
	}
	host := a.newAgentHost()
	var conv agent.Conversation
	if err := a.Config.K9s.AgentError(); err != nil {
		host.problem = err.Error()
	} else {
		ctx, cancel := context.WithCancel(context.Background())
		c, err := a.agentOpen(ctx, a.agentDeps())
		if err != nil {
			cancel()
			host.problem = err.Error()
		} else {
			conv, a.agentCancel = c, cancel
		}
	}
	p := newAgentPanel(host, conv)
	a.Styles.AddListener(p)
	a.agentPanel = p
	a.agentBody.panel = p

	return true
}

// closeAgent drops the panel and its conversation.
func (a *App) closeAgent() {
	p := a.agentPanel
	if p == nil {
		return
	}
	if a.agentFocused() {
		a.focusViews()
	}
	a.Styles.RemoveListener(p)
	p.Close()
	if c := p.Conversation(); c != nil {
		_ = c.Close()
	}
	if a.agentCancel != nil {
		a.agentCancel()
		a.agentCancel = nil
	}
	a.agentPanel, a.agentBody.panel = nil, nil
}

func (a *App) newAgentHost() *agentHost {
	h := &agentHost{
		styles:    a.Styles,
		noIcons:   a.Config.K9s.UI.NoIcons,
		cluster:   a.agentTag,
		flash:     a.agentFlash,
		queue:     a.agentQ,
		escape:    a.agentEscape,
		preset:    a.agentCycle,
		tickEvery: agentSpinEvery,
	}
	if c := a.Config.K9s.AgentConfig(); c != nil {
		h.auditPath = c.AuditLog
	}

	return h
}

// agentTag tells how a cluster is shown in the panel: as everywhere else, by
// its alias and in its color.
func (a *App) agentTag(contextName string) (label string, color tcell.Color) {
	label = a.clusterLabel(contextName)
	if c := a.clusterColor(contextName); c != "" {
		color = tcell.GetColor(c)
	}

	return label, color
}

func (a *App) agentDeps() agent.Deps {
	cfg := a.Config.K9s.AgentConfig()
	audit := ""
	if cfg != nil {
		audit = cfg.AuditLog
	}
	if audit == "" {
		audit = filepath.Join(filepath.Dir(config.AppLogFile), "agent-audit.log")
	}

	return agent.Deps{
		Config:    cfg,
		Fleet:     appFleet{a},
		ReadOnly:  a.Config.IsReadOnlyFor,
		Aliases:   func() map[string]string { return a.Config.FleetSelection().Aliases },
		View:      viewSource{a},
		Approver:  panelApprover{a},
		AuditPath: audit,
		Source:    "panel",
		Version:   a.version,
	}
}

// ------------------------------------------------------------------- :agent

// agentCmd runs `:agent [new | trust ctx | untrust ctx|all]`.
func (a *App) agentCmd(p *cmd.Interpreter) {
	if a.agentBody == nil {
		a.agentFlash(model.FlashErr, errAgentUnset)

		return
	}
	args := strings.Fields(p.Args())
	switch {
	case len(args) == 0:
		a.showAgent(true)
	case args[0] == "new" && len(args) == 1:
		a.closeAgent()
		a.showAgent(true)
	case args[0] == "trust" && len(args) == 2:
		a.agentTrust(args[1], true)
	case args[0] == "untrust" && len(args) == 2:
		a.agentTrust(args[1], false)
	default:
		a.agentFlash(model.FlashErr, agentUsage)
	}
}

func (a *App) agentTrust(name string, on bool) {
	if !a.ensureAgent() {
		return
	}
	conv := a.agentPanel.Conversation()
	if conv == nil {
		a.agentFlash(model.FlashErr, "the agent is not running: "+a.agentPanel.host.problem)

		return
	}
	if !on && name == "all" {
		for _, c := range conv.Info().AutoApproved {
			_ = conv.SetAutoApprove(c, false)
		}
		a.agentFlash(model.FlashInfo, "agent: writes ask before they run on every cluster")

		return
	}
	ctxName := a.contextOfLabel(name)
	if err := conv.SetAutoApprove(ctxName, on); err != nil {
		a.agentFlash(model.FlashErr, err.Error())

		return
	}
	if on {
		a.agentFlash(model.FlashWarn, fmt.Sprintf("agent: writes to %s run without asking, until this conversation ends. Deletes and exec still ask", a.clusterLabel(ctxName)))

		return
	}
	a.agentFlash(model.FlashInfo, fmt.Sprintf("agent: writes to %s ask first", a.clusterLabel(ctxName)))
}

// contextOfLabel returns the context a cluster alias stands for. Anything else
// is taken as a context name already.
func (a *App) contextOfLabel(name string) string {
	for ctxName, alias := range a.Config.FleetSelection().Aliases {
		if alias == name {
			return ctxName
		}
	}

	return name
}

// ------------------------------------------------------------- fleet and view

// appFleet is the fleet of the app, as the agent sees it.
type appFleet struct{ a *App }

func (f appFleet) Sessions() []*fleet.Session {
	if fl := f.a.fleet; fl != nil {
		return fl.Sessions()
	}

	return nil
}

func (f appFleet) Get(n fleet.ClusterName) (*fleet.Session, bool) {
	if fl := f.a.fleet; fl != nil {
		return fl.Get(n)
	}

	return nil, false
}

func (f appFleet) Primary() *fleet.Session { return f.a.primarySession() }

// viewSource tells the agent what the user is looking at.
type viewSource struct{ a *App }

// Snapshot implements agent.ViewSource.
func (v viewSource) Snapshot(ctx context.Context) (agent.ViewSnapshot, error) {
	res := make(chan agent.ViewSnapshot, 1)
	v.a.agentOnUI(func() { res <- v.a.viewSnapshot() })
	select {
	case s := <-res:
		return s, nil
	case <-ctx.Done():
		return agent.ViewSnapshot{}, ctx.Err()
	}
}

func (a *App) viewSnapshot() agent.ViewSnapshot {
	top := a.Content.Top()
	rv, ok := top.(ResourceViewer)
	if !ok {
		return agent.ViewSnapshot{}
	}
	tbl := rv.GetTable()
	snap := agent.ViewSnapshot{
		Command:   top.Name(),
		GVR:       rv.GVR().String(),
		Namespace: tbl.GetNamespace(),
	}
	if c := tbl.CmdBuff(); c != nil && !c.Empty() {
		snap.Filter = c.GetText()
	}
	if l := tbl.GetModel().GetLabelSelector(); l != nil && !l.Empty() {
		snap.Labels = l.String()
	}
	if sel := tbl.GetSelectedItem(); sel != "" {
		r := a.rowRefOf(sel)
		snap.Selected = &r
	}
	for _, m := range tbl.GetSelectedItems() {
		snap.Marked = append(snap.Marked, a.rowRefOf(m))
	}

	return snap
}

// rowRefOf names the row of a table path. A row of the primary cluster has no
// cluster in its path.
func (a *App) rowRefOf(path string) agent.RowRef {
	cluster, rest := client.SplitClusterFQN(path)
	if cluster == "" {
		cluster = a.primaryName()
	}
	ns, name := client.Namespaced(rest)

	return agent.RowRef{Cluster: cluster, Namespace: ns, Name: name}
}

// ------------------------------------------------------------------ approval

// panelApprover asks the user, in a dialog, to approve what the agent wants to change.
type panelApprover struct{ a *App }

// Approve implements agent.Approver.
func (p panelApprover) Approve(ctx context.Context, ap *agent.Approval) (agent.Decision, error) {
	a := p.a
	answer := make(chan agent.Decision, 1)
	a.agentOnUI(func() { a.askApproval(ctx, ap, answer) })

	select {
	case d := <-answer:
		return d, nil
	case <-ctx.Done():
		a.agentOnUI(a.dropApproval)

		return agent.Deny, ctx.Err()
	}
}

// askApproval shows the dialog. It runs on the UI goroutine.
func (a *App) askApproval(ctx context.Context, ap *agent.Approval, answer chan<- agent.Decision) {
	if ctx.Err() != nil {
		return
	}
	before := a.GetFocus()
	if a.agentBody != nil && !a.agentBody.shown {
		a.agentBody.shown = true
		a.agentFlash(model.FlashWarn, "agent awaits your approval: "+ui.PlainText(ap.Action.Verb)+" on "+a.clusterLabel(ap.Action.Cluster))
		if a.agentBody.takeover() && a.agentPanel != nil {
			before = a.agentPanel
		}
	}
	st := a.Styles
	d := st.Dialog()
	fr := st.Frame().Status
	label := ""
	if c := ap.Action.Cluster; c != "" {
		label = a.clusterLabel(c)
		if label != c {
			label += " (" + c + ")"
		}
	}
	spec := &dialog.ApprovalSpec{
		Title:        "Approve " + ap.Action.Verb,
		Verb:         ap.Action.Verb,
		Object:       ap.Action.Object,
		Cluster:      label,
		ClusterColor: a.clusterColor(ap.Action.Cluster),
		Summary:      ap.Summary,
		Detail:       ap.Detail,
		Danger:       !ap.CanTrust,
		AddColor:     fr.NewColor.Color(),
		DelColor:     fr.ErrorColor.Color(),
		DimColor:     d.FgColor.Color(),
	}
	if ap.CanTrust {
		spec.TrustLabel = "Approve all on " + a.clusterLabel(ap.Action.Cluster) + " this session"
	}
	dlg := dialog.ShowApproval(&d, a.Main, spec, func(c dialog.ApprovalChoice) {
		answer <- map[dialog.ApprovalChoice]agent.Decision{
			dialog.ApprovalDeny:    agent.Deny,
			dialog.ApprovalApprove: agent.ApproveOnce,
			dialog.ApprovalTrust:   agent.ApproveContext,
		}[c]
		a.restoreFocus(before)
	})
	a.SetFocus(dlg)
}

// dropApproval removes the dialog of an approval that is not wanted any more.
func (a *App) dropApproval() {
	dialog.DismissApproval(a.Main)
	a.restoreFocus(nil)
}

// restoreFocus gives the focus back to what had it before a dialog took it.
func (a *App) restoreFocus(p tview.Primitive) {
	if p != nil {
		a.SetFocus(p)

		return
	}
	a.focusViews()
}
