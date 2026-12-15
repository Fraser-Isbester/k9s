// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/discover"
	"github.com/derailed/k9s/internal/agent/tools"
	"github.com/derailed/k9s/internal/agent/watch"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/k9s/internal/ui/dialog"
	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
)

const (
	errAgentMissing = "the agent is not available in this build"
	agentUsage      = "usage: agent [new | use [provider] | model <id> | auto [on|off] | trust <context> | untrust <context|all>]"

	// dialogPage is the page of the dialogs of package dialog.
	dialogPage          = "dialog"
	agentResolveTimeout = 30 * time.Second

	agentNoCredentials = "No model credentials were found." //nolint:gosec // G101: names a variable or a command, holds no credential
	agentHowToSetUp    = "Set one of ANTHROPIC_API_KEY, OPENAI_API_KEY or GEMINI_API_KEY,\n" +
		"sign in with `ant auth login`, or with `gcloud auth application-default login`\n" +
		"and a project in GOOGLE_CLOUD_PROJECT for Vertex AI.\n" +
		"Then :agent use. Or configure k9s.agent in config.yaml."
)

// agentSession represents one concurrent agent conversation and its panel.
type agentSession struct {
	ID        string
	Title     string
	Status    string
	Conv      agent.Conversation
	Panel     *agentPanel
	Cancel    context.CancelFunc
	CreatedAt time.Time
}

// agentState is what the app keeps of the agent panel. The panel and its
// conversation are made the first time they are asked for.
type agentState struct {
	agentOpen       agent.Opener
	agentPanel      *agentPanel
	agentBody       *agentSplit
	agentCancel     context.CancelFunc
	agentWatch      *watch.Manager
	agentSessions   []*agentSession
	activeSessionID string
	agentSeq        int

	// agentQueue and agentUI replace the UI event loop. Tests set them.
	agentQueue func(func())
	agentUI    func(func())

	// agentCfg is the model of this session, when picked here rather than in
	// config.yaml. It wins over config.yaml.
	agentCfg *config.Agent
	// agentAuto is auto mode, kept for the conversations to come.
	agentAuto bool
	// agentFinding is set while credentials are looked for.
	agentFinding bool
	// agentWant is the candidate the running search is for: see findAgent.
	agentWant string
	// agentFailed is a candidate whose model could not be picked, for :agent model.
	agentFailed *config.Agent
	// agentFind and agentResolve look for credentials and pick a model: they
	// may be slow, and never run on the UI goroutine. Tests set them.
	agentFind    func(ctx context.Context) []discover.Candidate
	agentResolve func(ctx context.Context, c *discover.Candidate) error
}

// SetAgentOpener sets how conversations are made. Without one the app has no
// agent panel and no key for it. With one, the panel works without k9s.agent
// in the configuration: it looks for credentials in the environment.
func (a *App) SetAgentOpener(op agent.Opener) {
	a.agentOpen = op
	a.bindAgentKeys()
}

func (a *App) bindAgentKeys() {
	if a.agentOpen == nil {
		return
	}
	a.AddActions(ui.NewKeyActionsFromMap(ui.KeyMap{
		tcell.KeyCtrlX: ui.NewSharedKeyAction("Agent", a.agentToggleCmd, false),
		tcell.KeyCtrlY: ui.NewSharedKeyAction("Ask Agent", a.agentAskCmd, false),
	}))
}

// bodyView returns what takes the room between the header and the crumbs.
func (a *App) bodyView() tview.Primitive {
	if a.agentOpen == nil && a.Config.K9s.AgentConfig() == nil && a.Config.K9s.AgentError() == nil {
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

// agentAskCmd opens and focuses the agent panel cleanly without polluting the
// input box; the agent inspects the current view via current_view.
func (a *App) agentAskCmd(evt *tcell.EventKey) *tcell.EventKey {
	if a.InCmdMode() {
		return evt
	}
	if a.agentBody == nil {
		return nil
	}
	a.showAgent(true)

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
	a.EnableMouse(true)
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
	if a.Config != nil && a.Config.K9s != nil {
		a.EnableMouse(a.Config.K9s.UI.EnableMouse)
	}
	a.focusViews()
}

// agentRepin shows the hints of the panel again, if it has the keyboard.
func (a *App) agentRepin() {
	if a.agentFocused() {
		a.Menu().Pin(a.agentPanel.Hints())
	}
}

// agentEscape is Esc in the panel: back to the views, or away if they are not in sight.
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

// ensureWatchManager lazily creates the shared watch.Manager for the app.
func (a *App) ensureWatchManager() *watch.Manager {
	if a.agentWatch != nil {
		return a.agentWatch
	}
	var wm *watch.Manager
	wopts := &watch.Options{
		OnFire: func(ev watch.FireEvent) {
			a.agentQ(func() {
				if a.agentWatch != wm || a.agentPanel == nil {
					return
				}
				msg := fmt.Sprintf("watch %s: %s", ev.Label, ev.Reason)
				switch {
				case ev.TimedOut, ev.Action == watch.ActionTriage:
					a.agentFlash(model.FlashWarn, "watch triage: "+msg)
					divider := fmt.Sprintf("── ◉ Watch fired: %s (%s) ──", ev.Label, ev.Reason)
					if a.Config.K9s.UI.NoIcons {
						divider = fmt.Sprintf("-- * Watch fired: %s (%s) --", ev.Label, ev.Reason)
					}
					verb := "fired"
					if ev.TimedOut {
						verb = "timed out"
					}
					prompt := fmt.Sprintf("Watch %q %s (%s). Investigate what happened and explain concisely.", ev.Label, verb, ev.Reason)
					a.agentPanel.queueTriage(divider, prompt)
				default:
					a.agentFlash(model.FlashInfo, msg)
					notice := fmt.Sprintf("◉ Watch fired: %s (%s)", ev.Label, ev.Reason)
					if a.Config.K9s.UI.NoIcons {
						notice = fmt.Sprintf("* Watch fired: %s (%s)", ev.Label, ev.Reason)
					}
					a.agentPanel.addNotice(agent.NoticeInfo, notice)
				}
			})
		},
	}
	if a.fleet != nil {
		wopts.K8sEvents = watch.NewFleetK8sEventSource(a.fleet)
		wopts.K8sConditions = watch.NewFleetK8sConditionChecker(a.fleet)
		wopts.Prom = watch.NewFleetPromEvaluator(a.fleet)
	}
	wm = watch.NewManager(wopts)
	a.agentWatch = wm

	return wm
}

// ensureAgent makes the panel, with a conversation or with the reason there is none.
func (a *App) ensureAgent() bool {
	if a.agentPanel != nil {
		return true
	}

	return a.createAgentSession()
}

// createAgentSession spawns a new concurrent agentSession and makes it active.
func (a *App) createAgentSession() bool {
	if a.agentOpen == nil {
		a.agentFlash(model.FlashErr, errAgentMissing)

		return false
	}
	host := a.newAgentHost()
	var conv agent.Conversation
	var cancel context.CancelFunc
	switch cfg, err := a.agentConfig(); {
	case err != nil:
		host.problem = err.Error()
	case cfg == nil:
		host.status = "Looking for model credentials…"
		a.findAgent("")
	default:
		ctx, cxl := context.WithCancel(context.Background())
		wm := a.ensureWatchManager()
		deps := a.agentDeps()
		deps.Config = cfg
		deps.ExtraTools = append(deps.ExtraTools, agent.Named{Prefix: "watch", Set: tools.WatchToolSpecs(wm)})
		c, err := a.agentOpen(ctx, deps)
		if err != nil {
			cxl()
			host.problem = err.Error()
			if a.agentCfg != nil {
				host.fix = "Pick another model with :agent use."
			}
			break
		}
		conv, cancel = c, cxl
		if a.agentAuto {
			if err := c.SetAutoMode(true); err != nil {
				a.agentAuto = false
			}
		}
	}
	p := newAgentPanel(host, conv)
	a.Styles.AddListener(p)

	a.agentSeq++
	id := fmt.Sprintf("agent-%d", a.agentSeq)
	title := fmt.Sprintf("Session #%d", a.agentSeq)
	status := agentStatusIdle
	if conv == nil {
		status = "unavailable"
	} else if p.Busy() {
		status = "running"
	}
	sess := &agentSession{
		ID:        id,
		Title:     title,
		Status:    status,
		Conv:      conv,
		Panel:     p,
		Cancel:    cancel,
		CreatedAt: time.Now(),
	}
	a.agentSessions = append(a.agentSessions, sess)
	a.activeSessionID = id
	a.agentPanel = p
	a.agentCancel = cancel
	if a.agentBody != nil {
		a.agentBody.panel = p
	}

	return true
}

// newAgentSession spawns a new concurrent session and switches the active panel
// to it while previous sessions keep running in the background.
func (a *App) newAgentSession() {
	if a.agentBody == nil {
		return
	}
	if !a.createAgentSession() {
		return
	}
	a.agentBody.shown = true
	a.focusAgent()
	a.agentFlash(model.FlashInfo, "agent: started "+a.activeSessionID)
}

// listAgentSessions returns a snapshot of all concurrent agent sessions
// formatted for the :agents view.
func (a *App) listAgentSessions() []*render.AgentEntry {
	watchCnt := 0
	if a.agentWatch != nil {
		watchCnt = a.agentWatch.Count()
	}
	out := make([]*render.AgentEntry, 0, len(a.agentSessions))
	for _, s := range a.agentSessions {
		status := agentStatusIdle
		modelName := "-"
		toolsCnt := 0
		activity := agentStatusIdle
		switch {
		case s.Conv == nil:
			status = "unavailable"
			activity = "no conversation"
		case s.Panel != nil && s.Panel.Busy():
			status = "running"
			activity, _ = s.Panel.state()
		}
		if s.Panel != nil {
			if s.Panel.info.Model != "" {
				modelName = s.Panel.info.Model
			}
			toolsCnt = s.Panel.tools
		}
		s.Status = status
		out = append(out, &render.AgentEntry{
			Session:  s.ID,
			Status:   status,
			Model:    modelName,
			Tools:    fmt.Sprintf("%d", toolsCnt),
			Watches:  fmt.Sprintf("%d", watchCnt),
			Activity: activity,
			Active:   s.ID == a.activeSessionID,
		})
	}

	return out
}

// switchAgentSession switches the active panel to the session with the given ID.
func (a *App) switchAgentSession(id string) bool {
	for _, s := range a.agentSessions {
		if s.ID != id {
			continue
		}
		a.activeSessionID = s.ID
		a.agentPanel = s.Panel
		a.agentCancel = s.Cancel
		if a.agentBody != nil {
			a.agentBody.panel = s.Panel
			a.agentBody.shown = true
		}
		a.focusAgent()

		return true
	}

	return false
}

// focusAgentSession implements the :agents view provider interface.
func (a *App) focusAgentSession(id string) error {
	if !a.switchAgentSession(id) {
		return fmt.Errorf("agent session %q not found", id)
	}

	return nil
}

// closeAgentSession closes a single concurrent session by ID.
func (a *App) closeAgentSession(id string) error {
	idx := -1
	for i, s := range a.agentSessions {
		if s.ID == id {
			idx = i
			break
		}
	}
	if idx < 0 {
		return fmt.Errorf("agent session %q not found", id)
	}
	s := a.agentSessions[idx]
	wasActive := a.activeSessionID == id
	if wasActive && a.agentFocused() {
		a.focusViews()
	}
	if s.Panel != nil {
		a.Styles.RemoveListener(s.Panel)
		s.Panel.Close()
	}
	if s.Conv != nil {
		_ = s.Conv.Close()
	}
	if s.Cancel != nil {
		s.Cancel()
	}
	a.agentSessions = append(a.agentSessions[:idx], a.agentSessions[idx+1:]...)

	if wasActive {
		if len(a.agentSessions) > 0 {
			next := a.agentSessions[len(a.agentSessions)-1]
			a.activeSessionID = next.ID
			a.agentPanel = next.Panel
			a.agentCancel = next.Cancel
			if a.agentBody != nil {
				a.agentBody.panel = next.Panel
			}
		} else {
			a.activeSessionID = ""
			a.agentPanel = nil
			a.agentCancel = nil
			if a.agentBody != nil {
				a.agentBody.panel = nil
				a.agentBody.shown = false
			}
			if a.Config != nil && a.Config.K9s != nil {
				a.EnableMouse(a.Config.K9s.UI.EnableMouse)
			}
		}
	}

	return nil
}

// listWatches returns all active background watches formatted for the :watches view.
func (a *App) listWatches() []*render.WatchEntry {
	if a.agentWatch == nil {
		return nil
	}
	raw := a.agentWatch.List()
	out := make([]*render.WatchEntry, 0, len(raw))
	for i := range raw {
		w := &raw[i]
		target := w.Name
		if w.Namespace != "" && target != "" {
			target = w.Namespace + "/" + target
		} else if w.Namespace != "" {
			target = w.Namespace
		}
		if w.Expr != "" {
			target = w.Expr
		}
		if target == "" {
			target = "-"
		}
		cluster := w.Cluster
		if cluster == "" {
			cluster = "default"
		}
		exp := "none"
		if !w.ExpiresAt.IsZero() {
			exp = time.Until(w.ExpiresAt).Truncate(time.Second).String()
		}
		out = append(out, &render.WatchEntry{
			ID:      w.ID,
			Label:   w.Label,
			Kind:    string(w.Kind),
			Cluster: cluster,
			Target:  target,
			Action:  string(w.OnFire),
			Expires: exp,
		})
	}

	return out
}

// cancelWatch cancels an active background watch by ID.
func (a *App) cancelWatch(id string) error {
	if a.agentWatch == nil || !a.agentWatch.Cancel(id) {
		return fmt.Errorf("watch %q not found", id)
	}

	return nil
}

// closeAgent drops all sessions, panels, conversations, and watches.
func (a *App) closeAgent() {
	if a.agentFocused() {
		a.focusViews()
	}
	for _, s := range a.agentSessions {
		if s.Panel != nil {
			a.Styles.RemoveListener(s.Panel)
			s.Panel.Close()
		}
		if s.Conv != nil {
			_ = s.Conv.Close()
		}
		if s.Cancel != nil {
			s.Cancel()
		}
	}
	a.agentSessions = nil
	a.activeSessionID = ""
	if a.agentWatch != nil {
		a.agentWatch.Close()
		a.agentWatch = nil
	}
	a.agentCancel = nil
	a.agentPanel = nil
	if a.agentBody != nil {
		a.agentBody.panel = nil
	}
}

func (a *App) newAgentHost() *agentHost {
	h := &agentHost{
		styles:    a.Styles,
		noIcons:   a.Config.K9s.UI.NoIcons,
		cluster:   a.agentTag,
		flash:     a.agentFlash,
		queue:     a.agentQ,
		leave:     a.agentEscape,
		hints:     a.agentRepin,
		preset:    a.agentCycle,
		tickEvery: agentSpinEvery,
	}
	if c, _ := a.agentConfig(); c != nil {
		h.auditPath = c.AuditLog
	}
	h.autoMode = func() { a.agentSetAuto(!a.agentAuto) }
	h.newSession = a.newAgentSession
	h.slash = a.agentSlashCmd
	h.watchCount = func() int {
		if a.agentWatch == nil {
			return 0
		}
		return a.agentWatch.Count()
	}

	return h
}

// agentConfig is the model of the session: the one picked with :agent use,
// else config.yaml's. Nil and no error means there is none yet.
func (a *App) agentConfig() (*config.Agent, error) {
	if a.agentCfg != nil {
		c := *a.agentCfg
		return &c, nil
	}
	if err := a.Config.K9s.AgentError(); err != nil {
		return nil, err
	}

	return a.Config.K9s.AgentConfig(), nil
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
	cfg, _ := a.agentConfig()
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
		RootNS:    a.istioRootNS(),
		View:      viewSource{a},
		Navigator: a,
		Approver:  panelApprover{a},
		AuditPath: audit,
		Source:    "panel",
		Version:   a.version,
	}
}

// ------------------------------------------------------------------- :agent

// agentCmd runs `:agent [new | use [provider] | model id | auto [on|off] | trust ctx | untrust ctx|all]`.
func (a *App) agentCmd(p *cmd.Interpreter) {
	if a.agentBody == nil {
		a.agentFlash(model.FlashErr, errAgentMissing)

		return
	}
	args := strings.Fields(p.Args())
	switch {
	case len(args) == 0:
		a.showAgent(true)
	case args[0] == "new" && len(args) == 1:
		a.closeAgent()
		a.showAgent(true)
	case args[0] == "use" && len(args) <= 2:
		want := "?"
		if len(args) == 2 {
			want = args[1]
		}
		a.showAgent(true)
		a.findAgent(want)
	case args[0] == "model" && len(args) == 2:
		a.agentModel(args[1])
	case args[0] == clipboardModeAuto && len(args) == 1:
		a.agentSetAuto(!a.agentAuto)
	case args[0] == clipboardModeAuto && len(args) == 2 && (args[1] == wordOn || args[1] == wordOff):
		a.agentSetAuto(args[1] == wordOn)
	case args[0] == "trust" && len(args) == 2:
		a.agentTrust(args[1], true)
	case args[0] == "untrust" && len(args) == 2:
		a.agentTrust(args[1], false)
	case args[0] == cmdPerms && len(args) == 1:
		a.agentPermsCmd()
	default:
		a.agentFlash(model.FlashErr, agentUsage)
	}
}

const (
	cmdPerms        = "perms"
	agentSlashUsage = "slash commands: /new, /model <id>, /use [provider], /auto [on|off], /trust <ctx>, /untrust <ctx|all>, /perms, /prom <query>, /watches"
)

// agentSlashCmd handles slash commands typed directly into the agent panel input.
func (a *App) agentSlashCmd(line string) bool {
	fields := strings.Fields(line)
	if len(fields) == 0 || !strings.HasPrefix(fields[0], "/") {
		return false
	}
	cmdName := strings.ToLower(strings.TrimPrefix(fields[0], "/"))
	rest := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line), fields[0]))

	switch cmdName {
	case "new":
		a.newAgentSession()
	case "model":
		if rest == "" {
			a.agentFlash(model.FlashErr, "usage: /model <id>")
			return true
		}
		a.agentModel(rest)
	case "use":
		want := "?"
		if rest != "" {
			want = rest
		}
		a.showAgent(true)
		a.findAgent(want)
	case clipboardModeAuto:
		switch strings.ToLower(rest) {
		case "":
			a.agentSetAuto(!a.agentAuto)
		case wordOn:
			a.agentSetAuto(true)
		case wordOff:
			a.agentSetAuto(false)
		default:
			a.agentFlash(model.FlashErr, "usage: /auto [on|off]")
		}
	case "trust":
		if rest == "" {
			a.agentFlash(model.FlashErr, "usage: /trust <context>")
			return true
		}
		a.agentTrust(rest, true)
	case "untrust":
		if rest == "" {
			a.agentFlash(model.FlashErr, "usage: /untrust <context|all>")
			return true
		}
		a.agentTrust(rest, false)
	case cmdPerms:
		a.agentPermsCmd()
	case "prom":
		if rest == "" {
			a.agentFlash(model.FlashErr, "usage: /prom <promql-query>")
			return true
		}
		if a.agentPanel == nil || a.agentPanel.Conversation() == nil {
			a.agentFlash(model.FlashErr, "agent: no active conversation")
			return true
		}
		a.agentPanel.submit("Run this PromQL query and summarize the results: " + rest)
	case "watches":
		a.agentWatchesCmd()
	case "help":
		a.agentFlash(model.FlashInfo, agentSlashUsage)
	default:
		a.agentFlash(model.FlashErr, "unknown slash command: /"+cmdName+" — "+agentSlashUsage)
	}

	return true
}

// agentWatchesCmd deterministically lists active watches into the panel
// transcript without consuming any LLM tokens.
func (a *App) agentWatchesCmd() {
	watches := a.listWatches()
	if len(watches) == 0 {
		if a.agentPanel != nil {
			a.agentPanel.addNotice(agent.NoticeInfo, "No active watches.")
		} else {
			a.agentFlash(model.FlashInfo, "No active watches.")
		}

		return
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Active watches (%d):", len(watches))
	for _, w := range watches {
		fmt.Fprintf(&b, "\n  %s | %s (%s) | %s | %s | on_fire=%s | exp=%s",
			w.ID, w.Label, w.Kind, w.Cluster, w.Target, w.Action, w.Expires)
	}
	if a.agentPanel != nil {
		a.agentPanel.addNotice(agent.NoticeInfo, b.String())
	} else {
		a.agentFlash(model.FlashInfo, b.String())
	}
}

// agentPermsCmd summarizes the agent's current write/auto-approval permissions
// and runs a fleet RBAC/telemetry preflight deterministically (0 LLM tokens),
// printing the result into the panel transcript.
func (a *App) agentPermsCmd() {
	var autoSummary string
	switch {
	case a.agentPanel == nil || a.agentPanel.Conversation() == nil:
		if a.agentAuto {
			autoSummary = "auto mode on (no active conversation)"
		} else {
			autoSummary = "default (writes ask first; no active conversation)"
		}
	default:
		info := a.agentPanel.Conversation().Info()
		if !info.WritesEnabled {
			autoSummary = "read-only (writes disabled)"
		} else {
			var parts []string
			if info.AutoMode {
				parts = append(parts, "auto mode ON")
			} else {
				parts = append(parts, "auto mode OFF")
			}
			if len(info.AutoApproved) > 0 {
				parts = append(parts, "trusted: "+strings.Join(info.AutoApproved, ", "))
			} else {
				parts = append(parts, "trusted: none")
			}
			autoSummary = strings.Join(parts, " · ")
		}
	}

	fl := a.Fleet()
	if fl == nil {
		msg := "Permissions: " + autoSummary
		if a.agentPanel != nil {
			a.agentPanel.addNotice(agent.NoticeInfo, msg)
		} else {
			a.agentFlash(model.FlashInfo, msg)
		}

		return
	}

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		report := fleet.CheckPermissions(ctx, fl, &fleet.PermOptions{Timeout: 5 * time.Second})
		msg := "Permissions: " + autoSummary + "\n" + report.Summary()
		a.agentOnUI(func() {
			if a.agentPanel != nil {
				a.agentPanel.addNotice(agent.NoticeInfo, msg)
			} else {
				a.agentFlash(model.FlashInfo, strings.ReplaceAll(msg, "\n", "; "))
			}
		})
	}()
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

func (f appFleet) Current() *fleet.Session { return f.a.currentSession() }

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
	snap := a.contextSnapshot()
	return snap.ViewSnapshot()
}

// Navigate implements agent.Navigator, driving the main k9s viewport to the
// requested view, namespace, filter, cluster, or resource on the UI goroutine.
func (a *App) Navigate(ctx context.Context, target *agent.NavTarget) error {
	if target == nil {
		return fmt.Errorf("navigate_view: target is required")
	}
	viewName := strings.TrimSpace(target.View)
	if viewName == "" {
		return fmt.Errorf("navigate_view: view is required")
	}
	var b strings.Builder
	b.WriteString(viewName)
	if ns := strings.TrimSpace(target.Namespace); ns != "" {
		b.WriteByte(' ')
		b.WriteString(ns)
	}
	if flt := strings.TrimSpace(target.Filter); flt != "" {
		b.WriteString(" /")
		b.WriteString(strings.TrimPrefix(flt, "/"))
	}
	if cl := strings.TrimSpace(target.Cluster); cl != "" {
		b.WriteString(" @")
		b.WriteString(strings.TrimPrefix(cl, "@"))
	}
	cmdStr := b.String()
	resource := strings.TrimSpace(target.Resource)

	done := make(chan struct{}, 1)
	a.agentOnUI(func() {
		a.gotoResource(cmdStr, resource, false, true)
		done <- struct{}{}
	})
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// rowRefOf names the row of a table path. A row of the current context's
// cluster has no cluster in its path. A row that stands for several clusters is
// the current context's no more than any other's: it lists the clusters that have the object.
func (a *App) rowRefOf(tbl *Table, path string) agent.RowRef {
	if client.IsGroupFQN(path) {
		ns, name := client.Namespaced(path)
		clusters := groupClusters(tbl, path)
		if clusters == nil {
			clusters = []string{}
		}

		return agent.RowRef{Namespace: ns, Name: name, Clusters: clusters}
	}
	cluster, rest := client.SplitClusterFQN(path)
	if cluster == "" {
		cluster = a.currentName()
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
	if ap.Detail == "" && a.agentFocused() && a.agentPanel != nil {
		a.agentPanel.setPendingApproval(ap, label, answer)
		return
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

// dropApproval removes the dialog or inline banner of an approval that is not wanted any more.
func (a *App) dropApproval() {
	if a.agentPanel != nil {
		a.agentPanel.clearPendingApproval()
	}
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

// ------------------------------------------------------------ zero config

// findAgent looks for credentials, off the UI goroutine, then picks one: the
// candidate want names, the only one there is, or one the user chooses. An
// empty want takes the only one without asking; "?" always asks.
func (a *App) findAgent(want string) {
	if want != "" || !a.agentFinding {
		a.agentWant = want
	}
	if a.agentFinding {
		return
	}
	a.agentFinding = true
	a.agentNotice("", "", "Looking for model credentials…")
	find := a.agentFind
	if find == nil {
		find = func(ctx context.Context) []discover.Candidate { return discover.Find(ctx, discover.System()) }
	}
	go func() {
		cc := find(context.Background())
		a.agentOnUI(func() {
			a.agentFinding = false
			a.agentFound(cc, a.agentWant)
		})
	}()
}

// agentFound acts on what findAgent found. It runs on the UI goroutine.
func (a *App) agentFound(cc []discover.Candidate, want string) {
	if len(cc) == 0 {
		a.agentNotice(agentNoCredentials, agentHowToSetUp, "")

		return
	}
	if want != "" && want != "?" {
		for i := range cc {
			if cc[i].ID == want {
				a.agentUse(&cc[i])

				return
			}
		}
		ids := make([]string, 0, len(cc))
		for i := range cc {
			ids = append(ids, cc[i].ID)
		}
		msg := fmt.Sprintf("No credentials for %s. Found: %s.", want, strings.Join(ids, ", "))
		a.agentFlash(model.FlashErr, "agent: "+msg)
		a.agentNotice(msg, "Pick one with :agent use.", "")

		return
	}
	if len(cc) == 1 && want == "" {
		a.agentUse(&cc[0])

		return
	}
	titles := make([]string, 0, len(cc))
	for i := range cc {
		titles = append(titles, cc[i].Title())
	}
	a.agentNotice("", "", "Pick a model.")
	before := a.GetFocus()
	d := a.Styles.Dialog()
	dialog.ShowSelection(&d, a.Main, "Agent model", titles, func(i int) {
		a.restoreFocus(before)
		if i < 0 || i >= len(cc) {
			a.agentNotice("No model picked.", "Pick one with :agent use.", "")

			return
		}
		a.agentUse(&cc[i])
	})
	if dlg := a.Main.GetPrimitive(dialogPage); dlg != nil {
		a.SetFocus(dlg)
	}
}

// agentUse makes a candidate the model of the session: it picks the model if
// need be, off the UI goroutine, then starts a new conversation with it.
func (a *App) agentUse(c *discover.Candidate) {
	a.agentNotice("", "", "Starting "+c.Label+"…")
	resolve := a.agentResolve
	if resolve == nil {
		resolve = func(ctx context.Context, c *discover.Candidate) error {
			return discover.Resolve(ctx, discover.System(), c)
		}
	}
	cand := *c
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), agentResolveTimeout)
		defer cancel()
		err := resolve(ctx, &cand)
		a.agentOnUI(func() {
			if err != nil {
				a.agentNotice(err.Error(), "Set the model with :agent model <id>, or pick another with :agent use.", "")
				cfg := cand.Config
				a.agentFailed = &cfg
				return
			}
			a.agentStart(&cand.Config, cand.Label)
		})
	}()
}

// agentModel switches the model of the session, for a new conversation.
func (a *App) agentModel(id string) {
	cfg, err := a.agentConfig()
	if cfg == nil && a.agentFailed != nil {
		c := *a.agentFailed
		cfg, err = &c, nil
	}
	if err != nil || cfg == nil {
		a.agentFlash(model.FlashErr, "agent: no provider yet: pick one with :agent use")

		return
	}
	cfg.Model = id
	a.agentStart(cfg, id)
}

// agentStart validates a configuration and starts a new conversation with it.
func (a *App) agentStart(cfg *config.Agent, label string) {
	c := *cfg
	if err := c.Validate(); err != nil {
		a.agentNotice(err.Error(), "Pick another model with :agent use.", "")

		return
	}
	a.agentCfg, a.agentFailed = &c, nil
	a.closeAgent()
	a.showAgent(true)
	a.agentFlash(model.FlashInfo, "agent: "+label+" · "+c.Model)
}

// agentNotice changes what a panel without a conversation says.
func (a *App) agentNotice(problem, fix, status string) {
	if p := a.agentPanel; p != nil && p.Conversation() == nil {
		p.notice(problem, fix, status)
	}
}

// agentSetAuto turns auto mode on or off, now and for the conversations to come.
func (a *App) agentSetAuto(on bool) {
	if !a.ensureAgent() {
		return
	}
	if conv := a.agentPanel.Conversation(); conv != nil {
		if err := conv.SetAutoMode(on); err != nil {
			a.agentAuto = false
			a.agentFlash(model.FlashErr, "agent: auto mode: "+err.Error())

			return
		}
	}
	a.agentAuto = on
	if on {
		a.agentFlash(model.FlashWarn, "agent: auto mode: changes run without asking. Deletes, exec, RBAC, Secrets and cluster-wide objects still ask")

		return
	}
	a.agentFlash(model.FlashInfo, "agent: auto mode off: every change asks first")
}
