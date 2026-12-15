// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
	"github.com/mattn/go-runewidth"
)

const (
	// agentFlushEvery is the longest the panel waits to show what the model
	// said, so that a fast stream costs one redraw per tick, not one per token.
	agentFlushEvery = 50 * time.Millisecond
	agentSpinEvery  = 100 * time.Millisecond
)

// agentStopKey stops the turn that runs. It is not Ctrl-G, which the views use
// to toggle the breadcrumbs.
const agentStopKey = tcell.KeyCtrlN

// agentStopHint tells how to stop a turn, for the hints, the status line and
// the flashes.
func agentStopHint() string { return tcell.KeyNames[agentStopKey] + " to stop" }

// agentHost is what the panel needs from the application around it.
type agentHost struct {
	styles     *config.Styles
	noIcons    bool
	cluster    clusterTag
	flash      func(level model.FlashLevel, msg string)
	queue      func(f func()) // runs f on the UI goroutine, then redraws
	leave      func()         // Esc: give the keyboard back to the views
	hints      func()         // the hints of the panel changed
	preset     func()         // Ctrl-O
	auditPath  string
	problem    string            // why there is no conversation
	fix        string            // what to do about the problem
	status     string            // what is being done to get a conversation
	autoMode   func()            // Shift-Tab: auto mode on or off
	slash      func(string) bool // /cmd in the input box; returns true if handled
	watchCount func() int        // active background watches
	tickEvery  time.Duration
}

type inlineApproval struct {
	ap           *agent.Approval
	clusterLabel string
	answer       chan<- agent.Decision
}

// agentPanel is the chat with the model: the transcript, a status line and the
// input, in a frame. Everything but the callbacks runs on the UI goroutine.
type agentPanel struct {
	*tview.Box

	host *agentHost
	conv agent.Conversation
	th   *agentTheme
	tr   *agentTranscript
	in   *agentInput
	unsu func()

	mx        sync.Mutex
	pending   []agent.Event
	scheduled bool
	lastFlush time.Time
	closed    bool

	busy            bool
	stopping        bool
	expand          bool
	usage           agent.Usage
	tools           int
	info            agent.Info
	spin            int
	tickStop        chan struct{}
	seed            *ContextSnapshot
	pendingApproval *inlineApproval
	queuedPrompts   []string
}

func newAgentPanel(h *agentHost, conv agent.Conversation) *agentPanel {
	p := &agentPanel{Box: tview.NewBox(), host: h, conv: conv}
	p.th = newAgentTheme(h.styles)
	p.tr = newAgentTranscript(p.th, h.noIcons, h.cluster)
	p.in = newAgentInput(p.th, h.noIcons)
	p.in.submit = p.submit
	p.tr.intro = p.introRows
	p.SetBorder(true).SetBorderPadding(0, 0, 1, 1)
	p.applyStyles(h.styles)

	if conv == nil {
		p.in.disabled, p.in.hint = true, "not available"
		p.tr.rebuild()

		return p
	}
	p.info = conv.Info()
	for _, e := range conv.Transcript() {
		p.tr.Add(&e)
		if e.Kind == agent.EntryTool {
			p.tools++
		}
	}
	p.tr.rebuild()
	p.busy = conv.Busy()
	p.setBusy(p.busy)
	p.unsu = conv.Subscribe(p.enqueue)

	return p
}

func (p *agentPanel) applyStyles(s *config.Styles) {
	p.host.styles = s
	p.th = newAgentTheme(s)
	p.tr.th, p.in.theme = p.th, p.th
	bg := s.BgColor()
	p.SetBackgroundColor(bg)
	fr := s.Frame()
	p.SetBorderColor(fr.Border.FgColor.Color())
	p.SetBorderFocusColor(fr.Border.FocusColor.Color())
	p.SetTitleColor(fr.Title.FgColor.Color())
	p.tr.rerender()
}

// StylesChanged follows the skin.
func (p *agentPanel) StylesChanged(s *config.Styles) {
	p.applyStyles(s)
}

// Close stops listening to the conversation.
func (p *agentPanel) Close() {
	p.mx.Lock()
	p.closed = true
	p.mx.Unlock()
	if p.unsu != nil {
		p.unsu()
	}
	p.stopTicker()
}

// ------------------------------------------------------------------ events

// enqueue is called by the conversation, on its goroutine. It only stores the
// event, and asks for a flush if none is due.
func (p *agentPanel) enqueue(ev agent.Event) { //nolint:gocritic // the signature of a Subscribe handler
	p.mx.Lock()
	if p.closed {
		p.mx.Unlock()

		return
	}
	p.pending = append(p.pending, ev)
	if p.scheduled {
		p.mx.Unlock()

		return
	}
	p.scheduled = true
	wait := max(time.Until(p.lastFlush.Add(agentFlushEvery)), 0)
	p.mx.Unlock()

	time.AfterFunc(wait, func() { p.host.queue(p.drain) })
}

// drain applies the events that came in. It must run on the UI goroutine.
func (p *agentPanel) drain() {
	p.mx.Lock()
	evs := p.pending
	p.pending, p.scheduled, p.lastFlush = nil, false, time.Now()
	closed := p.closed
	p.mx.Unlock()
	if closed {
		return
	}
	for i := 0; i < len(evs); i++ {
		ev := evs[i]
		if ev.Kind == agent.EventTextAppended {
			for i+1 < len(evs) && evs[i+1].Kind == agent.EventTextAppended && evs[i+1].EntryID == ev.EntryID {
				ev.Text += evs[i+1].Text
				i++
			}
		}
		p.apply(&ev)
	}
}

func (p *agentPanel) apply(ev *agent.Event) {
	switch ev.Kind {
	case agent.EventTurnStarted:
		p.setBusy(true)
	case agent.EventEntryAdded:
		p.tr.Add(&ev.Entry)
		if ev.Entry.Kind == agent.EntryTool {
			p.tools++
		}
	case agent.EventTextAppended:
		p.tr.Append(ev.EntryID, ev.Text)
	case agent.EventEntryUpdated:
		p.tr.Update(&ev.Entry)
	case agent.EventTurnEnded:
		p.usage.InputTokens += ev.Usage.InputTokens
		p.usage.OutputTokens += ev.Usage.OutputTokens
		p.setBusy(false)
		if ev.Stop == agent.StopCanceled {
			p.host.flash(model.FlashInfo, "agent: stopped")
		} else if len(p.queuedPrompts) > 0 {
			next := p.queuedPrompts[0]
			p.queuedPrompts = p.queuedPrompts[1:]
			p.submitSystem(next)
		}
	case agent.EventReset:
		p.tr.Reset()
		p.usage, p.tools = agent.Usage{}, 0
		p.seed = nil
		p.queuedPrompts = nil
		p.setBusy(false)
	case agent.EventInfoChanged:
		p.info = p.conv.Info()
	}
}

func (p *agentPanel) setBusy(b bool) {
	p.busy = b
	p.in.disabled = b || p.conv == nil
	if p.conv == nil {
		return
	}
	p.in.hint = agentStopHint()
	if p.host.hints != nil {
		p.host.hints()
	}
	if b {
		p.startTicker()

		return
	}
	p.stopping = false
	p.stopTicker()
}

func (p *agentPanel) startTicker() {
	if p.tickStop != nil || p.host.tickEvery <= 0 {
		return
	}
	stop := make(chan struct{})
	p.tickStop = stop
	every := p.host.tickEvery
	go func() {
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				p.host.queue(func() {
					select {
					case <-stop:
					default:
						p.spin++
						p.tr.Spin(p.spin)
					}
				})
			}
		}
	}()
}

func (p *agentPanel) stopTicker() {
	if p.tickStop != nil {
		close(p.tickStop)
		p.tickStop = nil
	}
}

// ------------------------------------------------------------------- state

// Busy tells whether a turn is running, as far as the panel knows.
func (p *agentPanel) Busy() bool { return p.busy }

// notice changes what a panel without a conversation says.
func (p *agentPanel) notice(problem, fix, status string) {
	p.host.problem, p.host.fix, p.host.status = problem, fix, status
	p.tr.rebuild()
}

// Conversation returns the conversation the panel shows.
func (p *agentPanel) Conversation() agent.Conversation { return p.conv }

// seedContext pre-fills the input box with a concise prompt for the active view
// and retains the snapshot so its details are attached when submitted.
func (p *agentPanel) seedContext(snap *ContextSnapshot) {
	if snap == nil {
		return
	}
	s := *snap
	p.seed = &s
	if prefix := s.SeedPrompt(); prefix != "" && p.in.Text() == "" {
		p.in.SetText(prefix)
	}
}

// setPendingApproval shows an inline approval prompt in the panel instead of a
// focus-stealing modal dialog.
func (p *agentPanel) setPendingApproval(ap *agent.Approval, clusterLabel string, answer chan<- agent.Decision) {
	p.pendingApproval = &inlineApproval{
		ap:           ap,
		clusterLabel: clusterLabel,
		answer:       answer,
	}
	if p.host.hints != nil {
		p.host.hints()
	}
}

// clearPendingApproval removes any inline approval prompt.
func (p *agentPanel) clearPendingApproval() {
	if p.pendingApproval == nil {
		return
	}
	p.pendingApproval = nil
	if p.host.hints != nil {
		p.host.hints()
	}
}

func (p *agentPanel) resolvePendingApproval(d agent.Decision) {
	pa := p.pendingApproval
	if pa == nil {
		return
	}
	p.pendingApproval = nil
	if p.host.hints != nil {
		p.host.hints()
	}
	select {
	case pa.answer <- d:
	default:
	}
}

func (p *agentPanel) submit(text string) {
	trimmed := strings.TrimSpace(text)
	if strings.HasPrefix(trimmed, "/") && p.host.slash != nil {
		p.in.Remember(text)
		p.in.Clear()
		p.seed = nil
		p.host.slash(trimmed)

		return
	}
	if p.conv == nil {
		return
	}
	if p.busy {
		p.host.flash(model.FlashWarn, "turn in progress — "+agentStopHint())

		return
	}
	payload := text
	if p.seed != nil {
		if ctxText := p.seed.PromptContext(); ctxText != "" {
			payload = text + "\n\n[Active view context]\n" + ctxText
		}
		p.seed = nil
	}
	switch err := p.conv.Submit(payload); {
	case err == nil:
		p.in.Remember(text)
		p.in.Clear()
		p.tr.ScrollEnd()
		p.setBusy(true)
	case errors.Is(err, agent.ErrBusy):
		p.host.flash(model.FlashWarn, "turn in progress — "+agentStopHint())
	default:
		p.host.flash(model.FlashErr, err.Error())
	}
}

// addNotice appends a one-line notice to the transcript without touching the
// user's input draft or triggering a model turn.
func (p *agentPanel) addNotice(level agent.NoticeLevel, text string) {
	p.tr.Add(&agent.Entry{
		Kind:  agent.EntryNotice,
		Level: level,
		Text:  text,
	})
	p.tr.ScrollEnd()
}

// queueTriage injects a divider into the transcript and queues a 1-turn triage
// prompt without clobbering any unsent user input draft or context seed.
func (p *agentPanel) queueTriage(divider, prompt string) {
	p.addNotice(agent.NoticeWarn, divider)
	if p.conv == nil {
		return
	}
	if p.busy {
		p.queuedPrompts = append(p.queuedPrompts, prompt)
		return
	}
	p.submitSystem(prompt)
}

// submitSystem submits a background prompt (such as a watch triage wakeup)
// without clearing the user's unsent input draft or seeded context.
func (p *agentPanel) submitSystem(prompt string) {
	if p.conv == nil {
		return
	}
	switch err := p.conv.Submit(prompt); {
	case err == nil:
		p.tr.ScrollEnd()
		p.setBusy(true)
	case errors.Is(err, agent.ErrBusy):
		p.queuedPrompts = append(p.queuedPrompts, prompt)
	default:
		p.host.flash(model.FlashErr, err.Error())
	}
}

// stop ends the running turn. The panel and the keyboard stay where they are.
func (p *agentPanel) stop() {
	if p.conv == nil || !p.busy {
		return
	}
	p.stopping = true
	p.conv.Cancel()
}

// leave gives the keyboard back to the views. A running turn goes on.
func (p *agentPanel) leave() {
	if p.host.leave != nil {
		p.host.leave()
	}
}

// Hints returns the keys the menu shows while the panel has the focus.
func (p *agentPanel) Hints() model.MenuHints {
	if pa := p.pendingApproval; pa != nil {
		hh := model.MenuHints{
			{Mnemonic: "y", Description: "Approve", Visible: true},
		}
		if pa.ap.CanTrust {
			hh = append(hh, model.MenuHint{Mnemonic: "a", Description: "Trust Cluster", Visible: true})
		}
		hh = append(hh, model.MenuHint{Mnemonic: "n", Description: "Deny", Visible: true})

		return hh
	}
	hh := model.MenuHints{
		{Mnemonic: "Enter", Description: "Send", Visible: true},
		{Mnemonic: "Esc", Description: "Back", Visible: true},
	}
	if p.busy && p.conv != nil {
		hh = append(hh, model.MenuHint{Mnemonic: tcell.KeyNames[agentStopKey], Description: "Stop", Visible: true})
	}

	return append(hh, model.MenuHints{
		{Mnemonic: "Ctrl-T", Description: "Tool Details", Visible: true},
		{Mnemonic: "Ctrl-O", Description: "Resize", Visible: true},
		{Mnemonic: "Ctrl-L", Description: "New Chat", Visible: true},
		{Mnemonic: "Shift-Tab", Description: "Auto Mode", Visible: true},
		{Mnemonic: "Ctrl-X", Description: "Hide", Visible: true},
	}...)
}

// ------------------------------------------------------------------- input

// Focus gives the focus to the panel, and the cursor to its input.
func (p *agentPanel) Focus(delegate func(p tview.Primitive)) {
	p.Box.Focus(delegate)
	p.in.Box.Focus(delegate)
}

// Blur takes the focus away.
func (p *agentPanel) Blur() {
	p.Box.Blur()
	p.in.Blur()
}

// InputHandler handles the keys of the panel.
func (p *agentPanel) InputHandler() func(*tcell.EventKey, func(tview.Primitive)) {
	return p.WrapInputHandler(func(evt *tcell.EventKey, setFocus func(tview.Primitive)) {
		if pa := p.pendingApproval; pa != nil {
			switch evt.Key() {
			case tcell.KeyEscape:
				p.resolvePendingApproval(agent.Deny)
				return
			case tcell.KeyRune:
				switch evt.Rune() {
				case 'y', 'Y':
					p.resolvePendingApproval(agent.ApproveOnce)
					return
				case 'a', 'A':
					if pa.ap.CanTrust {
						p.resolvePendingApproval(agent.ApproveContext)
						return
					}
				case 'n', 'N':
					p.resolvePendingApproval(agent.Deny)
					return
				}
			}
		}
		switch evt.Key() {
		case tcell.KeyEscape:
			p.leave()
		case agentStopKey:
			p.stop()
		case tcell.KeyEnter:
			if p.busy && p.conv != nil {
				p.host.flash(model.FlashWarn, "turn in progress — "+agentStopHint())

				return
			}
			p.in.InputHandler()(evt, setFocus)
		case tcell.KeyPgUp:
			p.tr.ScrollBy(-p.tr.Page())
		case tcell.KeyPgDn:
			p.tr.ScrollBy(p.tr.Page())
		case tcell.KeyCtrlE:
			p.tr.ScrollEnd()
		case tcell.KeyCtrlT:
			p.expand = !p.expand
			p.tr.SetExpand(p.expand)
		case tcell.KeyCtrlO:
			if p.host.preset != nil {
				p.host.preset()
			}
		case tcell.KeyCtrlL:
			if p.conv != nil {
				p.conv.Reset()
			}
		case tcell.KeyBacktab:
			if p.host.autoMode != nil {
				p.host.autoMode()
			}
		default:
			p.in.InputHandler()(evt, setFocus)
		}
	})
}

// MouseHandler scrolls the transcript with the wheel, and focuses the panel on a click.
func (p *agentPanel) MouseHandler() func(tview.MouseAction, *tcell.EventMouse, func(tview.Primitive)) (bool, tview.Primitive) {
	return p.WrapMouseHandler(func(action tview.MouseAction, evt *tcell.EventMouse, setFocus func(tview.Primitive)) (bool, tview.Primitive) {
		if !p.InRect(evt.Position()) {
			return false, nil
		}
		switch action {
		case tview.MouseLeftClick:
			setFocus(p)

			return true, nil
		case tview.MouseScrollUp, tview.MouseScrollDown:
			return p.tr.MouseHandler()(action, evt, setFocus)
		}

		return false, nil
	})
}

// ------------------------------------------------------------------- draw

// Draw draws the frame, the transcript, the status line and the input.
func (p *agentPanel) Draw(screen tcell.Screen) {
	p.SetTitle(p.title())
	p.in.placeholder = p.placeholder()
	p.DrawForSubclass(screen, p)
	x, y, w, h := p.GetInnerRect()
	if w <= 0 || h <= 0 {
		return
	}
	inH := min(p.in.Rows(w), max(h-2, 1))
	apH := 0
	if p.pendingApproval != nil && h-inH-1 >= 2 {
		apH = 2
	}
	trH := max(h-inH-1-apH, 0)
	if trH > 0 {
		p.tr.SetRect(x, y, w, trH)
		p.tr.Draw(screen)
	}
	if apH > 0 {
		p.drawApprovalBanner(screen, x, y+trH, w)
	}
	if h > inH {
		p.drawStatus(screen, x, y+trH+apH, w)
	}
	p.in.SetRect(x, y+h-inH, w, inH)
	p.in.Draw(screen)
}

func (p *agentPanel) drawApprovalBanner(screen tcell.Screen, x, y, w int) {
	pa := p.pendingApproval
	if pa == nil || pa.ap == nil {
		return
	}
	th := p.th
	header := fmt.Sprintf("Approve %s %s", oneLine(ui.PlainText(pa.ap.Action.Verb)), oneLine(ui.PlainText(pa.ap.Action.Object)))
	if pa.clusterLabel != "" {
		header += " [" + oneLine(ui.PlainText(pa.clusterLabel)) + "]"
	}
	if pa.ap.Summary != "" {
		header += " — " + oneLine(ui.PlainText(pa.ap.Summary))
	}
	choices := "[y] Approve  [n] Deny"
	if pa.ap.CanTrust {
		choices = "[y] Approve  [a] Trust cluster  [n] Deny"
	}
	printAt(screen, x+1, y, w-2, header, th.waiting)
	printAt(screen, x+1, y+1, w-2, choices, th.bold)
}

func (p *agentPanel) placeholder() string {
	if p.conv == nil {
		return ""
	}

	return "Ask about your clusters…"
}

func (p *agentPanel) title() string {
	t := p.host.styles.Frame().Title
	hi := t.HighlightColor.String()
	fg := t.FgColor.String()
	var b strings.Builder
	fmt.Fprintf(&b, " [%s::b]Agent[-::-]", fg)
	if p.conv == nil {
		b.WriteString(" ")

		return b.String()
	}
	if m := p.info.Model; m != "" {
		fmt.Fprintf(&b, " [::d]·[-::-] %s", tview.Escape(ui.PlainText(m)))
	}
	if p.info.AutoMode {
		fmt.Fprintf(&b, " [::d]·[-::-] [%s::b]auto mode[-::-]", p.host.styles.Frame().Status.ModifyColor.String())
	} else if len(p.info.AutoApproved) > 0 {
		fmt.Fprintf(&b, " [::d]·[-::-] [%s::]auto: %s[-::-]", p.host.styles.Frame().Status.ModifyColor.String(), tview.Escape(strings.Join(p.info.AutoApproved, ",")))
	}
	if !p.info.WritesEnabled {
		b.WriteString(" [::d]· read-only[-::-]")
	}
	if p.host.watchCount != nil {
		if n := p.host.watchCount(); n > 0 {
			unit := "watches"
			if n == 1 {
				unit = "watch"
			}
			icon := "◉"
			if p.host.noIcons {
				icon = "*"
			}
			fmt.Fprintf(&b, " [::d]·[-::-] [%s::]%s %d %s[-::-]", hi, icon, n, unit)
		}
	}
	if p.busy {
		fmt.Fprintf(&b, " [%s::]%s[-::-]", hi, p.frame())
	}
	b.WriteString(" ")

	return b.String()
}

func (p *agentPanel) frame() string {
	ff := spinnerFrames
	if p.host.noIcons {
		ff = spinnerFramesASCII
	}

	return ff[p.spin%len(ff)]
}

// state describes what a busy conversation is doing.
func (p *agentPanel) state() (text string, st tcell.Style) {
	if p.stopping {
		return "stopping…", p.th.dim
	}
	for i := len(p.tr.blocks) - 1; i >= 0; i-- {
		t := p.tr.blocks[i].e.Tool
		if t == nil {
			continue
		}
		switch t.Status {
		case agent.ToolAwaitingApproval:
			return "awaiting approval: " + toolLabel(t, p.host), p.th.waiting
		case agent.ToolRunning:
			return "running " + toolLabel(t, p.host), p.th.running
		case agent.ToolPending:
			return "preparing " + oneLine(ui.PlainText(t.Tool)), p.th.running
		case agent.ToolDone, agent.ToolFailed, agent.ToolDenied, agent.ToolRefused, agent.ToolCanceled:
		}

		break
	}

	return "thinking…", p.th.running
}

func toolLabel(t *agent.ToolActivity, h *agentHost) string {
	s := oneLine(ui.PlainText(t.Action.Verb))
	if s == "" {
		s = humanToolName(oneLine(ui.PlainText(t.Tool)))
	}
	if t.Action.Cluster != "" {
		label := t.Action.Cluster
		if h.cluster != nil {
			label, _ = h.cluster(t.Action.Cluster)
		}
		s += " " + h.mark() + oneLine(ui.PlainText(label))
	}

	return s
}

func (h *agentHost) mark() string {
	if h.noIcons {
		return "@"
	}

	return "⎈"
}

func (p *agentPanel) drawStatus(screen tcell.Screen, x, y, w int) {
	th := p.th
	rule := "─"
	if p.host.noIcons {
		rule = "-"
	}
	for i := range w {
		screen.SetContent(x+i, y, firstRune(rule), nil, th.dim)
	}

	var left string
	lst := th.dim
	switch {
	case p.conv == nil:
	case p.busy:
		left, lst = p.state()
		// The key comes first: a long activity is cut short by the panel's
		// width, and the way to stop must not be what is cut.
		if !p.stopping {
			left = agentStopHint() + "  ·  " + left
		}
		left = p.frame() + " " + left
	case p.HasFocus():
		left = "Enter send  ·  Ctrl-J new line"
	default:
		left = "Ctrl-X to focus"
	}
	right := p.usageText(w - 8)
	if p.busy {
		right = p.usageText(w - 8 - runewidth.StringWidth(left))
	}
	room := w - 6 - runewidth.StringWidth(right)
	if !p.busy && runewidth.StringWidth(left) > room {
		left = "Enter send"
		if runewidth.StringWidth(left) > room {
			left = ""
		}
	}
	if left != "" {
		printAt(screen, x+1, y, w-2, " "+left+" ", lst)
	}
	if right != "" {
		rw := runewidth.StringWidth(right) + 2
		printAt(screen, x+w-rw-2, y, rw, " "+right+" ", th.dim)
	}
}

func (p *agentPanel) usageText(room int) string {
	if p.usage.InputTokens+p.usage.OutputTokens == 0 && p.tools == 0 {
		return ""
	}
	total := p.usage.InputTokens + p.usage.OutputTokens
	if total == 0 {
		return plural(p.tools, "tool")
	}
	full := fmt.Sprintf("in %s · out %s · %s", tokens(p.usage.InputTokens), tokens(p.usage.OutputTokens), plural(p.tools, "tool"))
	short := fmt.Sprintf("%s · %s", tokens(total), plural(p.tools, "tool"))
	for _, s := range []string{full, short, tokens(total)} {
		if runewidth.StringWidth(s)+2 <= room {
			return s
		}
	}

	return ""
}

func plural(n int, s string) string {
	if n == 1 {
		return "1 " + s
	}

	return strconv.Itoa(n) + " " + s + "s"
}

func tokens(n int) string {
	switch {
	case n < 1000:
		return strconv.Itoa(n)
	case n < 100_000:
		return strconv.FormatFloat(float64(n)/1000, 'f', 1, 64) + "k"
	case n < 1_000_000:
		return strconv.Itoa(n/1000) + "k"
	default:
		return strconv.FormatFloat(float64(n)/1_000_000, 'f', 1, 64) + "M"
	}
}

// introRows is what an empty transcript says: what the panel does with the
// user's data, before the first question.
func (p *agentPanel) introRows(width int) []row {
	th := p.th
	w := max(width-2, 8)
	pad := span{twoSpaces, th.base}
	bullet := span{p.host.iconDot(), th.mark}
	hang := span{twoSpaces, th.base}
	var out []row
	add := func(rr []row) {
		for _, r := range rr {
			out = append(out, append(row{pad}, r...))
		}
	}
	line := func(first, rest row, st tcell.Style, text string) {
		add(wrapRuns([]span{{text, st}}, w, first, rest))
	}

	if p.host.status != "" {
		line(nil, nil, th.dim, p.host.status)

		return out
	}
	if p.host.problem != "" {
		line(nil, nil, th.bold, "The agent can't start.")
		out = append(out, row{})
		add(wrapPlain(ui.PlainText(p.host.problem), th.errorStyle, w))
		out = append(out, row{})
		fix := p.host.fix
		if fix == "" {
			fix = "Fix k9s.agent in config.yaml and start k9s again."
		}
		for _, l := range strings.Split(fix, "\n") {
			line(nil, nil, th.dim, l)
		}

		return out
	}
	line(nil, nil, th.bold, "Ask about your clusters.")
	out = append(out, row{})
	info := &p.info
	if info.Endpoint != "" {
		line(row{bullet}, row{hang}, th.base, "What the tools return is sent to "+ui.PlainText(info.Endpoint)+".")
	}
	switch {
	case info.WritesEnabled && info.AutoMode:
		line(row{bullet}, row{hang}, th.warn, "Auto mode: changes run without asking. Deletes, exec, RBAC, Secrets and cluster-wide objects still ask. Shift-Tab turns it off.")
	case info.WritesEnabled:
		line(row{bullet}, row{hang}, th.base, "Writes ask first, naming the cluster. Deletes and exec always do. Shift-Tab for auto mode.")
	default:
		line(row{bullet}, row{hang}, th.base, "Writes are off: the agent can only read.")
	}
	if p.host.auditPath != "" {
		line(row{bullet}, row{hang}, th.base, "Every tool call is logged to")
		line(row{hang}, row{hang}, th.dim, middleCut(tilde(ui.PlainText(p.host.auditPath)), w-2))
	}
	for _, s := range info.Servers {
		if s.Err != nil {
			line(row{{p.host.iconWarn(), th.warn}}, row{hang}, th.warn, ui.PlainText(s.Name)+" is not available: "+ui.PlainText(s.Err.Error()))
		}
	}
	if len(p.tr.blocks) == 0 {
		out = append(out, row{})
		line(nil, nil, th.dim, "Try:")
		line(row{hang}, row{hang, hang}, th.dim, "“which pods are crash-looping?”")
		line(row{hang}, row{hang, hang}, th.dim, "“scale api to 3 on the staging cluster”")
	}

	return out
}

func (h *agentHost) iconDot() string {
	if h.noIcons {
		return "- "
	}

	return "· "
}

func (h *agentHost) iconWarn() string {
	if h.noIcons {
		return "! "
	}

	return "▲ "
}

// tilde shortens a path in the home directory.
func tilde(p string) string {
	if h, err := os.UserHomeDir(); err == nil && h != "" && strings.HasPrefix(p, h+string(os.PathSeparator)) {
		return "~" + p[len(h):]
	}

	return p
}

// middleCut shortens s to width columns by replacing its middle with an
// ellipsis, which keeps both the start of a path and the name of its file.
func middleCut(s string, width int) string {
	if width < 3 || runewidth.StringWidth(s) <= width {
		return s
	}
	rr := []rune(s)
	tail := (width - 1) * 2 / 3
	head := width - 1 - tail
	for runewidth.StringWidth(string(rr[:head]))+runewidth.StringWidth(string(rr[len(rr)-tail:]))+1 > width && tail > 0 {
		tail--
	}

	return string(rr[:head]) + "…" + string(rr[len(rr)-tail:])
}

// firstRune returns the first rune of s.
func firstRune(s string) rune {
	r, _ := utf8.DecodeRuneInString(s)

	return r
}
