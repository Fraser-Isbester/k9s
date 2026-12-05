// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/agenttest"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
	"github.com/mattn/go-runewidth"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type panelEnv struct {
	t       *testing.T
	p       *agentPanel
	conv    *agenttest.Conversation
	mx      sync.Mutex
	flashes []string
	escapes int
	presets int
	queued  atomic.Int32
	now     time.Time
}

func testInfo() *agent.Info {
	return &agent.Info{Provider: "anthropic", Model: "test-model", Endpoint: "api.example.com", Tools: 12, WritesEnabled: true}
}

func newPanelEnv(t *testing.T, mods ...func(*agentHost)) *panelEnv {
	t.Helper()
	e := &panelEnv{t: t, conv: agenttest.NewConversation(testInfo()), now: time.Now()}
	e.p = newAgentPanel(e.host(mods...), e.conv)
	e.slowClock()
	t.Cleanup(e.p.Close)

	return e
}

func (e *panelEnv) host(mods ...func(*agentHost)) *agentHost {
	h := &agentHost{
		styles:    config.NewStyles(),
		auditPath: "/state/agent-audit.log",
		flash: func(_ model.FlashLevel, msg string) {
			e.mx.Lock()
			defer e.mx.Unlock()
			e.flashes = append(e.flashes, msg)
		},
		queue:  func(func()) { e.queued.Add(1) },
		leave:  func() { e.escapes++ },
		preset: func() { e.presets++ },
	}
	for _, m := range mods {
		m(h)
	}

	return h
}

func (e *panelEnv) flashed() []string {
	e.mx.Lock()
	defer e.mx.Unlock()

	return append([]string(nil), e.flashes...)
}

// slowClock makes every key come a while after the one before, as typing does.
func (e *panelEnv) slowClock() {
	e.p.in.clock = func() time.Time {
		e.now = e.now.Add(time.Second)

		return e.now
	}
}

func (e *panelEnv) key(k tcell.Key) {
	e.t.Helper()
	e.p.InputHandler()(tcell.NewEventKey(k, 0, tcell.ModNone), func(tview.Primitive) {})
}

func (e *panelEnv) typ(s string) {
	e.t.Helper()
	for _, r := range s {
		e.p.InputHandler()(tcell.NewEventKey(tcell.KeyRune, r, tcell.ModNone), func(tview.Primitive) {})
	}
}

func (e *panelEnv) emit(ev *agent.Event) {
	e.conv.Emit(ev)
	e.p.drain()
}

func (e *panelEnv) say(text string) int {
	e.emit(&agent.Event{Kind: agent.EventEntryAdded, Entry: agent.Entry{Kind: agent.EntryAssistant}})
	id := e.conv.Transcript()[len(e.conv.Transcript())-1].ID
	e.emit(&agent.Event{Kind: agent.EventTextAppended, EntryID: id, Text: text})

	return id
}

func (e *panelEnv) screen(w, h int) []string {
	e.t.Helper()

	return drawLines(e.t, e.p, w, h)
}

func drawLines(t *testing.T, p tview.Primitive, w, h int) []string {
	t.Helper()
	s := tcell.NewSimulationScreen("UTF-8")
	require.NoError(t, s.Init())
	defer s.Fini()
	s.SetSize(w, h)
	p.SetRect(0, 0, w, h)
	p.Draw(s)
	s.Show()
	cells, cw, ch := s.GetContents()
	out := make([]string, ch)
	for y := range ch {
		var b strings.Builder
		for x := range cw {
			c := cells[y*cw+x]
			switch {
			case len(c.Runes) == 0 || c.Runes[0] == 0:
				b.WriteByte(' ')
			default:
				b.WriteRune(c.Runes[0])
			}
		}
		out[y] = strings.TrimRight(b.String(), " ")
	}

	return out
}

func joined(ll []string) string { return strings.Join(ll, "\n") }

func TestPanelSubmitsWhatWasTyped(t *testing.T) {
	e := newPanelEnv(t)
	e.typ("why is api down?")
	assert.Equal(t, "why is api down?", e.p.in.Text())
	e.key(tcell.KeyEnter)

	assert.Equal(t, []string{"why is api down?"}, e.conv.Submitted())
	assert.Empty(t, e.p.in.Text())
	assert.True(t, e.p.Busy())
	assert.Empty(t, e.flashed())
}

func TestPanelIgnoresEmptySubmit(t *testing.T) {
	e := newPanelEnv(t)
	e.typ("   ")
	e.key(tcell.KeyEnter)
	assert.Empty(t, e.conv.Submitted())
}

func TestPanelRefusesASecondTurn(t *testing.T) {
	e := newPanelEnv(t)
	e.typ("one")
	e.key(tcell.KeyEnter)
	require.True(t, e.p.Busy())

	e.typ("two")
	e.key(tcell.KeyEnter)
	assert.Equal(t, []string{"one"}, e.conv.Submitted())
	assert.Equal(t, []string{"turn in progress — Ctrl-N to stop"}, e.flashed())
	assert.Empty(t, e.p.in.Text(), "the input does not take text while a turn runs")
}

func TestPanelFlashesWhenTheConversationSaysBusy(t *testing.T) {
	e := newPanelEnv(t)
	e.conv.SetBusy(true)
	e.typ("x")
	e.key(tcell.KeyEnter)
	assert.Equal(t, []string{"turn in progress — Ctrl-N to stop"}, e.flashed())
	assert.Equal(t, "x", e.p.in.Text(), "sent text is cleared only on success")

	e.conv.SetBusy(false)
	e.key(tcell.KeyEnter)
	assert.Equal(t, []string{"x"}, e.conv.Submitted())
}

func TestPanelStartsBusyIfTheConversationIs(t *testing.T) {
	conv := agenttest.NewConversation(testInfo())
	conv.SetBusy(true)
	e := &panelEnv{t: t, conv: conv}
	e.p = newAgentPanel(e.host(), conv)
	t.Cleanup(e.p.Close)
	assert.True(t, e.p.Busy())
	assert.True(t, e.p.in.disabled)
}

func TestPanelShowsAScriptedTurn(t *testing.T) {
	e := newPanelEnv(t)
	e.conv.Queue(agenttest.NewScript().
		Say("Checking **now**.", 4, 0).
		Tool(&agenttest.ToolStep{Name: "list", Action: agent.Action{Verb: "list", Object: "pods", Cluster: "use1"}, Note: "3 rows"}).
		Say("Done.", 0, 0).
		WithUsage(agent.Usage{InputTokens: 1200, OutputTokens: 80}))
	e.typ("go")
	e.key(tcell.KeyEnter)

	require.Eventually(t, func() bool {
		e.p.drain()

		return !e.p.Busy()
	}, 5*time.Second, 5*time.Millisecond)

	out := e.tr()
	assert.Contains(t, out, "❯ go")
	assert.Contains(t, out, "Checking now.")
	assert.Contains(t, out, "▸ list pods")
	assert.Contains(t, out, "⎈use1")
	assert.Contains(t, out, "✓ 3 rows")
	assert.Contains(t, out, "Done.")
	assert.Equal(t, agent.Usage{InputTokens: 1200, OutputTokens: 80}, e.p.usage)
	assert.Equal(t, 1, e.p.tools)
	assert.False(t, e.p.in.disabled)
}

func (e *panelEnv) tr() string { return strings.Join(e.p.tr.Rows(), "\n") }

func TestPanelAppendsTextToItsEntryOnly(t *testing.T) {
	e := newPanelEnv(t)
	e.emit(&agent.Event{Kind: agent.EventEntryAdded, Entry: agent.Entry{Kind: agent.EntryUser, Text: "q"}})
	id := e.say("a")
	e.emit(&agent.Event{Kind: agent.EventEntryAdded, Entry: agent.Entry{Kind: agent.EntryNotice, Text: "n"}})
	e.emit(&agent.Event{Kind: agent.EventTextAppended, EntryID: id, Text: "b"})
	e.emit(&agent.Event{Kind: agent.EventTextAppended, EntryID: 9999, Text: "lost"})

	out := e.tr()
	assert.Contains(t, out, "  ab")
	assert.NotContains(t, out, "lost")
	assert.Len(t, e.p.tr.blocks, 3)
}

func TestPanelCoalescesTextDeltas(t *testing.T) {
	e := newPanelEnv(t)
	id := e.say("")
	before := e.p.tr.find(id)
	require.NotNil(t, before)
	for i := range 200 {
		e.conv.Emit(&agent.Event{Kind: agent.EventTextAppended, EntryID: id, Text: fmt.Sprintf("w%d ", i)})
	}
	e.p.drain()
	assert.Contains(t, e.tr(), "w199")
	assert.Contains(t, e.tr(), "w0 w1 w2")
}

func TestPanelAsksToDrawOncePerBurst(t *testing.T) {
	e := newPanelEnv(t)
	id := e.say("")
	e.queued.Store(0)
	for range 500 {
		e.conv.Emit(&agent.Event{Kind: agent.EventTextAppended, EntryID: id, Text: "x"})
	}
	time.Sleep(3 * agentFlushEvery)
	assert.LessOrEqual(t, e.queued.Load(), int32(3), "a burst is one flush, not one per token")
	assert.GreaterOrEqual(t, e.queued.Load(), int32(1))
}

func TestPanelStopsListeningWhenClosed(t *testing.T) {
	e := newPanelEnv(t)
	e.p.Close()
	e.queued.Store(0)
	e.conv.Emit(&agent.Event{Kind: agent.EventEntryAdded, Entry: agent.Entry{Kind: agent.EntryNotice, Text: "late"}})
	time.Sleep(2 * agentFlushEvery)
	e.p.drain()
	assert.Zero(t, e.queued.Load())
	assert.NotContains(t, e.tr(), "late")
}

func TestPanelFollowsTheEndUntilScrolledUp(t *testing.T) {
	e := newPanelEnv(t)
	for i := range 60 {
		e.emit(&agent.Event{Kind: agent.EventEntryAdded, Entry: agent.Entry{Kind: agent.EntryNotice, Text: fmt.Sprintf("line %d", i)}})
	}
	out := joined(e.screen(50, 20))
	assert.Contains(t, out, "line 59")
	assert.NotContains(t, out, "line 10\n")
	assert.True(t, e.p.tr.Following())

	e.key(tcell.KeyPgUp)
	assert.False(t, e.p.tr.Following())
	top := joined(e.screen(50, 20))
	assert.NotContains(t, top, "line 59")
	assert.Contains(t, top, "more · Ctrl-E")

	e.emit(&agent.Event{Kind: agent.EventEntryAdded, Entry: agent.Entry{Kind: agent.EntryNotice, Text: "line 60"}})
	again := e.screen(50, 20)
	assert.Equal(t, strings.Split(top, "\n")[:16], again[:16], "what is read does not move under the reader")

	e.key(tcell.KeyCtrlE)
	assert.True(t, e.p.tr.Following())
	assert.Contains(t, joined(e.screen(50, 20)), "line 60")
}

func TestPanelScrollingBackToTheEndFollowsAgain(t *testing.T) {
	e := newPanelEnv(t)
	for i := range 60 {
		e.emit(&agent.Event{Kind: agent.EventEntryAdded, Entry: agent.Entry{Kind: agent.EntryNotice, Text: fmt.Sprintf("line %d", i)}})
	}
	_ = e.screen(50, 20)
	e.key(tcell.KeyPgUp)
	require.False(t, e.p.tr.Following())
	for range 20 {
		e.key(tcell.KeyPgDn)
	}
	assert.True(t, e.p.tr.Following())
}

func TestPanelEscape(t *testing.T) {
	e := newPanelEnv(t)
	e.key(tcell.KeyEscape)
	assert.Equal(t, 1, e.escapes, "idle: back to the views")
	assert.Zero(t, e.conv.Cancels())

	e.typ("go")
	e.key(tcell.KeyEnter)
	require.True(t, e.p.Busy())
	e.key(tcell.KeyEscape)
	assert.Equal(t, 2, e.escapes, "busy: back to the views all the same")
	assert.Zero(t, e.conv.Cancels(), "the turn goes on")
	assert.True(t, e.p.Busy())
	assert.False(t, e.p.stopping)
}

func TestPanelStopKeyStopsTheTurn(t *testing.T) {
	e := newPanelEnv(t)
	e.typ("go")
	e.key(tcell.KeyEnter)
	require.True(t, e.p.Busy())

	e.key(agentStopKey)
	assert.Equal(t, 1, e.conv.Cancels())
	assert.Zero(t, e.escapes, "the keyboard stays with the panel")
	assert.True(t, e.p.stopping)
	assert.Contains(t, joined(e.screen(60, 14)), "stopping…")
}

func TestPanelStopKeyWhenIdleDoesNothing(t *testing.T) {
	e := newPanelEnv(t)
	e.key(agentStopKey)
	assert.Zero(t, e.conv.Cancels())
	assert.False(t, e.p.stopping)
	assert.Zero(t, e.escapes)
	assert.Empty(t, e.p.in.Text())
}

// The key to stop is named where a turn can be stopped, and nowhere else.
func TestPanelStopKeyIsShownWhileATurnRuns(t *testing.T) {
	stop := tcell.KeyNames[agentStopKey]
	hints := func(e *panelEnv) []string {
		var keys []string
		for _, h := range e.p.Hints() {
			keys = append(keys, h.Mnemonic)
		}

		return keys
	}
	repins := 0
	e := newPanelEnv(t, func(h *agentHost) { h.hints = func() { repins++ } })
	assert.NotContains(t, hints(e), stop)
	assert.NotContains(t, joined(e.screen(70, 16)), stop)

	e.typ("go")
	e.key(tcell.KeyEnter)
	assert.Contains(t, hints(e), stop)
	assert.Contains(t, joined(e.screen(70, 16)), stop+" to stop")
	assert.Positive(t, repins, "the menu is told the hints changed")

	e.emit(&agent.Event{Kind: agent.EventTurnEnded})
	assert.NotContains(t, hints(e), stop)
	assert.NotContains(t, joined(e.screen(70, 16)), stop)
}

func TestPanelFlashesWhenStopped(t *testing.T) {
	e := newPanelEnv(t)
	e.typ("go")
	e.key(tcell.KeyEnter)
	e.emit(&agent.Event{Kind: agent.EventTurnEnded, Stop: agent.StopCanceled})
	assert.False(t, e.p.Busy())
	assert.False(t, e.p.stopping)
	assert.Equal(t, []string{"agent: stopped"}, e.flashed())
}

func TestPanelNewConversation(t *testing.T) {
	e := newPanelEnv(t)
	e.say("old answer")
	e.p.usage = agent.Usage{InputTokens: 5}
	e.key(tcell.KeyCtrlL)
	assert.Equal(t, 1, e.conv.Resets())
	e.emit(&agent.Event{Kind: agent.EventReset})
	assert.NotContains(t, e.tr(), "old answer")
	assert.Zero(t, e.p.usage.InputTokens)
	assert.Contains(t, e.tr(), "Ask about your clusters.", "the first-open notice is back")
}

func TestPanelHistory(t *testing.T) {
	e := newPanelEnv(t)
	for _, m := range []string{"one", "two", "three"} {
		e.typ(m)
		e.key(tcell.KeyEnter)
		e.emit(&agent.Event{Kind: agent.EventTurnEnded})
	}
	assert.Equal(t, []string{"one", "two", "three"}, e.p.in.History())

	e.typ("dra")
	e.key(tcell.KeyUp)
	assert.Equal(t, "three", e.p.in.Text())
	e.key(tcell.KeyUp)
	e.key(tcell.KeyUp)
	e.key(tcell.KeyUp)
	assert.Equal(t, "one", e.p.in.Text())
	e.key(tcell.KeyDown)
	assert.Equal(t, "two", e.p.in.Text())
	e.key(tcell.KeyDown)
	e.key(tcell.KeyDown)
	assert.Equal(t, "dra", e.p.in.Text(), "the draft comes back")
}

func TestPanelHistoryIsBounded(t *testing.T) {
	e := newPanelEnv(t)
	for i := range inputHistoryMax + 20 {
		e.p.in.Remember(fmt.Sprint(i))
	}
	h := e.p.in.History()
	assert.Len(t, h, inputHistoryMax)
	assert.Equal(t, "20", h[0])
	e.p.in.Remember(h[len(h)-1])
	assert.Len(t, e.p.in.History(), inputHistoryMax, "a repeat is not added")
}

func TestPanelTypesWhateverTheAppBinds(t *testing.T) {
	e := newPanelEnv(t)
	e.typ("?:/-[]@ -l a=b")
	assert.Equal(t, "?:/-[]@ -l a=b", e.p.in.Text())
}

func TestPanelToggleDetail(t *testing.T) {
	e := newPanelEnv(t)
	e.emit(&agent.Event{Kind: agent.EventEntryAdded, Entry: agent.Entry{Kind: agent.EntryTool, Tool: &agent.ToolActivity{
		Tool: "get", Action: agent.Action{Verb: "get", Object: "pod x"}, Status: agent.ToolDone, Detail: "apiVersion: v1\nkind: Pod",
	}}})
	assert.NotContains(t, e.tr(), "kind: Pod")
	e.key(tcell.KeyCtrlT)
	assert.Contains(t, e.tr(), "│ kind: Pod")
	e.key(tcell.KeyCtrlT)
	assert.NotContains(t, e.tr(), "kind: Pod")
}

func TestPanelExpandKeepsTheReaderInPlace(t *testing.T) {
	fill := func(e *panelEnv, tail int) {
		for i := range 12 {
			e.emit(&agent.Event{Kind: agent.EventEntryAdded, Entry: agent.Entry{Kind: agent.EntryNotice, Text: fmt.Sprintf("before %d", i)}})
		}
		detail := strings.Repeat("row of detail\n", 15)
		e.emit(&agent.Event{Kind: agent.EventEntryAdded, Entry: agent.Entry{Kind: agent.EntryTool, Tool: &agent.ToolActivity{
			Tool: "get", Action: agent.Action{Verb: "get", Object: "pod x"}, Status: agent.ToolDone, Detail: detail,
		}}})
		for i := range tail {
			e.emit(&agent.Event{Kind: agent.EventEntryAdded, Entry: agent.Entry{Kind: agent.EntryNotice, Text: fmt.Sprintf("after %d", i)}})
		}
	}
	firstRow := func(e *panelEnv) string {
		for _, l := range e.screen(50, 12)[1:] {
			if strings.Contains(l, "before") || strings.Contains(l, "after") || strings.Contains(l, "get pod") {
				return strings.TrimSpace(strings.Trim(l, "│ ·"))
			}
		}

		return ""
	}

	t.Run("following", func(t *testing.T) {
		e := newPanelEnv(t)
		fill(e, 0)
		require.True(t, e.p.tr.Following())
		e.screen(50, 12)
		top := firstRow(e)
		e.key(tcell.KeyCtrlT)
		assert.Equal(t, top, firstRow(e), "what the reader had at the top stays there")
		assert.False(t, e.p.tr.Following(), "the expanded rows push the end away")
		e.key(tcell.KeyCtrlE)
		assert.True(t, e.p.tr.Following())
		assert.Contains(t, joined(e.screen(50, 12)), "row of detail")
	})

	t.Run("scrolled", func(t *testing.T) {
		e := newPanelEnv(t)
		fill(e, 12)
		e.screen(50, 12)
		e.key(tcell.KeyPgUp)
		e.key(tcell.KeyPgUp)
		top := firstRow(e)
		e.key(tcell.KeyCtrlT)
		assert.Equal(t, top, firstRow(e))
		e.key(tcell.KeyCtrlT)
		assert.Equal(t, top, firstRow(e))
	})
}

func TestPanelCyclesThePreset(t *testing.T) {
	e := newPanelEnv(t)
	e.key(tcell.KeyCtrlO)
	assert.Equal(t, 1, e.presets)
}

func TestPanelFirstOpenNotice(t *testing.T) {
	e := newPanelEnv(t)
	out := joined(e.screen(70, 24))
	assert.Contains(t, out, "Ask about your clusters.")
	assert.Contains(t, out, "sent to api.example.com")
	assert.Contains(t, out, "Writes ask first")
	assert.Contains(t, out, "/state/agent-audit.log")
	assert.Contains(t, out, "Try:")

	e.say("hello")
	assert.NotContains(t, e.tr(), "Try:", "the examples go once there is a conversation")
	assert.Contains(t, e.tr(), "api.example.com", "the notice stays at the top")
}

func TestPanelFirstOpenNoticeShortensTheAuditPath(t *testing.T) {
	home, err := os.UserHomeDir()
	require.NoError(t, err)
	path := filepath.Join(home, ".local", "state", "some", "deeply", "nested", "directory", "k9s", "agent-audit.log")
	e := newPanelEnv(t, func(h *agentHost) { h.auditPath = path })
	for _, w := range []int{44, 60} {
		ll := e.screen(w, 24)
		var found string
		for _, l := range ll {
			if strings.Contains(l, "agent-audit.log") {
				found = l
			}
		}
		require.NotEmpty(t, found, "width %d", w)
		assert.Contains(t, found, "…", "width %d: the middle is cut", w)
		assert.Contains(t, found, "~/", "width %d", w)
		assert.Contains(t, found, "agent-audit.log", "width %d", w)
		assert.LessOrEqual(t, runewidth.StringWidth(found), w, "width %d", w)
	}
	assert.Contains(t, joined(e.screen(100, 24)), "~/.local/state/some/deeply/nested/directory/k9s/agent-audit.log", "a wide panel shows all of it")
}

func TestMiddleCut(t *testing.T) {
	uu := map[string]struct {
		in    string
		width int
		want  string
	}{
		"fits":  {"~/a/b.log", 20, "~/a/b.log"},
		"cut":   {"~/state/k9s/some/dir/agent-audit.log", 24, "~/state/…agent-audit.log"},
		"tiny":  {"abcdefghij", 5, "ab…ij"},
		"unfit": {"abcdefghij", 2, "abcdefghij"},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			got := middleCut(u.in, u.width)
			assert.Equal(t, u.want, got)
		})
	}
}

func TestPanelFirstOpenNoticeWhenWritesAreOff(t *testing.T) {
	info := testInfo()
	info.WritesEnabled = false
	info.Servers = []agent.ServerInfo{{Name: "docs", Err: errors.New("exec: not found")}}
	conv := agenttest.NewConversation(info)
	e := &panelEnv{t: t, conv: conv}
	e.p = newAgentPanel(e.host(), conv)
	t.Cleanup(e.p.Close)
	out := joined(e.screen(70, 24))
	assert.Contains(t, out, "Writes are off")
	assert.Contains(t, out, "docs is not available: exec: not found")
	assert.Contains(t, out, "read-only")
}

func TestPanelShowsWhyThereIsNoConversation(t *testing.T) {
	e := &panelEnv{t: t}
	e.p = newAgentPanel(e.host(func(h *agentHost) { h.problem = "agent: provider \"x\" is not one of openai, anthropic" }), nil)
	t.Cleanup(e.p.Close)
	out := joined(e.screen(60, 20))
	assert.Contains(t, out, "The agent can't start.")
	assert.Contains(t, out, "provider \"x\" is not one of")
	assert.Contains(t, out, "Fix k9s.agent in config.yaml")
	assert.Contains(t, out, "not available")

	e.typ("hi")
	e.key(tcell.KeyEnter)
	assert.Empty(t, e.p.in.Text())
	e.key(tcell.KeyCtrlL)
	e.key(tcell.KeyEscape)
	assert.Equal(t, 1, e.escapes)
}

func TestPanelTitle(t *testing.T) {
	e := newPanelEnv(t)
	out := e.screen(60, 10)
	assert.Contains(t, out[0], "Agent · test-model")
	assert.NotContains(t, out[0], "read-only")

	info := testInfo()
	info.Model = "[red]evil[-]"
	info.WritesEnabled = false
	info.AutoApproved = []string{"prod-use1"}
	e.conv.SetInfo(info)
	e.p.drain()
	out = e.screen(80, 10)
	assert.Contains(t, out[0], "[red]evil[-]", "a model name is not markup")
	assert.Contains(t, out[0], "auto: prod-use1")
	assert.Contains(t, out[0], "read-only")
}

func TestPanelTitleShowsBusy(t *testing.T) {
	e := newPanelEnv(t)
	e.typ("go")
	e.key(tcell.KeyEnter)
	assert.Contains(t, e.screen(60, 10)[0], "⠋")
	e.p.spin = 1
	assert.Contains(t, e.screen(60, 10)[0], "⠙")
	e.emit(&agent.Event{Kind: agent.EventTurnEnded})
	assert.NotContains(t, e.screen(60, 10)[0], "⠙")
}

func TestPanelStatusLine(t *testing.T) {
	e := newPanelEnv(t, func(h *agentHost) {
		h.cluster = func(string) (string, tcell.Color) { return "use1", tcell.ColorOrange }
	})
	e.conv.Queue(agenttest.NewScript().Hang())
	e.typ("go")
	e.key(tcell.KeyEnter)
	status := func() string {
		out := e.screen(70, 16)

		return out[len(out)-3]
	}
	assert.Contains(t, status(), "thinking…")

	act := agent.ToolActivity{Tool: "scale", Action: agent.Action{Verb: "scale", Object: "api", Cluster: "prod-use1"}}
	for st, want := range map[agent.ToolStatus]string{
		agent.ToolAwaitingApproval: "awaiting approval: scale ⎈use1",
		agent.ToolRunning:          "running scale ⎈use1",
	} {
		act.Status = st
		e.emit(&agent.Event{Kind: agent.EventEntryAdded, Entry: agent.Entry{Kind: agent.EntryTool, Tool: &act}})
		assert.Contains(t, status(), want)
	}
	assert.Contains(t, e.screen(70, 16)[14], "Ctrl-N to stop")

	// At the narrowest the panel gets, the activity is cut short, not the key.
	narrow := e.screen(narrowMinCols, 16)
	assert.Contains(t, narrow[len(narrow)-3], agentStopHint())
}

func TestPanelUsageFitsTheRoom(t *testing.T) {
	e := newPanelEnv(t)
	e.p.usage = agent.Usage{InputTokens: 12400, OutputTokens: 1100}
	e.p.tools = 3
	assert.Equal(t, "in 12.4k · out 1.1k · 3 tools", e.p.usageText(60))
	assert.Equal(t, "13.5k · 3 tools", e.p.usageText(25))
	assert.Equal(t, "13.5k", e.p.usageText(10))
	assert.Empty(t, e.p.usageText(3))
	e.p.usage = agent.Usage{}
	assert.Equal(t, "3 tools", e.p.usageText(60))
	e.p.tools = 1
	assert.Equal(t, "1 tool", e.p.usageText(60))
	e.p.tools = 0
	assert.Empty(t, e.p.usageText(60))

	for n, want := range map[int]string{5: "5", 999: "999", 1000: "1.0k", 12345: "12.3k", 150000: "150k", 2500000: "2.5M"} {
		assert.Equal(t, want, tokens(n))
	}
}

func TestPanelDrawsInAnySize(t *testing.T) {
	e := newPanelEnv(t)
	e.say("some **text** with `code` and a very long word " + strings.Repeat("x", 200))
	e.typ(strings.Repeat("long input ", 30))
	for _, sz := range [][2]int{{200, 50}, {44, 20}, {30, 8}, {12, 5}, {5, 3}, {2, 2}, {1, 1}, {0, 0}} {
		assert.NotPanics(t, func() { _ = e.screen(sz[0], sz[1]) }, "%v", sz)
	}
}

func TestPanelRewrapsWhenTheWidthChanges(t *testing.T) {
	e := newPanelEnv(t)
	e.say("alpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu")
	assert.Contains(t, joined(e.screen(80, 12)), "alpha beta gamma delta epsilon zeta eta theta")

	narrow := e.screen(20, 14)
	assert.Contains(t, joined(narrow), "kappa lambda")
	assert.NotContains(t, joined(narrow), "alpha beta gamma delta")
	for _, l := range narrow {
		assert.LessOrEqual(t, len([]rune(l)), 20)
	}
	assert.Contains(t, joined(e.screen(80, 12)), "alpha beta gamma delta epsilon zeta eta theta")
}

func TestPanelShowsModelTagsAsTyped(t *testing.T) {
	e := newPanelEnv(t)
	e.say("[red]alarm[-] and [::b]bold[::-] and [#00ff00]green[-]")
	out := e.screen(70, 14)
	assert.Contains(t, joined(out), "[red]alarm[-] and [::b]bold[::-] and [#00ff00]green[-]")

	s := tcell.NewSimulationScreen("UTF-8")
	require.NoError(t, s.Init())
	defer s.Fini()
	s.SetSize(70, 14)
	e.p.SetRect(0, 0, 70, 14)
	e.p.Draw(s)
	s.Show()
	cells, w, h := s.GetContents()
	for y := range h {
		for x := range w {
			c := cells[y*w+x]
			if len(c.Runes) > 0 && c.Runes[0] == 'a' && y > 0 && y < 10 {
				fg, _, _ := c.Style.Decompose()
				assert.NotEqual(t, tcell.ColorRed, fg)
			}
		}
	}
}

func TestPanelScrubsControlCharacters(t *testing.T) {
	e := newPanelEnv(t)
	e.say("clean\x1b[31m red\x1b[0m\x1f text\x07")
	assert.NotContains(t, e.tr(), "\x1b")
	assert.NotContains(t, e.tr(), "\x1f")
	assert.Contains(t, e.tr(), "clean red text")
}

func TestPanelFollowsTheSkin(t *testing.T) {
	e := newPanelEnv(t)
	e.say("text")
	st := config.NewStyles()
	st.K9s.Views.Log.FgColor = "#ff0000"
	st.K9s.Frame.Border.FocusColor = "#00ff00"
	e.p.StylesChanged(st)
	assert.Equal(t, tcell.GetColor("#ff0000"), fgOf(e.p.th.base))
	assert.Equal(t, tcell.GetColor("#ff0000"), fgOf(e.p.tr.flat[len(e.p.tr.flat)-1][1].st))
}

func fgOf(st tcell.Style) tcell.Color {
	fg, _, _ := st.Decompose()

	return fg
}

func TestPanelHints(t *testing.T) {
	e := newPanelEnv(t)
	var keys []string
	for _, h := range e.p.Hints() {
		assert.True(t, h.Visible)
		keys = append(keys, h.Mnemonic)
	}
	assert.Subset(t, keys, []string{"Enter", "Esc", "Ctrl-T", "Ctrl-O", "Ctrl-L", "Ctrl-X"})
}

func TestPanelFocusPutsTheCursorInTheInput(t *testing.T) {
	e := newPanelEnv(t)
	s := tcell.NewSimulationScreen("UTF-8")
	require.NoError(t, s.Init())
	defer s.Fini()
	s.SetSize(50, 14)
	e.p.Focus(func(tview.Primitive) {})
	assert.True(t, e.p.HasFocus())
	assert.True(t, e.p.in.HasFocus())
	e.typ("abc")
	e.p.SetRect(0, 0, 50, 14)
	e.p.Draw(s)
	s.Show()
	x, y, visible := s.GetCursor()
	assert.True(t, visible)
	assert.Equal(t, 1+1+2+3, x, "border, padding, prefix, text")
	assert.Equal(t, 12, y)

	e.p.Blur()
	assert.False(t, e.p.in.HasFocus())
	assert.False(t, e.p.HasFocus())
}

func TestPanelDisabledInputLooksDisabled(t *testing.T) {
	e := newPanelEnv(t)
	idle := e.screen(60, 12)
	assert.Contains(t, idle[len(idle)-2], "Ask about your clusters…")
	e.typ("go")
	e.key(tcell.KeyEnter)
	busy := e.screen(60, 12)
	assert.Contains(t, busy[len(busy)-2], "Ctrl-N to stop")
}

func TestPanelTranscriptIsBounded(t *testing.T) {
	e := newPanelEnv(t)
	for i := range maxTranscriptEntries + 50 {
		e.emit(&agent.Event{Kind: agent.EventEntryAdded, Entry: agent.Entry{Kind: agent.EntryNotice, Text: fmt.Sprintf("n%d", i)}})
	}
	assert.Len(t, e.p.tr.blocks, maxTranscriptEntries)
	assert.Contains(t, e.tr(), "50 earlier entries are not shown")
	assert.NotContains(t, e.tr(), "n49\n")
	assert.Contains(t, e.tr(), fmt.Sprintf("n%d", maxTranscriptEntries+49))

	big := newPanelEnv(t)
	for range 20 {
		big.emit(&agent.Event{Kind: agent.EventEntryAdded, Entry: agent.Entry{Kind: agent.EntryNotice, Text: strings.Repeat("z", maxTranscriptBytes/4)}})
	}
	assert.Less(t, len(big.p.tr.blocks), 20)
	assert.Equal(t, 20-len(big.p.tr.blocks), big.p.tr.dropped)
}

func TestPanelLoadsWhatTheConversationAlreadyHolds(t *testing.T) {
	conv := agenttest.NewConversation(testInfo())
	conv.Emit(&agent.Event{Kind: agent.EventEntryAdded, Entry: agent.Entry{Kind: agent.EntryUser, Text: "before"}})
	e := &panelEnv{t: t, conv: conv}
	e.p = newAgentPanel(e.host(), conv)
	t.Cleanup(e.p.Close)
	assert.Contains(t, e.tr(), "❯ before")
}

func TestPanelSpinnerTicksWhileBusy(t *testing.T) {
	var ticks atomic.Int32
	e := newPanelEnv(t)
	h := e.host(func(h *agentHost) {
		h.tickEvery = 5 * time.Millisecond
		h.queue = func(f func()) { ticks.Add(1); f() }
	})
	p := newAgentPanel(h, agenttest.NewConversation(testInfo()))
	t.Cleanup(p.Close)
	require.Nil(t, p.tickStop, "no ticker while idle")

	p.setBusy(true)
	require.NotNil(t, p.tickStop)
	require.Eventually(t, func() bool { return ticks.Load() >= 3 }, 2*time.Second, 5*time.Millisecond)
	p.setBusy(false)
	assert.Nil(t, p.tickStop)
}
