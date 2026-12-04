// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"math/rand"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/tcell/v2"
	"github.com/mattn/go-runewidth"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testTheme() *agentTheme { return newAgentTheme(config.NewStyles()) }

func lines(rr []row) []string {
	out := make([]string, len(rr))
	for i, r := range rr {
		out[i] = r.String()
	}

	return out
}

func renderLines(e *agent.Entry, width int, mod ...func(*renderOpts)) []string {
	o := renderOpts{width: width}
	for _, m := range mod {
		m(&o)
	}

	return lines(renderEntry(e, testTheme(), &o))
}

func assistant(text string) *agent.Entry {
	return &agent.Entry{Kind: agent.EntryAssistant, Text: text}
}

func assertFits(t *testing.T, rr []row, width int) {
	t.Helper()
	for _, r := range rr {
		assert.LessOrEqual(t, r.width(), width, "row %q", r.String())
	}
}

func TestRenderUserWraps(t *testing.T) {
	e := &agent.Entry{Kind: agent.EntryUser, Text: "why is the api deployment restarting on the use1 cluster?"}
	uu := map[int][]string{
		60: {"❯ why is the api deployment restarting on the use1 cluster?"},
		30: {"❯ why is the api deployment", "  restarting on the use1", "  cluster?"},
		12: {"❯ why is the", "  api", "  deployment", "  restarting", "  on the", "  use1", "  cluster?"},
	}
	for w, want := range uu {
		assert.Equal(t, want, renderLines(e, w), "width %d", w)
	}
}

func TestRenderUserKeepsParagraphs(t *testing.T) {
	e := &agent.Entry{Kind: agent.EntryUser, Text: "first\n\nsecond line"}
	assert.Equal(t, []string{"❯ first", "", "  second line"}, renderLines(e, 40))
}

func TestRenderAssistantMarkdown(t *testing.T) {
	text := "# Findings\n- one **bold** item that is long enough to wrap around the edge\n1. second\n\n\n```yaml\nkey: value-that-is-longer-than-the-width-of-the-panel\n```\nplain `code` end\n> quoted\n---"
	want := []string{
		"  Findings",
		"  • one bold item that is long",
		"    enough to wrap around the",
		"    edge",
		"  1. second",
		"",
		"  │ key: value-that-is-longer-",
		"  │ than-the-width-of-the-pane",
		"  │ l",
		"  plain code end",
		"  ▎ quoted",
		"  ────────────────────────────",
	}
	assert.Equal(t, want, renderLines(assistant(text), 30))
}

func TestRenderAssistantStyles(t *testing.T) {
	th := testTheme()
	rr := renderEntry(assistant("a **b** `c` d"), th, &renderOpts{width: 40})
	require.Len(t, rr, 1)
	var bold, code bool
	for _, s := range rr[0] {
		_, _, attr := s.st.Decompose()
		switch s.text {
		case "b":
			bold = attr&tcell.AttrBold != 0
		case "c":
			code = s.st == th.code
		}
	}
	assert.True(t, bold)
	assert.True(t, code)
}

func TestRenderKeepsUnclosedMarkers(t *testing.T) {
	assert.Equal(t, []string{"  a **b and `c"}, renderLines(assistant("a **b and `c"), 40))
}

func TestRenderNeverInterpretsTags(t *testing.T) {
	text := "[red]alarm[-] [::b] \\[x] [#ff0000::]"
	assert.Equal(t, []string{"  " + text}, renderLines(assistant(text), 80))
	assert.Equal(t, []string{"❯ " + text}, renderLines(&agent.Entry{Kind: agent.EntryUser, Text: text}, 80))
	assert.Equal(t, []string{"· " + text}, renderLines(&agent.Entry{Kind: agent.EntryNotice, Text: text}, 80))
}

func TestRenderStripsControlCharacters(t *testing.T) {
	text := "a\x1b[31mred\x1b[0m\x1fb\x07\x1b]0;title\x07c"
	assert.Equal(t, []string{"  aredbc"}, renderLines(assistant(text), 40))
	tool := &agent.Entry{Kind: agent.EntryTool, Tool: &agent.ToolActivity{
		Tool: "x", Action: agent.Action{Verb: "get\x1b[2J", Object: "pod\x1f/x", Cluster: "c\x1b[0m"}, Status: agent.ToolDone,
	}}
	out := strings.Join(renderLines(tool, 60), "\n")
	assert.NotContains(t, out, "\x1b")
	assert.NotContains(t, out, "\x1f")
	assert.Contains(t, out, "get pod/x")
}

func TestRenderNoRowIsWiderThanTheScreen(t *testing.T) {
	rnd := rand.New(rand.NewSource(7)) //nolint:gosec // a fixed seed, for a repeatable fuzz
	alphabet := []rune("ab cd  ef-gh/ij_kl[]*`#>|\n界世⎈→é👩‍💻😀 ")
	for range 400 {
		var b strings.Builder
		for range rnd.Intn(300) {
			b.WriteRune(alphabet[rnd.Intn(len(alphabet))])
		}
		w := 8 + rnd.Intn(80)
		for _, k := range []agent.EntryKind{agent.EntryUser, agent.EntryAssistant, agent.EntryNotice} {
			e := &agent.Entry{Kind: k, Text: b.String()}
			assertFits(t, renderEntry(e, testTheme(), &renderOpts{width: w}), w)
		}
	}
}

func TestRenderWideRunes(t *testing.T) {
	rr := renderEntry(assistant("世界世界世界世界世界世界"), testTheme(), &renderOpts{width: 12})
	assertFits(t, rr, 12)
	assert.Greater(t, len(rr), 1)
	for _, r := range rr {
		assert.Equal(t, runewidth.StringWidth(r.String()), r.width())
	}
}

func TestRenderEmptyAssistantShowsAMarker(t *testing.T) {
	assert.Equal(t, []string{"▍"}, renderLines(assistant(""), 30))
	assert.Equal(t, []string{"|"}, renderLines(assistant("  \n"), 30, func(o *renderOpts) { o.noIcons = true }))
}

func TestRenderNotices(t *testing.T) {
	uu := map[agent.NoticeLevel]string{
		agent.NoticeInfo:  "· context trimmed",
		agent.NoticeWarn:  "▲ context trimmed",
		agent.NoticeError: "✗ context trimmed",
	}
	for l, want := range uu {
		assert.Equal(t, []string{want}, renderLines(&agent.Entry{Kind: agent.EntryNotice, Level: l, Text: "context trimmed"}, 40))
	}
	assert.Equal(t, []string{"x context trimmed"}, renderLines(&agent.Entry{Kind: agent.EntryNotice, Level: agent.NoticeError, Text: "context trimmed"}, 40, func(o *renderOpts) { o.noIcons = true }))
}

func toolEntry(st agent.ToolStatus, mut func(*agent.ToolActivity)) *agent.Entry {
	t := &agent.ToolActivity{
		Tool:   "scale",
		Action: agent.Action{Verb: "scale", Object: "deploy default/api → 3", Cluster: "prod-use1", Mutating: true},
		Status: st, Elapsed: 400 * time.Millisecond,
	}
	if mut != nil {
		mut(t)
	}

	return &agent.Entry{Kind: agent.EntryTool, Tool: t}
}

func TestRenderToolStatuses(t *testing.T) {
	alias := func(o *renderOpts) {
		o.cluster = func(string) (string, tcell.Color) { return "use1", tcell.ColorOrange }
	}
	const left = "▸ scale deploy default/api → 3  ⎈use1"
	line := func(right string) string {
		return left + strings.Repeat(" ", 64-runewidth.StringWidth(left)-runewidth.StringWidth(right)) + right
	}
	uu := map[string]struct {
		e    *agent.Entry
		want []string
	}{
		"pending":  {toolEntry(agent.ToolPending, nil), []string{line("◌")}},
		"awaiting": {toolEntry(agent.ToolAwaitingApproval, nil), []string{line("● awaiting approval 0.4s")}},
		"running":  {toolEntry(agent.ToolRunning, nil), []string{line("⠋ 0.4s")}},
		"done": {toolEntry(agent.ToolDone, func(a *agent.ToolActivity) { a.Note = "scaled" }), []string{
			line("✓ scaled 0.4s"),
		}},
		"failed": {toolEntry(agent.ToolFailed, func(a *agent.ToolActivity) { a.Note = "the server said\nno" }), []string{
			line("✗ failed 0.4s"),
			"    the server said no",
		}},
		"denied": {toolEntry(agent.ToolDenied, func(a *agent.ToolActivity) { a.Note = "denied by the user" }), []string{
			line("✗ denied 0.4s"),
			"    denied by the user",
		}},
		"refused": {toolEntry(agent.ToolRefused, func(a *agent.ToolActivity) { a.Note = `context "prod-use1" is read-only` }), []string{
			line("⊘ refused 0.4s"),
			`    context "prod-use1" is read-only`,
		}},
		"canceled": {toolEntry(agent.ToolCanceled, nil), []string{line("⊘ canceled 0.4s")}},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.want, renderLines(u.e, 64, alias))
		})
	}
}

func TestRenderToolFitsNarrowWidths(t *testing.T) {
	e := toolEntry(agent.ToolDone, func(a *agent.ToolActivity) {
		a.Note = "42 rows"
		a.Action.Object = "deployments in every namespace of the cluster, sorted by restarts"
	})
	for w := 12; w <= 100; w += 4 {
		rr := renderEntry(e, testTheme(), &renderOpts{width: w})
		assertFits(t, rr, w)
		assert.Contains(t, rr[0].String(), "✓", "width %d", w)
	}
	got := renderLines(e, 44)
	require.Len(t, got, 1)
	assert.Contains(t, got[0], "…")
	assert.Contains(t, got[0], "⎈prod-use1")
	assert.True(t, strings.HasSuffix(got[0], "✓ 0.4s"), got[0])
}

func TestRenderToolUsesTheFleetsLabelAndColor(t *testing.T) {
	th := testTheme()
	o := &renderOpts{width: 60, cluster: func(name string) (string, tcell.Color) {
		assert.Equal(t, "prod-use1", name)

		return "use1", tcell.ColorOrange
	}}
	rr := renderEntry(toolEntry(agent.ToolDone, nil), th, o)
	var found bool
	for _, s := range rr[0] {
		if s.text == "⎈use1" {
			fg, _, _ := s.st.Decompose()
			found = fg == tcell.ColorOrange
		}
	}
	assert.True(t, found)
}

func TestRenderToolShowsEveryClusterOfACrossClusterRead(t *testing.T) {
	e := toolEntry(agent.ToolDone, func(a *agent.ToolActivity) {
		a.Action = agent.Action{Verb: "drift", Object: "deploy api", Clusters: []string{"a", "b"}}
	})
	assert.Contains(t, renderLines(e, 60)[0], "⎈a  ⎈b")
}

func TestRenderToolDetail(t *testing.T) {
	e := toolEntry(agent.ToolDone, func(a *agent.ToolActivity) {
		a.Detail = "NAME  READY\napi   1/2\n" + strings.Repeat("x", 100)
	})
	collapsed := renderLines(e, 40)
	assert.Len(t, collapsed, 1)
	expanded := renderLines(e, 40, func(o *renderOpts) { o.expand = true })
	assert.Equal(t, "▾", string([]rune(expanded[0])[:1]))
	assert.Contains(t, expanded, "    │ NAME  READY")
	assert.Greater(t, len(expanded), 4)
	assertFits(t, renderEntry(e, testTheme(), &renderOpts{width: 40, expand: true}), 40)
}

func TestRenderToolDetailIsCapped(t *testing.T) {
	e := toolEntry(agent.ToolDone, func(a *agent.ToolActivity) {
		a.Detail = strings.Repeat("line\n", 500)
	})
	got := renderLines(e, 40, func(o *renderOpts) { o.expand = true })
	assert.Len(t, got, 1+maxToolDetailLines+1)
	assert.Equal(t, "    … 460 more lines", got[len(got)-1])
}

func TestRenderToolWithoutActivityIsANotice(t *testing.T) {
	assert.Equal(t, []string{"· odd"}, renderLines(&agent.Entry{Kind: agent.EntryTool, Text: "odd"}, 30))
}

func TestRenderASCII(t *testing.T) {
	ascii := func(o *renderOpts) { o.noIcons = true }
	assert.Equal(t, []string{"> hi"}, renderLines(&agent.Entry{Kind: agent.EntryUser, Text: "hi"}, 30, ascii))
	got := renderLines(toolEntry(agent.ToolDone, func(a *agent.ToolActivity) { a.Action.Object = "deploy default/api" }), 60, ascii)
	assert.Contains(t, got[0], "> scale")
	assert.Contains(t, got[0], "@prod-use1")
	assert.Contains(t, got[0], "ok 0.4s")
	for _, s := range got {
		for _, r := range s {
			assert.Less(t, r, rune(0x80), s)
		}
	}
}

func TestElapsed(t *testing.T) {
	uu := map[time.Duration]string{
		400 * time.Millisecond:                "0.4s",
		time.Second:                           "1s",
		12*time.Second + 900*time.Millisecond: "12s",
		65 * time.Second:                      "1m05s",
		11 * time.Minute:                      "11m00s",
	}
	for d, want := range uu {
		assert.Equal(t, want, elapsed(d))
	}
}

func TestWrapRunsKeepsStylesAcrossRows(t *testing.T) {
	th := testTheme()
	rr := wrapRuns([]span{{"plain ", th.base}, {"bold words here", th.bold}, {" tail", th.base}}, 12, nil, nil)
	assert.Equal(t, []string{"plain bold", "words here", "tail"}, lines(rr))
	assert.Equal(t, th.bold, rr[1][0].st)
}

func TestExpandedToolDoesNotRepeatItsNote(t *testing.T) {
	e := &agent.Entry{Kind: agent.EntryTool, Tool: &agent.ToolActivity{
		Tool: "scale", Action: agent.Action{Verb: "scale", Object: "deploy x"}, Status: agent.ToolRefused,
		Note: `context "beta" is read-only`, Detail: `context "beta" is read-only`,
	}}
	out := strings.Join(renderLines(e, 60, func(o *renderOpts) { o.expand = true }), "\n")
	assert.Equal(t, 1, strings.Count(out, `"beta" is read-only`))

	e.Tool.Detail = "more to say\n" + e.Tool.Note
	out = strings.Join(renderLines(e, 60, func(o *renderOpts) { o.expand = true }), "\n")
	assert.Contains(t, out, "more to say")
}
