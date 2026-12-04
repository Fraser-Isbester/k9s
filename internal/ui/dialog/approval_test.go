// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dialog

import (
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func approvalSpec() *ApprovalSpec {
	return &ApprovalSpec{
		Title:        "Approve scale",
		Verb:         "scale",
		Object:       "deployment default/api",
		Cluster:      "prod-us",
		ClusterColor: "#ff00ff",
		Summary:      "replicas 2 → 3",
		Detail:       "--- live\n+++ dry-run\n@@ -1 +1 @@\n-  replicas: 2\n+  replicas: 3\n",
		TrustLabel:   "Approve for prod-us",
		AddColor:     tcell.ColorGreen,
		DelColor:     tcell.ColorRed,
	}
}

type approvalEnv struct {
	d     *approvalDialog
	pages *ui.Pages
	got   []ApprovalChoice
	clock time.Time
}

func newApprovalEnv(t *testing.T, spec *ApprovalSpec) *approvalEnv {
	t.Helper()
	e := &approvalEnv{pages: ui.NewPages(), clock: time.Now()}
	e.pages.AddPage("main", ui.NewPages().Pages, true, true)
	p := ShowApproval(dialogStyles(), e.pages, spec, func(c ApprovalChoice) { e.got = append(e.got, c) })
	d, ok := p.(*approvalDialog)
	require.True(t, ok)
	e.d = d
	d.now = func() time.Time { return e.clock }
	d.armedAt = e.clock.Add(approvalArmDelay)

	return e
}

func (e *approvalEnv) key(k tcell.Key) {
	e.d.InputHandler()(tcell.NewEventKey(k, 0, tcell.ModNone), func(_ tview.Primitive) {})
}

func (e *approvalEnv) screen(t *testing.T, w, h int) string {
	t.Helper()
	s := tcell.NewSimulationScreen("UTF-8")
	require.NoError(t, s.Init())
	s.SetSize(w, h)
	e.d.SetRect(0, 0, w, h)
	e.d.Draw(s)
	s.Show()
	cells, cw, ch := s.GetContents()
	var b strings.Builder
	for y := range ch {
		for x := range cw {
			c := cells[y*cw+x]
			if len(c.Runes) == 0 || c.Runes[0] == 0 {
				b.WriteByte(' ')
			} else {
				b.WriteRune(c.Runes[0])
			}
		}
		b.WriteByte('\n')
	}

	return b.String()
}

func TestApprovalDefaultsToDeny(t *testing.T) {
	e := newApprovalEnv(t, approvalSpec())
	assert.True(t, e.pages.IsTopDialog())
	assert.Equal(t, 0, e.d.focus)
	assert.Equal(t, "Deny", e.d.buttons[e.d.focus].label)
}

func TestApprovalEnterIsIgnoredWhileArming(t *testing.T) {
	e := newApprovalEnv(t, approvalSpec())
	e.key(tcell.KeyEnter)
	assert.Empty(t, e.got)
	assert.True(t, e.pages.IsTopDialog())

	e.clock = e.clock.Add(approvalArmDelay)
	e.key(tcell.KeyEnter)
	assert.Equal(t, []ApprovalChoice{ApprovalDeny}, e.got)
	assert.False(t, e.pages.IsTopDialog())
}

func TestApprovalEscapeDeniesAtOnce(t *testing.T) {
	e := newApprovalEnv(t, approvalSpec())
	e.key(tcell.KeyEscape)
	assert.Equal(t, []ApprovalChoice{ApprovalDeny}, e.got)
	assert.Nil(t, e.pages.GetPrimitive(approvalKey))
}

func TestApprovalButtons(t *testing.T) {
	uu := map[string]struct {
		keys []tcell.Key
		want ApprovalChoice
	}{
		"deny":    {nil, ApprovalDeny},
		"approve": {[]tcell.Key{tcell.KeyTab}, ApprovalApprove},
		"trust":   {[]tcell.Key{tcell.KeyTab, tcell.KeyTab}, ApprovalTrust},
		"wrap":    {[]tcell.Key{tcell.KeyTab, tcell.KeyTab, tcell.KeyTab}, ApprovalDeny},
		"back":    {[]tcell.Key{tcell.KeyBacktab}, ApprovalTrust},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			e := newApprovalEnv(t, approvalSpec())
			e.clock = e.clock.Add(time.Second)
			for _, kk := range u.keys {
				e.key(kk)
			}
			e.key(tcell.KeyEnter)
			assert.Equal(t, []ApprovalChoice{u.want}, e.got)
		})
	}
}

func TestApprovalWithoutTrust(t *testing.T) {
	spec := approvalSpec()
	spec.TrustLabel = ""
	e := newApprovalEnv(t, spec)
	assert.Len(t, e.d.buttons, 2)
	e.clock = e.clock.Add(time.Second)
	e.key(tcell.KeyTab)
	e.key(tcell.KeyTab)
	e.key(tcell.KeyEnter)
	assert.Equal(t, []ApprovalChoice{ApprovalDeny}, e.got)
}

func TestApprovalAnswersOnce(t *testing.T) {
	e := newApprovalEnv(t, approvalSpec())
	e.clock = e.clock.Add(time.Second)
	e.key(tcell.KeyEnter)
	e.key(tcell.KeyEscape)
	assert.Len(t, e.got, 1)
}

func TestApprovalDismissDoesNotAnswer(t *testing.T) {
	e := newApprovalEnv(t, approvalSpec())
	DismissApproval(e.pages)
	assert.Empty(t, e.got)
	assert.Nil(t, e.pages.GetPrimitive(approvalKey))
}

func TestApprovalShowsWhatIsAsked(t *testing.T) {
	e := newApprovalEnv(t, approvalSpec())
	out := e.screen(t, 100, 30)
	for _, want := range []string{"Approve scale", "Cluster", "⎈ prod-us", "Object", "scale deployment default/api", "Change", "replicas 2 → 3", "+  replicas: 3", "Deny", "Approve once", "Approve for prod-us"} {
		assert.Contains(t, out, want)
	}
}

func TestApprovalClusterIsDrawnInItsColor(t *testing.T) {
	e := newApprovalEnv(t, approvalSpec())
	s := tcell.NewSimulationScreen("UTF-8")
	require.NoError(t, s.Init())
	s.SetSize(100, 30)
	e.d.SetRect(0, 0, 100, 30)
	e.d.Draw(s)
	s.Show()
	cells, cw, ch := s.GetContents()
	found := false
	for y := range ch {
		for x := range cw {
			c := cells[y*cw+x]
			if len(c.Runes) > 0 && c.Runes[0] == 'p' {
				fg, _, _ := c.Style.Decompose()
				if fg == tcell.GetColor("#ff00ff") {
					found = true
				}
			}
		}
	}
	assert.True(t, found, "cluster not drawn in its color")
}

func TestApprovalFitsSmallScreens(t *testing.T) {
	spec := approvalSpec()
	spec.Detail = strings.Repeat("+ a very long line of a manifest that does not fit in any terminal width we use\n", 80)
	for _, sz := range [][2]int{{80, 24}, {60, 20}, {40, 14}} {
		e := newApprovalEnv(t, spec)
		out := e.screen(t, sz[0], sz[1])
		assert.Contains(t, out, "Deny", "%v", sz)
		assert.Contains(t, out, "…", "%v", sz)
		assert.LessOrEqual(t, len(strings.Split(strings.TrimRight(out, "\n"), "\n")), sz[1])
	}
}

func TestApprovalScrollsLongDetail(t *testing.T) {
	spec := approvalSpec()
	var b strings.Builder
	for i := range 100 {
		b.WriteString("+ line " + strings.Repeat("x", i%7) + "\n")
	}
	spec.Detail = b.String()
	e := newApprovalEnv(t, spec)
	_ = e.screen(t, 80, 24)
	assert.Zero(t, e.d.scroll)
	e.key(tcell.KeyPgDn)
	assert.Positive(t, e.d.scroll)
	e.key(tcell.KeyEnd)
	assert.Equal(t, len(e.d.lines)-e.d.rows, e.d.scroll)
	e.key(tcell.KeyHome)
	assert.Zero(t, e.d.scroll)
}

func TestApprovalStripsControlCharacters(t *testing.T) {
	spec := approvalSpec()
	spec.Object = "deployment\x1b[2J default/api\x1f"
	spec.Detail = "+ \x1b]0;pwned\x07ok"
	e := newApprovalEnv(t, spec)
	out := e.screen(t, 100, 30)
	assert.Contains(t, out, "deployment default/api")
	assert.Contains(t, out, "+ ok")
	assert.NotContains(t, out, "pwned")
}

func TestApprovalMouse(t *testing.T) {
	e := newApprovalEnv(t, approvalSpec())
	_ = e.screen(t, 100, 30)
	e.clock = e.clock.Add(time.Second)
	b := e.d.buttons[1]
	ev := tcell.NewEventMouse(b.x+1, b.y, tcell.Button1, tcell.ModNone)
	e.d.MouseHandler()(tview.MouseLeftClick, ev, func(tview.Primitive) {})
	assert.Equal(t, []ApprovalChoice{ApprovalApprove}, e.got)
}

func dialogStyles() *config.Dialog {
	d := config.NewStyles().Dialog()

	return &d
}
