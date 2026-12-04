// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"strings"
	"testing"

	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stripe is a view that fills its rect with one letter.
type stripe struct {
	*tview.Box
	ch      rune
	focused bool
	keys    []tcell.Key
}

func newStripe(ch rune) *stripe { return &stripe{Box: tview.NewBox(), ch: ch} }

func (s *stripe) Draw(screen tcell.Screen) {
	x, y, w, h := s.GetRect()
	for j := range h {
		for i := range w {
			screen.SetContent(x+i, y+j, s.ch, nil, tcell.StyleDefault)
		}
	}
}

func (s *stripe) Focus(func(tview.Primitive)) { s.focused = true }
func (s *stripe) Blur()                       { s.focused = false }
func (s *stripe) HasFocus() bool              { return s.focused }
func (s *stripe) InputHandler() func(*tcell.EventKey, func(tview.Primitive)) {
	return func(e *tcell.EventKey, _ func(tview.Primitive)) { s.keys = append(s.keys, e.Key()) }
}

func TestPanelCols(t *testing.T) {
	uu := map[string]struct {
		total    int
		preset   agentPreset
		cols     int
		takeover bool
	}{
		"200 narrow": {200, presetNarrow, 70, false},
		"160 narrow": {160, presetNarrow, 56, false},
		"120 narrow": {120, presetNarrow, 44, false},
		"104 narrow": {104, presetNarrow, 44, false},
		"103 narrow": {103, presetNarrow, 103, true},
		"80 narrow":  {80, presetNarrow, 80, true},
		"200 wide":   {200, presetWide, 100, false},
		"160 wide":   {160, presetWide, 80, false},
		"120 wide":   {120, presetWide, 60, false},
		"119 wide":   {119, presetWide, 119, true},
		"80 wide":    {80, presetWide, 80, true},
		"200 full":   {200, presetFull, 200, true},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			cols, take := panelCols(u.total, u.preset)
			assert.Equal(t, u.cols, cols)
			assert.Equal(t, u.takeover, take)
		})
	}
}

func splitRows(t *testing.T, s *agentSplit, w, h int) []string {
	t.Helper()

	return drawLines(t, s, w, h)
}

func TestSplitWithoutPanelIsTheContent(t *testing.T) {
	c := newStripe('c')
	s := newAgentSplit(c, nil)
	s.shown = true
	rows := splitRows(t, s, 20, 3)
	assert.Equal(t, strings.Repeat("c", 20), rows[0])
	assert.False(t, s.takeover())
	s.Focus(func(p tview.Primitive) { assert.Same(t, c, p) })
}

func TestSplitHiddenGivesAllToContent(t *testing.T) {
	c, p := newStripe('c'), newStripe('p')
	s := newAgentSplit(c, p)
	rows := splitRows(t, s, 120, 4)
	assert.Equal(t, strings.Repeat("c", 120), rows[0])
	assert.Zero(t, s.Width())
}

func TestSplitDividesTheRoom(t *testing.T) {
	uu := map[string]struct {
		w, h       int
		panel, all int
	}{
		"200x50": {200, 50, 70, 200},
		"160x45": {160, 45, 56, 160},
		"120x35": {120, 35, 44, 120},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			c, p := newStripe('c'), newStripe('p')
			s := newAgentSplit(c, p)
			s.shown = true
			rows := splitRows(t, s, u.w, u.h)
			want := strings.Repeat("c", u.all-u.panel) + strings.Repeat("p", u.panel)
			assert.Equal(t, want, rows[0])
			assert.Equal(t, want, rows[u.h-1])
			assert.Equal(t, u.panel, s.Width())
			assert.False(t, s.takeover())
		})
	}
}

func TestSplitTakesOverSmallScreens(t *testing.T) {
	c, p := newStripe('c'), newStripe('p')
	s := newAgentSplit(c, p)
	s.shown = true
	rows := splitRows(t, s, 80, 24)
	assert.Equal(t, strings.Repeat("p", 80), rows[0])
	assert.True(t, s.takeover())
	assert.Equal(t, 80, s.Width())
}

func TestSplitFullPreset(t *testing.T) {
	c, p := newStripe('c'), newStripe('p')
	s := newAgentSplit(c, p)
	s.shown, s.preset = true, presetFull
	rows := splitRows(t, s, 200, 10)
	assert.Equal(t, strings.Repeat("p", 200), rows[0])
}

func TestSplitFocusFollowsTheLastSide(t *testing.T) {
	c, p := newStripe('c'), newStripe('p')
	s := newAgentSplit(c, p)
	s.SetRect(0, 0, 160, 40)

	var got tview.Primitive
	set := func(x tview.Primitive) { got = x }

	s.Focus(set)
	assert.Same(t, c, got, "hidden panel never takes the focus")

	s.shown = true
	s.Focus(set)
	assert.Same(t, c, got, "panel shown but not focused: content keeps it")

	s.panelFocus = true
	s.Focus(set)
	assert.Same(t, p, got)

	s.panelFocus = false
	s.SetRect(0, 0, 80, 24)
	s.Focus(set)
	assert.Same(t, p, got, "in takeover the panel has to take it")
}

func TestSplitKeysGoToTheFocusedSide(t *testing.T) {
	c, p := newStripe('c'), newStripe('p')
	s := newAgentSplit(c, p)
	s.shown = true
	c.focused = true
	h := s.InputHandler()
	h(tcell.NewEventKey(tcell.KeyUp, 0, tcell.ModNone), func(tview.Primitive) {})
	assert.Equal(t, []tcell.Key{tcell.KeyUp}, c.keys)
	assert.Empty(t, p.keys)

	c.focused, p.focused = false, true
	h(tcell.NewEventKey(tcell.KeyDown, 0, tcell.ModNone), func(tview.Primitive) {})
	assert.Equal(t, []tcell.Key{tcell.KeyDown}, p.keys)
	assert.True(t, s.HasFocus())
}

func TestSplitIsDrawnOnASimulationScreen(t *testing.T) {
	scr := tcell.NewSimulationScreen("UTF-8")
	require.NoError(t, scr.Init())
	defer scr.Fini()
	scr.SetSize(120, 35)

	e := newPanelEnv(t)
	c := newStripe('c')
	s := newAgentSplit(c, e.p)
	s.shown = true
	s.SetRect(0, 0, 120, 35)
	s.Draw(scr)
	scr.Show()

	cells, w, _ := scr.GetContents()
	assert.Equal(t, 'c', cells[0].Runes[0])
	assert.Equal(t, 'c', cells[75].Runes[0])
	assert.Equal(t, '┌', cells[76].Runes[0])
	assert.Equal(t, '┐', cells[w-1].Runes[0])
}
