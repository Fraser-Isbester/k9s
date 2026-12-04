// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
)

// agentPreset is how much of the screen the panel asks for.
type agentPreset int

const (
	presetNarrow agentPreset = iota
	presetWide
	presetFull
	numPresets

	narrowMinCols  = 44
	narrowPercent  = 35
	wideMinCols    = 60
	widePercent    = 50
	minContentCols = 60
)

func (p agentPreset) String() string {
	switch p {
	case presetNarrow:
		return "narrow"
	case presetWide:
		return "wide"
	default:
		return "full"
	}
}

// panelCols returns how many columns of total the panel takes, and whether it
// takes them all because what is left for the view would be too narrow.
func panelCols(total int, p agentPreset) (cols int, takeover bool) {
	switch p {
	case presetNarrow:
		cols = max(narrowMinCols, total*narrowPercent/100)
	case presetWide:
		cols = max(wideMinCols, total*widePercent/100)
	case presetFull:
		return total, true
	}
	if total-cols < minContentCols {
		return total, true
	}

	return cols, false
}

// agentSplit lays the views and the agent panel side by side. The views are
// resized, never covered. When the panel is hidden, the views take everything.
type agentSplit struct {
	*tview.Box

	content    tview.Primitive
	panel      tview.Primitive
	shown      bool
	preset     agentPreset
	panelFocus bool
	// moved is called when a click hands the focus from one side to the other.
	moved func(toPanel bool)
}

func newAgentSplit(content, panel tview.Primitive) *agentSplit {
	return &agentSplit{Box: tview.NewBox(), content: content, panel: panel}
}

// takeover tells whether the panel covers the views right now.
func (s *agentSplit) takeover() bool {
	if !s.shown || s.panel == nil {
		return false
	}
	_, _, w, _ := s.GetRect()
	_, t := panelCols(w, s.preset)

	return t
}

// Width returns the columns the panel has, 0 when it is hidden.
func (s *agentSplit) Width() int {
	if !s.shown {
		return 0
	}
	_, _, w, _ := s.GetRect()
	c, _ := panelCols(w, s.preset)

	return c
}

// Draw sizes the two sides from the room there is, then draws them.
func (s *agentSplit) Draw(screen tcell.Screen) {
	x, y, w, h := s.GetRect()
	switch {
	case !s.shown || s.panel == nil:
		s.content.SetRect(x, y, w, h)
		s.content.Draw(screen)
	case s.takeover():
		s.panel.SetRect(x, y, w, h)
		s.panel.Draw(screen)
	default:
		pw, _ := panelCols(w, s.preset)
		s.content.SetRect(x, y, w-pw, h)
		s.content.Draw(screen)
		s.panel.SetRect(x+w-pw, y, pw, h)
		s.panel.Draw(screen)
	}
}

// Focus gives the focus to the side that had it last.
func (s *agentSplit) Focus(delegate func(p tview.Primitive)) {
	if s.shown && s.panel != nil && (s.panelFocus || s.takeover()) {
		delegate(s.panel)

		return
	}
	delegate(s.content)
}

// HasFocus tells whether either side has the focus.
func (s *agentSplit) HasFocus() bool {
	return s.content.HasFocus() || (s.panel != nil && s.panel.HasFocus())
}

// InputHandler passes keys to the side that has the focus.
func (s *agentSplit) InputHandler() func(*tcell.EventKey, func(tview.Primitive)) {
	return s.WrapInputHandler(func(evt *tcell.EventKey, setFocus func(tview.Primitive)) {
		for _, p := range []tview.Primitive{s.panel, s.content} {
			if p != nil && p.HasFocus() {
				if h := p.InputHandler(); h != nil {
					h(evt, setFocus)
				}

				return
			}
		}
	})
}

// MouseHandler passes the mouse to the side under it.
func (s *agentSplit) MouseHandler() func(tview.MouseAction, *tcell.EventMouse, func(tview.Primitive)) (bool, tview.Primitive) {
	return s.WrapMouseHandler(func(action tview.MouseAction, evt *tcell.EventMouse, setFocus func(tview.Primitive)) (bool, tview.Primitive) {
		if !s.InRect(evt.Position()) {
			return false, nil
		}
		sides := []tview.Primitive{s.content}
		if s.shown && s.panel != nil {
			sides = []tview.Primitive{s.panel, s.content}
			if s.takeover() {
				sides = sides[:1]
			}
		}
		for _, p := range sides {
			if consumed, capture := p.MouseHandler()(action, evt, setFocus); consumed {
				if action == tview.MouseLeftClick && s.shown {
					toPanel := p == s.panel
					changed := s.panelFocus != toPanel
					s.panelFocus = toPanel
					if changed && s.moved != nil {
						s.moved(toPanel)
					}
				}

				return true, capture
			}
		}

		return false, nil
	})
}
