// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"strconv"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
	"github.com/mattn/go-runewidth"
)

const (
	// maxTranscriptEntries and maxTranscriptBytes bound what the panel keeps to
	// draw. The conversation keeps its own history.
	maxTranscriptEntries = 500
	maxTranscriptBytes   = 512 * 1024
)

type tblock struct {
	e     agent.Entry
	rows  []row
	start int // index of the first row in the transcript
}

// agentTranscript draws the entries of a conversation. It lays them out when
// they change or when the width does, not when it draws, and follows the end
// of the text until the user scrolls up.
type agentTranscript struct {
	*tview.Box

	th      *agentTheme
	opts    renderOpts
	intro   func(width int) []row
	head    []row
	blocks  []*tblock
	flat    []row
	off     int
	follow  bool
	height  int
	dropped int
	bytes   int
}

func newAgentTranscript(th *agentTheme, noIcons bool, tag clusterTag) *agentTranscript {
	t := &agentTranscript{
		Box:    tview.NewBox(),
		th:     th,
		follow: true,
		opts:   renderOpts{noIcons: noIcons, cluster: tag, width: 40},
	}
	t.SetBackgroundColor(tcell.ColorDefault)

	return t
}

func (t *agentTranscript) render(e *agent.Entry) []row {
	o := t.opts

	return renderEntry(e, t.th, &o)
}

func gapBetween(a, b *agent.Entry) bool {
	return !(a.Kind == agent.EntryTool && b.Kind == agent.EntryTool)
}

// rebuild lays the blocks one after the other.
func (t *agentTranscript) rebuild() {
	t.flat = t.flat[:0]
	if t.intro != nil {
		t.head = t.intro(t.opts.width)
		t.flat = append(t.flat, t.head...)
	}
	if t.dropped > 0 {
		if len(t.flat) > 0 {
			t.flat = append(t.flat, row{})
		}
		t.flat = append(t.flat, row{{"… " + strconv.Itoa(t.dropped) + " earlier entries are not shown", t.th.dim}})
	}
	for i, b := range t.blocks {
		if len(t.flat) > 0 && (i == 0 || gapBetween(&t.blocks[i-1].e, &b.e)) {
			t.flat = append(t.flat, row{})
		}
		b.start = len(t.flat)
		t.flat = append(t.flat, b.rows...)
	}
}

// rerender lays out every entry again: the width, the style or the detail changed.
func (t *agentTranscript) rerender() {
	for _, b := range t.blocks {
		b.rows = t.render(&b.e)
	}
	t.rebuild()
}

// Add appends an entry.
func (t *agentTranscript) Add(e *agent.Entry) {
	b := &tblock{e: *e}
	b.rows = t.render(&b.e)
	t.blocks = append(t.blocks, b)
	t.bytes += len(e.Text)
	if t.trim() || len(t.blocks) == 1 {
		t.rebuild()

		return
	}
	if n := len(t.blocks); n > 1 {
		if gapBetween(&t.blocks[n-2].e, &b.e) {
			t.flat = append(t.flat, row{})
		}
	} else if len(t.flat) > 0 {
		t.flat = append(t.flat, row{})
	}
	b.start = len(t.flat)
	t.flat = append(t.flat, b.rows...)
}

func (t *agentTranscript) trim() bool {
	cut := false
	for len(t.blocks) > 1 && (len(t.blocks) > maxTranscriptEntries || t.bytes > maxTranscriptBytes) {
		t.bytes -= len(t.blocks[0].e.Text)
		t.blocks = t.blocks[1:]
		t.dropped++
		cut = true
	}

	return cut
}

func (t *agentTranscript) find(id int) *tblock {
	for i := len(t.blocks) - 1; i >= 0; i-- {
		if t.blocks[i].e.ID == id {
			return t.blocks[i]
		}
	}

	return nil
}

func (t *agentTranscript) refresh(b *tblock) {
	b.rows = t.render(&b.e)
	if b == t.blocks[len(t.blocks)-1] {
		t.flat = append(t.flat[:b.start], b.rows...)

		return
	}
	t.rebuild()
}

// Append adds text to an entry. Only that entry is laid out again.
func (t *agentTranscript) Append(id int, text string) {
	b := t.find(id)
	if b == nil {
		return
	}
	b.e.Text += text
	t.bytes += len(text)
	t.refresh(b)
}

// Update replaces an entry.
func (t *agentTranscript) Update(e *agent.Entry) {
	b := t.find(e.ID)
	if b == nil {
		return
	}
	t.bytes += len(e.Text) - len(b.e.Text)
	b.e = *e
	t.refresh(b)
}

// Reset forgets the entries.
func (t *agentTranscript) Reset() {
	t.blocks, t.dropped, t.bytes = nil, 0, 0
	t.follow, t.off = true, 0
	t.rebuild()
}

// Spin moves the spinner of the calls that are running.
func (t *agentTranscript) Spin(n int) {
	if t.opts.spin == n {
		return
	}
	t.opts.spin = n
	changed := false
	for _, b := range t.blocks {
		if b.e.Tool != nil && b.e.Tool.Status == agent.ToolRunning {
			b.rows = t.render(&b.e)
			changed = true
		}
	}
	if changed {
		t.rebuild()
	}
}

// SetExpand shows or hides the detail of the calls.
// The view stays on what its first row shows, which moves as the rows grow or shrink.
func (t *agentTranscript) SetExpand(on bool) {
	if t.opts.expand == on {
		return
	}
	t.opts.expand = on
	if t.height == 0 {
		t.rerender()

		return
	}
	id, delta, ok := t.topAnchor()
	t.rerender()
	if !ok {
		return
	}
	b := t.find(id)
	if b == nil {
		return
	}
	maxOff := max(len(t.flat)-t.height, 0)
	t.off = min(b.start+min(delta, len(b.rows)), maxOff)
	t.follow = t.off >= maxOff
}

// topAnchor tells which entry the first visible row belongs to, and how many rows into it.
func (t *agentTranscript) topAnchor() (id, delta int, ok bool) {
	off := t.off
	if t.follow {
		off = max(len(t.flat)-t.height, 0)
	}
	for i := len(t.blocks) - 1; i >= 0; i-- {
		if b := t.blocks[i]; b.start <= off {
			return b.e.ID, off - b.start, true
		}
	}

	return 0, 0, false
}

// Rows returns the text of every row, for tests.
func (t *agentTranscript) Rows() []string {
	out := make([]string, len(t.flat))
	for i, r := range t.flat {
		out[i] = r.String()
	}

	return out
}

// ScrollBy moves the view. Scrolling up stops following the end.
func (t *agentTranscript) ScrollBy(n int) {
	maxOff := max(len(t.flat)-t.height, 0)
	if t.follow {
		t.off = maxOff
	}
	t.off = min(max(t.off+n, 0), maxOff)
	t.follow = t.off >= maxOff
}

// ScrollEnd shows the end and follows it.
func (t *agentTranscript) ScrollEnd() {
	t.follow = true
}

// Following tells whether the view sticks to the end.
func (t *agentTranscript) Following() bool { return t.follow }

// Page returns how far a page scrolls.
func (t *agentTranscript) Page() int { return max(t.height-1, 1) }

// Draw draws the visible rows.
func (t *agentTranscript) Draw(screen tcell.Screen) {
	_, bg, _ := t.th.base.Decompose()
	t.SetBackgroundColor(bg)
	t.DrawForSubclass(screen, t)
	x, y, w, h := t.GetInnerRect()
	if w <= 0 || h <= 0 {
		return
	}
	if w != t.opts.width {
		t.opts.width = w
		t.rerender()
	}
	t.height = h
	maxOff := max(len(t.flat)-h, 0)
	if t.follow {
		t.off = maxOff
	}
	t.off = min(max(t.off, 0), maxOff)

	for i := range h {
		clearRow(screen, x, y+i, w, t.th.base)
		if t.off+i >= len(t.flat) {
			continue
		}
		col := 0
		for _, s := range t.flat[t.off+i] {
			col += printAt(screen, x+col, y+i, w-col, s.text, s.st)
		}
	}
	if !t.follow && t.off < maxOff {
		msg := " ↓ " + strconv.Itoa(len(t.flat)-t.off-h) + " more · Ctrl-E "
		if t.opts.noIcons {
			msg = " " + strconv.Itoa(len(t.flat)-t.off-h) + " more · Ctrl-E "
		}
		st := t.th.warn.Reverse(true)
		printAt(screen, x+max(w-runewidth.StringWidth(msg), 0), y+h-1, w, msg, st)
	}
}

func clearRow(screen tcell.Screen, x, y, w int, st tcell.Style) {
	for i := range w {
		screen.SetContent(x+i, y, ' ', nil, st)
	}
}

// MouseHandler scrolls with the wheel.
func (t *agentTranscript) MouseHandler() func(tview.MouseAction, *tcell.EventMouse, func(tview.Primitive)) (bool, tview.Primitive) {
	return t.WrapMouseHandler(func(action tview.MouseAction, _ *tcell.EventMouse, _ func(tview.Primitive)) (bool, tview.Primitive) {
		switch action {
		case tview.MouseScrollUp:
			t.ScrollBy(-3)
			return true, nil
		case tview.MouseScrollDown:
			t.ScrollBy(3)
			return true, nil
		}

		return false, nil
	})
}
