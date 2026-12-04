// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"strings"
	"time"
	"unicode"

	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
	"github.com/mattn/go-runewidth"
)

const (
	inputMaxRows    = 5
	inputMaxRunes   = 20000
	inputHistoryMax = 100
	// pasteGap is the longest time between two keys of a paste. A person
	// does not type that fast, so an Enter that follows a key this closely is
	// part of the text, not a request to send it.
	pasteGap = 8 * time.Millisecond
)

// agentInput is the box the user types a message in. It grows to a few rows,
// remembers what was sent, and takes a paste of several lines.
type agentInput struct {
	*tview.Box

	buf    []rune
	cur    int
	top    int // first visible row
	width  int // columns the text is laid out in, as of the last draw
	hist   []string
	pos    int // position in hist while browsing, len(hist) when not
	draft  string
	last   time.Time
	clock  func() time.Time
	submit func(text string)

	theme       *agentTheme
	prefix      string
	placeholder string
	disabled    bool
	hint        string // shown instead of the placeholder while disabled
}

func newAgentInput(th *agentTheme, noIcons bool) *agentInput {
	in := &agentInput{
		Box:    tview.NewBox(),
		clock:  time.Now,
		theme:  th,
		prefix: "❯ ",
	}
	if noIcons {
		in.prefix = "> "
	}
	in.SetBackgroundColor(tcell.ColorDefault)

	return in
}

// Text returns what was typed.
func (in *agentInput) Text() string { return string(in.buf) }

// SetText replaces the text and puts the cursor after it.
func (in *agentInput) SetText(s string) {
	in.buf = []rune(ui.PlainText(s))
	if len(in.buf) > inputMaxRunes {
		in.buf = in.buf[:inputMaxRunes]
	}
	in.cur = len(in.buf)
	in.top = 0
}

// Clear empties the input.
func (in *agentInput) Clear() {
	in.buf, in.cur, in.top = nil, 0, 0
	in.pos, in.draft = len(in.hist), ""
}

// Remember adds a sent message to the history, unless it repeats the last one.
func (in *agentInput) Remember(s string) {
	if s != "" && (len(in.hist) == 0 || in.hist[len(in.hist)-1] != s) {
		in.hist = append(in.hist, s)
		if len(in.hist) > inputHistoryMax {
			in.hist = in.hist[len(in.hist)-inputHistoryMax:]
		}
	}
	in.pos = len(in.hist)
}

// History returns what was sent, oldest first.
func (in *agentInput) History() []string { return append([]string(nil), in.hist...) }

// Rows returns how many rows the input needs for a box width columns wide.
func (in *agentInput) Rows(width int) int {
	return min(max(len(in.layout(in.textWidth(width))), 1), inputMaxRows)
}

func (in *agentInput) textWidth(width int) int {
	return max(width-runewidth.StringWidth(in.prefix), 4)
}

// seg is a piece of the buffer shown on one row.
type seg struct{ from, to int }

// layout breaks the buffer into rows: at newlines, and where a line is wider
// than w. Every row ends where the next begins, or at a newline.
func (in *agentInput) layout(w int) []seg {
	var out []seg
	start, col := 0, 0
	for i, r := range in.buf {
		if r == '\n' {
			out = append(out, seg{start, i})
			start, col = i+1, 0

			continue
		}
		rw := max(runewidth.RuneWidth(r), 0)
		if col+rw > w {
			out = append(out, seg{start, i})
			start, col = i, 0
		}
		col += rw
	}

	return append(out, seg{start, len(in.buf)})
}

// cursorRow returns the row and column the cursor is at.
func (in *agentInput) cursorRow(rows []seg) (row, col int) {
	for i, s := range rows {
		if s.from <= in.cur {
			row = i
		}
	}
	s := rows[row]

	return row, runewidth.StringWidth(string(in.buf[s.from:min(in.cur, s.to)]))
}

func (in *agentInput) insert(rr ...rune) {
	if len(in.buf)+len(rr) > inputMaxRunes {
		return
	}
	in.buf = append(in.buf[:in.cur], append(rr, in.buf[in.cur:]...)...)
	in.cur += len(rr)
	in.pos = len(in.hist)
}

func (in *agentInput) deleteRange(from, to int) {
	if from < 0 || to > len(in.buf) || from >= to {
		return
	}
	in.buf = append(in.buf[:from], in.buf[to:]...)
	in.cur = from
	in.pos = len(in.hist)
}

func (in *agentInput) lineStart() int {
	i := in.cur
	for i > 0 && in.buf[i-1] != '\n' {
		i--
	}

	return i
}

func (in *agentInput) lineEnd() int {
	i := in.cur
	for i < len(in.buf) && in.buf[i] != '\n' {
		i++
	}

	return i
}

func (in *agentInput) wordStart() int {
	i := in.cur
	for i > 0 && unicode.IsSpace(in.buf[i-1]) {
		i--
	}
	for i > 0 && !unicode.IsSpace(in.buf[i-1]) {
		i--
	}

	return i
}

func (in *agentInput) wordEnd() int {
	i := in.cur
	for i < len(in.buf) && unicode.IsSpace(in.buf[i]) {
		i++
	}
	for i < len(in.buf) && !unicode.IsSpace(in.buf[i]) {
		i++
	}

	return i
}

func (in *agentInput) browse(delta int) {
	if len(in.hist) == 0 {
		return
	}
	if in.pos == len(in.hist) {
		in.draft = string(in.buf)
	}
	in.pos = min(max(in.pos+delta, 0), len(in.hist))
	if in.pos == len(in.hist) {
		in.SetText(in.draft)

		return
	}
	in.SetText(in.hist[in.pos])
}

// moveRow moves the cursor a row up or down. It returns false at the first or
// the last row.
func (in *agentInput) moveRow(delta int) bool {
	rows := in.layout(in.textWidth(in.width))
	r, col := in.cursorRow(rows)
	if r+delta < 0 || r+delta >= len(rows) {
		return false
	}
	t := rows[r+delta]
	in.cur = t.from
	w := 0
	for in.cur < t.to {
		rw := max(runewidth.RuneWidth(in.buf[in.cur]), 0)
		if w+rw > col {
			break
		}
		w += rw
		in.cur++
	}

	return true
}

// InputHandler handles the keys typed in the input.
func (in *agentInput) InputHandler() func(*tcell.EventKey, func(tview.Primitive)) {
	return in.WrapInputHandler(func(evt *tcell.EventKey, _ func(tview.Primitive)) {
		in.handle(evt)
	})
}

func (in *agentInput) handle(evt *tcell.EventKey) {
	now := in.clock()
	burst := !in.last.IsZero() && now.Sub(in.last) < pasteGap
	in.last = now
	if in.disabled {
		return
	}
	switch evt.Key() {
	case tcell.KeyRune:
		if evt.Modifiers()&tcell.ModAlt != 0 {
			in.altRune(evt.Rune())

			return
		}
		in.insert(evt.Rune())
	case tcell.KeyEnter:
		switch {
		case evt.Modifiers()&(tcell.ModAlt|tcell.ModShift) != 0, burst:
			in.insert('\n')
		default:
			in.send()
		}
	case tcell.KeyCtrlJ:
		in.insert('\n')
	case tcell.KeyTab:
		in.insert([]rune("    ")...)
	case tcell.KeyBackspace, tcell.KeyBackspace2:
		in.deleteRange(in.cur-1, in.cur)
	case tcell.KeyDelete:
		in.deleteRange(in.cur, in.cur+1)
	case tcell.KeyLeft:
		in.moveH(-1, evt.Modifiers())
	case tcell.KeyRight:
		in.moveH(1, evt.Modifiers())
	case tcell.KeyHome, tcell.KeyCtrlA:
		in.cur = in.lineStart()
	case tcell.KeyEnd:
		in.cur = in.lineEnd()
	case tcell.KeyCtrlW:
		in.deleteRange(in.wordStart(), in.cur)
	case tcell.KeyCtrlU:
		in.deleteRange(in.lineStart(), in.cur)
	case tcell.KeyCtrlK:
		in.deleteRange(in.cur, in.lineEnd())
	case tcell.KeyUp:
		if !in.moveRow(-1) {
			in.browse(-1)
		}
	case tcell.KeyDown:
		if !in.moveRow(1) {
			in.browse(1)
		}
	}
}

func (in *agentInput) altRune(r rune) {
	switch r {
	case 'b':
		in.cur = in.wordStart()
	case 'f':
		in.cur = in.wordEnd()
	case 'd':
		in.deleteRange(in.cur, in.wordEnd())
	}
}

func (in *agentInput) moveH(delta int, mod tcell.ModMask) {
	switch {
	case mod&(tcell.ModCtrl|tcell.ModAlt) != 0 && delta < 0:
		in.cur = in.wordStart()
	case mod&(tcell.ModCtrl|tcell.ModAlt) != 0:
		in.cur = in.wordEnd()
	default:
		in.cur = min(max(in.cur+delta, 0), len(in.buf))
	}
}

func (in *agentInput) send() {
	text := strings.TrimSpace(string(in.buf))
	if text == "" || in.submit == nil {
		return
	}
	in.submit(text)
}

// Draw draws the input, and puts the terminal cursor at the caret.
func (in *agentInput) Draw(screen tcell.Screen) {
	_, bg, _ := in.theme.base.Decompose()
	in.SetBackgroundColor(bg)
	in.DrawForSubclass(screen, in)
	x, y, w, h := in.GetInnerRect()
	if w <= 0 || h <= 0 {
		return
	}
	in.width = w
	th := in.theme
	pw := runewidth.StringWidth(in.prefix)
	tw := in.textWidth(w)
	rows := in.layout(tw)
	cr, cc := in.cursorRow(rows)
	if cr < in.top {
		in.top = cr
	}
	if cr >= in.top+h {
		in.top = cr - h + 1
	}
	in.top = max(0, min(in.top, len(rows)-h))

	pst, tst := th.user, th.base
	if in.disabled {
		pst, tst = th.dim, th.dim
	}
	printAt(screen, x, y, pw, in.prefix, pst)
	if len(in.buf) == 0 {
		in.drawHint(screen, x+pw, y, w-pw)
	}
	for i := range h {
		ri := in.top + i
		if ri >= len(rows) {
			break
		}
		printAt(screen, x+pw, y+i, tw, string(in.buf[rows[ri].from:rows[ri].to]), tst)
		if i > 0 {
			printAt(screen, x, y+i, pw, strings.Repeat(" ", pw), th.base)
		}
	}
	if in.top > 0 {
		printAt(screen, x, y, pw, "↑ ", th.dim)
	}
	if in.HasFocus() && !in.disabled {
		screen.ShowCursor(x+pw+cc, y+cr-in.top)
	}
}

func (in *agentInput) drawHint(screen tcell.Screen, x, y, w int) {
	switch {
	case in.disabled && in.hint != "":
		printAt(screen, x, y, w, in.hint, in.theme.warn)
	case in.placeholder != "":
		printAt(screen, x, y, w, in.placeholder, in.theme.dim)
	}
}

// printAt prints s on one row from x, cut with an ellipsis at w columns.
func printAt(screen tcell.Screen, x, y, w int, s string, st tcell.Style) int {
	if w <= 0 {
		return 0
	}
	if runewidth.StringWidth(s) > w {
		s = runewidth.Truncate(s, w, "…")
	}
	col := 0
	for _, r := range s {
		rw := runewidth.RuneWidth(r)
		if rw == 0 {
			continue
		}
		screen.SetContent(x+col, y, r, nil, st)
		for i := 1; i < rw; i++ {
			screen.SetContent(x+col+i, y, ' ', nil, st)
		}
		col += rw
	}

	return col
}
