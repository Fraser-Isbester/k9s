// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
	"github.com/mattn/go-runewidth"
)

const (
	maxToolDetailLines = 40
	toolIndent         = 2
	detailIndent       = 4
)

var (
	spinnerFrames      = []string{"⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"}
	spinnerFramesASCII = []string{"|", "/", "-", "\\"}
)

// agentTheme holds the styles the transcript is drawn with. They are derived
// from the skin, so that the panel follows it, light or dark.
type agentTheme struct {
	base, dim, bold, code, heading   tcell.Style
	user, mark, verb, write          tcell.Style
	ok, failed, running, waiting     tcell.Style
	canceled, info, warn, errorStyle tcell.Style
	cluster                          tcell.Color
	add, del                         tcell.Color
}

func newAgentTheme(s *config.Styles) *agentTheme {
	bg := s.BgColor()
	st := func(c tcell.Color) tcell.Style { return tcell.StyleDefault.Foreground(c).Background(bg) }
	fr, vw := s.Frame(), s.Views()
	text := vw.Log.FgColor.Color()
	if text == tcell.ColorDefault {
		text = s.FgColor()
	}
	base := st(text)

	return &agentTheme{
		base:       base,
		dim:        base.Dim(true),
		bold:       base.Bold(true),
		code:       st(vw.Yaml.ValueColor.Color()),
		heading:    st(fr.Title.FgColor.Color()).Bold(true),
		user:       st(s.Prompt().FgColor.Color()).Bold(true),
		mark:       st(fr.Menu.KeyColor.Color()),
		verb:       st(fr.Menu.KeyColor.Color()).Bold(true),
		write:      st(fr.Status.PendingColor.Color()).Bold(true),
		ok:         st(fr.Status.NewColor.Color()),
		failed:     st(fr.Status.ErrorColor.Color()),
		running:    st(fr.Status.HighlightColor.Color()),
		waiting:    st(fr.Status.PendingColor.Color()).Bold(true),
		canceled:   base.Dim(true),
		info:       base.Dim(true),
		warn:       st(fr.Status.PendingColor.Color()),
		errorStyle: st(fr.Status.ErrorColor.Color()),
		cluster:    fr.Menu.KeyColor.Color(),
		add:        fr.Status.NewColor.Color(),
		del:        fr.Status.ErrorColor.Color(),
	}
}

// twoSpaces is the indent of an entry body.
const twoSpaces = "  "

// span is a run of text, with no line breaks, in one style.
type span struct {
	text string
	st   tcell.Style
}

// row is a line of the screen.
type row []span

func (r row) width() int {
	w := 0
	for _, s := range r {
		w += runewidth.StringWidth(s.text)
	}

	return w
}

func (r row) String() string {
	var b strings.Builder
	for _, s := range r {
		b.WriteString(s.text)
	}

	return b.String()
}

// clusterTag tells how a cluster is shown: the label, and its color if it has one.
type clusterTag func(contextName string) (label string, color tcell.Color)

// renderOpts tune how an entry is drawn.
type renderOpts struct {
	width   int
	expand  bool
	noIcons bool
	spin    int
	cluster clusterTag
}

func (o *renderOpts) tag(contextName string) (label string, color tcell.Color) {
	if o.cluster == nil {
		return contextName, tcell.ColorDefault
	}

	return o.cluster(contextName)
}

func (o *renderOpts) spinner() string {
	ff := spinnerFrames
	if o.noIcons {
		ff = spinnerFramesASCII
	}

	return ff[o.spin%len(ff)]
}

func (o *renderOpts) icon(fancy, plain string) string {
	if o.noIcons {
		return plain
	}

	return fancy
}

// renderEntry returns the rows of an entry, each at most o.width columns wide.
// Text of the model, of tools and of clusters is never interpreted: the rows
// hold it as is, and a color tag in it is shown as typed.
func renderEntry(e *agent.Entry, th *agentTheme, o *renderOpts) []row {
	if o.width < 8 {
		o.width = 8
	}
	switch e.Kind {
	case agent.EntryUser:
		return renderUser(e, th, o)
	case agent.EntryAssistant:
		return renderAssistant(e, th, o)
	case agent.EntryTool:
		return renderTool(e, th, o)
	default:
		return renderNotice(e, th, o)
	}
}

func prefixed(first, rest span, body []row) []row {
	out := make([]row, 0, len(body))
	for i, r := range body {
		p := rest
		if i == 0 {
			p = first
		}
		if len(r) == 0 {
			out = append(out, r)

			continue
		}
		out = append(out, append(row{p}, r...))
	}

	return out
}

func renderUser(e *agent.Entry, th *agentTheme, o *renderOpts) []row {
	body := wrapPlain(ui.PlainText(e.Text), th.bold, o.width-2)
	mark := o.icon("❯ ", "> ")

	return prefixed(span{mark, th.user}, span{twoSpaces, th.base}, body)
}

func renderNotice(e *agent.Entry, th *agentTheme, o *renderOpts) []row {
	mark, st := o.icon("· ", "- "), th.info
	switch e.Level {
	case agent.NoticeWarn:
		mark, st = o.icon("▲ ", "! "), th.warn
	case agent.NoticeError:
		mark, st = o.icon("✗ ", "x "), th.errorStyle
	}
	text := ui.PlainText(e.Text)
	if strings.HasPrefix(text, "── ") || strings.HasPrefix(text, "-- ") || strings.HasPrefix(text, "◉ ") {
		return wrapPlain(text, st, o.width)
	}
	body := wrapPlain(text, st, o.width-2)

	return prefixed(span{mark, st}, span{twoSpaces, th.base}, body)
}

func renderAssistant(e *agent.Entry, th *agentTheme, o *renderOpts) []row {
	text := ui.PlainText(e.Text)
	if strings.TrimSpace(text) == "" {
		return []row{{span{o.icon("▍", "|"), th.dim}}}
	}
	var (
		out     []row
		inFence bool
		blank   bool
	)
	for _, ln := range strings.Split(strings.TrimRight(text, "\n"), "\n") {
		trim := strings.TrimSpace(ln)
		switch {
		case strings.HasPrefix(trim, "```"):
			inFence = !inFence
			blank = false

			continue
		case inFence:
			out = append(out, codeRows(ln, th, o.width-2)...)
			blank = false
		case trim == "":
			if !blank && len(out) > 0 {
				out = append(out, row{})
			}
			blank = true
		default:
			out = append(out, markdownRows(ln, th, o)...)
			blank = false
		}
	}

	return prefixed(span{twoSpaces, th.base}, span{twoSpaces, th.base}, out)
}

// codeRows shows a line of a code block as is, breaking it where it does not
// fit. The gutter marks it as code.
func codeRows(ln string, th *agentTheme, width int) []row {
	gutter := span{"│ ", th.dim}
	if width < 4 {
		return []row{{gutter, {ln, th.code}}}
	}
	parts := hardWrap(ln, width-2)
	out := make([]row, 0, len(parts))
	for _, p := range parts {
		out = append(out, row{gutter, {p, th.code}})
	}

	return out
}

func markdownRows(ln string, th *agentTheme, o *renderOpts) []row {
	width := o.width - 2
	indent := len(ln) - len(strings.TrimLeft(ln, " "))
	trim := strings.TrimSpace(ln)
	switch {
	case isRule(trim):
		return []row{{span{strings.Repeat("─", min(width, 32)), th.dim}}}
	case strings.HasPrefix(trim, "|"):
		return codeTable(trim, th, width)
	case strings.HasPrefix(trim, "#"):
		h := strings.TrimSpace(strings.TrimLeft(trim, "#"))
		if h != "" && len(trim)-len(strings.TrimLeft(trim, "#")) <= 6 {
			return wrapRuns(inline(h, th, th.heading), width, nil, nil)
		}
	case strings.HasPrefix(trim, ">"):
		q := strings.TrimSpace(strings.TrimPrefix(trim, ">"))
		bar := span{o.icon("▎ ", "| "), th.dim}

		return wrapRuns(inline(q, th, th.dim), width, row{bar}, row{bar})
	}
	if mark, rest, ok := listItem(trim); ok {
		pad := span{strings.Repeat(" ", min(indent, width/3)), th.base}
		bullet := span{mark, th.mark}
		if !strings.ContainsAny(mark[:1], "•-*+") || mark[:1] != "•" {
			bullet = span{mark, th.dim}
		}
		hang := span{strings.Repeat(" ", runewidth.StringWidth(mark)), th.base}

		return wrapRuns(inline(rest, th, th.base), width, row{pad, bullet}, row{pad, hang})
	}

	return wrapRuns(inline(trim, th, th.base), width, nil, nil)
}

func codeTable(ln string, th *agentTheme, width int) []row {
	parts := hardWrap(ln, width)
	out := make([]row, 0, len(parts))
	for _, p := range parts {
		out = append(out, row{{p, th.base}})
	}

	return out
}

func isRule(s string) bool {
	if len(s) < 3 {
		return false
	}
	c := s[0]
	if c != '-' && c != '*' && c != '_' {
		return false
	}

	return strings.Trim(s, string(c)) == ""
}

// listItem recognizes "- x", "* x", "+ x", "1. x" and "1) x".
func listItem(s string) (mark, rest string, ok bool) {
	if len(s) > 2 && (s[0] == '-' || s[0] == '*' || s[0] == '+') && s[1] == ' ' {
		return "• ", strings.TrimSpace(s[2:]), true
	}
	i := 0
	for i < len(s) && i < 3 && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i > 0 && i+1 < len(s) && (s[i] == '.' || s[i] == ')') && s[i+1] == ' ' {
		return s[:i+1] + " ", strings.TrimSpace(s[i+2:]), true
	}

	return "", "", false
}

// inline splits a line into runs: **bold** and `code`. Markers that are not
// closed are text.
func inline(s string, th *agentTheme, base tcell.Style) []span {
	var (
		out []span
		cur strings.Builder
	)
	flush := func(st tcell.Style) {
		if cur.Len() > 0 {
			out = append(out, span{cur.String(), st})
			cur.Reset()
		}
	}
	rr := []rune(s)
	for i := 0; i < len(rr); i++ {
		switch {
		case rr[i] == '`':
			if j := indexRune(rr, '`', i+1); j > i+1 {
				flush(base)
				out = append(out, span{string(rr[i+1 : j]), th.code})
				i = j

				continue
			}
		case rr[i] == '*' && i+1 < len(rr) && rr[i+1] == '*':
			if j := indexPair(rr, "**", i+2); j > i+2 {
				flush(base)
				out = append(out, span{string(rr[i+2 : j]), base.Bold(true)})
				i = j + 1

				continue
			}
		}
		cur.WriteRune(rr[i])
	}
	flush(base)

	return out
}

func indexRune(rr []rune, r rune, from int) int {
	for i := from; i < len(rr); i++ {
		if rr[i] == r {
			return i
		}
	}

	return -1
}

func indexPair(rr []rune, p string, from int) int {
	pp := []rune(p)
	for i := from; i+len(pp) <= len(rr); i++ {
		if rr[i] == pp[0] && rr[i+1] == pp[1] {
			return i
		}
	}

	return -1
}

// wrapPlain wraps text of one style, keeping its paragraphs.
func wrapPlain(text string, st tcell.Style, width int) []row {
	var out []row
	for _, ln := range strings.Split(strings.TrimRight(text, "\n"), "\n") {
		if strings.TrimSpace(ln) == "" {
			out = append(out, row{})

			continue
		}
		out = append(out, wrapRuns([]span{{ln, st}}, width, nil, nil)...)
	}
	if len(out) == 0 {
		out = []row{{}}
	}

	return out
}

type word struct {
	text string
	st   tcell.Style
	w    int
	gap  bool // a space comes before the word
}

// wrapRuns breaks runs into rows of at most width columns, at spaces. A word
// wider than a row is cut. first and rest start the first and the next rows.
func wrapRuns(runs []span, width int, first, rest row) []row {
	var words []word
	gap := false
	for _, r := range runs {
		for _, f := range splitKeep(r.text) {
			if f == " " {
				gap = true

				continue
			}
			words = append(words, word{text: f, st: r.st, w: runewidth.StringWidth(f), gap: gap})
			gap = false
		}
	}

	var out []row
	cur := append(row{}, first...)
	used := cur.width()
	start := used
	newRow := func() {
		out = append(out, cur)
		cur = append(row{}, rest...)
		used = cur.width()
		start = used
	}
	for _, w := range words {
		text, wd := w.text, w.w
		need := wd
		spaced := w.gap && used > start
		if spaced {
			need++
		}
		if used+need <= width {
			if spaced {
				cur = append(cur, span{" ", w.st})
				used++
			}
			cur = append(cur, span{text, w.st})
			used += wd

			continue
		}
		if used > start {
			newRow()
		}
		for wd > width-used {
			head, tail := cutWidth(text, max(width-used, 1))
			cur = append(cur, span{head, w.st})
			newRow()
			text, wd = tail, runewidth.StringWidth(tail)
		}
		cur = append(cur, span{text, w.st})
		used += wd
	}
	if len(cur) > len(first) || len(out) == 0 {
		out = append(out, cur)
	}

	return out
}

// splitKeep splits s into words and single spaces.
func splitKeep(s string) []string {
	var (
		out []string
		cur strings.Builder
	)
	for _, r := range s {
		if r == ' ' {
			if cur.Len() > 0 {
				out = append(out, cur.String())
				cur.Reset()
			}
			out = append(out, " ")

			continue
		}
		cur.WriteRune(r)
	}
	if cur.Len() > 0 {
		out = append(out, cur.String())
	}

	return out
}

// cutWidth splits s after at most w columns.
func cutWidth(s string, w int) (head, tail string) {
	col := 0
	for i, r := range s {
		rw := runewidth.RuneWidth(r)
		if col+rw > w {
			if i == 0 {
				_, size := utf8.DecodeRuneInString(s)

				return s[:size], s[size:]
			}

			return s[:i], s[i:]
		}
		col += rw
	}

	return s, ""
}

// hardWrap breaks s into pieces of at most w columns.
func hardWrap(s string, w int) []string {
	if w < 1 {
		w = 1
	}
	if runewidth.StringWidth(s) <= w {
		return []string{s}
	}
	var out []string
	for s != "" {
		head, tail := cutWidth(s, w)
		out = append(out, head)
		s = tail
	}

	return out
}

// ------------------------------------------------------------------- tools

func renderTool(e *agent.Entry, th *agentTheme, o *renderOpts) []row {
	t := e.Tool
	if t == nil {
		return renderNotice(&agent.Entry{Text: ui.PlainText(e.Text)}, th, o)
	}
	glyph, label, gst := toolStatus(t, th, o)
	verb := ui.PlainText(t.Action.Verb)
	if verb == "" {
		verb = humanToolName(ui.PlainText(t.Tool))
	}
	vst := th.verb
	if t.Action.Mutating {
		vst = th.write
	}
	object := oneLine(ui.PlainText(t.Action.Object))

	tags := clusterTags(&t.Action, th, o)
	right := []string{glyph}
	if t.Elapsed > 0 && t.Status != agent.ToolPending {
		right = []string{glyph + " " + elapsed(t.Elapsed), glyph}
	}
	if label != "" {
		full := glyph + " " + label
		if t.Elapsed > 0 && t.Status != agent.ToolPending {
			full += " " + elapsed(t.Elapsed)
		}
		right = append([]string{full}, right...)
	}

	mark := o.icon("▸ ", "> ")
	if o.expand {
		mark = o.icon("▾ ", "v ")
	}
	lst := th.dim
	switch t.Status {
	case agent.ToolAwaitingApproval, agent.ToolFailed, agent.ToolDenied, agent.ToolRefused:
		lst = gst
	case agent.ToolPending, agent.ToolRunning, agent.ToolDone, agent.ToolCanceled:
	}
	r := fitToolLine(mark, verb, object, tags, right, vst, gst, lst, th, o.width)
	out := []row{r}
	if note := noteBelow(t); note != "" {
		nst := gst
		if t.Status == agent.ToolCanceled {
			nst = th.dim
		}
		for _, nr := range wrapPlain(oneLine(ui.PlainText(note)), nst, o.width-detailIndent) {
			out = append(out, append(row{{strings.Repeat(" ", detailIndent), th.base}}, nr...))
		}
	}
	if o.expand {
		out = append(out, detailRows(t, th, o)...)
	}

	return out
}

// noteBelow is the outcome that is too long for the line, or that matters
// more than the line does: why a call failed or was refused.
func noteBelow(t *agent.ToolActivity) string {
	switch t.Status {
	case agent.ToolFailed, agent.ToolRefused, agent.ToolDenied:
		return t.Note
	case agent.ToolPending, agent.ToolAwaitingApproval, agent.ToolRunning, agent.ToolDone, agent.ToolCanceled:
	}

	return ""
}

func toolStatus(t *agent.ToolActivity, th *agentTheme, o *renderOpts) (glyph, label string, st tcell.Style) {
	switch t.Status {
	case agent.ToolPending:
		return o.icon("◌", "."), "", th.dim
	case agent.ToolAwaitingApproval:
		return o.icon("●", "*"), "awaiting approval", th.waiting
	case agent.ToolRunning:
		return o.spinner(), "", th.running
	case agent.ToolDone:
		return o.icon("✓", "ok"), oneLine(ui.PlainText(t.Note)), th.ok
	case agent.ToolFailed:
		return o.icon("✗", "x"), "failed", th.failed
	case agent.ToolDenied:
		return o.icon("✗", "x"), "denied", th.failed
	case agent.ToolRefused:
		return o.icon("⊘", "x"), "refused", th.failed
	case agent.ToolCanceled:
		return o.icon("⊘", "-"), "canceled", th.canceled
	}

	return "", "", th.dim
}

type clusterTagRun struct {
	text string
	st   tcell.Style
}

func clusterTags(a *agent.Action, th *agentTheme, o *renderOpts) []clusterTagRun {
	names := a.Clusters
	if len(names) == 0 && a.Cluster != "" {
		names = []string{a.Cluster}
	}
	mark := o.icon("⎈", "@")
	out := make([]clusterTagRun, 0, len(names))
	for _, n := range names {
		label, col := o.tag(ui.PlainText(n))
		st := th.base.Foreground(th.cluster)
		if col != tcell.ColorDefault {
			st = th.base.Foreground(col)
		}
		out = append(out, clusterTagRun{mark + oneLine(ui.PlainText(label)), st.Bold(true)})
	}

	return out
}

// fitToolLine lays out "▸ verb object  ⎈cluster          ✓ 0.4s" in width
// columns. rights are the ways to write the outcome, longest first: the first
// that leaves the object whole is used, else the second, and the object is cut.
func fitToolLine(mark, verb, object string, tags []clusterTagRun, rights []string, vst, gst, lst tcell.Style, th *agentTheme, width int) row {
	tagWidth := 0
	for _, t := range tags {
		tagWidth += runewidth.StringWidth(t.text) + 2
	}
	avail := width - runewidth.StringWidth(mark)
	vw := runewidth.StringWidth(verb)
	ow := runewidth.StringWidth(object)
	if ow > 0 {
		vw++
	}
	right := rights[min(1, len(rights)-1)]
	for _, r := range rights {
		if vw+ow+tagWidth+runewidth.StringWidth(r)+2 <= avail {
			right = r

			break
		}
	}
	rw := runewidth.StringWidth(right)
	if len(tags) > 1 && vw+tagWidth+rw+2 > avail {
		tags, tagWidth = tags[:1], runewidth.StringWidth(tags[0].text)+2
	}
	if room := avail - vw - tagWidth - rw - 2; room < min(ow, 8) && len(tags) > 0 {
		tags, tagWidth = nil, 0
	}
	if room := max(avail-vw-tagWidth-rw-2, 0); ow > room {
		object = runewidth.Truncate(object, room, "…")
		if room <= 1 {
			object = ""
		}
	}
	if runewidth.StringWidth(verb) > avail-rw-1 {
		verb = runewidth.Truncate(verb, max(avail-rw-1, 1), "…")
	}

	r := row{{mark, th.mark}, {verb, vst}}
	if object != "" {
		r = append(r, span{" " + object, th.base})
	}
	for _, t := range tags {
		r = append(r, span{twoSpaces, th.base}, span{t.text, t.st})
	}
	r = append(r, span{strings.Repeat(" ", max(width-r.width()-rw, 1)), th.base})
	g, l, _ := strings.Cut(right, " ")
	r = append(r, span{g, gst})
	if l != "" {
		r = append(r, span{" " + l, lst})
	}

	return r
}

func detailRows(t *agent.ToolActivity, th *agentTheme, o *renderOpts) []row {
	text := strings.TrimRight(ui.PlainText(t.Detail), "\n")
	if text == "" || (noteBelow(t) != "" && text == strings.TrimSpace(t.Note)) {
		return nil
	}
	lines := strings.Split(text, "\n")
	more := 0
	if len(lines) > maxToolDetailLines {
		more = len(lines) - maxToolDetailLines
		lines = lines[:maxToolDetailLines]
	}
	pad := span{strings.Repeat(" ", detailIndent), th.base}
	var out []row
	for _, ln := range lines {
		for _, p := range hardWrap(ln, o.width-detailIndent-2) {
			out = append(out, row{pad, {"│ ", th.dim}, {p, th.dim}})
		}
	}
	if more > 0 {
		out = append(out, row{pad, {"… " + strconv.Itoa(more) + " more lines", th.dim}})
	}

	return out
}

func humanToolName(name string) string {
	name = strings.TrimPrefix(name, "watch_watch_")
	if strings.HasPrefix(name, "condition") {
		name = "watch_" + name
	}
	switch name {
	case "watch_list_watches", "watch_list":
		return "list watches"
	case "watch_cancel_watch", "watch_cancel":
		return "cancel watch"
	default:
		return strings.ReplaceAll(name, "_", " ")
	}
}

func oneLine(s string) string {
	s = strings.Join(strings.Fields(s), " ")

	return strings.TrimFunc(s, unicode.IsSpace)
}

func elapsed(d time.Duration) string {
	switch {
	case d < time.Second:
		return strconv.FormatFloat(d.Seconds(), 'f', 1, 64) + "s"
	case d < time.Minute:
		return strconv.Itoa(int(d.Seconds())) + "s"
	default:
		m := int(d.Minutes())

		return strconv.Itoa(m) + "m" + twoDigits(int(d.Seconds())-m*60) + "s"
	}
}

func twoDigits(n int) string {
	if n < 10 {
		return "0" + strconv.Itoa(n)
	}

	return strconv.Itoa(n)
}
