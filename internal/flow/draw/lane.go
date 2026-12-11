// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package draw

import (
	"fmt"
	"image"
	"strings"

	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/tcell/v2"
)

const (
	errWarn   = 0.01 // errors from here on are highlighted
	errBad    = 0.05
	maxPodRow = 3
	moreRoom  = 5 // columns kept for the "+N" of pods that did not fit
	noteGap   = 2
)

var heatGlyphs = [heatSteps]rune{'□', '▫', '▪', '■'}

// accent is the color a lane's bar and trend are drawn in.
func (r *renderer) accent(l *flow.Lane) tcell.Color {
	switch l.State {
	case flow.LaneLive:
		return r.p.lane(l.Cluster.Name)
	case flow.LaneStale:
		return r.p.Pending
	default:
		return r.p.Dim
	}
}

// lane draws the row of lane i at y and its pod rows below.
func (r *renderer) lane(y, i int, plan podPlan) {
	l := &r.s.Lanes[i]
	c := r.cols
	why := r.reasonLines(i)
	more := max(len(why)-1, 0)
	r.mark(image.Rect(r.x0, y, r.end, y+1+more+plan.rows), Hit{Lane: i, Pod: -1})

	selected := r.cur.Lane == i
	nameSt := r.fg(r.p.lane(l.Cluster.Name))
	if selected {
		r.put(c.mark.x, y, '▶', r.fg(r.p.Title).Bold(true))
		nameSt = nameSt.Bold(true)
	}
	r.fit(c.name.x, y, c.name.w, r.name(l.Cluster.Name), nameSt)

	if l.State.HasData() {
		r.numbers(y, l)
	} else {
		r.unavailable(y, l, why)
	}
	r.trend(y, l)
	if r.mode == Wide {
		r.provenance(y, l)
	}
	if r.mode == Compact {
		room := r.end - c.right - 2
		note := staleNote(l)
		if width(note) > room {
			note = cut(strings.SplitN(note, " ", 2)[0], room)
		}
		r.text(c.right+2, y, note, r.fg(r.p.Pending))
		return
	}
	r.pods(y+1+more, i, plan)
}

// numbers draws the readings of a lane that has some.
func (r *renderer) numbers(y int, l *flow.Lane) {
	c := r.cols
	num := r.fg(r.p.Fg)
	if l.State == flow.LaneStale {
		num = r.fg(r.p.Pending)
	}
	r.share(y, l)

	r.right(c.rps.x, y, c.rps.w, load(l), num)
	r.right(c.err.x, y, c.err.w, known(l.ErrRate, errPercent), r.errStyle(l, num))
	r.right(c.p50.x, y, c.p50.w, known(l.P50, millis), num)
	r.right(c.p99.x, y, c.p99.w, known(l.P99, millis), num)
}

func load(l *flow.Lane) string {
	if l.Basis == flow.BasisCPU {
		return known(l.CPU, cores)
	}

	return known(l.RPS, rate)
}

func (r *renderer) errStyle(l *flow.Lane, num tcell.Style) tcell.Style {
	e, ok := l.ErrRate.Get()
	switch {
	case !ok:
		return r.fg(r.p.Dim)
	case e >= errBad:
		return r.fg(r.p.Err)
	case e >= errWarn:
		return r.fg(r.p.Highlight)
	}

	return num
}

// share draws the bar and its percent, or says why there is none.
func (r *renderer) share(y int, l *flow.Lane) {
	c := r.cols
	dim := r.fg(r.p.Dim)
	frac, ok := l.Share.Frac.Get()
	if !ok {
		r.fit(c.bar.x, y, c.bar.w, r.noShare(l), dim)
		r.right(c.pct.x, y, c.pct.w, none, dim)

		return
	}
	filled := min(int(frac*float64(c.bar.w)+0.5), c.bar.w)
	st := r.fg(r.accent(l))
	for x := range c.bar.w {
		if x < filled {
			r.put(c.bar.x+x, y, '█', st)
		} else {
			r.put(c.bar.x+x, y, '░', dim)
		}
	}
	r.right(c.pct.x, y, c.pct.w, percent(frac), r.fg(r.p.Fg))
}

// noShare is what takes the place of a bar the lane cannot have.
func (r *renderer) noShare(l *flow.Lane) string {
	if l.State == flow.LaneStale {
		return staleWord
	}
	if v, ok := l.Load().Get(); ok && v == 0 {
		return "idle"
	}
	if l.Basis != r.s.ShareBasis {
		if l.Basis == flow.BasisCPU {
			return "cpu proxy"
		}

		return l.Basis.String()
	}

	return ""
}

// unavailable says why a lane has no numbers, in the place they would be.
// why, if it has lines, is the text in full, see reasonLines.
func (r *renderer) unavailable(y int, l *flow.Lane, why []string) {
	st := r.fg(r.p.Pending)
	if l.State == flow.LaneDown || l.State == flow.LaneFailed {
		st = r.fg(r.p.Err)
	}
	x, room := r.cols.bar.x, r.unavailableRoom()
	if len(why) == 0 {
		r.fit(x, y, room, unavailableText(l), st)
		return
	}
	for k, line := range why {
		r.fit(x, y+k, room, line, st)
	}
}

// unavailableText is the state of a lane without numbers, and why.
func unavailableText(l *flow.Lane) string {
	word := "pending"
	switch l.State {
	case flow.LaneDown:
		word = "down"
	case flow.LaneNoData:
		word = "no data"
	case flow.LaneFailed:
		word = "failed"
	default:
	}
	if l.Reason != "" {
		word += " · " + l.Reason
	}

	return word
}

// unavailableRoom is the columns the text of a lane without numbers has.
func (r *renderer) unavailableRoom() int {
	c := r.cols
	if r.mode == Wide && c.src.w > 0 {
		// The source and the age are drawn after: the reason ends before them.
		return c.src.x - 1 - c.bar.x
	}

	return c.right - c.bar.x
}

// maxReasonLines bounds the rows the reason of the selected lane may take.
const maxReasonLines = 4

// reasonLines is the reason of lane i in full, on as many rows as it takes,
// when it is the selected one and its row cuts it: what a lane can't tell is
// then read whole, by moving to it. It is nil for a lane that needs one row.
func (r *renderer) reasonLines(i int) []string {
	l := &r.s.Lanes[i]
	room := r.unavailableRoom()
	if r.cur.Lane != i || r.mode == Compact || l.State.HasData() || room < 8 || r.reasonMax < 2 {
		return nil
	}
	text := unavailableText(l)
	if width(text) <= room {
		return nil
	}

	return wrap(text, room, r.reasonMax)
}

// wrap breaks s at its spaces into at most n lines of w columns. A word
// longer than a line is cut, as is what is left over after the last line.
func wrap(s string, w, n int) []string {
	var lines []string
	line := ""
	words := strings.Fields(s)
	for k, word := range words {
		switch {
		case line == "":
			line = word
		case width(line)+1+width(word) <= w:
			line += " " + word
		default:
			if len(lines) == n-1 {
				// The last line: the rest goes on it, to be cut where it shows.
				return append(lines, cut(line+" "+strings.Join(words[k:], " "), w))
			}
			lines = append(lines, cut(line, w))
			line = word
		}
	}

	return append(lines, cut(line, w))
}

func (r *renderer) trend(y int, l *flow.Lane) {
	t := r.cols.trend
	if t.w <= 0 {
		return
	}
	hist := l.History
	if len(hist) > t.w {
		hist = hist[len(hist)-t.w:]
	}
	vals := make([]float64, len(hist))
	present := make([]bool, len(hist))
	top := 0.0
	for i, m := range hist {
		if v, ok := m.Get(); ok && finite(v) {
			vals[i], present[i] = v, true
			top = max(top, v)
		}
	}
	st := r.fg(r.accent(l))
	x := t.x + t.w - len(hist)
	for i, g := range r.spark(vals, present, top) {
		if i >= len(hist) {
			break
		}
		r.put(x+i, y, g, st)
	}
}

// provenance is the SRC and AGE of the wide layout.
func (r *renderer) provenance(y int, l *flow.Lane) {
	c := r.cols
	dim := r.fg(r.p.Dim)
	src := l.Source
	if src == "" {
		src = none
	}
	r.fit(c.src.x, y, c.src.w, src, dim)
	r.right(c.age.x, y, c.age.w, age(r.s.At, l.At), dim)
}

// note is the line of small print below a lane that is not plainly live.
func (r *renderer) note(l *flow.Lane) string {
	var parts []string
	if s := staleNote(l); s != "" {
		parts = append(parts, s)
	}
	if r.mode != Wide && l.Basis == flow.BasisCPU && l.Source != "" {
		parts = append(parts, l.Source)
	}

	return strings.Join(parts, " · ")
}

func staleNote(l *flow.Lane) string {
	switch {
	case l.State != flow.LaneStale:
		return ""
	case l.Reason == "":
		return staleWord
	}

	return "stale · " + l.Reason
}

// podPlan says which pods of a lane are drawn and in how many rows.
type podPlan struct {
	off, vis, hidden int
	rows             int
	firstW, restW    int
	note             string
}

func (r *renderer) planPods(i int) podPlan {
	if r.mode == Compact {
		return podPlan{}
	}
	l := &r.s.Lanes[i]
	maxRows := 1
	if r.mode == Wide {
		maxRows = maxPodRow
	}
	room := r.end - r.cols.podsFrom
	p := podPlan{restW: room, firstW: room, rows: 1, note: r.note(l)}
	if p.note != "" {
		if first := room - width(p.note) - noteGap; first >= 4 {
			p.firstW = first
		} else {
			p.note = ""
		}
	}
	n := len(l.Pods)
	capacity := p.firstW + (maxRows-1)*p.restW
	p.vis = n
	if n > capacity {
		p.vis = max(capacity-moreRoom, 0)
		p.hidden = n - p.vis
		if r.cur.Lane == i && r.cur.Pod >= p.vis {
			p.off = r.cur.Pod - p.vis + 1
		}
	}
	if p.vis > p.firstW && p.restW > 0 {
		p.rows += (p.vis - p.firstW + p.restW - 1) / p.restW
	}

	return p
}

// pods draws the pod cells of lane i from y.
func (r *renderer) pods(y, i int, p podPlan) {
	l := &r.s.Lanes[i]
	c := r.cols
	dim := r.fg(r.p.Dim)
	label := "no pods"
	if len(l.Pods) > 0 {
		label = plural(len(l.Pods), "pod")
	}
	r.right(c.name.x, y, c.name.w, label, dim)

	for k := range p.vis {
		x, row := c.podsFrom+k, y
		if k >= p.firstW {
			row = y + 1 + (k-p.firstW)/p.restW
			x = c.podsFrom + (k-p.firstW)%p.restW
		}
		j := p.off + k
		if j >= len(l.Pods) {
			break
		}
		r.cell(x, row, i, j)
	}
	if p.hidden > 0 {
		k := p.vis
		x, row := c.podsFrom+k, y
		if k >= p.firstW {
			row = y + 1 + (k-p.firstW)/max(p.restW, 1)
			x = c.podsFrom + (k-p.firstW)%max(p.restW, 1)
		}
		r.text(x+1, row, fmt.Sprintf("+%d", p.hidden), dim)
	}
	if p.note != "" {
		r.right(r.end-width(p.note), y, width(p.note), p.note, r.fg(r.p.Pending))
	}
}

// cell draws one pod: its heat, or a mark when it is not ready or unmeasured.
func (r *renderer) cell(x, y, lane, pod int) {
	pc := r.s.Lanes[lane].Pods[pod]
	glyph, color := gap, r.p.Dim
	switch h, ok := pc.Heat.Get(); {
	case !pc.Ready:
		glyph, color = '!', r.p.Warn
	case ok:
		// Whatever the snapshot holds, the step is one there is a glyph for.
		step := 0
		if h > 0 {
			step = min(int(h*float64(heatSteps)), heatSteps-1)
		}
		glyph, color = heatGlyphs[step], r.p.Heat[step]
	}
	st := r.fg(color)
	if r.cur.Lane == lane && r.cur.Pod == pod {
		st = st.Reverse(true)
	}
	r.put(x, y, glyph, st)
	r.mark(image.Rect(x, y, x+1, y+1), Hit{Lane: lane, Pod: pod})
}

// staleWord is what a lane that is not live any more is called on screen.
const staleWord = "stale"
