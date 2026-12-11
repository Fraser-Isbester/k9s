// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package draw

import (
	"fmt"
	"image"
	"strings"
	"time"

	"github.com/derailed/k9s/internal/flow"
)

// Cursor says what is selected: a lane, and a pod of it unless Pod is -1.
type Cursor struct{ Lane, Pod int }

const lanePad = 1 // blank columns between the frame and the content

type renderer struct {
	*pen
	s     *flow.Snapshot
	cur   Cursor
	p     Palette
	mode  Mode
	cols  columns
	x0    int // content bounds, x0 inclusive, end exclusive
	end   int
	label map[string]string
	// src is the words of each source of the flows, see labelSources.
	src   map[srcKey]string
	spark SparkFunc
	// reasonMax is the rows the reason of the selected lane may take, see body.
	reasonMax int
	// through says the body is the chart of the lanes: see RenderThrough. Then
	// unread is why each lane has no reading now, "" for one that has.
	through bool
	unread  []string
}

// Render paints s into a w x h canvas and returns what each cell shows, for
// the mouse and for the cursor. It is a pure function of its arguments.
//
//nolint:gocritic // the palette is passed by value so Render is a pure function of its arguments
func Render(s *flow.Snapshot, c Cursor, w, h int, p Palette) (*Canvas, map[image.Point]Hit) {
	return RenderAs(s, c, w, h, p, LayoutFor(s, w, h))
}

// RenderAs is Render in a layout of the caller's choosing, such as Compact on
// a screen that would fit more.
//
//nolint:gocritic // the palette is passed by value so RenderAs is a pure function of its arguments
func RenderAs(s *flow.Snapshot, c Cursor, w, h int, p Palette, mode Mode) (*Canvas, map[image.Point]Hit) {
	pn := newPen(w, h, p.baseStyle())
	if pn.c.W < 3 || pn.c.H < 3 {
		return pn.c, pn.hits
	}

	r := &renderer{pen: pn, s: s, p: p, mode: mode, spark: p.spark(), label: map[string]string{}}
	for i := range s.Lanes {
		r.label[s.Lanes[i].Cluster.Name] = displayName(&s.Lanes[i].Cluster)
	}
	r.labelSources()
	r.cur = r.clamp(c)
	r.frame()
	pn.clip = image.Rect(1, 1, w-1, h-1)
	r.x0, r.end = 1+lanePad, w-1-lanePad
	r.cols = place(r.mode, s, r.x0, r.end-r.x0)
	r.body()

	return pn.c, pn.hits
}

func (r *renderer) clamp(c Cursor) Cursor {
	n := len(r.s.Lanes)
	if n == 0 {
		return Cursor{Pod: -1}
	}
	c.Lane = min(max(c.Lane, 0), n-1)
	c.Pod = min(max(c.Pod, -1), len(r.s.Lanes[c.Lane].Pods)-1)
	if r.mode == Compact {
		c.Pod = -1
	}

	return c
}

// displayName is how a cluster is named on screen: by its alias, else its
// name. Whatever measures a name or shows it asks here.
func displayName(c *flow.ClusterRef) string {
	if c.Display != "" {
		return c.Display
	}

	return c.Name
}

func (r *renderer) name(n string) string {
	if l, ok := r.label[n]; ok {
		return l
	}

	return n
}

// frame draws the border with the title set into the top edge.
func (r *renderer) frame() {
	w, h := r.c.W, r.c.H
	st := r.fg(r.p.Dim)
	for x := 1; x < w-1; x++ {
		r.put(x, 0, '─', st)
		r.put(x, h-1, '─', st)
	}
	for y := 1; y < h-1; y++ {
		r.put(0, y, '│', st)
		r.put(w-1, y, '│', st)
	}
	r.put(0, 0, '┌', st)
	r.put(w-1, 0, '┐', st)
	r.put(0, h-1, '└', st)
	r.put(w-1, h-1, '┘', st)

	title := r.title(w - 6)
	left := (w - 2 - width(title) - 2) / 2
	r.text(1+left, 0, " ", st)
	r.text(2+left, 0, title, r.fg(r.p.Title))
	r.text(2+left+width(title), 0, " ", st)
}

// title is the house format name(scope)[counts], the longest form that fits.
func (r *renderer) title(room int) string {
	svc := r.s.Service
	scope := svc.Name
	if svc.Namespace != "" {
		scope = svc.Namespace + "/" + svc.Name
	}
	head := fmt.Sprintf("flow(%s)", scope)
	n := plural(len(r.s.Lanes), "cluster")
	basis := r.s.ShareBasis.String()

	full := fmt.Sprintf("%s[%s · %s", head, n, basis)
	if w := windowSpan(r.s.Window, r.s.WindowMax); w != "" {
		full += " · " + w + " window"
	}
	if iv := span(r.s.Interval); iv != "" {
		full += " · every " + iv
	}
	short := fmt.Sprintf("%s[%d · %s", head, len(r.s.Lanes), basis)
	if iv := span(r.s.Interval); iv != "" {
		short += " · " + iv
	}

	cands := []string{full + "]", short + "]", head}
	if r.mode == Compact {
		cands = []string{short + "]", head}
	}
	for _, c := range cands {
		if width(c) <= room {
			return c
		}
	}

	return cut(head, room)
}

func (r *renderer) body() {
	y := 1
	if r.mode != Compact {
		r.header(y)
		y++
	}
	statusY := r.c.H - 2
	plans := make([]podPlan, len(r.s.Lanes))
	heights := make([]int, len(r.s.Lanes))
	total := 0
	for i := range r.s.Lanes {
		plans[i] = r.planPods(i)
	}
	// The reason of the selected lane takes the rows there are, and no more:
	// a lane that does not fit is not drawn at all.
	r.reasonMax = maxReasonLines
	if sel := r.cur.Lane; sel >= 0 && sel < len(plans) {
		r.reasonMax = min(r.reasonMax, statusY-y-plans[sel].rows)
	}
	for i := range r.s.Lanes {
		heights[i] = 1 + plans[i].rows + max(len(r.reasonLines(i))-1, 0)
		total += heights[i]
	}

	// A shared mesh ID is told on a row of its own, where it can't be missed:
	// it takes precedence over spare rows, and over lanes but the selected one.
	bottom := statusY
	if warn := r.ambiguity(); warn != "" && statusY-y-1 >= r.selectedHeight(heights) {
		bottom--
		r.fit(r.x0, bottom, r.end-r.x0, warn, r.fg(r.p.Warn))
	}
	avail := bottom - y

	want, least := r.flowsHeight()
	reserve := min(want, max(avail-total, 0))
	if reserve < least {
		reserve = 0
	}
	lanesH := avail - reserve
	y = r.lanes(y, lanesH, heights, plans)
	if reserve > 0 {
		r.flows(y, reserve)
	}
	if statusY > 0 {
		r.status(statusY)
	}
}

// selectedHeight is the rows of the lane under the cursor, or of a lane row if
// there is none.
func (r *renderer) selectedHeight(heights []int) int {
	if r.cur.Lane >= 0 && r.cur.Lane < len(heights) {
		return heights[r.cur.Lane]
	}

	return 1
}

// header names the columns of the lane rows.
func (r *renderer) header(y int) {
	st := r.fg(r.p.Header)
	c := r.cols
	r.fit(c.name.x, y, c.name.w, "CLUSTER", st)
	r.fit(c.bar.x, y, c.bar.w, "SHARE", st)
	r.right(c.pct.x, y, c.pct.w, "%", st)
	r.right(c.rps.x, y, c.rps.w, "RPS", st)
	r.right(c.err.x, y, c.err.w, "ERR", st)
	r.right(c.p50.x, y, c.p50.w, "P50", st)
	r.right(c.p99.x, y, c.p99.w, "P99", st)
	if r.mode == Wide {
		r.fit(c.src.x, y, c.src.w, "SRC", st)
		r.right(c.age.x, y, c.age.w, "AGE", st)
	}
	r.fit(c.trend.x, y, c.trend.w, "TREND", st)
}

// lanes draws as many whole lane blocks as fit in h rows, scrolled so the
// selected lane is among them, and returns the row after the last.
func (r *renderer) lanes(y, h int, heights []int, plans []podPlan) int {
	first := 0
	if len(heights) > 0 {
		need := 0
		for i := r.cur.Lane; i >= 0; i-- {
			if need+heights[i] > h {
				break
			}
			need += heights[i]
			first = i
		}
	}
	used := 0
	for i := first; i < len(heights); i++ {
		if used+heights[i] > h {
			break
		}
		r.lane(y+used, i, plans[i])
		used += heights[i]
	}

	return y + used
}

// status is the bottom line: what the shares cover, and what is selected.
func (r *renderer) status(y int) {
	st := r.fg(r.p.Dim)
	r.fit(r.x0, y, r.end-r.x0, r.coverage(), st)
	detail := r.selection()
	if detail == "" {
		return
	}
	room := r.end - r.x0 - width(r.coverage()) - 3
	if room < 8 {
		return
	}
	detail = cut(detail, room)
	r.text(r.end-width(detail), y, detail, r.fg(r.p.Title))
}

// coverage says what the shares are over, and what the clusters that are not
// in them are: every cluster is counted in exactly one place.
func (r *renderer) coverage() string {
	c := r.s.Coverage
	var head string
	switch {
	case c.Total == 0:
		return "no clusters"
	case c.Live == c.Total:
		return "share of all " + plural(c.Total, "cluster")
	case c.Live == 0:
		head = "no cluster is live"
	default:
		head = fmt.Sprintf("share of %d/%d clusters", c.Live, c.Total)
	}

	parts := []string{head}
	for _, p := range []struct {
		n    int
		what string
	}{
		{c.Stale, staleWord}, {c.OtherBasis, "other basis"}, {c.NoData, "no data"},
		{c.Failed, "failed"}, {c.Down, "down"}, {c.Pending, "pending"},
	} {
		if p.n > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", p.n, p.what))
		}
	}

	return strings.Join(parts, " · ")
}

// ambiguity words the mesh IDs that several clusters claim, and the clusters
// whose ID is not known, or is blank.
func (r *renderer) ambiguity() string {
	var parts []string
	for _, a := range r.s.Ambiguous {
		parts = append(parts, fmt.Sprintf("mesh ID %q shared by %s", a.MeshID, strings.Join(a.Clusters, ", ")))
	}
	if len(r.s.UnknownIDs) > 0 {
		parts = append(parts, "mesh ID of "+strings.Join(r.s.UnknownIDs, ", ")+" not known")
	}
	if len(parts) == 0 {
		return ""
	}

	return strings.Join(parts, "; ") + ": not attributed"
}

// selection describes what the cursor is on.
func (r *renderer) selection() string {
	if len(r.s.Lanes) == 0 || r.mode == Compact {
		return ""
	}
	l := &r.s.Lanes[r.cur.Lane]
	who := "▶ " + r.name(l.Cluster.Name)
	if r.through && r.unread[r.cur.Lane] != "" {
		// The chart cuts what a lane can't tell to the room it has: here it is whole.
		return who + " · " + r.unread[r.cur.Lane]
	}
	if r.cur.Pod < 0 {
		if l.Source == "" {
			return who
		}

		return who + " · " + l.Source
	}
	pod := l.Pods[r.cur.Pod]
	nm := pod.Name
	if r.mode != Wide {
		nm = middle(nm, 24)
	}
	out := who + " · " + nm
	if v, ok := pod.Value.Get(); ok {
		out += " " + podValue(l.Basis, v)
	} else {
		out += " no reading"
	}
	if !pod.Ready {
		out += " · not ready"
	}

	return out
}

func podValue(b flow.Basis, v float64) string {
	if b == flow.BasisCPU {
		return cores(v)
	}

	return rate(v) + " rps"
}

// windowSpan renders the window of the rates, or the range of them when the
// lanes do not read with the same.
func windowSpan(lo, hi time.Duration) string {
	a, b := span(lo), span(hi)
	if a == "" || hi <= lo || b == "" {
		return a
	}

	return a + "–" + b
}
