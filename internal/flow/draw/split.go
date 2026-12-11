// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package draw

import (
	"fmt"
	"image"

	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/tcell/v2"
)

// SplitScale controls how time-series traffic split lanes are vertically scaled.
type SplitScale int

const (
	// ScaleShared scales all lanes against the same fleet-wide peak.
	ScaleShared SplitScale = iota
	// ScalePerLane scales each lane independently against its own peak.
	ScalePerLane
)

// String returns a short human-readable name for the scale mode.
func (s SplitScale) String() string {
	if s == ScalePerLane {
		return "per-lane"
	}

	return "shared"
}

// Options configures RenderWith.
type Options struct {
	Mode  Mode
	Split bool
	Scale SplitScale
}

// RenderWith renders s according to opts. When opts.Split is false it is
// identical to RenderAs.
//
//nolint:gocritic // palette is passed by value for purity.
func RenderWith(s *flow.Snapshot, c Cursor, w, h int, p Palette, opts Options) (*Canvas, map[image.Point]Hit) {
	if !opts.Split {
		return RenderAs(s, c, w, h, p, opts.Mode)
	}

	base := tcell.StyleDefault.Background(p.Bg).Foreground(p.Fg)
	pn := newPen(w, h, base)
	if pn.c.W < 3 || pn.c.H < 3 {
		return pn.c, pn.hits
	}

	r := &renderer{pen: pn, s: s, p: p, mode: opts.Mode, spark: p.spark(), label: map[string]string{}}
	for i := range s.Lanes {
		r.label[s.Lanes[i].Cluster.Name] = displayName(&s.Lanes[i].Cluster)
	}
	r.cur = r.clamp(c)
	r.frame()
	pn.clip = image.Rect(1, 1, w-1, h-1)
	r.x0, r.end = 1+lanePad, w-1-lanePad
	r.splitBody(opts.Scale)

	return pn.c, pn.hits
}

func (r *renderer) splitBody(scale SplitScale) {
	y := 1
	dim := r.fg(r.p.Dim)
	hdr := fmt.Sprintf("TRAFFIC SPLIT (%s)  ·  ▁ drained  ·  gap unread", scale.String())
	r.fit(r.x0, y, r.end-r.x0, hdr, dim)
	y += 2

	if len(r.s.Lanes) == 0 {
		r.fit(r.x0, y, r.end-r.x0, "waiting for clusters…", dim)
		return
	}

	nameW := 12
	for i := range r.s.Lanes {
		nameW = max(nameW, width(r.name(r.s.Lanes[i].Cluster.Name)))
	}
	nameW = min(nameW, 24)
	statW := 16 // e.g. "100%  123.4/s" or "drained"
	seriesX := r.x0 + 2 + nameW + 1 + statW + 2
	seriesW := r.end - seriesX

	globalTop := 0.0
	if scale == ScaleShared {
		for i := range r.s.Lanes {
			for _, m := range r.s.Lanes[i].History {
				if v, ok := m.Get(); ok && finite(v) {
					globalTop = max(globalTop, v)
				}
			}
		}
	}

	// More lanes than rows: start far enough down for the selected one to show.
	first := 0
	if rows := r.c.H - 1 - y; rows > 0 && r.cur.Lane >= rows {
		first = min(r.cur.Lane, len(r.s.Lanes)-1) - rows + 1
	}
	for i := first; i < len(r.s.Lanes); i++ {
		if y >= r.c.H-1 {
			break
		}
		l := &r.s.Lanes[i]
		r.mark(image.Rect(r.x0, y, r.end, y+1), Hit{Lane: i, Pod: -1})

		nameSt := r.fg(r.p.lane(l.Cluster.Name))
		if r.cur.Lane == i {
			r.put(r.x0, y, '▶', r.fg(r.p.Title).Bold(true))
			nameSt = nameSt.Bold(true)
		}
		r.fit(r.x0+2, y, nameW, r.name(l.Cluster.Name), nameSt)

		statX := r.x0 + 2 + nameW + 1
		r.splitStat(statX, y, statW, l)

		if seriesW > 0 {
			r.splitSeries(seriesX, y, seriesW, l, scale, globalTop)
		}
		y++
	}
}

func (r *renderer) splitStat(x, y, w int, l *flow.Lane) {
	dim := r.fg(r.p.Dim)
	if !l.State.HasData() {
		word := pendingWord
		st := dim
		switch l.State {
		case flow.LaneDown:
			word, st = downWord, r.fg(r.p.Err)
		case flow.LaneFailed:
			word, st = failedWord, r.fg(r.p.Err)
		case flow.LaneNoData:
			word = noDataWord
		default:
		}
		r.fit(x, y, w, word, st)
		return
	}
	if v, ok := l.Load().Get(); ok && v == 0 {
		r.fit(x, y, w, "drained", dim)
		return
	}
	pct := none
	if frac, ok := l.Share.Frac.Get(); ok {
		pct = percent(frac)
	}
	st := r.fg(r.p.Fg)
	if l.State == flow.LaneStale {
		st = dim
	}
	r.fit(x, y, w, fmt.Sprintf("%4s %s", pct, load(l)), st)
}

func (r *renderer) splitSeries(x, y, w int, l *flow.Lane, scale SplitScale, globalTop float64) {
	hist := l.History
	if len(hist) > w {
		hist = hist[len(hist)-w:]
	}
	vals := make([]float64, len(hist))
	present := make([]bool, len(hist))
	top := globalTop
	if scale == ScalePerLane {
		top = 0
	}
	for i, m := range hist {
		if v, ok := m.Get(); ok && finite(v) {
			vals[i], present[i] = v, true
			if scale == ScalePerLane {
				top = max(top, v)
			}
		}
	}

	accent := r.fg(r.accent(l))
	dim := r.fg(r.p.Dim)
	glyphs := r.spark(vals, present, top)
	startX := x + w - len(hist)
	for i := range hist {
		if !present[i] {
			// Unread gap: leave blank space so it is distinct from drained (0).
			r.put(startX+i, y, ' ', dim)
			continue
		}
		if vals[i] == 0 {
			// Drained: known zero reading rendered as a dim baseline.
			r.put(startX+i, y, '▁', dim)
			continue
		}
		if i < len(glyphs) {
			r.put(startX+i, y, glyphs[i], accent)
		}
	}
}
